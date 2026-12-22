# -*- coding: utf-8 -*-
"""异步任务管理：threading 后台执行 finhack API（compute/train/backtest 等）。
dashboard 通过 POST /api/run/* 创建任务，GET /api/task/<id> 轮询进度。
捕获引擎 loguru 日志到 task['log']，解析回测进度（共N天 / [性能]===== / 日总耗时）。
注意：finhack 用 loguru（非 stdlib logging），必须用 loguru.logger.add(sink) 才能接到引擎日志。"""
import re
import time
import threading
import uuid
import traceback

_task_store = {}  # {task_id: {status, result, error, log:[], created_at}}
_lock = threading.Lock()
_LOG_CAP = 3000  # 环形 buffer 上限
_EQUITY_CAP = 6000  # equity 点上限（防死任务被泄漏 sink 持续 append → 内存无限涨）
_TTL_DONE = 3600  # done/error 任务保留 1h，之后惰性清理

_DAY_TOTAL_RE = re.compile(r'共\s*(\d+)\s*个交易日')
_EQUITY_RE = re.compile(r'日期:\s*(\S+),\s*总资产:\s*([\d.]+)')


def _gc():
    """清理已结束超时的任务条目（log/equity 大，进程内不该无限累积）。调用方持 _lock。"""
    now = time.time()
    dead = [tid for tid, t in _task_store.items()
            if t.get('status') in ('done', 'error') and now - t.get('finished_at', now) > _TTL_DONE]
    for tid in dead:
        _task_store.pop(tid, None)


def _make_sink(task_id):
    """loguru sink：追加 record.message 到环形 buffer，并实时维护 total/done 计数器
    （不依赖 buffer，避免滚动后丢总数/少计 done）。
    状态守卫：任务一旦 done/error（或条目被 GC），泄漏的 sink（引擎每次 new Log 都会
    再 add 一份，finally 只 remove 起始那个）直接 return，防跨任务日志/equity 污染。"""
    def _sink(message):
        try:
            msg = message.record['message']
            with _lock:
                t = _task_store.get(task_id)
                if t is None or t.get('status') != 'running':
                    return
                t['log'].append(msg)
                if len(t['log']) > _LOG_CAP:
                    del t['log'][:len(t['log']) - _LOG_CAP]
                if t.get('total') is None:
                    m = _DAY_TOTAL_RE.search(msg)
                    if m:
                        t['total'] = int(m.group(1))
                if '[性能] =====' in msg:
                    t['done'] = t.get('done', 0) + 1
                # 解析每日总资产 → 实时净值曲线
                em = _EQUITY_RE.search(msg)
                if em:
                    t['equity'].append((em.group(1), float(em.group(2))))
                    if len(t['equity']) > _EQUITY_CAP:
                        del t['equity'][:len(t['equity']) - _EQUITY_CAP]
        except Exception:
            pass
    return _sink


def _progress_of(t):
    total = t.get('total')
    done = t.get('done', 0)
    pct = round(done / total * 100) if total else 0
    return {'total': total, 'done': done, 'pct': min(pct, 100) if total else 0}


class TaskFailure(RuntimeError):
    """任务「按设计失败」：消息本身就是给用户看的（子进程退出码 + 子进程最后几行输出），不要带 Python traceback。
    【2026-12-22 净室走查 B26】Web 走查实测：数据管理页点「增量采集」而项目没填 token，子进程以退出码 3 结束并打印了
    「采集没有开始：ts.conf 里没有填 token · 没有 token 用免费源 …」，页面右上角却弹「失败: … Traceback (most recent call last): File …/tasks.py」——
    用户看到的是框架内部的调用栈，不是怎么办。"""


def create_task(func, *args, **kwargs):
    """创建异步任务。返回 task_id。"""
    task_id = str(uuid.uuid4())[:8]
    with _lock:
        _gc()
        _task_store[task_id] = {'status': 'pending', 'result': None, 'error': None,
                                'log': [], 'total': None, 'done': 0, 'equity': [],
                                'cancel_requested': False,
                                'created_at': time.time()}

    def _run():
        from loguru import logger as _llog
        import finhack.library.log as _flog
        sink_fn = _make_sink(task_id)

        # patch Log/tLog 类：引擎每次 (re)init logger（会 remove all）后，追加我们的 sink。
        # 记录本任务 add 的全部 sink id（引擎 new Log 会多次触发），finally 统一 remove，
        # 防 sink 泄漏（泄漏 sink 也有状态守卫兜底，见 _make_sink）。
        _OrigLog, _OrigTLog = _flog.Log, _flog.tLog
        _sinks = set()

        def _wrap(cls):
            def _w(*a, **kw):
                obj = cls(*a, **kw)
                try:
                    _sinks.add(_llog.add(sink_fn, level='INFO'))
                except Exception:
                    pass
                return obj
            return _w
        _flog.Log = _wrap(_OrigLog)
        _flog.tLog = _wrap(_OrigTLog)
        try:
            _sinks.add(_llog.add(sink_fn, level='INFO'))   # 立即挂一个（任务内可能不触发 Log.init）
            with _lock:
                _task_store[task_id]['status'] = 'running'
            result = func(*args, **kwargs)
            with _lock:
                _task_store[task_id]['status'] = 'done'
                _task_store[task_id]['result'] = _safe_result(result)
                _task_store[task_id]['finished_at'] = time.time()
        except Exception as e:
            with _lock:
                _task_store[task_id]['status'] = 'error'
                _task_store[task_id]['error'] = str(e) if isinstance(e, TaskFailure) else str(e) + '\n' + traceback.format_exc()
                _task_store[task_id]['finished_at'] = time.time()
        finally:
            _flog.Log = _OrigLog
            _flog.tLog = _OrigTLog
            for _sid in _sinks:
                try:
                    _llog.remove(_sid)
                except Exception:
                    pass

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return task_id


def get_running():
    """返回当前 running/pending 任务 (task_id, task) 或 None。
    产品是单任务模型（前端全局唯一 task 抽屉）；并发跑多个引擎任务会导致
    loguru 全局广播日志/equity 互串（E2E 实测复现），故 API 层用它做单飞互斥。"""
    with _lock:
        _gc()
        for tid, t in _task_store.items():
            if t.get('status') in ('running', 'pending'):
                return tid, {'status': t['status'], 'created_at': t.get('created_at'),
                             'cancel_requested': bool(t.get('cancel_requested'))}
        return None


def request_cancel(task_id=None):
    """协作式取消：置 cancel_requested 标志，由任务自身在循环检查点优雅收工
    （已完成批次保留，状态仍为 done）。task_id 省略时取消当前唯一 running 任务。
    返回 (ok, note)。注意：仅循环型任务（如 LLM 挖掘）有检查点，单次型不生效。"""
    with _lock:
        tid = task_id
        if tid is None:
            for k, t in _task_store.items():
                if t.get('status') in ('running', 'pending'):
                    tid = k
                    break
        t = _task_store.get(tid) if tid else None
        if not t or t.get('status') not in ('running', 'pending'):
            return False, '无运行中的任务可取消'
        t['cancel_requested'] = True
        return True, '已请求取消（任务将在当前批次结束后提前收工）'


def is_cancel_requested():
    """循环型任务的协作取消检查点（单飞模型下 running 任务唯一，全局标志即可）。"""
    try:
        with _lock:
            return any(t.get('status') in ('running', 'pending') and t.get('cancel_requested')
                       for t in _task_store.values())
    except Exception:
        return False


def get_task(task_id):
    with _lock:
        t = _task_store.get(task_id)
        if t is None:
            return {'status': 'not_found'}
        log = list(t.get('log', []))
        return {
            'status': t['status'],
            'result': t.get('result'),
            'error': t.get('error'),
            'progress': _progress_of(t),
            'equity': t.get('equity', [])[-500:],  # 最近 500 点（避免过大）
            'log': log[-800:],  # 末 800 行（调试撮合问题临时调大）
            'created_at': t.get('created_at'),
        }


def _safe_result(result):
    """把 result 转成 JSON 友好格式"""
    import numpy as np
    import pandas as pd
    if result is None:
        return None
    if isinstance(result, list):
        # list 同样保留结构（paper/reconcile 的 daily rows 等；元素逐个归一，
        # 不可序列化元素最终仍 str() 兜底）
        return [_safe_result(x) for x in result]
    if isinstance(result, dict):
        # dict 保留结构（train 返回 {'model_id','cached'}，前端要按 key 取；
        # 原实现 str() 化导致 model_id/cached 全拿不到）
        return {k: _safe_result(v) for k, v in result.items()}
    if isinstance(result, pd.DataFrame):
        return {'type': 'DataFrame', 'shape': list(result.shape), 'columns': list(result.columns)}
    if isinstance(result, tuple):
        return {'type': 'tuple', 'values': [str(x) if isinstance(x, (np.floating, np.integer)) else x for x in result]}
    if isinstance(result, (np.floating, np.integer)):
        return float(result)
    if isinstance(result, np.bool_):
        return bool(result)
    if isinstance(result, str):
        return result
    if isinstance(result, (int, float, bool)):
        return result              # 原生标量透传（此前落进 str() 兜底，数字变字符串）
    return str(result)
