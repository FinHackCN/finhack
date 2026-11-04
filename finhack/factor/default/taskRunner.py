import os
import time
import datetime as _dt
import pandas as pd
from filelock import FileLock  # 需要安装：pip install filelock
from runtime.constant import *
from finhack.library.config import Config
# from finhack.factor.default.preCheck import preCheck
from finhack.factor.default.indicatorEngine import indicatorEngine
from finhack.factor.default.alphaEngine import alphaEngine
import finhack.library.log as Log


# ============ M4-3 因子层耗时监控（2026-11-04） ============
# 设计约束：改动只落在 taskRunner / update_all 日志链路——不修改 alphaEngine /
# factorAnalyzer 源码，运行时包装（monkeypatch）由本模块安装与还原。
# 结构化日志: <LOGS_DIR>/factor_timing/records.jsonl，每行一条：
#   {"ts","date","factor","market","year","seconds","status","full_rebuild","source","drill"}
# 消费方: demo_project/scripts/factor_timing_report.py（日汇总+top10+7天冷启动+2σ告警）。
_ORIG_COMPUTEALPHA = None     # 原始 alphaEngine.computeAlpha（install 时捕获；fork 子进程继承）
_ORIG_COMPUTEINDICATOR = None
_TIMING_CTX = {}              # {'market','year','full_rebuild','source'}——fork 继承给 worker


class factorTiming:
    """因子层耗时结构化记录。所有方法吞异常——监控链路故障不得影响计算主流程。"""

    DIR_ENV = 'FACTOR_TIMING_DIR'
    FULL_REBUILD_ENV = 'FACTOR_TIMING_FULL_REBUILD'
    _FALLBACK_DIR = '/mnt/ssd2/finhack-dev/demo_project/data/logs/factor_timing'

    @staticmethod
    def dir():
        """记录目录：env FACTOR_TIMING_DIR > runtime LOGS_DIR/factor_timing > 兜底路径。"""
        d = os.environ.get(factorTiming.DIR_ENV, '').strip()
        if d:
            return d
        try:
            base = LOGS_DIR  # runtime.constant（demo_project/data/logs/）
            if base and os.path.isabs(base):
                return os.path.join(base.rstrip('/'), 'factor_timing')
        except Exception:
            pass
        return factorTiming._FALLBACK_DIR

    @staticmethod
    def record(factor, market, year, seconds, status='ok', full_rebuild=False,
               source='', drill=False, date=None):
        """追加一条 JSONL 记录。多 worker 并发 append，单行 <4KB 依赖 O_APPEND 原子性。"""
        try:
            import json
            d = factorTiming.dir()
            os.makedirs(d, exist_ok=True)
            rec = {
                'ts': _dt.datetime.now().isoformat(timespec='seconds'),
                'date': date or _dt.date.today().isoformat(),
                'factor': str(factor)[:120],
                'market': str(market)[:40],
                'year': str(year)[:12],
                'seconds': round(float(seconds), 3),
                'status': str(status)[:16],
                'full_rebuild': bool(full_rebuild),
                'source': str(source)[:40],
                'drill': bool(drill),
            }
            with open(os.path.join(d, 'records.jsonl'), 'a', encoding='utf-8') as f:
                f.write(json.dumps(rec, ensure_ascii=False) + '\n')
            return True
        except Exception as e:  # noqa: BLE001
            print(f'[factorTiming] record 失败(不影响主流程): {e}', flush=True)
            return False

    @staticmethod
    def year_label(start_date, end_date='now'):
        """年标签：单年 → '2026'；跨年(全量重算) → '2010-2026'。"""
        try:
            s = str(start_date or '').replace('-', '')[:4]
            e = str(end_date or 'now').replace('-', '')
            if not e or e.lower() == 'now':
                e = _dt.date.today().strftime('%Y%m%d')
            e = e[:4]
            return s if (s and s == e) else f'{s}-{e}'
        except Exception:
            return str(start_date)[:12]

    @staticmethod
    def is_full_rebuild(start_date, end_date='now'):
        """全量回归重算判定：显式 env 优先；否则日期跨度 > 400 天(跨年全历史)视为重算。
        当年整年区间(日常增量/年初 rollover)不算——那本就是每日正常负载。"""
        if os.environ.get(factorTiming.FULL_REBUILD_ENV, '').strip().lower() in ('1', 'true', 'yes'):
            return True
        try:
            s = str(start_date or '').replace('-', '')[:8]
            e = str(end_date or 'now').replace('-', '')
            if not s:
                return False
            if not e or e.lower() == 'now':
                e = _dt.date.today().strftime('%Y%m%d')
            d0 = _dt.datetime.strptime(s, '%Y%m%d').date()
            d1 = _dt.datetime.strptime(e[:8], '%Y%m%d').date()
            return (d1 - d0).days > 400
        except Exception:
            return False

    @staticmethod
    def install(market, freq='1d', start_date='', end_date='now', source='taskRunner'):
        """安装运行时计时包装（幂等）：包装 alphaEngine.computeAlpha 与
        indicatorEngine.computeIndicator。包装函数定义在本模块（模块级可 pickle，
        mp.Pool/ProcessPoolExecutor 经引用序列化后在 worker 内可用）。
        不改 alphaEngine/indicatorEngine 源码——只在本进程（及其 fork 子进程）内生效。"""
        global _ORIG_COMPUTEALPHA, _ORIG_COMPUTEINDICATOR
        try:
            if _ORIG_COMPUTEALPHA is None:
                _ORIG_COMPUTEALPHA = alphaEngine.computeAlpha
                alphaEngine.computeAlpha = _timed_computeAlpha
            if _ORIG_COMPUTEINDICATOR is None:
                _ORIG_COMPUTEINDICATOR = indicatorEngine.computeIndicator
                indicatorEngine.computeIndicator = _timed_computeIndicator
            _TIMING_CTX.clear()
            _TIMING_CTX.update({
                'market': str(market)[:40],
                'year': factorTiming.year_label(start_date, end_date),
                'full_rebuild': factorTiming.is_full_rebuild(start_date, end_date),
                'source': str(source)[:40],
            })
            print(f"[factorTiming] installed: market={market} year={_TIMING_CTX['year']} "
                  f"full_rebuild={_TIMING_CTX['full_rebuild']} source={source}", flush=True)
        except Exception as e:  # noqa: BLE001
            print(f'[factorTiming] install 失败(不影响主流程): {e}', flush=True)


def _timed_computeAlpha(alpha_item, market="cn_stock", freq="1d", start_date='',
                        end_date='', code_list=[]):
    """alphaEngine.computeAlpha 的计时包装（worker 进程内执行）。
    原函数自身捕获异常并返回 {'status': 'error'}，故 status 从返回值取。"""
    t0 = time.time()
    try:
        orig = _ORIG_COMPUTEALPHA if _ORIG_COMPUTEALPHA is not None else alphaEngine.computeAlpha
        r = orig(alpha_item, market=market, freq=freq, start_date=start_date,
                 end_date=end_date, code_list=code_list)
        st = r.get('status', 'ok') if isinstance(r, dict) else 'ok'
        return r
    except Exception:
        st = 'error'
        raise
    finally:
        name = alpha_item.get('name', '?') if isinstance(alpha_item, dict) else str(alpha_item)[:60]
        factorTiming.record(name, _TIMING_CTX.get('market', market),
                            _TIMING_CTX.get('year', ''), time.time() - t0,
                            status=st, full_rebuild=_TIMING_CTX.get('full_rebuild', False),
                            source=_TIMING_CTX.get('source', 'taskRunner:alpha'))


def _timed_computeIndicator(market, freq, indicator_list, process_num="auto",
                            start_date="", end_date="", code_list=[], save=True):
    """indicatorEngine.computeIndicator 的计时包装（按指标组记录）。"""
    t0 = time.time()
    st = 'ok'
    try:
        orig = (_ORIG_COMPUTEINDICATOR if _ORIG_COMPUTEINDICATOR is not None
                else indicatorEngine.computeIndicator)
        return orig(market, freq, indicator_list, process_num=process_num,
                    start_date=start_date, end_date=end_date, code_list=code_list, save=save)
    except Exception:
        st = 'error'
        raise
    finally:
        name = indicator_list if isinstance(indicator_list, str) else ','.join(map(str, indicator_list or []))
        factorTiming.record(name[:120], _TIMING_CTX.get('market', market),
                            _TIMING_CTX.get('year', ''), time.time() - t0,
                            status=st, full_rebuild=_TIMING_CTX.get('full_rebuild', False),
                            source=_TIMING_CTX.get('source', 'taskRunner:indicator'))
# ============ M4-3 因子层耗时监控 end ============


class taskRunner:
    @staticmethod
    def runTask(args):
        print(args)
        print("running task...")
        # M4-3: 安装每因子耗时计时（结构化日志见 factorTiming.dir()）
        factorTiming.install(
            getattr(args, 'market', 'cn_stock'), getattr(args, 'freq', '1d'),
            start_date=getattr(args, 'start_date', '') or '',
            end_date=getattr(args, 'end_date', '') or 'now',
            source='taskRunner')
        indicator_list = indicatorEngine.getIndicatorList(args.market,args.freq,args.task_list)
        indicatorEngine.computeIndicatorBatch(args.market,args.freq,indicator_list,start_date=args.start_date,end_date=args.end_date,process_num=args.process_num)
        alpha_list = alphaEngine.get_alpha_list(args.market,args.freq,args.task_list)
        alphaEngine.computeAlphaBatch(args.market,args.freq,alpha_list,start_date=args.start_date,end_date=args.end_date,process_num=args.process_num)
