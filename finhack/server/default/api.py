# -*- coding: utf-8 -*-
"""finhack REST API（Flask Blueprint）。
包装 finhack 函数式 API + 数据查询 + 回测持久化。返回 JSON。
挂载到 default_server 的 app（/api/*）。"""
import os
import sys
import re
import json
import time
import pickle
import glob

from flask import Blueprint, jsonify, request, send_from_directory, abort, make_response
from werkzeug.exceptions import HTTPException  # noqa: F401 （except HTTPException: raise 用）

def _native(obj):
    """递归转 numpy 类型为 python 原生（JSON 可序列化）。
    回测 pkl 的 indicators 含 numpy float32/int，jsonify 默认不支持。"""
    import numpy as np
    if isinstance(obj, dict):
        return {k: _native(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_native(v) for v in obj]
    if isinstance(obj, np.floating):
        return float(obj)
    if isinstance(obj, np.bool_):
        return bool(obj)
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, np.ndarray):
        return [_native(x) for x in obj.tolist()]
    return obj

def nj(obj):
    """jsonify 但先把 numpy 类型转原生。"""
    return jsonify(_native(obj))

def _int_arg(name, default, lo=None, hi=None):
    """查询参数取整数：缺失/空串取默认值；不是整数直接 400。

    【fulltest M11-04 2026-12-20】此前 10 处分页/限额参数直接 int(request.args.get(...))，非数字入参
    （page=abc / NaN / 1e3）抛 ValueError → 未处理 → 500；/api/backtests 这类未认证的列表入口一打就中。"""
    raw = request.args.get(name)
    if raw is None or str(raw).strip() == '':
        val = int(default)
    else:
        try:
            val = int(str(raw).strip(), 10)
        except ValueError:
            abort(make_response(jsonify({'error': f'参数 {name} 须为整数'}), 400))
    if lo is not None:
        val = max(lo, val)
    if hi is not None:
        val = min(hi, val)
    return val


def _json_silent():
    """_json_silent() 的版本无关版：解析不了就返回 None。

    【2026-12-21 · CI 的 py3.11 job 实测 33 个写入口 × 500】Python 3.11 的 json 解析对深层嵌套抛的是 RecursionError，
    不是 ValueError（3.12+ 才是 ValueError，会被 silent=True 吞成 None）；一个 `b'[' * 3000` 的 body 就能让所有写入口 500
    并在日志里刷 traceback。这里把 RecursionError 也吞成 None，再由 _json_object() 把「不是 JSON 对象」归一成 400。
    对赌：tests/test_api_json_deep_nesting.py。"""
    try:
        return request.get_json(silent=True)      # 助手自己必须调 Flask 的原函数（不要被批量替换吃掉）
    except RecursionError:
        return None


def _body():
    """JSON 对象 body。非对象（字符串/数字/数组/坏 JSON/空）一律归一为 {}——
    随后的必填校验给 400，而不是 `.get` → AttributeError 500 / `**data` → TypeError 500。
    （全面测试 20261220 D1：before_request 钩子同模式，曾让全部 /api/run/* 在钩子层炸并绕过单飞互斥）"""
    return _json_object()


def _json_object():
    """JSON 对象 body：空 / 坏 JSON → {}（随后的必填校验给 400）；数组 / 字符串 / 数字等非对象 → 400。
    （合并整理班：m11 的「非对象 JSON 不得 data.get → 500、回 400」与 webui 的 _body() 统一到这一个函数）"""
    d = _json_silent()
    if d is None:
        return {}
    if not isinstance(d, dict):
        abort(make_response(jsonify({'error': '请求体须为 JSON 对象'}), 400))
    return d


def _is_id(v, pattern=r'^\w+$'):
    """标识符校验：None / 非字符串一律 False（原 re.match(pattern, None) → TypeError 500）。（全面测试 20261220 D7）
    【合并整理班】并入 m11 M11-07 的长度上限：UTF-8 编码后不超过 100 字节（20000 字符的标识符会带着去落盘 → ENAMETOOLONG 500）。"""
    return isinstance(v, str) and len(v.encode('utf-8')) <= 100 and re.match(pattern, v) is not None



def _float_arg(name, default):
    """查询参数取有限浮点数：缺失/空串取默认值；不是数、或非有限（NaN/Inf）直接 400。"""
    raw = request.args.get(name)
    if raw is None or str(raw).strip() == '':
        return float(default)
    try:
        val = float(str(raw).strip())
    except ValueError:
        val = float('nan')
    if val != val or val == float('inf') or val == float('-inf'):
        abort(make_response(jsonify({'error': f'参数 {name} 须为有限数值'}), 400))
    return val


def _is_name(v):
    """名字类参数校验：必须是字符串、UTF-8 编码后不超过 100 字节，且整串只含字母数字下划线。

    【fulltest M11-07 2026-12-20】长度上限：此前 20000 字符也能过 \\w+，带着去落盘 ENAMETOOLONG → 500。
    现网标识符最长 63 字节（含扩展名），100 字节留足余量。

    【fulltest M11-06 2026-12-20】此前 40 余处直接 re.match(r'^\\w+$', x)：JSON 里传 null / list 时
    re.match 抛 TypeError → 未处理 → 500（/strategy_file、/factor/create、/indicator_module/new 等约 10 个处理器）。"""
    return isinstance(v, str) and len(v.encode('utf-8')) <= 100 and re.match(r'^\w+$', v) is not None


def _formula_of(data):
    """JSON body 里的 formula：缺失 / null 取空串；非字符串直接 400。

    【fulltest M11-06 2026-12-20】原来写 (data.get('formula') or '').strip()：传 list 时 AttributeError → 500。"""
    v = data.get('formula')
    if v is None:
        return ''
    if not isinstance(v, str):
        abort(make_response(jsonify({'error': 'formula 须为字符串'}), 400))
    return v.strip()


api_bp = Blueprint('api', __name__, url_prefix='/api')


# ===================== 单飞互斥 + 参数校验（E2E 加固） =====================
# 引擎日志走全局 loguru 广播：并发任务会互串 log/equity（E2E 实测复现）。
# 产品本身是单任务心智（前端全局唯一任务抽屉），故 create_task 类 POST 在
# 已有任务 running 时直接 409，不开第二个并发任务。
_TASK_POST_EXACT = ('/api/vendor_compare', '/api/check_report/refresh', '/api/paper/reconcile')


# run/* 必填参数表：缺失直接 400，不再起后台任务后在子线程里 TypeError（E2E 修复）
_RUN_REQUIRED = {
    '/api/run/backtest': ('strategy',),
    '/api/run/compute_factors': ('task_list',),
    '/api/run/analyze': ('factor_name',),
    '/api/run/train': ('factor_list',),
    '/api/run/train_rolling': ('factor_list',),
    '/api/run/search_hyper': ('factor_list',),
    '/api/run/mine': ('prompt',),          # 防 空 body 裸跑 LLM 计费
    '/api/run/pipeline': ('steps',),       # 全流程重任务必须显式
    '/api/run/collector': ('action',),     # 防 空 body 裸跑全量采集写库
    '/api/run/kline_cache': ('__any__',),  # 全市场重建必须显式（market/freq/year/force 至少一个）
    '/api/paper/reconcile': ('run_id',),      # paper 对账：run 必填（bt_prefix 或 baseline 二选一）
}


@api_bp.before_request
def _guard_tasks():
    p = request.path
    if request.method != 'POST':
        return None
    # ① 单飞互斥：create_task 类端点（/api/run/* + 对账/检查刷新）
    if p.startswith('/api/run/') or p in _TASK_POST_EXACT:
        from finhack.server.default.tasks import get_running
        r = get_running()
        if r:
            tid, info = r
            return jsonify({'error': f'任务 {tid} 进行中（{info.get("status")}），请等待完成后再发新任务',
                            'task_id': tid, 'busy': True}), 409
    # ② 必填参数校验
    req = _RUN_REQUIRED.get(p)
    if req:
        data = _json_object()
        if '__any__' in req:
            if not any(data.get(k) for k in ('market', 'freq', 'year', 'force')):
                return jsonify({'error': '全市场全频率重建开销大，请至少显式传 market/freq/year/force 之一'}), 400
        else:
            missing = [k for k in req if not data.get(k)]
            if missing:
                return jsonify({'error': f'缺少必填参数: {",".join(missing)}'}), 400
    return None


# 确保项目运行期模块（runtime）与本项目可导入。
# 【2026-12-12 走查 H1】原来这里写死了作者机器上的三个目录（生产源码树 / 生产项目 / 它的 data/cache）并插到
# sys.path 最前：作者机器上别的项目的 dashboard 因此解析到生产项目（B07 同类）；别的机器上三个目录都不存在。
# 现在取「已安装的 finhack 包」与「当前项目」——在原作者机器上以原项目启动时，得到的路径与原来逐字相同。
from finhack.library.runtime_paths import ensure_importable as _ensure_importable
_ensure_importable()


# ===================== 查询接口 =====================

@api_bp.route('/markets')
def markets():
    """列出所有市场 + 频率支持"""
    from finhack.library import market_context as m
    result = []
    for mk in m.list_markets():
        cfg = m.get_market_config(mk)
        result.append({
            'market': mk,
            'freq_support': cfg.get('freq_support', []),
            'account_type': cfg.get('account_type'),
            'currency': cfg.get('currency'),
            'benchmark': cfg.get('benchmark'),
            'is_derivatives': cfg.get('is_derivatives', False),
        })
    return nj(result)


@api_bp.route('/factors')
def factors():
    """列出已入库因子"""
    from finhack.factor.default.factorManager import factorManager
    market = request.args.get('market', 'cn_stock')
    freq = request.args.get('freq', '1d')
    if not _is_name(market) or not _is_name(freq):
        return jsonify({'error': 'invalid market/freq'}), 400
    return jsonify(factorManager.list_factors(market=market, freq=freq))


@api_bp.route('/factor_data')
def factor_data():
    """取因子值（画图用）"""
    from finhack.library.data import get_data_interface
    name = request.args.get('name')
    if not name:
        return jsonify([])
    market = request.args.get('market', 'cn_stock')
    freq = request.args.get('freq', '1d')
    start = request.args.get('start')
    end = request.args.get('end')
    code = request.args.get('code')
    # 【fulltest M11-03 2026-12-20】name/market/freq 进路径拼接、start/end 进日期解析、code 进代码清单：
    # 此前完全不校验（同文件其余 40 余处同类参数都有 ^\w+$ 校验）——未认证 GET 可把路径拼到数据根之外。
    if not name or not _is_name(name):
        return jsonify({'error': 'invalid name'}), 400
    if not _is_name(market) or not _is_name(freq):
        return jsonify({'error': 'invalid market/freq'}), 400
    if code:
        _codes = [c.strip() for c in code.split(',') if c.strip()]
        if not _codes or not all(re.match(r'^[\w.-]+$', c) for c in _codes):
            return jsonify({'error': 'invalid code'}), 400
    for _label, _val in (('start', start), ('end', end)):
        if _val is not None and str(_val).strip() != '':
            if not re.match(r'^\d{4}-\d{2}-\d{2}$|^\d{8}$', str(_val).strip()):
                return jsonify({'error': f'invalid {_label}（须为 YYYY-MM-DD 或 YYYYMMDD）'}), 400
    di = get_data_interface()
    df = di.get_factors(factor_names=[name], codes=code.split(',') if code else None,
                        market=market, freq=freq, start_date=start, end_date=end)
    if df is None or df.empty:
        return jsonify([])
    df = df.reset_index()
    df['time'] = df['time'].astype(str)
    return jsonify(df.to_dict('records')[:5000])


@api_bp.route('/analysis')
def analysis():
    """分析结果（MySQL factors_analysis，按 market/freq 过滤，不传则全部）。
    同因子可能多条记录（不同 source/days/区间 各有独立 hash）→ 窗口函数按
    (factor_name, market, freq) 取 score 最高一条，榜单一行一因子。"""
    from finhack.library.db import DB
    import re
    try:
        market = request.args.get('market')
        freq = request.args.get('freq')
        where = []
        if market and _is_name(market):
            where.append(f"`market`='{market}'")
        if freq and _is_name(freq):
            where.append(f"`freq`='{freq}'")
        where_clause = ('WHERE ' + ' AND '.join(where)) if where else ''
        df = DB.select_to_df(
            f"SELECT factor_name, IC, IR, Sharpe, score, coverage, turnover, start_date, end_date, source, formula, hash, market, freq "
            f"FROM ("
            f"  SELECT *, ROW_NUMBER() OVER (PARTITION BY factor_name, market, freq "
            f"  ORDER BY score DESC) rn"
            f"  FROM factors_analysis {where_clause}"
            f") t WHERE rn=1 ORDER BY score DESC LIMIT 200", 'finhack')
        if df is None or df.empty:
            return jsonify([])
        return nj(df.fillna('').to_dict('records'))
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@api_bp.route('/models')
def models():
    """模型列表（MySQL auto_train）"""
    from finhack.library.db import DB
    try:
        df = DB.select_to_df(
            "SELECT hash as model_id, features, label, shift, loss, score, start_date, end_date, "
            "algorithm, created_at, market, freq, daily_pred, metrics_json "
            "FROM auto_train ORDER BY created_at DESC LIMIT 100", 'finhack')
        if df is None or df.empty:
            return jsonify([])
        # 新列可能不存在（未跑 ensure_tables）——列守卫
        if 'daily_pred' not in df.columns:
            df['daily_pred'] = 0
        # created_at: pandas Timestamp → 'YYYY-MM-DD HH:MM:SS' 字符串（避免序列化成 HTTP date）
        if 'created_at' in df.columns:
            df['created_at'] = df['created_at'].apply(
                lambda x: x.strftime('%Y-%m-%d %H:%M:%S') if hasattr(x, 'strftime') else str(x))
        # score: NaN → None（区分"没算出来"与"算出来是 0"；前端 null 显示 '-'）
        import pandas as _pd
        if 'score' in df.columns:
            df['score'] = df['score'].apply(lambda x: float(x) if _pd.notna(x) else None)
        if 'metrics_json' in df.columns:
            df = df.drop(columns=['metrics_json'])  # 行内摘要经 /model/compare 取，列表不传大 JSON
        return nj(df.fillna('').to_dict('records'))
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@api_bp.route('/model/delete', methods=['POST'])
def model_delete():
    """删除模型：DB 记录 + 模型文件 + pred pkl + pred 因子 pkl（全市场分片）。
    body: {model_id}"""
    import re, os, glob
    from finhack.library.db import DB
    data = _body()
    model_id = data.get('model_id', '')
    if not _is_name(model_id):
        return jsonify({'error': 'invalid model_id'}), 400
    # 实际产物路径（<当前项目>/data/）：模型本体 / pred pkl / pred 因子分片。
    # 【2026-12-12 走查 H1】拿不到项目数据目录时，原来兜底到作者机器上的生产目录去 glob 删除——
    # 现在先确定目录再动手：确定不了就报错，数据库记录与文件都不动。
    from finhack.library.runtime_paths import data_dir as _data_dir
    DATA_DIR = _data_dir()
    if not DATA_DIR:
        return jsonify({'error': '无法确定当前项目的数据目录（runtime.constant.BASE_DIR / FINHACK_PROJECT_PATH / '
                                 '当前目录都不是 finhack 项目），没有删除任何东西'}), 500
    try:
        # 反查模型所属 market/freq（pred 因子目录定位）
        row = DB.select_to_df(
            f"SELECT market, freq FROM auto_train WHERE hash='{model_id}'", 'finhack')
        market = 'cn_stock'
        freq = '1d'
        if row is not None and not row.empty:
            market = str(row.iloc[0].get('market') or 'cn_stock')
            freq = str(row.iloc[0].get('freq') or '1d')
        DB.delete(f"DELETE FROM auto_train WHERE hash='{model_id}'", 'finhack')
        removed = 0
        for pat in [
            os.path.join(DATA_DIR, 'models', f'lgb_model_{model_id}.txt'),
            os.path.join(DATA_DIR, 'models', f'ml_*_{model_id}.pkl'),          # sklearn 系多算法模型文件
            os.path.join(DATA_DIR, 'preds', f'lgb_model_{model_id}_pred.pkl'),
            os.path.join(DATA_DIR, 'preds', f'ml_*_{model_id}_pred.pkl'),
            os.path.join(DATA_DIR, 'factors', 'matrix', market, freq, '**', f'pred_{model_id}.pkl'),
        ]:
            for f in glob.glob(pat, recursive=True):
                try:
                    os.remove(f)
                    removed += 1
                except Exception:
                    pass
        return jsonify({'ok': True, 'removed': removed})
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)}), 500


# ===================== 回测结果 =====================

def _bt_fname_meta(fname):
    """backtest pkl 文件名 → {'market','strategy'} | None。
    文件名 {ts}[_{pid}]_{market}_{strategy}.pkl 的三重坑：时间戳本身含 _HHMMSS；
    pid 纯数字；market 自身含下划线（cn_stock / global_cryptospot）——
    故用市场清单做最长前缀匹配（至多 3 段），剩余归策略。
    旧解析把 pid/cn 当 market，strategy contains 过滤碰巧可用、market 过滤全错。"""
    parts = fname[:-4].split('_')
    if len(parts) < 3 or not (parts[0][:8].isdigit() and len(parts[0]) >= 8):
        return None
    rest = parts[1:]
    if len(parts) >= 4 and len(parts[0]) == 8 and len(parts[1]) == 6 and parts[1].isdigit():
        rest = parts[2:]          # 时间戳 8+6 两段
    if len(rest) >= 3 and rest[0].isdigit():
        rest = rest[1:]           # 去纯数字 pid 段
    try:
        from finhack.library import market_context as _mk
        markets = set(_mk.list_markets())
    except Exception:
        markets = set()
    for i in range(min(len(rest) - 1, 3), 0, -1):
        cand = '_'.join(rest[:i])
        if cand in markets:
            return {'market': cand, 'strategy': '_'.join(rest[i:])}
    if len(rest) >= 2:
        return {'market': rest[0], 'strategy': '_'.join(rest[1:])}
    return None


@api_bp.route('/backtests')
def backtests():
    """回测列表（扫 data/backtest/*.pkl，mtime 倒序）。
    无分页参数：兼容旧契约返回数组（最近 50）。
    带 page/size/strategy/market：返回 {total,page,size,items}——
    过滤走文件名（{ts}[_{pid}]_{market}_{strategy}.pkl）免反序列化，
    仅 load 当前页取指标（磁盘 1600+ 份 pkl，全量 load 不可接受）。"""
    from runtime.constant import DATA_DIR
    import numpy as np
    bt_dir = os.path.join(DATA_DIR, 'backtest')
    files = glob.glob(os.path.join(bt_dir, '*.pkl'))
    files.sort(key=os.path.getmtime, reverse=True)   # mtime 倒序（旧按文件名序，PID 加入后不可靠）
    # ?stats=1：免反序列化聚合（total/磁盘占用）——overview/策略库统计不再吃 50 条截断失真
    if request.args.get('stats'):
        try:
            total_kb = round(sum(os.path.getsize(f) for f in files) / 1024, 1)
        except OSError:
            total_kb = None
        from collections import Counter as _Ctr
        by_market = _Ctr(((_bt_fname_meta(os.path.basename(f)) or {}).get('market') or '?') for f in files)
        return nj({'total': len(files), 'total_size_kb': total_kb,
                   'by_market': dict(by_market), 'note': '文件名聚合，免 load'})

    def _fname_meta(f):
        return _bt_fname_meta(os.path.basename(f))

    fq_strategy = (request.args.get('strategy') or '').strip()
    fq_market = (request.args.get('market') or '').strip()
    fq_vendor = (request.args.get('vendor') or '').strip()
    if fq_strategy or fq_market or fq_vendor:
        def _match(f):
            m = _fname_meta(f)
            if not m:
                return True
            if fq_strategy and fq_strategy.lower() not in m['strategy'].lower():
                return False
            if fq_market and m['market'] != fq_market:
                return False
            return True
        files = [f for f in files if _match(f)]
    if fq_vendor:
        # vendor 在 pkl 内（文件名没有）——当前页 load 后再滤（与指标提取同轮，零额外开销）
        pass  # 见下方 sel 循环后过滤

    has_page = bool(request.args.get('page') or request.args.get('size') or fq_strategy or fq_market or fq_vendor)
    page = _int_arg('page', 1, lo=1)
    size = _int_arg('size', 50, lo=1, hi=200)
    total = len(files)
    sel = files[(page - 1) * size: page * size] if has_page else files[:50]
    result = []
    for f in sel:
        try:
            with open(f, 'rb') as fh:
                r = pickle.load(fh)
            perf = r.get('performance', {}).get('indicators', {})
            fm = _fname_meta(f)
            result.append({
                'instance_id': r.get('instance_id', os.path.basename(f).replace('.pkl', '')),
                'vendor': r.get('vendor', 'backtest'),
                'market': r.get('market') or (fm or {}).get('market'),
                'strategy': r.get('strategy') or (fm or {}).get('strategy'),
                'freq': r.get('freq'),
                'start_date': r.get('start_date'),
                'end_date': r.get('end_date'),
                'total_return': perf.get('total_return'),
                'sharpe': perf.get('sharpe_ratio'),
                'max_drawdown': perf.get('max_drawdown'),
                'trade_num': len(r.get('trades', [])),
                'create_time': r.get('create_time'),
                'mtime': os.path.getmtime(f),
                'size_kb': round(os.path.getsize(f) / 1024, 1),
            })
        except Exception:
            pass
    if fq_vendor:
        result = [r for r in result if str(r.get('vendor') or '').lower() == fq_vendor.lower()]
    if has_page:
        return nj({'total': total, 'page': page, 'size': size, 'items': result})
    return nj(result)


@api_bp.route('/backtest_pkl', methods=['DELETE'])
def backtest_pkl_delete():
    """回测 pkl 清理（回收站式：移入 data/backtest/.trash/ 可恢复，不真删）。
    body {ids:[instance_id,...]}（≤200）；定位与 /backtest/<id> 同构（glob contains）。
    1600+ pkl 全 load 不可接受——仅按文件名匹配（instance_id 默认=文件名 stem，L324 fallback 保证）。"""
    from runtime.constant import DATA_DIR
    data = _body()
    ids = data.get('ids') or []
    if not isinstance(ids, list) or not ids:
        return jsonify({'error': 'ids 必填（instance_id 列表）'}), 400
    if len(ids) > 200:
        return jsonify({'error': '单次最多 200 个'}), 400
    import time as _t
    bt_dir = os.path.join(DATA_DIR, 'backtest')
    trash = os.path.join(bt_dir, '.trash')
    all_files = [os.path.basename(f) for f in glob.glob(os.path.join(bt_dir, '*.pkl'))]
    moved, missing = [], []
    for iid in ids:
        if not isinstance(iid, str) or not _is_id(iid, r'^[\w-]+$'):
            missing.append(str(iid)[:60]); continue
        hit = [fn for fn in all_files if iid in fn]
        if not hit:
            missing.append(iid); continue
        try:
            os.makedirs(trash, exist_ok=True)
            src = os.path.join(bt_dir, hit[0])
            dst = os.path.join(trash, _t.strftime('%Y%m%d_%H%M%S') + '_' + hit[0])
            os.replace(src, dst)
            moved.append(hit[0])
        except OSError:
            missing.append(iid)
    return jsonify({'ok': True, 'moved': moved, 'moved_n': len(moved),
                    'missing': missing, 'note': '已移入 .trash/（回收站，可手动恢复）'})


@api_bp.route('/backtest/<instance_id>')
def backtest_detail(instance_id):
    """回测详情：净值(策略+基准+超额)/回撤/daily_history/绩效/交易(分页)。
    净值优先用 daily_history.total_assets（引擎最可靠源），回退 cumprod(returns)。"""
    import re
    from runtime.constant import DATA_DIR
    import numpy as np
    if not _is_id(instance_id, r'^[\w-]+$'):
        return jsonify({'error': 'invalid instance_id'}), 400
    bt_dir = os.path.join(DATA_DIR, 'backtest')
    files = glob.glob(os.path.join(bt_dir, f'*{instance_id}*.pkl'))
    if not files:
        return jsonify({'error': 'not found'}), 404
    with open(files[0], 'rb') as f:
        r = pickle.load(f)
    perf = r.get('performance', {}) or {}
    daily_history = r.get('daily_history', []) or []
    initial = float(r.get('cash', 1000000)) or 1000000.0

    # 净值曲线 + 日期（优先 daily_history）
    dates = [d.get('date') for d in daily_history] if daily_history else []
    if daily_history:
        equity = np.array([float(d.get('total_assets', initial)) for d in daily_history], dtype=float)
    else:
        rets = np.array(perf.get('returns', []), dtype=float)
        equity = np.cumprod(1 + rets) * initial if len(rets) else np.array([initial])
    nav = (equity / equity[0] - 1).tolist()

    # 回撤（underwater）
    peak = np.maximum.accumulate(equity)
    drawdown = (equity / peak - 1).tolist()

    # 基准净值（从 bench_returns）——与 nav 同一天一个点。
    # 【对齐口径 2026-12-13】bench_returns[i] 是基准在「第 i+2 个交易日」的收益（回测首日没有
    # 前收盘）；原来直接拿它当第 1 天起算，基准 / 超额曲线比策略曲线整体早一天。
    from finhack.server.default.metrics import bench_nav_aligned
    bench_nav = bench_nav_aligned(len(nav), perf.get('bench_returns', []),
                                  dates=dates, bench_dates=perf.get('bench_dates'))

    # 超额（两条曲线同日期、等长，逐点相减）
    excess_nav = [nav[i] - bench_nav[i] for i in range(len(nav))] if bench_nav else []

    # 交易分页
    all_trades = r.get('trades', []) or []
    page = _int_arg('page', 1, lo=1)
    size = _int_arg('size', 50, lo=1, hi=500)
    trades_page = all_trades[(page - 1) * size: page * size]

    return nj({
        'instance_id': r.get('instance_id'),
        'market': r.get('market'),
        'strategy': r.get('strategy'),
        'strategy_code': r.get('strategy_code'),   # 运行时点源码快照（新回测才有；旧 pkl 为 null）
        'freq': r.get('freq'),
        'start_date': r.get('start_date'),
        'end_date': r.get('end_date'),
        'cash': r.get('cash'),
        'dates': dates,
        'nav': nav,
        'bench_nav': bench_nav,
        'excess_nav': excess_nav,
        'drawdown': drawdown,
        'daily_history': daily_history,
        'indicators': perf.get('indicators', {}),
        'benchmark': perf.get('benchmark', {}),
        'trade_num': len(all_trades),
        'trade_total': len(all_trades),
        'win_ratio': perf.get('win_ratio'),
        'trades': trades_page,
        'page': page, 'size': size,
        'rich_indicators': _rich(perf, daily_history, all_trades),
    })


def _rich(perf, daily_history, trades):
    """服务端现算富绩效指标（empyrical+numpy），失败返回 {}。"""
    try:
        from finhack.server.default.metrics import compute_rich_indicators
        ret = perf.get('returns', [])
        bench = perf.get('bench_returns', [])
        if not len(ret):
            return {}
        return compute_rich_indicators(
            ret, bench if len(bench) else None,
            daily_history=daily_history, trades=trades, bench_dates=perf.get('bench_dates'))
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return {'error': str(e)}


def _sanitize_qs_html(html):
    """quantstats 模板带 <body onload="save()">，但 save() 只在其"可下载版"模板里定义，
    普通输出里没有 → 浏览器 onload 即抛 ReferenceError: save is not defined。剥掉该属性。"""
    return html.replace('<body onload="save()">', '<body>').replace("onload='save()'", '').replace('onload="save()"', '')


@api_bp.route('/backtest/<instance_id>/download')
def backtest_download(instance_id):
    """A7(产物归档)：回测 pkl 原始文件下载（attachment）。定位逻辑与 quantstats 一致。"""
    import re as _re
    from runtime.constant import DATA_DIR
    if not _is_id(instance_id, r'^[\w-]+$'):
        return jsonify({'error': 'invalid instance_id'}), 400
    bt_dir = os.path.join(DATA_DIR, 'backtest')
    files = glob.glob(os.path.join(bt_dir, f'*{instance_id}*.pkl'))
    if not files:
        return jsonify({'error': 'not found'}), 404
    import flask
    return flask.send_file(files[0], as_attachment=True,
                           download_name=os.path.basename(files[0]), mimetype='application/octet-stream')


@api_bp.route('/backtest/<instance_id>/quantstats')
def backtest_quantstats(instance_id):
    """生成 quantstats HTML 报告（月度收益/回撤/分布等），缓存到 pickle 同目录 .qs.html。"""
    from runtime.constant import DATA_DIR
    bt_dir = os.path.join(DATA_DIR, 'backtest')
    files = glob.glob(os.path.join(bt_dir, f'*{instance_id}*.pkl'))
    if not files:
        return jsonify({'error': 'not found'}), 404
    pkl = files[0]
    cache = pkl[:-4] + '.qs.html'
    if os.path.exists(cache):
        try:
            import flask
            return flask.Response(_sanitize_qs_html(open(cache, encoding='utf-8').read()),
                                  mimetype='text/html')
        except Exception:
            pass
    import pandas as pd
    with open(pkl, 'rb') as f:
        r = pickle.load(f)
    ret = r.get('performance', {}).get('returns', [])
    if not ret:
        return jsonify({'error': '无收益序列'}), 400
    try:
        import quantstats as qs
        idx = pd.date_range(end=pd.Timestamp.today().normalize(), periods=len(ret), freq='D')
        qs.reports.html(pd.Series(ret, index=idx), benchmark=None, title='finhack 回测报告', output=cache)
        import flask
        return flask.Response(_sanitize_qs_html(open(cache, encoding='utf-8').read()),
                              mimetype='text/html')
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        # quantstats 与 numpy2/pandas2 可能不兼容 → 降级到自渲染指标 HTML
        html = _fallback_report(r, str(e))
        try:
            with open(cache, 'w', encoding='utf-8') as f:
                f.write(html)
        except Exception:
            pass
        import flask
        return flask.Response(html, mimetype='text/html')


def _fallback_report(r, err):
    """quantstats 不可用时的降级 HTML（指标表 + 日收益曲线）。"""
    perf = r.get('performance', {})
    ret = perf.get('returns', [])
    from finhack.server.default.metrics import compute_rich_indicators
    rich = compute_rich_indicators(ret, perf.get('bench_returns'), r.get('daily_history'), trades=r.get('trades'))
    import numpy as np
    eq = list(np.cumprod([1 + x for x in ret])) if ret else []
    rows = ''
    for grp, d in rich.items():
        for k, v in d.items():
            val = f'{v*100:.2f}%' if isinstance(v, float) and abs(v) < 50 else str(v)
            rows += f'<tr><td>{grp}</td><td>{k}</td><td style="text-align:right">{val}</td></tr>'
    pts = ','.join(f'{i},{1/(eq[0] if eq else 1)*v:.4f}' for i, v in enumerate(eq))
    return f'''<html><head><meta charset="utf-8"><style>body{{font-family:system-ui;background:#fff;color:#222;padding:20px}}
.note{{color:#888;font-size:12px;margin-bottom:8px}}table{{border-collapse:collapse;width:100%;font-size:13px}}
td,th{{border:1px solid #eee;padding:6px 10px;text-align:left}}th{{background:#f5f5f5}}</style></head>
<body><div class="note">quantstats 报告生成失败（{err[:80]}），以下为降级指标视图。</div>
<svg width="100%" height="220" viewBox="0 0 {max(len(eq),1)} 1" preserveAspectRatio="none" style="background:#fafafa">
<polyline fill="none" stroke="#2563eb" stroke-width="1" points="{pts}"/></svg>
<table><thead><tr><th>分组</th><th>指标</th><th>值</th></tr></thead><tbody>{rows}</tbody></table></body></html>'''


# ===================== 异步执行（长任务） =====================

# ---- pkl 树跨进程写锁（P0-0.4，2026-11-01）----
# 背景：scheduler 链（update_all/daily_indicators/factors_full_rebuild）经 update_all_group
# 组锁互斥，但 dashboard 进程内重任务（create_task 线程池）不在此组、无跨进程锁——
# 白天手动触发全量因子重算可与凌晨链并发写同一 pkl 树（调研报告 痛点#8）。
# 方案：dashboard 三个写库入口与数据链共用 update_all.sh 的 flock 锁文件
# （flock 跨进程语义，与组锁互补：组锁管 scheduler 内部排队，本锁管跨体系互斥）。
# 拿不到锁 → 409 立即返回，前端可提示「数据链运行中，稍后重试」。
# 【2026-12-12 走查 H1】锁文件原来写死成作者机器上生产项目的路径；现在是「当前项目」的
# data/cache/runtime/update_all.lock——dashboard 以哪个项目启动，就和那个项目的调度链互斥
# （调度链脚本 daily_indicators.sh / monthly_factors_rebuild.sh 里的 LOCK_FILE 是同一个文件）。
def _pkl_lock_path():
    from finhack.library.runtime_paths import pkl_lock_path
    p = pkl_lock_path()
    if not p:
        raise RuntimeError('无法确定当前项目目录，拿不到 pkl 树写锁文件（runtime.constant.BASE_DIR / '
                           'FINHACK_PROJECT_PATH / 当前目录都不是 finhack 项目）')
    return p


def _lock_backend():
    """pkl 树写锁的后端：posix = fcntl.flock；windows = msvcrt.locking（【W2 2026-12-14】原来函数内 import fcntl，
    Windows 上 dashboard 一进这两步就 ModuleNotFoundError）。"""
    return 'windows' if os.name == 'nt' else 'posix'


def _flock_ex_nb(fd):
    """非阻塞独占锁；拿不到抛 OSError。"""
    if _lock_backend() == 'windows':
        import msvcrt
        if os.fstat(fd).st_size == 0:                 # msvcrt 锁的是文件区域，先保证有 1 个字节
            os.write(fd, b'\0')
        os.lseek(fd, 0, 0)
        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        return
    import fcntl
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _funlock(fd):
    """释放锁（两种后端各释放各的；失败不抛）。"""
    try:
        if _lock_backend() == 'windows':
            import msvcrt
            os.lseek(fd, 0, 0)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass


def _iter_cmdlines():
    """枚举 (pid, cmdline 列表)：优先 psutil（Linux / macOS / Windows 都有），没有 psutil 时退回 /proc（仅 Linux）。
    【W2】原来直接 os.listdir('/proc')，macOS / Windows 上目录不存在。"""
    try:
        import psutil
    except ImportError:
        psutil = None
    if psutil is not None:
        for proc in psutil.process_iter(['pid', 'cmdline']):
            try:
                yield int(proc.info['pid']), list(proc.info.get('cmdline') or [])
            except Exception:
                continue
        return
    if os.path.isdir('/proc'):
        for pid in os.listdir('/proc'):
            if not pid.isdigit():
                continue
            try:
                with open(f'/proc/{pid}/cmdline', 'rb') as f:
                    cmd = f.read().decode('utf8', 'replace').split('\0')
            except OSError:
                continue
            yield int(pid), cmd


def _try_pkl_lock(wait_s=3.0):
    """尝试获取 pkl 树写锁（非阻塞 + 短重试）。成功返回 (fd, '')；失败返回 (None, 当前持有者描述)。"""
    import time as _t
    lock_path = _pkl_lock_path()
    os.makedirs(os.path.dirname(lock_path), exist_ok=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o666)
    deadline = _t.time() + wait_s
    while True:
        try:
            _flock_ex_nb(fd)
            try:  # 持有者信息（排障用；update_all.sh 只读打开不写，内容互不干扰）
                os.ftruncate(fd, 0)
                os.write(fd, f'dashboard pid={os.getpid()} ts={_t.strftime("%F %T")}'.encode())
            except OSError:
                pass
            return fd, ''
        except OSError:
            if _t.time() >= deadline:
                holder = ''
                try:
                    os.lseek(fd, 0, 0)
                    holder = os.read(fd, 200).decode(errors='replace').strip()
                except OSError:
                    pass
                os.close(fd)
                return None, holder
            _t.sleep(0.5)


def _release_pkl_lock(fd):
    """释放 pkl 树写锁（任务结束 finally 调用）。"""
    if fd is None:
        return
    try:
        _funlock(fd)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def _pkl_lock_409(holder):
    return (jsonify({'error': f'数据链正在写因子库（{holder or "update_all/重算链运行中"}），'
                              '请稍后重试；可在调度面板查看链状态'}),
            409)


@api_bp.route('/run/compute_factors', methods=['POST'])
def run_compute():
    from finhack.api.functional import compute_factors
    from finhack.server.default.tasks import create_task
    data = _body()
    # 写库重任务：先抢跨进程锁（P0-0.4），抢不到 409；锁在任务结束时释放
    fd, holder = _try_pkl_lock()
    if fd is None:
        return _pkl_lock_409(holder)

    def _run():
        try:
            return compute_factors(**data)
        finally:
            _release_pkl_lock(fd)

    task_id = create_task(_run)
    return jsonify({'task_id': task_id})


@api_bp.route('/run/analyze', methods=['POST'])
def run_analyze():
    from finhack.api.functional import analyze
    from finhack.server.default.tasks import create_task
    data = _body()
    task_id = create_task(analyze, **data)
    return jsonify({'task_id': task_id})


@api_bp.route('/run/train', methods=['POST'])
def run_train():
    from finhack.api.functional import train
    from finhack.server.default.tasks import create_task
    data = _body()
    task_id = create_task(train, **data)
    return jsonify({'task_id': task_id})


@api_bp.route('/run/backtest', methods=['POST'])
def run_backtest():
    """回测。vendor=backtest（默认）走 in-process 引擎（进度/净值实时解析）；
    外部引擎（rqalpha/backtrader/zipline/veighna/freqtrade/nautilus/lean）走
    子进程隔离（见 functional.backtest_vendor_subprocess），日志逐行转发进任务抽屉。"""
    from finhack.api.functional import VENDOR_ENV
    from finhack.server.default.tasks import create_task
    data = _body()
    vendor = str(data.get('vendor', 'backtest') or 'backtest')
    if vendor == 'backtest':
        from finhack.api.functional import backtest
        task_id = create_task(backtest, **data)
        return jsonify({'task_id': task_id})
    if vendor not in VENDOR_ENV:
        return jsonify({'error': f'未知 vendor: {vendor}（可选: {",".join(VENDOR_ENV)}）'}), 400
    import re as _re
    if not _is_name(vendor):
        return jsonify({'error': 'invalid vendor'}), 400
    if vendor == 'unitrader':
        # 实盘通道（qmt/ctp/binance/ibkr）接口已定型但未授权——误选直接 400，不裸跑
        ch = str(data.get('channel', 'paper') or 'paper')
        if ch != 'paper':
            return jsonify({'error': f'unitrader 通道 {ch} 未授权（实盘 qmt/ctp/binance/ibkr 待账户授权），当前仅支持 paper 模拟盘'}), 400

    def _run():
        from loguru import logger as _l
        from finhack.api.functional import backtest_vendor_subprocess
        kw = {k: v for k, v in data.items()
              if k not in ('vendor', 'strategy', 'market', 'freq', 'start_date', 'end_date', 'cash')}
        return backtest_vendor_subprocess(
            strategy=str(data.get('strategy', '')), market=str(data.get('market', 'cn_stock')),
            freq=str(data.get('freq', '1d')), start_date=str(data.get('start_date', '')),
            end_date=str(data.get('end_date', '')), cash=data.get('cash', 1000000),
            vendor=vendor, log_fn=lambda line: _l.info(line), **kw)

    task_id = create_task(_run)
    return jsonify({'task_id': task_id, 'vendor': vendor})


@api_bp.route('/task/<task_id>')
def task_status(task_id):
    from finhack.server.default.tasks import get_task
    return jsonify(get_task(task_id))


@api_bp.route('/task/cancel', methods=['POST'])
def task_cancel():
    """协作式取消当前运行任务（置 cancel_requested 标志，由任务循环检查点优雅收工：
    已完成批次保留、状态仍为 done）。仅循环型任务（LLM 挖掘）有检查点，单次型不生效。"""
    from finhack.server.default.tasks import request_cancel
    okk, note = request_cancel()
    return jsonify({'ok': okk, 'note': note}), (200 if okk else 409)


# ===================== 深度因子分析（dashboard 因子研究用） =====================

@api_bp.route('/factor_detail')
def factor_detail():
    """深度因子分析 dict（IC 时序/衰减/分位分层/多空/分布）。
    全市场 ~15s；默认抽样前 500 代码加速到 ~3-5s，可传 code_list=a,b,c 指定。"""
    from finhack.api.functional import analyze_detail
    name = request.args.get('name')
    if not name:
        return jsonify({'error': 'name required'}), 400
    market = request.args.get('market', 'cn_stock')
    freq = request.args.get('freq', '1d')
    start = request.args.get('start', '20200101')
    end = request.args.get('end', '20210101')
    if freq == '1m':
        # 分析引擎为日频口径：1m 数据会被 groupby(code,date).first() 降采样到日（每日仅取首 bar），
        # forward return 按"天"算，结果等同 1d，不是真正的分钟级分析。为避免误导，1m 直接拒绝。
        return jsonify({'error': '1m 频率暂不支持深度分析：分析引擎为日频口径，1m 会被降采样到日（结果等同 1d）。请切到 1d 频率。'}), 400
    cl = request.args.get('code_list')
    sample_info = None
    if cl:
        code_list = cl.split(',')
    else:
        code_list = None
        try:
            from finhack.library.data import get_data_interface
            sl = get_data_interface().get_stock_list(market=market)
            if sl is not None and not sl.empty:
                total_n = len(sl)
                code_list = sl['code'].tolist()[:500]
                # 口径披露：榜单全市场 vs 深度分析抽样 500——数字对不上时用户可归因
                sample_info = {'sampled': len(code_list), 'total': total_n,
                               'sampled_all': total_n <= len(code_list)}
        except Exception:
            pass
    try:
        os_ratio = _float_arg('os_ratio', 0.20)
    except (TypeError, ValueError):
        os_ratio = 0.20
    os_ratio = max(0.0, min(1.0, os_ratio))               # clamp [0,1]
    d = analyze_detail(name, market=market, freq=freq,
                       start_date=start, end_date=end, code_list=code_list,
                       os_ratio=os_ratio)
    if isinstance(d, dict) and sample_info is not None:
        d['sample_info'] = sample_info
    return nj(d)


# ===================== 因子相关性（类 WorldQuant self-correlation） =====================
# 因子间 IC 相关矩阵 + top-5 相关表。/factor_corr 懒加载（前端点按钮才触发），
# 首次 ~30-60s（N+1 因子加载），10min TTL 缓存。top_n 硬上限 12。
import threading as _threading
_FACTOR_CORR_CACHE = {}
_FACTOR_CORR_LOCK = _threading.Lock()
_FACTOR_CORR_TTL = 600


def _compute_factor_corr(name, market, freq, start, end, top_n):
    """加载 target + top-N peer 的 IC 序列 → Pearson 相关矩阵 + top-5 相关表。"""
    import re as _re
    import pandas as _pd
    from finhack.library.db import DB
    from finhack.factor.default.factorAnalyzer import factorAnalyzer
    from finhack.library.data import get_data_interface

    # 1. peer 列表（同 market/freq，按 score 降序，排除自身）
    peers = []
    try:
        dfp = DB.select_to_df(
            f"SELECT factor_name, IC, IR, Sharpe, score FROM factors_analysis "
            f"WHERE market='{market}' AND freq='{freq}' AND factor_name != '{name}' "
            f"ORDER BY score DESC LIMIT {int(top_n)}", 'finhack')
        if dfp is not None and not dfp.empty:
            peers = dfp.to_dict('records')
    except Exception:
        pass
    peer_meta = {p['factor_name']: p for p in peers}
    factors = [name] + [p['factor_name'] for p in peers if _is_name(p.get('factor_name') or '')]

    if len(factors) < 2:
        # r2 D3：peer 不足时不得硬编码「自相关 1.0」——先确认目标因子自身有 IC 序列
        own = factorAnalyzer.ic_series_for(name, market=market, freq=freq, start_date=start,
                                           end_date=end, code_list=None, main_day=8)
        if not own:
            return {'target': name, 'error': f'因子 {name} 无 IC 序列（不存在或区间 {start}~{end} 无数据）',
                    'names': [], 'matrix': [], 'top_related': [], 'n_peers': 0, 'n_loaded': 0}
        return {'target': name, 'names': [name], 'matrix': [[1.0]],
                'top_related': [], 'n_peers': 0, 'n_loaded': 1}

    # 2. 抽样 300 码（比 factor_detail 的 500 更省）
    code_list = None
    try:
        sl = get_data_interface().get_stock_list(market=market)
        if sl is not None and not sl.empty:
            code_list = sl['code'].tolist()[:300]
    except Exception:
        pass

    # 3. 每因子 IC 序列 → date 对齐 DataFrame
    ic_map = {}
    for fn in factors:
        series = factorAnalyzer.ic_series_for(fn, market=market, freq=freq,
                                              start_date=start, end_date=end,
                                              code_list=code_list, main_day=8)
        if series:
            ic_map[fn] = {x['date']: x['ic'] for x in series}

    if not ic_map:
        # r2 D3：目标与 peer 都没算出 IC 序列——不得虚构矩阵
        return {'target': name, 'error': f'因子 {name} 及其 peer 均无 IC 序列（区间 {start}~{end} 无数据）',
                'names': [], 'matrix': [], 'top_related': [], 'n_peers': len(peers), 'n_loaded': 0}
    if len(ic_map) < 2:
        # 仅自身有序列：单序列与自身的 Pearson 相关恒为 1（真实结果，非占位）
        return {'target': name, 'names': [name], 'matrix': [[1.0]],
                'top_related': [], 'n_peers': len(peers), 'n_loaded': len(ic_map)}

    names = [n for n in factors if n in ic_map]
    df_ic = _pd.DataFrame({n: ic_map[n] for n in names})
    corr = df_ic.corr(method='pearson').fillna(0)
    matrix = [[round(float(v), 4) for v in row] for row in corr.values.tolist()]

    # 4. top_related：target 列按 |corr| 降序取前 5
    target_col = corr.iloc[:, 0].drop(names[0]).sort_values(key=lambda s: s.abs(), ascending=False).head(5)
    top_related = [{'name': fn, 'corr': round(float(v), 4),
                    'Sharpe': float(peer_meta.get(fn, {}).get('Sharpe') or 0),
                    'IC': float(peer_meta.get(fn, {}).get('IC') or 0)}
                   for fn, v in target_col.items()]

    return {'target': name, 'names': names, 'matrix': matrix,
            'top_related': top_related, 'n_peers': len(peers), 'n_loaded': len(ic_map)}


def _cached_factor_corr(name, market, freq, start, end, top_n, force=False):
    """10min TTL 缓存（双检查锁），无指纹（直接按参数 key）。"""
    key = (name, market, freq, start, end, top_n)
    now = time.time()
    if not force:
        e = _FACTOR_CORR_CACHE.get(key)
        if e and now - e['ts'] < _FACTOR_CORR_TTL:
            return e['result']
    with _FACTOR_CORR_LOCK:
        if not force:
            e = _FACTOR_CORR_CACHE.get(key)
            if e and now - e['ts'] < _FACTOR_CORR_TTL:
                return e['result']
        result = _compute_factor_corr(name, market, freq, start, end, top_n)
        _FACTOR_CORR_CACHE[key] = {'result': result, 'ts': time.time()}
        return result


@api_bp.route('/factor_corr')
def factor_corr():
    """因子间 IC 相关性矩阵 + top-5 相关表（类 WorldQuant self-correlation）。
    GET /factor_corr?name=&market=&freq=&start=&end=&top_n=10&refresh=1。
    懒加载，首次 ~30-60s，10min TTL 缓存。top_n 硬上限 12。"""
    import re as _re
    name = request.args.get('name')
    if not name or not _is_name(name):
        return jsonify({'error': 'invalid name'}), 400
    market = request.args.get('market', 'cn_stock')
    freq = request.args.get('freq', '1d')
    if not _is_name(market) or not _is_name(freq):
        return jsonify({'error': 'invalid market/freq'}), 400
    if freq == '1m':
        # 同 /factor_detail：分析引擎为日频口径，1m 降采样后等同 1d，拒绝以免误导。
        return jsonify({'error': '1m 频率暂不支持因子相关性分析（引擎为日频口径）。请切到 1d 频率。'}), 400
    start = request.args.get('start', '20200101')
    end = request.args.get('end', '20210101')
    try:
        top_n = _int_arg('top_n', 10, lo=1, hi=12)
    except ValueError:
        top_n = 10
    force = request.args.get('refresh', '').lower() in ('1', 'true', 'yes')
    res = _cached_factor_corr(name, market, freq, start, end, top_n, force)
    if isinstance(res, dict) and res.get('error'):
        return jsonify(res), 404          # r2 D3：不存在的因子/无数据 → 明确报错而非「自相关 1.0」
    return nj(res)


# ===================== 因子库管理（dashboard 因子管理用） =====================

def _find_alphalist_file(market, freq, alphalist_name):
    """按序定位 alphalist 文件：{market}/x{freq}/ → {market}/{freq}/ → 顶层。返回路径或 None。
    对应 alphaEngine.get_alpha_list 的扫描顺序（实测文件都在 x{freq}/ 下）。"""
    from runtime.constant import CONFIG_DIR
    base = os.path.join(CONFIG_DIR, 'factorlist', 'alphalist')
    for sub in (os.path.join(market, 'x' + freq), os.path.join(market, freq), ''):
        p = os.path.join(base, sub, alphalist_name) if sub else os.path.join(base, alphalist_name)
        if os.path.isfile(p):
            return p
    return None


# alphaEngine.calc 跳过的引擎不支持字段（alphaEngine.py:1151）
_BLACK = ['indneutralize', 'cap', 'filter', 'self', 'banchmarkindex']


def _trial_calc(formula, name, market, freq, with_stats=False):
    """试算校验：构造小样本人造 df 测 eval（秒级，绕开 data_interface 加载与大数据拉取，
    避免对大数据市场 cn_stock/全历史 cn_future 的 loadFactors 卡住 HTTP）。calc 静默吞异常，
    靠返回空 Series 判失败。人造 df 覆盖 alpha 常用字段（close/open/high/low/volume/amount/returns/vwap）。
    with_stats=True 时成功路径额外返回第三个值 stats（输出统计+尾部样本，供 /factor/trial 预览）。"""
    import pandas as pd, numpy as np
    from finhack.factor.default.alphaEngine import alphaEngine
    dates = pd.date_range('2020-01-01', periods=120, freq='D')
    codes = ['C001', 'C002', 'C003']
    idx = pd.MultiIndex.from_product([dates, codes], names=['time', 'code'])
    rng = np.random.RandomState(42)
    base = rng.rand(len(idx)) * 100 + 50
    df = pd.DataFrame({
        'close': base, 'open': base + rng.randn(len(idx)),
        'high': base + np.abs(rng.randn(len(idx))) + 1,
        'low': base - np.abs(rng.randn(len(idx))) - 1,
        'volume': rng.rand(len(idx)) * 1e6 + 1e5,
        'amount': rng.rand(len(idx)) * 1e8 + 1e7,
        'returns': rng.randn(len(idx)) * 0.02,
        'vwap': base + rng.randn(len(idx)) * 0.5,
    }, index=idx)
    try:
        res = alphaEngine.calc(formula=formula, name=name, save=False, market=market, freq=freq, df=df)
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return False, f'试算异常: {e}'
    if res is None or (hasattr(res, 'empty') and res.empty):
        return False, '公式试算失败：语法错误或字段缺失（calc 静默吞异常，具体原因见服务端 debug 日志）'
    # 常数/退化因子检测门（2026-11-01，P0-0.5）：
    # 试算用人造随机数据（120日×3票），正常因子必有截面/时序变化；若输出全 NaN 或
    # 恒为常数 → 必为算子误用（标量广播类：sum($col,N) 撞 builtins.sum 产全列和、
    # 公式退化等）。此类事故先例：min/max 撞名审计中 15 个因子窗口常数误作逐元素、
    # shadowfix 38 因子重算（artifacts/factor-builtin-shadowing-audit.md）。
    # 注：本门只拦「确定性退化」；有方差但语义错的公式（如 max($vwap,5) 逐元素比较）
    # 不在本门范围，留给算子注册表的窗口语义校验（统一方案 Phase 1）。
    try:
        vals = res.dropna() if hasattr(res, 'dropna') else None
        if vals is None or len(vals) == 0:
            return False, '试算结果全为 NaN（公式在随机样本上无有效输出）'
        nuniq = int(vals.nunique())
        std = float(vals.std()) if nuniq > 1 else 0.0
        if nuniq <= 1 or std < 1e-12:
            return False, (f'试算结果为常数（nunique={nuniq}, std={std:.3g}）——疑似算子误用'
                           '（标量广播/撞名，如 sum/min/max 与 Python 内建冲突），拒绝入库')
        # inf 按比例判：滚动窗口相关等正常运算偶发除零产生个别 inf 属数值噪声（冒烟实测
        # alpha191 首式即有个别窗口 inf），只拦系统性除零（如 $x/($y-$y) 全列 inf）
        try:
            arr = vals.to_numpy(dtype=float)
            nonfinite_ratio = float((~np.isfinite(arr)).mean())
        except Exception:
            nonfinite_ratio = 0.0
        if nonfinite_ratio > 0.05:
            return False, f'试算结果 {nonfinite_ratio:.0%} 为 inf（公式存在系统性除零等问题）'
        if with_stats:
            try:
                # JSON 不允许 Infinity/NaN（浏览器 JSON.parse 直接炸）——non-finite 统一转 None；
                # 统计用 finite 子集（个别窗口 inf 不应把均值/极值全打成 None）
                def _fin(v):
                    try:
                        v = float(v)
                        return round(v, 6) if np.isfinite(v) else None
                    except Exception:
                        return None
                total = int(len(res)) if hasattr(res, '__len__') else 0
                nan_ratio = float(res.isna().mean()) if total else 0.0
                try:
                    _arr = vals.to_numpy(dtype=float)
                    _fv = vals[np.isfinite(_arr)]
                except Exception:
                    _fv = vals
                stats = {'total': total, 'nan_ratio': round(nan_ratio, 4),
                         'nunique': nuniq, 'std': _fin(_fv.std()) if len(_fv) else None,
                         'mean': _fin(_fv.mean()) if len(_fv) else None,
                         'min': _fin(_fv.min()) if len(_fv) else None, 'max': _fin(_fv.max()) if len(_fv) else None}
                tail = vals.tail(12)
                stats['sample'] = [{'time': str(t), 'code': str(c), 'value': _fin(v)}
                                   for (t, c), v in tail.items()]
            except Exception:
                stats = {}
            return True, '', stats
    except Exception:
        pass  # 统计本身异常不阻断注册（保守放行，门只做确定性拦截）
    return True, ''


@api_bp.route('/factor/trial', methods=['POST'])
def factor_trial():
    """公式试算（不落盘不入库）：黑名单→_trial_calc(with_stats)→输出统计+样本预览。
    供「新建因子」弹窗的即时校验/调试：body {formula, market, freq}。"""
    data = _json_object()
    formula = _formula_of(data)
    market = data.get('market', 'cn_stock')
    freq = data.get('freq', '1d')
    if not formula:
        return jsonify({'ok': False, 'error': '公式不能为空'}), 400
    if not _is_name(market) or not _is_name(freq):
        return jsonify({'ok': False, 'error': 'invalid market/freq'}), 400
    hit = [w for w in _BLACK if w in formula]
    if hit:
        return jsonify({'ok': False, 'error': f'公式含引擎不支持的字段: {",".join(hit)}'})
    ok, err, stats = (lambda r: r if len(r) == 3 else (r[0], r[1], None))(
        _trial_calc(formula, 'tmp_trial', market, freq, with_stats=True))
    if not ok:
        return jsonify({'ok': False, 'error': err})
    return jsonify({'ok': True, 'stats': stats or {}})


# ===================== 因子库 inspect：year 级持久化清单 + 增量重扫 =====================
# 背景：cn_stock/1d 全树 550 万 pkl，全量 inspect 数分钟 → server 重启后（进程内缓存空）
# 首个请求必超时，且全局锁阻塞所有市场。
# 方案：清单持久化到 data/cache/factor_inspect_{market}_{freq}.json，按 year 分片存；
# 每次请求算 year 级指纹（stat year+code 目录 mtime，~0.1s/年），只重扫指纹变化的年份，
# 其余年份直接用清单 → 日常增量（cron 每日只动当年）只扫一年；重启后读清单秒回。
# 原地覆盖写（重算同名 pkl）改 code 目录 mtime → 指纹变，能感知（老实现感知不到）。
# pred_*（训练产物，每模型全市场分片 10万+文件）不进清单，防污染因子管理/特征池。
import threading
_FACTOR_INSPECT_CACHE = {}
_FACTOR_INSPECT_BUILDING = set()


def _inspect_json_path(market, freq):
    from runtime.constant import DATA_DIR
    d = os.path.join(DATA_DIR, 'cache')
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, f'factor_inspect_{market}_{freq}.json')


def _year_fingerprint(year_dir):
    """year 级指纹：year 目录 + 其下各 code 目录的 mtime 之和（不 readdir pkl，~5000 stat/年）。
    pkl 增删/覆盖写 → code 目录 mtime 变；新 code → year mtime 变。None=目录不存在。"""
    if not os.path.isdir(year_dir):
        return None
    s = 0
    try:
        s = int(os.stat(year_dir).st_mtime * 1e6)
        with os.scandir(year_dir) as it:
            for e in it:
                if e.is_dir(follow_symlinks=False):
                    try:
                        s += int(e.stat().st_mtime * 1e6)
                    except OSError:
                        pass
    except OSError:
        return None
    return s


def _scan_year(market, freq, year):
    """单年全扫（matrix+vector 两个树），返回 {name: {codes:set, size:int, files:int}}。"""
    from runtime.constant import DATA_DIR
    info = {}
    for ftype in ('matrix', 'vector'):
        ydir = os.path.join(DATA_DIR, 'factors', ftype, market, freq, year)
        if not os.path.isdir(ydir):
            continue
        for root, _dirs, files in os.walk(ydir):
            for fn in files:
                if not fn.endswith('.pkl') or fn.endswith('index.pkl'):
                    continue
                rel = os.path.relpath(os.path.join(root, fn), ydir)
                parts = rel.split(os.sep)
                if len(parts) != 2:       # rel 相对 year 目录：code/name.pkl 两段
                    continue
                code, name = parts[0], parts[1][:-4]
                if name.startswith('pred_'):
                    continue               # 训练产物不入因子库清单
                d = info.setdefault(name, {'codes': [], 'size': 0, 'files': 0, 'type': ftype})
                d['codes'].append(code)
                try:
                    d['size'] += os.path.getsize(os.path.join(root, fn))
                except OSError:
                    pass
                d['files'] += 1
    for name, d in info.items():
        d['codes'] = sorted(set(d['codes']))
    return {year: info}


def _aggregate(per_year):
    """按年分片清单聚合成 inspectFactorsLight 同构列表。"""
    agg = {}
    for year in sorted(per_year):
        for name, d in per_year[year].items():
            a = agg.setdefault(name, {'name': name, 'type': d['type'], 'years': [], 'codes': set(),
                                      'size': 0, 'files': 0})
            a['years'].append(int(year))
            a['codes'].update(d['codes'])
            a['size'] += d['size']
            a['files'] += d['files']
    out = []
    for name, a in sorted(agg.items()):
        out.append({'name': name, 'type': a['type'],
                    'year_min': min(a['years']), 'year_max': max(a['years']),
                    'code_count': len(a['codes']), 'size_mb': round(a['size'] / 1048576, 1),
                    'file_count': a['files']})
    return out


def _cached_factor_inspect(market, freq, force=False):
    """返回 (result_list, hit:bool, building:bool)。building=True 表示后台在建全量清单。"""
    from runtime.constant import DATA_DIR
    key = (market, freq)
    years = set()
    for ftype in ('matrix', 'vector'):
        base = os.path.join(DATA_DIR, 'factors', ftype, market, freq)
        if os.path.isdir(base):
            years |= {y for y in os.listdir(base) if y.isdigit() and os.path.isdir(os.path.join(base, y))}
    fps = {y: tuple(_year_fingerprint(os.path.join(DATA_DIR, 'factors', t, market, freq, y))
                    for t in ('matrix', 'vector')) for y in sorted(years)}

    # 1) 进程内缓存：全部年份指纹一致 → 秒回
    entry = _FACTOR_INSPECT_CACHE.get(key)
    if not force and entry and entry['fps'] == fps:
        return entry['result'], True, False

    # 2) 持久化清单（json）：逐年比对指纹，只重扫变化年份
    manifest = {'fps': {}, 'per_year': {}, 'ts': 0}
    try:
        with open(_inspect_json_path(market, freq), 'r', encoding='utf-8') as f:
            manifest = json.load(f)
    except Exception:
        pass
    per_year = {y: manifest['per_year'][y] for y in manifest.get('per_year', {})
                if y in years and not force and manifest.get('fps', {}).get(y) == fps.get(y)}
    dirty_years = [y for y in sorted(years) if y not in per_year]

    # 变化年份过多（首次建清单 / 长时间没维护 / 后台任务持续写盘导致指纹一直变）：
    # 全量扫太慢会超时 → 转后台。有旧清单就先返回旧数据（stale 优于空），没有才返回 building。
    if len(dirty_years) > 3 and not force:
        def _bg():
            try:
                _cached_factor_inspect(market, freq, force=True)
            finally:
                _FACTOR_INSPECT_BUILDING.discard(key)
        if key not in _FACTOR_INSPECT_BUILDING:
            _FACTOR_INSPECT_BUILDING.add(key)
            threading.Thread(target=_bg, daemon=True).start()
        if manifest.get('per_year'):
            usable = {y: manifest['per_year'][y] for y in manifest['per_year'] if y in years}
            result = _aggregate(usable)
            _FACTOR_INSPECT_CACHE[key] = {'result': result, 'fps': fps, 'ts': time.time()}
            return result, False, False
        return [], False, True

    for y in dirty_years:                       # 增量：只扫变化年份
        per_year[y] = _scan_year(market, freq, y)[y]
    result = _aggregate(per_year)
    _FACTOR_INSPECT_CACHE[key] = {'result': result, 'fps': fps, 'ts': time.time()}
    # 原子写回清单
    try:
        tmp = _inspect_json_path(market, freq) + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump({'fps': {y: fps[y] for y in sorted(years)},
                       'per_year': per_year, 'ts': time.time()}, f)
        os.replace(tmp, _inspect_json_path(market, freq))
    except Exception:
        pass
    return result, False, False


@api_bp.route('/factor_inspect')
def factor_inspect():
    """列出已入库因子 + 轻量元信息（year 范围/代码数/大小），matrix+vector 合并。
    year 级指纹 + 持久化清单：日常秒回，增量只扫变化年份；首建转后台（building=true）。"""
    market = request.args.get('market', 'cn_stock')
    freq = request.args.get('freq', '1d')
    force = request.args.get('refresh', '').lower() in ('1', 'true', 'yes')
    if not _is_name(market) or not _is_name(freq):
        return jsonify({'error': 'invalid market/freq'}), 400
    out, hit, building = _cached_factor_inspect(market, freq, force=force)
    entry = _FACTOR_INSPECT_CACHE.get((market, freq)) or {}
    return jsonify({
        'factors': out,
        'cached': hit,
        'building': building,
        'count': len(out),
        'scanned_at': entry.get('ts'),
    })


@api_bp.route('/factor/delete', methods=['POST'])
def factor_delete():
    """删除因子（支持批量）：删 pkl（matrix+vector，含分片）+ 清 factors_analysis 记录。
    body: {names:[...], market, freq}"""
    import re
    from finhack.factor.default.factorManager import factorManager
    from finhack.library.db import DB
    data = _body()
    market = data.get('market', 'cn_stock')
    freq = data.get('freq', '1d')
    names = data.get('names', [])
    if not isinstance(names, list) or not names:
        return jsonify({'error': '缺少 names'}), 400
    names = [n for n in names if isinstance(n, str) and _is_name(n)]
    if not names:
        return jsonify({'error': '无有效因子名'}), 400
    removed = sum(factorManager.deleteFactorFiles(n, market=market, freq=freq) for n in names)
    # 删了 pkl → 失效该 (market,freq) 的 inspect 缓存，下次请求重扫
    _FACTOR_INSPECT_CACHE.pop((market, freq), None)
    try:
        in_list = ",".join(f"'{n}'" for n in names)
        DB.delete(f"DELETE FROM factors_analysis WHERE factor_name IN ({in_list})", 'finhack')
    except Exception:
        pass
    return jsonify({'ok': True, 'removed': removed, 'db_cleaned': len(names)})


@api_bp.route('/analysis_record', methods=['DELETE'])
def analysis_record_delete():
    """删除分析记录（factors_analysis 行，不动因子文件/pkl）——榜单废记录治理。
    body {factor_names:[...]}（≤200，\\w+ 校验）。"""
    from finhack.library.db import DB
    data = _body()
    names = data.get('factor_names') or []
    if not isinstance(names, list) or not names or len(names) > 200:
        return jsonify({'error': 'factor_names 必填（列表，≤200）'}), 400
    if not all(_is_name(str(n)) for n in names):
        return jsonify({'error': 'factor_name 仅允许字母数字下划线'}), 400
    try:
        in_list = ",".join(f"'{n}'" for n in names)
        DB.delete(f"DELETE FROM factors_analysis WHERE factor_name IN ({in_list})", 'finhack')
        return jsonify({'ok': True, 'deleted': len(names)})
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 500


@api_bp.route('/factor_formula')
def factor_formula_get():
    """读因子公式/定义。alpha 类可编辑（返回 file/line/editable=True）；
    indicator 类只读源码（editable=False）；基础字段无公式。"""
    import re
    from runtime.constant import INDICATORS_DIR
    name = request.args.get('name', '')
    market = request.args.get('market', 'cn_stock')
    freq = request.args.get('freq', '1d')
    if not _is_name(name):
        return jsonify({'error': 'invalid name'}), 400
    parts = name.rsplit('_', 1)
    # alpha 类：name = {alphalist}_{NNN}，公式为 alphalist 文件第 N 行
    if len(parts) == 2 and parts[1].isdigit():
        alphalist_name, idx = parts[0], int(parts[1])
        path = _find_alphalist_file(market, freq, alphalist_name)
        if path:
            try:
                with open(path, 'r', encoding='utf-8') as f:
                    lines = f.readlines()
                if 1 <= idx <= len(lines):
                    return jsonify({'name': name, 'formula': lines[idx-1].strip(),
                                    'file': path, 'line': idx, 'editable': True,
                                    'kind': 'alpha', 'alphalist': alphalist_name})
            except OSError:
                pass
        # indicator 类：indicator 按文件组织（一个 .py 含多个指标，如 basics.py），
        # 用 getIndicatorInfo 定位 module，只读展示源码（在线编辑整文件风险高，建议在 IDE 改）
        try:
            from finhack.factor.default.indicatorEngine import indicatorEngine
            info = indicatorEngine.getIndicatorInfo(name, market, freq)
            if info and info[0]:
                module_name = info[0]
                for sub in (os.path.join(INDICATORS_DIR, market, 'x' + freq),
                            os.path.join(INDICATORS_DIR, market, freq), INDICATORS_DIR):
                    src = os.path.join(sub, module_name + '.py')
                    if os.path.isfile(src):
                        with open(src, 'r', encoding='utf-8') as f:
                            return jsonify({'name': name, 'formula': f.read(), 'file': src,
                                            'editable': False, 'kind': 'indicator',
                                            'module': module_name,
                                            'note': f'indicator 按文件组织，源码在 {module_name}.py（含多个指标）；在线编辑整文件风险高，建议 IDE 改'})
        except Exception:
            pass
    return jsonify({'name': name, 'formula': '', 'editable': False,
                    'kind': 'basic', 'note': '基础字段或未知定义，无可编辑公式'})


@api_bp.route('/factor_formula/save', methods=['POST'])
def factor_formula_save():
    """编辑保存 alpha 因子公式（仅 alpha 类）：黑名单检查→试算校验→快照→原子写回单行。
    只改行内容不增删行（保住 行号↔因子名 映射稳定）。"""
    import re, time as _t
    data = _body()
    market = data.get('market', 'cn_stock')
    freq = data.get('freq', '1d')
    name = data.get('name', '')
    new_formula = _formula_of(data)
    if not _is_name(name):
        return jsonify({'error': 'invalid name'}), 400
    parts = name.rsplit('_', 1)
    if len(parts) != 2 or not parts[1].isdigit():
        return jsonify({'error': '该因子非 alpha 类，不可编辑'}), 400
    alphalist_name, idx = parts[0], int(parts[1])
    path = _find_alphalist_file(market, freq, alphalist_name)
    if not path:
        # 与 GET 口径对齐：可能是 indicator 类（{func}_0，如 TA 指标）——GET 会返回
        # 只读源码（editable=False），这里给出明确引导而非 404 alphalist 迷惑错误。
        try:
            from finhack.factor.default.indicatorEngine import indicatorEngine
            info = indicatorEngine.getIndicatorInfo(name, market, freq)
            if info and info[0]:
                return jsonify({'error': f'{name} 是 indicator 类因子（只读），请到「指标管理」页编辑模块 {info[0]}.py 源码'}), 400
        except Exception:
            pass
        return jsonify({'error': f'未找到 alphalist 文件: {alphalist_name}'}), 404
    if not new_formula:
        return jsonify({'error': '公式不能为空'}), 400
    # ① 黑名单（引擎不支持的公式字段）
    hit = [w for w in _BLACK if w in new_formula]
    if hit:
        return jsonify({'error': f'公式含引擎不支持的字段: {",".join(hit)}（依赖行业/市值/基准等外部数据）'}), 400
    # ② 试算校验
    ok, err = _trial_calc(new_formula, name, market, freq)
    if not ok:
        return jsonify({'error': err}), 400
    # ③ 读现文件 + 行号校验
    with open(path, 'r', encoding='utf-8') as f:
        lines = f.readlines()
    if idx < 1 or idx > len(lines):
        return jsonify({'error': f'行号越界: {idx}（文件共 {len(lines)} 行）'}), 400
    # ④ 快照到 .versions/（可回滚）
    vd = os.path.join(os.path.dirname(path), '.versions')
    os.makedirs(vd, exist_ok=True)
    ts = _t.strftime('%Y%m%d_%H%M%S')
    try:
        with open(os.path.join(vd, f'{alphalist_name}.{ts}.bak'), 'w', encoding='utf-8') as f:
            f.write(''.join(lines))
    except OSError:
        ts = None
    # ⑤ 原子写回：临时文件 + os.replace
    new_line = new_formula if new_formula.endswith('\n') else new_formula + '\n'
    lines[idx-1] = new_line
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        f.write(''.join(lines))
    os.replace(tmp, path)
    # 公式已变 → 旧 factors_analysis 记录的 IC/score 是旧公式的，清掉待重新分析
    try:
        from finhack.library.db import DB
        DB.delete(f"DELETE FROM factors_analysis WHERE factor_name = '{name}'", 'finhack')
    except Exception:
        pass
    return jsonify({'ok': True, 'snapshot': ts, 'file': path, 'line': idx})


@api_bp.route('/factor_coverage')
def factor_coverage():
    """单因子覆盖度（年份×代码稀疏矩阵，热力图用）。"""
    import re
    from finhack.factor.default.factorManager import factorManager
    name = request.args.get('name', '')
    if not _is_name(name):
        return jsonify({'error': 'invalid name'}), 400
    market = request.args.get('market', 'cn_stock')
    freq = request.args.get('freq', '1d')
    return jsonify(factorManager.coverageFactor(name, market=market, freq=freq, factor_type='matrix'))


@api_bp.route('/run/recompute_factor', methods=['POST'])
def run_recompute_factor():
    """单因子重算落盘：反查最新公式→calc(save=True)→清旧 factors_analysis 记录。
    calc 不开进程池，daemon 线程安全；进度恒 0%（tasks 正则是回测专用）。"""
    import re
    from finhack.server.default.tasks import create_task
    data = _body()
    market = data.get('market', 'cn_stock')
    freq = data.get('freq', '1d')
    name = data.get('name', '')
    start_date = data.get('start_date', '')
    end_date = data.get('end_date', '')
    if not _is_name(name) or not _is_name(market) or not _is_name(freq):
        return jsonify({'error': 'invalid name/market/freq'}), 400
    if not start_date or not end_date:
        return jsonify({'error': '需指定 start_date / end_date'}), 400
    # 写库任务：跨进程锁（P0-0.4）
    _fd, _holder = _try_pkl_lock()
    if _fd is None:
        return _pkl_lock_409(_holder)

    def _run():
        from finhack.factor.default.alphaEngine import alphaEngine
        from finhack.library.db import DB
        try:
            # 反查最新公式（save 后文件已是新值）
            parts = name.rsplit('_', 1)
            formula = ''
            if len(parts) == 2 and parts[1].isdigit():
                p = _find_alphalist_file(market, freq, parts[0])
                if p:
                    with open(p, 'r', encoding='utf-8') as f:
                        lines = f.readlines()
                    i = int(parts[1])
                    if 1 <= i <= len(lines):
                        formula = lines[i-1].strip()
            if not formula:
                raise ValueError('未找到因子公式，无法重算（非 alpha 类？）')
            res = alphaEngine.calc(formula=formula, name=name, save=True, market=market, freq=freq,
                                   start_date=start_date, end_date=end_date)
            if res is None or (hasattr(res, 'empty') and res.empty):
                raise ValueError('重算失败：公式计算返回空（语法错误或字段缺失）')
            # 原地覆盖写不改目录 mtime → 失效 inspect 缓存，让因子管理列表 year 范围刷新
            _FACTOR_INSPECT_CACHE.pop((market, freq), None)
            # 公式变→hash 变→旧 factors_analysis 残留，按 factor_name 清掉让重新分析
            try:
                DB.delete(f"DELETE FROM factors_analysis WHERE factor_name = '{name}'", 'finhack')
            except Exception:
                pass
            return {'name': name, 'shape': list(res.shape) if hasattr(res, 'shape') else None}
        finally:
            _release_pkl_lock(_fd)

    tid = create_task(_run)
    return jsonify({'task_id': tid})


@api_bp.route('/factor/create', methods=['POST'])
def factor_create():
    """新建 alpha 因子：黑名单检查→试算校验→追加到 alphalist 末尾→异步重算入库。
    追加到末尾安全（不影响已有 行号↔因子名 映射）。新因子名 = {alphalist}_{新行号:03d}。
    body: {alphalist, formula, market, freq, start_date, end_date}"""
    import re, time as _t
    from runtime.constant import CONFIG_DIR
    data = _body()
    market = data.get('market', 'cn_stock')
    freq = data.get('freq', '1d')
    alphalist = data.get('alphalist', '')
    formula = _formula_of(data)
    start_date = data.get('start_date', '')
    end_date = data.get('end_date', '')

    def _bad(err):
        # 400 默认只进 access log（无 body），排查困难；此处把拒绝原因连同入参打到 stderr，
        # 经 server 重定向进 /tmp/finhack_5555.log，便于诊断因子创建/试算失败。
        _f = formula if len(formula) <= 120 else formula[:120] + '...'
        print(f'[factor/create REJECT] market={market} freq={freq} alphalist={alphalist!r} '
              f'start={start_date} end={end_date} formula={_f!r} -> {err}',
              file=sys.stderr, flush=True)
        return jsonify({'error': err}), 400

    if not _is_name(alphalist):
        return _bad('alphalist 名仅允许字母数字下划线')
    if not _is_name(market) or not _is_name(freq):
        return _bad('invalid market/freq')
    if not formula:
        return _bad('公式不能为空')
    if not start_date or not end_date:
        return _bad('需指定 start_date / end_date')
    # 黑名单
    hit = [w for w in _BLACK if w in formula]
    if hit:
        return _bad(f'公式含引擎不支持的字段: {",".join(hit)}')
    # 试算校验（用临时 name，不落盘）
    ok, err = _trial_calc(formula, 'tmp_new_factor', market, freq)
    if not ok:
        return _bad(err)
    # 定位 alphalist 文件（不存在则新建在 {market}/x{freq}/ 下）
    path = _find_alphalist_file(market, freq, alphalist)
    if not path:
        base = os.path.join(CONFIG_DIR, 'factorlist', 'alphalist', market, 'x' + freq)
        os.makedirs(base, exist_ok=True)
        path = os.path.join(base, alphalist)
    # 读现文件 → 新行号
    lines = []
    if os.path.isfile(path):
        with open(path, 'r', encoding='utf-8') as f:
            lines = f.readlines()
    new_idx = len(lines) + 1
    name = f"{alphalist}_{str(new_idx).zfill(3)}"
    # 快照（仅当文件已存在）
    ts = None
    if lines:
        vd = os.path.join(os.path.dirname(path), '.versions')
        os.makedirs(vd, exist_ok=True)
        ts = _t.strftime('%Y%m%d_%H%M%S')
        try:
            with open(os.path.join(vd, f'{alphalist}.{ts}.bak'), 'w', encoding='utf-8') as f:
                f.write(''.join(lines))
        except OSError:
            ts = None
    # 原子追加
    new_line = formula if formula.endswith('\n') else formula + '\n'
    lines.append(new_line)
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        f.write(''.join(lines))
    os.replace(tmp, path)
    # 异步重算入库（写库任务：跨进程锁 P0-0.4，抢不到 409——不追加清单，避免堆后续算不了）
    from finhack.server.default.tasks import create_task
    _fd, _holder = _try_pkl_lock()
    if _fd is None:
        return _pkl_lock_409(_holder)

    def _run():
        from finhack.factor.default.alphaEngine import alphaEngine
        try:
            res = alphaEngine.calc(formula=formula, name=name, save=True, market=market, freq=freq,
                                   start_date=start_date, end_date=end_date)
            if res is None or (hasattr(res, 'empty') and res.empty):
                raise ValueError('重算失败：公式计算返回空')
            # 新增 pkl 会改目录 mtime（指纹能感知），但保险起见同样失效缓存
            _FACTOR_INSPECT_CACHE.pop((market, freq), None)
            return {'name': name}
        finally:
            _release_pkl_lock(_fd)

    tid = create_task(_run)
    return jsonify({'ok': True, 'name': name, 'line': new_idx, 'task_id': tid})


@api_bp.route('/factor_indicator/save', methods=['POST'])
def factor_indicator_save():
    """编辑 indicator 源码 .py：compile 语法校验→快照→原子写回→清 lru_cache。
    computeIndicator 用 importlib 每次重载模块（无模块缓存），清掉 getIndicatorInfo/
    getIndicatorList 的 lru_cache 后，下次计算即用新代码。body: {name, code, market, freq}"""
    import re, time as _t
    from runtime.constant import INDICATORS_DIR
    data = _body()
    market = data.get('market', 'cn_stock')
    freq = data.get('freq', '1d')
    name = data.get('name', '')
    code = data.get('code', '')
    if not _is_name(name):
        return jsonify({'error': 'invalid name'}), 400
    parts = name.rsplit('_', 1)
    if len(parts) != 2:
        return jsonify({'error': '无效 indicator 名'}), 400
    module_name = parts[0]
    # 定位 .py
    src = None
    for sub in (os.path.join(INDICATORS_DIR, market, 'x' + freq),
                os.path.join(INDICATORS_DIR, market, freq), INDICATORS_DIR):
        p = os.path.join(sub, module_name + '.py')
        if os.path.isfile(p):
            src = p
            break
    if not src:
        return jsonify({'error': f'未找到 indicator 源码: {module_name}'}), 404
    if not code.strip():
        return jsonify({'error': '源码不能为空'}), 400
    # 语法校验
    try:
        compile(code, src, 'exec')
    except SyntaxError as e:
        return jsonify({'error': f'源码语法错误: {e.msg} (line {e.lineno})'}), 400
    # 快照
    vd = os.path.join(os.path.dirname(src), '.versions')
    os.makedirs(vd, exist_ok=True)
    ts = _t.strftime('%Y%m%d_%H%M%S')
    try:
        with open(src, 'r', encoding='utf-8') as f:
            old = f.read()
        with open(os.path.join(vd, f'{module_name}.{ts}.py.bak'), 'w', encoding='utf-8') as f:
            f.write(old)
    except OSError:
        ts = None
    # 原子写回
    tmp = src + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        f.write(code)
    os.replace(tmp, src)
    # 清 lru_cache（getIndicatorInfo/getIndicatorList 缓存了旧解析）
    try:
        from finhack.factor.default.indicatorEngine import indicatorEngine
        indicatorEngine.getIndicatorInfo.cache_clear()
        indicatorEngine.getIndicatorList.cache_clear()
    except Exception:
        pass
    return jsonify({'ok': True, 'snapshot': ts, 'file': src})


# ===================== 因子挖掘 =====================

@api_bp.route('/mining')
def mining():
    """因子挖掘结果（MySQL factors_mining，与 factors_analysis 同 schema，可按 market/freq 过滤）"""
    from finhack.library.db import DB
    import re
    try:
        market = request.args.get('market')
        freq = request.args.get('freq')
        where = []
        if market and _is_name(market):
            where.append(f"`market`='{market}'")
        if freq and _is_name(freq):
            where.append(f"`freq`='{freq}'")
        where_clause = ('WHERE ' + ' AND '.join(where)) if where else ''
        df = DB.select_to_df(
            f"SELECT factor_name, IC, IR, Sharpe, score, source, start_date, end_date, formula, market, freq "
            f"FROM factors_mining {where_clause} ORDER BY score DESC LIMIT 200", 'finhack')
        if df is None or df.empty:
            return jsonify([])
        return jsonify(df.fillna('').to_dict('records'))
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@api_bp.route('/mining_result', methods=['DELETE'])
def mining_result_delete():
    """删除挖掘结果（factors_mining 只增不减治理）：body {factor_names:[...], market?}。"""
    from finhack.library.db import DB
    data = _body()
    names = data.get('factor_names') or []
    if not isinstance(names, list) or not names or len(names) > 200:
        return jsonify({'error': 'factor_names 必填（列表，≤200）'}), 400
    if not all(_is_name(str(n)) for n in names):
        return jsonify({'error': 'factor_name 仅允许字母数字下划线'}), 400
    market = data.get('market') or ''
    try:
        in_list = ','.join(f"'{n}'" for n in names)
        where = f" AND market='{market}'" if _is_name(market) else ''
        DB.delete(f"DELETE FROM factors_mining WHERE factor_name IN ({in_list}){where}", 'finhack')
        return jsonify({'ok': True, 'deleted': len(names)})
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)[:200]}), 500


@api_bp.route('/run/mine', methods=['POST'])
def run_mine():
    from finhack.api.functional import mine
    from finhack.server.default.tasks import create_task
    data = _body()
    task_id = create_task(mine, **data)
    return jsonify({'task_id': task_id})


@api_bp.route('/run/pipeline', methods=['POST'])
def run_pipeline():
    """一键全流程：steps=factor,analyze,train,trader（finhack.api.functional.run_pipeline）。"""
    from finhack.api.functional import run_pipeline
    from finhack.server.default.tasks import create_task
    data = _body()
    task_id = create_task(run_pipeline, **data)
    return jsonify({'task_id': task_id})


# ===================== 策略管理（下拉 + 在线编辑器） =====================

def _strategies_dir(market):
    from runtime.constant import BASE_DIR
    return os.path.join(BASE_DIR, 'strategies', market)


@api_bp.route('/strategies')
def strategies():
    """列出策略文件。market=all 时遍历全部市场（策略库列表页用），带 size/mtime。"""
    import glob as _g
    import re
    market = request.args.get('market', 'cn_stock')
    # 【fulltest M11-03 2026-12-20】market 直接拼进 strategies/<market> 目录并列目录读文件头，此前不校验
    if market != 'all' and not _is_name(market):
        return jsonify({'error': 'invalid market'}), 400

    def _scan_one(mk):
        d = _strategies_dir(mk)
        rows = []
        if os.path.isdir(d):
            for f in sorted(_g.glob(os.path.join(d, '*.py'))):
                base = os.path.basename(f)
                if base == '__init__.py':
                    continue
                try:
                    st = os.stat(f)
                except OSError:
                    continue
                # 基类标记（loader 按 __not_strategy__ 跳过，不可直接回测）+ 频率推断 + 元数据
                try:
                    with open(f, 'r', encoding='utf-8', errors='ignore') as fh:
                        head = fh.read(8192)
                    is_base = '__not_strategy__' in head
                except OSError:
                    is_base = False
                # __strategy_meta__ = {"name": 中文名, "desc": 说明, "freq": "1d", "tags": [...]}
                meta = {}
                _m = re.search(r'__strategy_meta__\s*=\s*(\{.*?\})', head, re.S)
                if _m:
                    try:
                        meta = json.loads(_m.group(1))
                    except Exception:
                        meta = {}
                _low = (base + ' ' + head).lower()
                if '1m' in base:
                    freq = '1m'
                elif '1d' in base:
                    freq = '1d'
                elif meta.get('freq') in ('1d', '1m'):
                    freq = meta['freq']
                else:
                    has_1m = ("freq='1m'" in head) or ('"1m"' in head) or ('分钟' in _low)
                    has_1d = ("freq='1d'" in head) or ('"1d"' in head) or ('日线' in _low)
                    freq = '1m' if (has_1m and not has_1d) else ('1d' if (has_1d and not has_1m) else '-')
                rows.append({'market': mk, 'name': base[:-3], 'file': base,
                             'size': st.st_size, 'mtime': int(st.st_mtime),
                             'is_base': is_base, 'freq': freq,
                             'name_cn': meta.get('name', ''), 'desc': meta.get('desc', ''),
                             'tags': meta.get('tags', [])})
        return rows

    if market == 'all':
        from finhack.library import market_context as _m
        out = []
        for mk in _m.list_markets():
            out += _scan_one(mk)
        return jsonify({'market': 'all', 'strategies': out})
    return jsonify({'market': market, 'strategies': _scan_one(market)})


@api_bp.route('/strategy_file')
def strategy_file_get():
    """读策略 .py 源码（编辑器载入）"""
    import re
    market = request.args.get('market', 'cn_stock')
    name = request.args.get('name', '')
    if not _is_name(name) or not _is_name(market):
        return jsonify({'error': 'invalid name/market'}), 400
    path = os.path.realpath(os.path.join(_strategies_dir(market), name + '.py'))
    base = os.path.realpath(_strategies_dir(market))
    if not path.startswith(base + os.sep):
        return jsonify({'error': 'path escape'}), 400
    if not os.path.isfile(path):
        return jsonify({'error': 'not found'}), 404
    with open(path, 'r', encoding='utf-8') as f:
        return jsonify({'name': name, 'market': market, 'content': f.read()})


@api_bp.route('/strategy_file', methods=['POST'])
def strategy_file_save():
    """保存策略 .py（校验 name/market/路径不逃逸 strategies/）"""
    import re
    from finhack.library import market_context as m
    data = _body()
    market = data.get('market', 'cn_stock')
    name = data.get('name', '')
    content = data.get('content', '')
    if market not in m.list_markets():
        return jsonify({'error': 'invalid market'}), 400
    if not _is_name(name):
        return jsonify({'error': 'invalid name (\\w+ only)'}), 400
    d = _strategies_dir(market)
    os.makedirs(d, exist_ok=True)
    path = os.path.realpath(os.path.join(d, name + '.py'))
    base = os.path.realpath(d)
    if not path.startswith(base + os.sep):
        return jsonify({'error': 'path escape'}), 400
    # 覆盖前快照现有文件到 .versions/（仅当目标已存在）
    snap = None
    if os.path.isfile(path):
        snap = _snapshot_strategy(d, name, path)
    with open(path, 'w', encoding='utf-8') as f:
        f.write(content)
    return jsonify({'ok': True, 'path': path, 'snapshot': snap})


def _versions_dir(market_dir):
    vd = os.path.join(market_dir, '.versions')
    os.makedirs(vd, exist_ok=True)
    return vd


def _snapshot_strategy(market_dir, name, current_path):
    """把 current_path 内容快照到 .versions/{name}.{ts}.py，返回 ts。"""
    import time as _t
    ts = _t.strftime('%Y%m%d_%H%M%S')
    vd = _versions_dir(market_dir)
    snap = os.path.join(vd, f'{name}.{ts}.py')
    try:
        with open(current_path, 'r', encoding='utf-8') as f:
            old = f.read()
        with open(snap, 'w', encoding='utf-8') as f:
            f.write(old)
        return ts
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return None


@api_bp.route('/strategy_versions')
def strategy_versions():
    """列某策略的历史版本（ts/大小/mtime，倒序）。"""
    import glob as _g
    import re
    market = request.args.get('market', 'cn_stock')
    name = request.args.get('name', '')
    if not _is_name(name):
        return jsonify({'error': 'invalid name'}), 400
    vd = _versions_dir(_strategies_dir(market))
    out = []
    for f in _g.glob(os.path.join(vd, f'{name}.*.py')):
        b = os.path.basename(f)
        m = re.match(rf'^{re.escape(name)}\.(\d{{8}}_\d{{6}})\.py$', b)
        if not m:
            continue
        out.append({'ts': m.group(1), 'file': b, 'size': os.path.getsize(f),
                    'mtime': os.path.getmtime(f)})
    out.sort(key=lambda x: x['ts'], reverse=True)
    return jsonify({'market': market, 'name': name, 'versions': out[:50]})


@api_bp.route('/strategy_version')
def strategy_version_get():
    """读某历史版本内容。"""
    import re
    market = request.args.get('market', 'cn_stock')
    name = request.args.get('name', '')
    ts = request.args.get('ts', '')
    if not _is_id(name, r'^\w+$') or not _is_id(ts, r'^\d{8}_\d{6}$'):
        return jsonify({'error': 'invalid name/ts'}), 400
    vd = _versions_dir(_strategies_dir(market))
    path = os.path.realpath(os.path.join(vd, f'{name}.{ts}.py'))
    base = os.path.realpath(vd)
    if not path.startswith(base + os.sep) or not os.path.isfile(path):
        return jsonify({'error': 'not found'}), 404
    with open(path, 'r', encoding='utf-8') as f:
        return jsonify({'name': name, 'ts': ts, 'content': f.read()})


@api_bp.route('/strategy_file', methods=['DELETE'])
def strategy_file_delete():
    """删除策略 .py。body={market,name,confirm}——confirm 须回显策略名（防误删）；
    引用预检：被其他策略源码 word-boundary 引用则 400 列出；
    版本快照 .versions/ 保留（可反悔）；历史回测 pkl 不动。"""
    import re as _re
    import glob as _g
    data = _body()
    market = str(data.get('market', 'cn_stock'))
    name = str(data.get('name', ''))
    confirm = str(data.get('confirm', ''))
    if not name:
        return jsonify({'error': 'name 必填'}), 400
    if confirm != name:
        return jsonify({'error': 'confirm 须回显策略名（防误删）'}), 400
    if not _is_name(name) or not _is_name(market):
        return jsonify({'error': 'invalid name/market'}), 400
    base = os.path.realpath(_strategies_dir(market))
    path = os.path.realpath(os.path.join(base, name + '.py'))
    if not path.startswith(base + os.sep) or not os.path.isfile(path):
        return jsonify({'error': f'策略不存在: {name}'}), 404
    # 引用预检：其他策略源码引用该名（word boundary）
    refs = []
    root = os.path.dirname(base)
    if os.path.isdir(root):
        for mk in os.listdir(root):
            for f in _g.glob(os.path.join(root, mk, '*.py')):
                if os.path.realpath(f) == path:
                    continue
                try:
                    src = open(f, encoding='utf-8', errors='ignore').read()
                except Exception:
                    continue
                if _re.search(r'\b' + _re.escape(name) + r'\b', src):
                    refs.append(f'{mk}/{os.path.basename(f)}')
    if refs:
        return jsonify({'error': '该策略被以下策略源码引用，拒绝删除：' + ', '.join(refs[:10]),
                        'refs': refs}), 400
    try:
        os.remove(path)
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': f'删除失败: {e}'}), 500
    return jsonify({'ok': True, 'deleted': name, 'market': market,
                    'note': '版本快照已保留（.versions/ 可反悔），历史回测 pkl 不受影响'})


@api_bp.route('/strategy_restore', methods=['POST'])
def strategy_restore():
    """恢复某历史版本：先快照当前（可逆），再把该版本覆盖回 live 文件。"""
    import re
    from finhack.library import market_context as m
    data = _body()
    market = data.get('market', 'cn_stock')
    name = data.get('name', '')
    ts = data.get('ts', '')
    if market not in m.list_markets() or not _is_id(name, r'^\w+$') or not _is_id(ts, r'^\d{8}_\d{6}$'):
        return jsonify({'error': 'invalid market/name/ts'}), 400
    d = _strategies_dir(market)
    live = os.path.realpath(os.path.join(d, name + '.py'))
    base = os.path.realpath(d)
    if not live.startswith(base + os.sep):
        return jsonify({'error': 'path escape'}), 400
    vd = _versions_dir(d)
    ver = os.path.realpath(os.path.join(vd, f'{name}.{ts}.py'))
    vbase = os.path.realpath(vd)
    if not ver.startswith(vbase + os.sep) or not os.path.isfile(ver):
        return jsonify({'error': 'version not found'}), 404
    snap = _snapshot_strategy(d, name, live) if os.path.isfile(live) else None
    with open(ver, 'r', encoding='utf-8') as f:
        content = f.read()
    with open(live, 'w', encoding='utf-8') as f:
        f.write(content)
    return jsonify({'ok': True, 'restored_ts': ts, 'snapshot_before': snap})


@api_bp.route('/strategy_hub')
def strategy_hub():
    """策略中心聚合视图（策略一等实体，R1 根治）：一次拉齐某策略的全部产物——
    native 回测（文件名过滤免反序列化）/ 外部引擎结果（meta.ctx.strategy 精确匹配）/
    paper runs（ctx.strategy）/ 对账报告（compare a|b_prefix ∈ 本策略 vendor 前缀集）/
    版本快照 + 汇总统计。引擎在结果里只是标签维度。
    GET /strategy_hub?strategy=ma_cross[&market=cn_stock]"""
    import time as _t
    from runtime.constant import DATA_DIR
    strategy = (request.args.get('strategy') or '').strip()
    market = (request.args.get('market') or '').strip()
    if not strategy or not _is_name(strategy):
        return jsonify({'error': 'strategy 必填（字母数字下划线）'}), 400

    out = {'strategy': strategy, 'market': market, 'info': None,
           'native': {'total': 0, 'items': []}, 'vendors': [], 'paper': [],
           'compares': [], 'versions': [], 'stats': {}}

    # ── 0) 策略文件信息：market 给定直查；否则全市场找同名（取 mtime 最新） ──
    from finhack.library import market_context as _m
    cand_mk = [market] if market else _m.list_markets()
    info = None
    for mk in cand_mk:
        fp = os.path.join(_strategies_dir(mk), strategy + '.py')
        if not os.path.isfile(fp):
            continue
        meta = {}
        try:
            with open(fp, 'r', encoding='utf-8', errors='ignore') as f:
                head = f.read(8192)
            _mm = re.search(r'__strategy_meta__\s*=\s*(\{.*?\})', head, re.S)
            if _mm:
                meta = json.loads(_mm.group(1))
        except Exception:
            pass
        st = os.stat(fp)
        cur = {'market': mk, 'name': strategy, 'size': st.st_size, 'mtime': int(st.st_mtime),
               'name_cn': meta.get('name', ''), 'desc': meta.get('desc', ''),
               'tags': meta.get('tags', []), 'freq': meta.get('freq', '')}
        if info is None or cur['mtime'] > info['mtime']:
            info = cur
    out['info'] = info
    if info and not market:
        market = info['market']       # 找到实体后，后续过滤以实体所在市场为准
        out['market'] = market

    # ── 1) native 回测：文件名过滤（共享 _bt_fname_meta：market 前缀匹配） ──
    files = glob.glob(os.path.join(DATA_DIR, 'backtest', '*.pkl'))
    files.sort(key=os.path.getmtime, reverse=True)
    matched = []
    for f in files:
        m = _bt_fname_meta(os.path.basename(f))
        if not m:
            continue
        if m['strategy'].lower() != strategy.lower():
            continue
        if market and m['market'] != market:
            continue
        matched.append(f)
    out['native']['total'] = len(matched)
    for f in matched[:50]:
        try:
            with open(f, 'rb') as fh:
                r = pickle.load(fh)
            perf = r.get('performance', {}).get('indicators', {})
            out['native']['items'].append({
                'instance_id': r.get('instance_id', os.path.basename(f).replace('.pkl', '')),
                'vendor': r.get('vendor', 'backtest'),
                'market': r.get('market'), 'freq': r.get('freq'),
                'start_date': r.get('start_date'), 'end_date': r.get('end_date'),
                'total_return': perf.get('total_return'), 'sharpe': perf.get('sharpe_ratio'),
                'max_drawdown': perf.get('max_drawdown'),
                'trade_num': len(r.get('trades', [])),
                'create_time': r.get('create_time'), 'mtime': os.path.getmtime(f),
            })
        except Exception:
            pass

    # ── 2) 外部引擎结果：meta.ctx.strategy 精确匹配（_enrich_meta 归一 paper 源） ──
    for p in glob.glob(os.path.join(_vnd_dir(), '*_results', '*__result.json')):
        try:
            with open(p, 'r', encoding='utf-8') as f:
                d = _enrich_meta(json.load(f))
            ctx = (d.get('meta') or {}).get('ctx') or {}
            s = ctx.get('strategy')
            if not s or s.lower() != strategy.lower():
                continue
            if market and ctx.get('market') != market:
                continue
            vdir = os.path.basename(os.path.dirname(p))
            prefix = p[:-len('__result.json')]
            out['vendors'].append({
                'vendor': vdir[:-len('_results')] if vdir.endswith('_results') else vdir,
                'name': os.path.basename(prefix), 'prefix': prefix,
                'mtime': os.path.getmtime(p), 'summary': d.get('summary', {}), 'ctx': ctx,
            })
        except Exception:
            continue
    out['vendors'].sort(key=lambda x: x['mtime'], reverse=True)

    # ── 3) paper runs：ctx.strategy 匹配 + recon 存在性探测 ──
    try:
        from runtime.constant import BASE_DIR as _BD
        from finhack.trader.unitrader.paper_ledger import list_runs
        for r in list_runs(_BD):
            ctx = r.get('ctx') or {}
            s = ctx.get('strategy')
            if not s or s.lower() != strategy.lower():
                continue
            if market and ctx.get('market') != market:
                continue
            rd = _paper_run_dir(r.get('run_id', ''))
            n_recon = 0
            if rd:
                if os.path.exists(os.path.join(rd, 'recon', 'recon_summary.json')):
                    n_recon += 1
                hist = os.path.join(rd, 'recon_history')
                if os.path.isdir(hist):
                    n_recon += sum(1 for sub in os.listdir(hist)
                                   if os.path.exists(os.path.join(hist, sub, 'recon_summary.json')))
            r['recon_count'] = n_recon
            r.update(_paper_nav_summary(rd))
            out['paper'].append(r)
    except Exception:
        pass

    # ── 4) 对账报告：compare 的 a|b_prefix 命中本策略 vendor 前缀集合 ──
    vprefixes = {v['prefix'] for v in out['vendors']}
    for p in sorted(glob.glob(os.path.join(_vnd_dir(), 'compare', '*__compare.json')),
                    key=os.path.getmtime, reverse=True)[:100]:
        try:
            with open(p, 'r', encoding='utf-8') as f:
                d = json.load(f)
            if d.get('a_prefix') not in vprefixes and d.get('b_prefix') not in vprefixes:
                continue
            rep = d.get('report') or {}
            out['compares'].append({
                'ts': d.get('ts') or os.path.basename(p).split('__')[0],
                'created': _t.strftime('%Y-%m-%d %H:%M', _t.localtime(os.path.getmtime(p))),
                'mtime': os.path.getmtime(p),
                'a': d.get('a'), 'b': d.get('b'),
                'a_prefix': d.get('a_prefix'), 'b_prefix': d.get('b_prefix'),
                'verdict': rep.get('verdict'), 'equity_gap_bp': rep.get('equity_gap_bp'),
            })
        except Exception:
            continue

    # ── 5) 版本快照（实体所在市场） ──
    if info:
        vd = _versions_dir(_strategies_dir(info['market']))
        for f in glob.glob(os.path.join(vd, f'{strategy}.*.py')):
            m = re.match(rf'^{re.escape(strategy)}\.(\d{{8}}_\d{{6}})\.py$', os.path.basename(f))
            if not m:
                continue
            out['versions'].append({'ts': m.group(1), 'size': os.path.getsize(f),
                                    'mtime': os.path.getmtime(f)})
        out['versions'].sort(key=lambda x: x['ts'], reverse=True)

    # ── 6) 汇总统计 ──
    by_engine = {'native': out['native']['total']}
    for v in out['vendors']:
        by_engine[v['vendor']] = by_engine.get(v['vendor'], 0) + 1
    if out['paper']:
        by_engine['paper'] = len(out['paper'])
    sharpes = [b['sharpe'] for b in out['native']['items'] if isinstance(b.get('sharpe'), (int, float))]
    sharpes += [v['summary'].get('sharpe') for v in out['vendors']
                if isinstance((v['summary'] or {}).get('sharpe'), (int, float))]
    mtimes = ([b['mtime'] for b in out['native']['items']] + [v['mtime'] for v in out['vendors']]
              + [v['mtime'] for v in out['versions']])
    if out['paper']:
        for r in out['paper']:
            try:
                mtimes.append(os.path.getmtime(os.path.join(_paper_root(), r['run_id'])))
            except Exception:
                pass
    out['stats'] = {
        'total_runs': out['native']['total'] + len(out['vendors']) + len(out['paper']),
        'by_engine': by_engine,
        'best_sharpe': max(sharpes) if sharpes else None,
        'last_active': max(mtimes) if mtimes else None,
        'recon_total': sum(r.get('recon_count', 0) for r in out['paper']) + len(out['compares']),
    }
    return nj(out)


# ===================== 数据覆盖统计 =====================

_DATA_COVERAGE_CACHE = {'ts': 0.0, 'data': None}  # 页面每次加载都调，TTL 5min（因子/代码数至多每日一变）
_DATA_COVERAGE_TTL = 300

@api_bp.route('/data_coverage')
def data_coverage():
    """每市场数据覆盖：代码数 / 各频率因子数 / 日期范围（从 year 目录推断）"""
    import glob as _g
    from finhack.library import market_context as m
    from finhack.factor.default.factorManager import factorManager
    from finhack.library.data import get_data_interface
    from runtime.constant import DATA_DIR as _DATA_DIR_B152
    try:
        from runtime.constant import KLINE_DIR
    except ImportError:                                   # 【B152 2026-12-15】此前的项目模板 constant.conf 没有 KLINE_DIR → 新项目 dashboard 接口 500
        KLINE_DIR = os.path.join(_DATA_DIR_B152, 'market', 'kline')
    now = time.time()
    if _DATA_COVERAGE_CACHE['data'] is not None and now - _DATA_COVERAGE_CACHE['ts'] < _DATA_COVERAGE_TTL:
        return jsonify(_DATA_COVERAGE_CACHE['data'])
    di = get_data_interface()
    out = []
    for mk in m.list_markets():
        cfg = m.get_market_config(mk)
        freqs = cfg.get('freq_support', ['1d'])
        row = {'market': mk, 'freq_support': freqs, 'currency': cfg.get('currency'),
               'benchmark': cfg.get('benchmark'), 'is_derivatives': cfg.get('is_derivatives', False)}
        try:
            sl = di.get_stock_list(market=mk, use_cache=False)
            row['codes'] = int(len(sl)) if sl is not None else 0
        except Exception:
            row['codes'] = 0
        for frq in freqs:
            try:
                row['factors_' + frq] = len(factorManager.list_factors(market=mk, freq=frq))
            except Exception:
                row['factors_' + frq] = 0
        # 日期范围：从 codebased year 目录推断
        years = []
        ydens = {}
        for frq in freqs:
            ydir = os.path.join(KLINE_DIR, 'codebased', mk, frq)
            if os.path.isdir(ydir):
                for p in _g.glob(os.path.join(ydir, '*')):
                    base = os.path.basename(p)
                    if not base.isdigit():
                        continue
                    y = int(base)
                    years.append(y)
                    # 逐年代码密度（目录条目数；parquet 单文件时记 -1=未知）
                    d = os.path.join(ydir, base)
                    if os.path.isdir(d):
                        ydens[f'{frq}:{y}'] = len(os.listdir(d))
        row['date_range'] = [min(years), max(years)] if years else None
        row['year_density'] = ydens
        out.append(row)
    _DATA_COVERAGE_CACHE['ts'] = now
    _DATA_COVERAGE_CACHE['data'] = out
    return jsonify(out)


# ===================== 数据存储详情（磁盘占用/同步时间，对标 check） =====================

@api_bp.route('/data_detail')
def data_detail():
    """数据存储详情：总占用/各子目录/磁盘空闲、每市场 kline+因子大小、代码数、
    因子数、日期范围、最新同步时间。计算 ~10-20s，走缓存；首次/过期自动后台刷新。"""
    from finhack.server.default import data_stats as ds
    res = ds.get_data_stats()
    # 无缓存或过期 → 后台触发刷新
    if res['stats'] is None or res['stale']:
        ds.refresh_data_stats_async()
    return jsonify(res)


@api_bp.route('/data_detail/refresh', methods=['POST'])
def data_detail_refresh():
    """手动触发数据存储统计刷新。已在刷新中 → 409（幂等保护）。"""
    from finhack.server.default import data_stats as ds
    ok = ds.refresh_data_stats_async()
    if not ok:
        return jsonify({'ok': False, 'started': False, 'error': '统计刷新已在进行中，请稍候'}), 409
    return jsonify({'ok': True, 'started': True})


# ===================== 数据健康检查（对标 finhack check 报告） =====================

@api_bp.route('/check_report')
def check_report():
    """读取 finhack check 生成的 check_report.json（健康分/异常/检查点/完整性）。
    返回 {report, age, stale}；过期(>6h)标记 stale。"""
    from runtime.constant import REPORTS_DIR
    p = os.path.join(REPORTS_DIR, 'check_report.json')
    if not os.path.exists(p):
        return jsonify({'report': None, 'age': None, 'stale': True})
    age = time.time() - os.path.getmtime(p)
    try:
        with open(p, 'r', encoding='utf-8') as f:
            rep = json.load(f)
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'report': None, 'error': str(e), 'stale': True})
    return jsonify({'report': rep, 'age': age, 'stale': age > 6 * 3600})


@api_bp.route('/check_report/refresh', methods=['POST'])
def check_report_refresh():
    """异步运行 finhack check（~2min），刷新 check_report.json。返回 task_id。"""
    from finhack.server.default.tasks import create_task

    def _run_check():
        import io as _io
        from finhack.check.default.default_check import DefaultCheck
        from runtime.constant import BASE_DIR

        class _A:
            target = 'all'
        # check 的 DB 查询用相对路径 data/db/tushare.sqlite，必须以 BASE_DIR 为 CWD 才能解析
        _cwd = os.getcwd()
        os.chdir(BASE_DIR)
        c = DefaultCheck(_A())
        _old = sys.stdout
        sys.stdout = _io.StringIO()
        try:
            c.run()
        finally:
            sys.stdout = _old
            os.chdir(_cwd)

    tid = create_task(_run_check)
    return jsonify({'task_id': tid})


# ===================== 数据供应（按源看状态，P1） =====================
# 期望表与 finhack-dc/arrival_check.py 的 ROWS 同构（那边是 17:50 / 19:35 / 11:30 到货告警任务，
# 本端是 dashboard「数据供应」卡）——两处改动需同步。
# 源清单由「期望表 + 实际落盘」推导：本环境只有 tushare/dc 六源，akshare 等免费源
# 不在表内即不出现（开源用户接入时在两处登记即可）。
_SUPPLY_CACHE = {'ts': 0.0, 'data': None}
_SUPPLY_TTL = 120

_SUPPLY_ROWS = [
    # 可转债/期权的 QMT 健康日 19:05~19:15 才落盘，单独一行、截止 19:30（与告警任务同口径）
    dict(group='cn', src='iquant', label='QMT', task=None,
         markets=['cn_stock', 'cn_fund', 'cn_index', 'cn_future'],
         freq='1m', calendar='astock', deadline='17:45',
         note='外部采集机推送，服务端只收不发'),
    dict(group='cn', src='juejin', label='掘金', task=None,
         markets=['cn_stock', 'cn_fund', 'cn_index', 'cn_future', 'cn_cb'],
         freq='1m', calendar='astock', deadline='17:45',
         note='外部采集机推送，服务端只收不发'),
    dict(group='cn_late', src='iquant', label='QMT（可转债/期权）', task=None,
         markets=['cn_cb', 'cn_option'],
         freq='1m', calendar='astock', deadline='19:30',
         note='外部推送，服务端只收不发；cn_option 仅此单源（掘金无期权权限）'),
    dict(group='tl', src='merged', label='tushare 1d 导出', task='update_all',
         markets=['cn_stock', 'cn_fund', 'cn_index', 'cn_future', 'cn_cb'],
         freq='1d', calendar='astock', deadline='05:30',
         note='02:00 update_all 的 collector save 产物'),
    dict(group='tl', src='merged', label='global_fx 1d（源滞后）', task='update_all',
         markets=['global_fx'], freq='1d', calendar='astock', deadline='05:30', back=3,
         note='fx 源常态滞后数日（tushare fx 接口旧账），容差 3 个交易日，仅提示不告警'),
    dict(group='tl', src='alpaca', label='alpaca（us 1m）', task='alpaca_1m',
         markets=['us_stock'], freq='1m', calendar='us_weekday', deadline='08:00'),
    dict(group='tl', src='yfinance', label='yfinance（hk 1m）', task='yf_1m',
         markets=['hk_stock'], freq='1m', calendar='hk', deadline='11:30'),
    dict(group='tl', src='1d', label='yfinance 回填（hk 1d）', task='hk_1d_daily',
         markets=['hk_stock'], freq='1d', calendar='hk', deadline='11:25'),   # 与 arrival_check 同值：必须早于 11:30 的检查
    dict(group='tl', src='yfinance', label='yfinance（us 1m）', task='yf_1m',
         markets=['us_stock'], freq='1m', calendar='us_weekday', deadline='11:30'),
    dict(group='tl', src='bn', label='bn（crypto 1m）', task=None,
         markets=['global_cryptospot', 'global_cryptoswap'],
         freq='1m', calendar='always', deadline='09:30',   # 2026-12-20: 采集器改北京 08:10 后跑(UTC 日 08:00 收盘)；查重 300 次+下载上传后实测落盘 08:30~09:15，原 00:30 运行/02:30 截止
         note='外部推送'),
]


def _supply_cal(calendar, date):
    """date 是否交易日。us 无日历→工作日近似；库不可用→工作日近似。"""
    if calendar == 'always':
        return True
    if calendar == 'us_weekday':
        return time.strptime(date, '%Y%m%d').tm_wday < 5
    sql = {'astock': "select is_open from astock_trade_cal where exchange='SSE' and cal_date=?",
           'futures': "select is_open from futures_trade_cal where exchange='CFFEX' and cal_date=?",
           'hk': 'select is_open from hstock_tradecal where cal_date=? limit 1'}.get(calendar)
    if sql is None:
        return time.strptime(date, '%Y%m%d').tm_wday < 5
    from runtime.constant import BASE_DIR
    import sqlite3
    try:
        db = os.path.join(BASE_DIR, 'data', 'db', 'tushare.sqlite')
        conn = sqlite3.connect('file:%s?mode=ro' % db, uri=True, timeout=8)
        try:
            r = conn.execute(sql, (date,)).fetchone()
        finally:
            conn.close()
        return bool(r and r[0])
    except Exception:
        return time.strptime(date, '%Y%m%d').tm_wday < 5


def _supply_prev_trading(date, calendar, back=1):
    """date 往前第 back 个交易日（不含 date）。"""
    y, m, d = int(date[:4]), int(date[4:6]), int(date[6:])
    seen = 0
    for _ in range(60):
        d -= 1
        if d == 0:
            m -= 1
            d = 31 if m in (1, 3, 5, 7, 8, 10, 12) else (30 if m != 2 else 29)
            if m == 0:
                y, m = y - 1, 12
        ds = '%04d%02d%02d' % (y, m, d)
        if _supply_cal(calendar, ds):
            seen += 1
            if seen >= back:
                return ds
    return date


def _supply_scan(market, freq, src, months=2):
    """近 N 月日目录内该源文件的最新落盘：{last_date,size_kb,mtime,today}。"""
    from runtime.constant import DATA_DIR as _DATA_DIR_B152
    try:
        from runtime.constant import KLINE_DIR
    except ImportError:                                   # 【B152 2026-12-15】此前的项目模板 constant.conf 没有 KLINE_DIR → 新项目 dashboard 接口 500
        KLINE_DIR = os.path.join(_DATA_DIR_B152, 'market', 'kline')
    today = time.strftime('%Y%m%d')
    base = os.path.join(KLINE_DIR, 'timebased', market, freq)
    best = None
    y, m = int(today[:4]), int(today[4:6])
    yms = []
    for _ in range(months):
        yms.append((y, m))
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    for (yy, mm) in yms:
        pat = os.path.join(base, str(yy), '%02d' % mm, '[0-3][0-9]', '%s_kline_%s.csv' % (market, src))
        for p in glob.glob(pat):
            mt = re.search(r'/(\d{4})/(\d{2})/(\d{2})/', p)
            if not mt:
                continue
            dt = mt.group(1) + mt.group(2) + mt.group(3)
            st = os.stat(p)
            if st.st_size < 1024:
                continue
            if best is None or dt >= best[0]:
                best = (dt, st.st_size, st.st_mtime)
    if best is None:
        # 【2026-12-22 净室走查 B27】只看 timebased 日目录时，按年份 CSV 落盘的项目（finhack demo init 放进来的演示数据、
        # 手工拷入、collector save 导出）在数据管理页一律显示「这个项目还没有任何行情落盘」——而项目里明明有 100 只、
        # 健康分 100。退一步看 codebased 年目录：取最新年份目录里最近修改的一个文件，读它最后一行拿日期（只读 1 个文件）。
        cb = _supply_scan_codebased(KLINE_DIR, market, freq, today)
        if cb is not None:
            return cb
        return {'last_date': None, 'size_kb': 0, 'mtime': None, 'today': False}
    return {'last_date': best[0], 'size_kb': best[1] // 1024,
            'mtime': time.strftime('%m-%d %H:%M', time.localtime(best[2])),
            'today': best[0] == today}


def _supply_scan_codebased(kline_dir, market, freq, today):
    cb = os.path.join(kline_dir, 'codebased', market, freq)
    if not os.path.isdir(cb):
        return None
    years = sorted(d for d in os.listdir(cb) if d.isdigit())
    if not years:
        return None
    newest, newest_mt, total = None, 0.0, 0
    with os.scandir(os.path.join(cb, years[-1])) as it:
        for e in it:
            if not e.name.endswith('.csv') or not e.is_file():
                continue
            st = e.stat()
            total += st.st_size
            if st.st_mtime > newest_mt:
                newest, newest_mt = e.path, st.st_mtime
    if newest is None:
        return None
    dt = None
    try:
        with open(newest, 'rb') as f:
            f.seek(max(0, os.path.getsize(newest) - 4096))
            tail = f.read().decode('utf-8', 'replace').strip().splitlines()
        for line in reversed(tail):
            m = re.match(r'(\d{4})-?(\d{2})-?(\d{2})', line.strip())
            if m:
                dt = ''.join(m.groups())
                break
    except OSError:
        pass
    if dt is None:
        return None
    return {'last_date': dt, 'size_kb': total // 1024,
            'mtime': time.strftime('%m-%d %H:%M', time.localtime(newest_mt)),
            'today': dt == today, 'from': 'codebased'}


@api_bp.route('/data_sources')
def data_sources():
    """数据供应卡：按源给「供什么/应到/最新到货/状态」。只读；缓存 120s。"""
    now = time.time()
    if _SUPPLY_CACHE['data'] is not None and now - _SUPPLY_CACHE['ts'] < _SUPPLY_TTL:
        return jsonify(_SUPPLY_CACHE['data'])
    from runtime.constant import BASE_DIR  # noqa: 供 ts.conf 路径使用
    today = time.strftime('%Y%m%d')
    now_hm = time.strftime('%H:%M')
    rows, n_late, n_pending, n_ok, n_lag = [], 0, 0, 0, 0
    # us 休市护栏（us 无日历）：alpaca 与 yf-us 对昨日会话双缺 → 按休市
    us_exp = _supply_prev_trading(today, 'us_weekday')
    us_a = _supply_scan('us_stock', '1m', 'alpaca')['last_date'] or ''
    us_y = _supply_scan('us_stock', '1m', 'yfinance')['last_date'] or ''
    # 护栏只在两源都过截止（11:30）后判定，且要求两源历史上都落过盘（从未接入的源不算休市）
    us_closed = bool(us_a) and bool(us_y) and (us_a < us_exp) and (us_y < us_exp) and now_hm >= '11:30'

    # tushare token 是否配置（只报有无）
    has_token = False
    try:
        txt = open(os.path.join(BASE_DIR, 'data', 'config', 'ts.conf'), encoding='utf-8').read()
        has_token = bool(re.search(r'^\s*token\s*=\s*\S', txt, re.M))
    except Exception:
        pass

    for row in _SUPPLY_ROWS:
        # cn/cn_late 组=当日会话；tl 组=前 N 个交易日（fx 容差 back=3）
        exp = (today if _supply_cal(row['calendar'], today) else None) \
            if row['group'] in ('cn', 'cn_late') \
            else _supply_prev_trading(today, row['calendar'], row.get('back', 1))
        entry = {'source': row['label'], 'group': row['group'], 'freq': row['freq'],
                 'deadline': row['deadline'], 'note': row.get('note', ''),
                 'task': row.get('task'), 'expected_date': exp,
                 'markets': [], 'status': 'ok'}
        if exp is None:
            entry['status'] = 'holiday'
            # 休市/周末也显示「最近一次到货」：断流几天时别让卡片只剩一个「休市」把问题盖住
            for mk in row['markets']:
                entry['markets'].append(dict(market=mk, **_supply_scan(mk, row['freq'], row['src'])))
            rows.append(entry)
            continue
        if us_closed and row['calendar'] == 'us_weekday':
            entry['status'] = 'holiday'
            entry['note'] = (entry['note'] + '；' if entry['note'] else '') + 'us 休市假设（双源同缺）'
            rows.append(entry)
            continue
        missing = []
        for mk in row['markets']:
            info = _supply_scan(mk, row['freq'], row['src'])
            entry['markets'].append(dict(market=mk, **info))
            # 「缺」= 最新落盘早于应到会话（容差行允许比昨日旧，但不能早于容差下限）
            if (info['last_date'] or '') < exp:
                missing.append(mk)
        # 该源在本项目近两月从未落盘 → 灰色「未接入」（新建项目/开源用户只接了部分源），不算缺货
        if len(missing) == len(row['markets']) and all(m['last_date'] is None for m in entry['markets']):
            entry['status'] = 'nodata'
            entry['missing'] = missing
            rows.append(entry)
            continue
        if not missing:
            # 容差行：在容差内但落后于昨日会话 → 黄色「滞后」（源常态），不算正常也不算缺货
            strict = exp if row['group'] in ('cn', 'cn_late') \
                else _supply_prev_trading(today, row['calendar'])
            if row.get('back', 1) > 1 and min(m['last_date'] for m in entry['markets']) < strict:
                entry['status'] = 'lagging'
                n_lag += 1
            else:
                entry['status'] = 'ok'
                n_ok += 1
        elif now_hm < row['deadline']:
            entry['status'] = 'pending'
            entry['missing'] = missing
            n_pending += 1
        else:
            entry['status'] = 'late'
            entry['missing'] = missing
            n_late += 1
        if row['label'].startswith('tushare'):
            entry['has_token'] = has_token
        rows.append(entry)

    # 项目尚无任何行情落盘（新建项目/开源用户未接数据）：给 empty 标志，前端显示引导而非满屏红
    empty = not any(m.get('last_date') for r in rows for m in r['markets'])
    out = {'generated_at': time.strftime('%F %T'), 'trade_date': today, 'empty': empty,
           'summary': {'ok': n_ok, 'pending': n_pending, 'late': n_late, 'lagging': n_lag},
           'rows': rows}
    _SUPPLY_CACHE['ts'] = now
    _SUPPLY_CACHE['data'] = out
    return nj(out)


# ===================== 定时任务管理(cron) —— 已下线（410 Gone） =====================
# 旧机制：扫 root crontab + /etc/cron.d。crontab 数据任务已全部迁入统一调度器
# （/api/sched/*，:20100 tasks.yaml），dashboard 前端亦已切换、无任何 cron/* 调用方。
# 下线而非删除：410 + 指引信息，防未知脚本误拿裸 404。

def _cron_gone(ep):
    return jsonify({'error': f'/api/{ep} 已下线：crontab 任务已全部迁入统一调度器，请改用 /api/sched/*（定时任务页）',
                    'deprecated': True, 'migrated_to': '/api/sched/*'}), 410


@api_bp.route('/cron/list')
def cron_list():
    return _cron_gone('cron/list')


@api_bp.route('/cron/run', methods=['POST'])
def cron_run():
    return _cron_gone('cron/run')


@api_bp.route('/cron/add', methods=['POST'])
def cron_add():
    return _cron_gone('cron/add')


@api_bp.route('/cron/rm', methods=['POST'])
def cron_rm():
    return _cron_gone('cron/rm')


# ===================== 统一调度器代理(scheduler :20100) =====================
# dashboard 定时任务页的数据源: 转发到 finhack-dc 统一调度守护进程(tasks.yaml 管理),
# 替代旧的"扫 crontab"机制(crontab 数据任务已全部迁入 scheduler)。
_SCHED_URL = 'http://127.0.0.1:20100'
_SCHED_TOKEN = None


def _sched_token():
    """从 scheduler/tasks.yaml 读 api_token(缓存; yaml 改 token 后重启 dashboard 生效)"""
    global _SCHED_TOKEN
    if _SCHED_TOKEN is None:
        try:
            import yaml
            # finhack-dc 的配置文件位置：环境变量 FINHACK_DC_TASKS_YAML 可覆盖（别的机器上装在别处时用）
            from finhack.library.runtime_paths import dc_tasks_yaml
            p = dc_tasks_yaml()
            _SCHED_TOKEN = yaml.safe_load(open(p))['server']['api_token']
        except Exception:
            _SCHED_TOKEN = ''
    return _SCHED_TOKEN


@api_bp.route('/sched/health')
def sched_health():
    import requests as _rq
    try:
        r = _rq.get(f'{_SCHED_URL}/api/health', timeout=5)
        return jsonify(r.json())
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:120]}), 502


@api_bp.route('/sched/tasks', methods=['GET', 'POST'])
def sched_tasks():
    import requests as _rq
    hdr = {'X-Token': _sched_token()}
    try:
        if request.method == 'GET':
            r = _rq.get(f'{_SCHED_URL}/api/tasks', headers=hdr, timeout=10)
        else:
            r = _rq.post(f'{_SCHED_URL}/api/tasks', headers=hdr, timeout=10,
                         json=_body())
        return jsonify(r.json()), r.status_code
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:120]}), 502


@api_bp.route('/sched/tasks/<path:sub>', methods=['GET', 'POST', 'PUT', 'DELETE'])
def sched_task_op(sub):
    """单任务操作: <name>/run | <name>/log | <name>(PUT改/DELETE删)"""
    import requests as _rq
    # r2 D9：sub 未校验即拼代理 URL——只放行 <name> 或 <name>/<action>（防 ../ 越出 /api/tasks/ 前缀）
    if len(sub) > 120 or '..' in sub or not _is_id(sub, r'^[\w.-]+(/[\w-]+)?$'):   # 长度/点序列/action 段三重收紧
        return jsonify({'ok': False, 'error': 'invalid task op（须为 <name> 或 <name>/<action>）'}), 400
    hdr = {'X-Token': _sched_token()}
    url = f'{_SCHED_URL}/api/tasks/{sub}'
    try:
        r = _rq.request(request.method, url, headers=hdr, timeout=15,
                        json=_json_silent() if request.method in ('POST', 'PUT') else None,
                        params=request.args)
        return jsonify(r.json()), r.status_code
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'ok': False, 'error': str(e)[:120]}), 502


# ===================== 多引擎回测（vendor）：引擎清单 / 结果 / 对账 =====================
# 框架有 8 个回测引擎（native backtest + nautilus/lean[finhack-dev env] +
# rqalpha/backtrader/zipline/veighna/freqtrade[finhack env]），策略零改动切换。
# 此前 webui 硬编码 vendor=backtest，其余引擎完全不可达 —— 本区块补齐。

_VENDOR_LABELS = {
    'backtest': 'Native 内置', 'rqalpha': 'RQAlpha', 'backtrader': 'Backtrader',
    'zipline': 'Zipline Reloaded', 'veighna': 'VeighNa', 'freqtrade': 'Freqtrade',
    'nautilus': 'NautilusTrader', 'lean': 'LEAN',
    'unitrader': 'Unitrader Paper（模拟盘）',
}


def _bt_dir():
    from runtime.constant import DATA_DIR
    return os.path.join(DATA_DIR, 'backtest')


def _vnd_dir():
    """外部引擎 VendorResult 落盘根：{BASE_DIR}/backtest/（各 <V>Trader.run 的约定，
    与 native pkl 的 {DATA_DIR}/backtest/ 不同级，勿混）。"""
    from runtime.constant import BASE_DIR
    return os.path.join(BASE_DIR, 'backtest')


@api_bp.route('/vendors')
def vendors():
    """回测引擎清单：能力矩阵（capability_matrix）+ 运行 env + 解释器可用性 + 历史结果数。"""
    from finhack.api.functional import VENDOR_ENV, vendor_python as _vendor_py
    try:
        from finhack.trader.vendor_common.base import capability_matrix
    except Exception:
        def capability_matrix(v):
            return {}
    out = []
    for v, meta in VENDOR_ENV.items():
        py = _vendor_py(v)                 # 运行时解析（环境变量 / 作者机器原路径 / 当前解释器，见 runtime_paths）
        cap = capability_matrix('native' if v == 'backtest' else v)
        if v == 'backtest':
            # native 结果是 data/backtest/*.pkl（/backtests 列表），不在 vendor_results 树
            results = len(glob.glob(os.path.join(_bt_dir(), '*.pkl')))
        else:
            results = len(glob.glob(os.path.join(_vnd_dir(), f'{v}_results', '*__result.json')))
        item = {'vendor': v, 'label': _VENDOR_LABELS.get(v, v), 'native': v == 'backtest',
                'env': meta['env'], 'ready': os.path.exists(py),
                'capability': cap, 'results': results}
        if v == 'unitrader':
            # Mode C 通道维度：paper 可用；实盘 4 通道接口定型、待账户授权（不真实盘）
            item['channels'] = {'paper': 'available',
                                'qmt': 'pending', 'ctp': 'pending',
                                'binance': 'pending', 'ibkr': 'pending'}
        out.append(item)
    out.sort(key=lambda x: (not x['native'], x['vendor']))
    return jsonify(out)


def _enrich_meta(d):
    """VendorResult meta 归一：unitrader paper 落盘的 vendor/channel 在顶层、
    ctx 在 {paper_dir}/run_meta.json —— 归一填充 meta.ctx，列表/详情复用。"""
    meta = dict(d.get('meta') or {})
    ctx = dict(meta.get('ctx') or {})
    if not ctx.get('vendor') and meta.get('vendor'):
        ctx['vendor'] = meta.get('vendor')
    if not ctx.get('strategy') and meta.get('paper_dir'):
        try:
            with open(os.path.join(meta['paper_dir'], 'run_meta.json'), 'r', encoding='utf-8') as f:
                rm = json.load(f)
            for k in ('market', 'freq', 'start_time', 'end_time', 'strategy', 'cash', 'account_type'):
                if rm.get('ctx', {}).get(k) is not None:
                    ctx[k] = rm['ctx'][k]
        except Exception:
            pass
    if meta.get('channel') and not ctx.get('channel'):
        ctx['channel'] = meta.get('channel')
    meta['ctx'] = ctx
    d['meta'] = meta
    return d


@api_bp.route('/vendor_results')
def vendor_results():
    """外部引擎 VendorResult 结果列表（data/backtest/{v}_results/*__result.json 摘要）。
    vendor=all 或缺省 → 汇总全部引擎。
    契约与 /backtests 同款：不带 page/size → 裸 list（mtime 倒序，前 200 条）；
    带 page/size（或任一）→ {total,page,size,items}，size 夹逼到 [1,200]，非整数 400。"""
    vendor = request.args.get('vendor', 'all')
    if vendor != 'all' and not _is_name(vendor):
        return jsonify({'error': 'invalid vendor'}), 400
    if vendor != 'all':
        pats = [os.path.join(_vnd_dir(), f'{vendor}_results', '*__result.json')]
    else:
        pats = [os.path.join(_vnd_dir(), '*_results', '*__result.json')]
    out = []
    for pat in pats:
        for p in glob.glob(pat):
            try:
                with open(p, 'r', encoding='utf-8') as f:
                    d = json.load(f)
                prefix = p[:-len('__result.json')]
                vdir = os.path.basename(os.path.dirname(p))
                d = _enrich_meta(d)
                out.append({
                    'vendor': vdir[:-len('_results')] if vdir.endswith('_results') else vdir,
                    'name': os.path.basename(prefix),
                    'prefix': prefix,
                    'mtime': os.path.getmtime(p),
                    'summary': d.get('summary', {}),
                    'ctx': d['meta'].get('ctx', {}),
                })
            except Exception:
                continue
    out.sort(key=lambda x: x['mtime'], reverse=True)
    # r3 D5（用户裁决「契约统一」）：与 /backtests 同款双契约——带 page/size → 分页 dict（非整数 400、越界夹逼）；
    # 不带 → 裸 list（默认前 200 条）。此前 page/size 被静默忽略（page=abc 也 200），且超 200 条无途可取。
    has_page = bool(request.args.get('page') or request.args.get('size'))
    page = _int_arg('page', 1, lo=1)
    size = _int_arg('size', 50, lo=1, hi=200)
    if has_page:
        return nj({'total': len(out), 'page': page, 'size': size,
                   'items': out[(page - 1) * size: page * size]})
    return nj(out[:200])


@api_bp.route('/vendor_result')
def vendor_result():
    """单个 VendorResult 详情：净值/回撤序列 + 交易分页 + summary（与 native pkl 详情同构，
    前端复用同一套图表）。GET /vendor_result?prefix=<绝对路径前缀>&page=&size="""
    import numpy as np
    prefix = request.args.get('prefix', '')
    base = os.path.realpath(_vnd_dir())
    if not isinstance(prefix, str) or '\x00' in prefix:   # 【fulltest M11-07】非字符串 / 空字节会让 realpath 抛异常 → 500
        return jsonify({'error': 'invalid prefix'}), 400
    rp = os.path.realpath(prefix)
    if not rp.startswith(base + os.sep) or '__' in os.path.basename(rp):
        return jsonify({'error': 'invalid prefix'}), 400
    if not os.path.exists(rp + '__result.json'):
        return jsonify({'error': 'not found'}), 404
    from finhack.trader.vendor_common.base import VendorResult
    res = VendorResult.load(rp)
    with open(rp + '__result.json', 'r', encoding='utf-8') as f:
        meta_raw = _enrich_meta(json.load(f))

    eq = res.equity_df
    dates, nav, drawdown = [], [], []
    if eq is not None and not eq.empty and 'total' in eq.columns:
        dates = [str(d)[:10] for d in eq['date'].tolist()]
        equity = eq['total'].astype(float).values
        if len(equity):
            nav = (equity / equity[0] - 1).tolist()
            peak = np.maximum.accumulate(equity)
            drawdown = (equity / peak - 1).tolist()
    all_trades = [] if (res.trades_df is None or res.trades_df.empty) else res.trades_df.to_dict('records')
    page = _int_arg('page', 1, lo=1)
    size = _int_arg('size', 50, lo=1, hi=500)
    return nj({
        'prefix': rp, 'vendor': (meta_raw.get('meta') or {}).get('ctx', {}).get('vendor'),
        'summary': res.summary or {}, 'meta': meta_raw.get('meta', {}),
        'dates': dates, 'nav': nav, 'drawdown': drawdown,
        'trade_num': len(all_trades), 'trade_total': len(all_trades),
        'trades': all_trades[(page - 1) * size: page * size],
        'page': page, 'size': size,
    })


@api_bp.route('/vendor_download')
def vendor_download():
    """A7(产物归档)：vendor 结果五件套下载。GET ?prefix=<rp>&file=<后缀段>。
    prefix 是文件名前缀（与 /vendor_result 同构：结果文件 = prefix + '__' + 后缀段）。
    安全校验：rp 必须 realpath 在 _vnd_dir 下；file 白名单（8 种后缀段）。"""
    prefix = request.args.get('prefix', '')
    fname = request.args.get('file', '')
    if fname not in ('result.json', 'equity_df.json', 'equity_df.parquet',
                     'trades_df.json', 'trades_df.parquet', 'orders_df.json', 'orders_df.parquet'):
        return jsonify({'error': 'invalid file（仅允许 result/equity_df/trades_df/orders_df 的 json/parquet 后缀段）'}), 400
    base = os.path.realpath(_vnd_dir())
    if not isinstance(prefix, str) or '\x00' in prefix:   # 【fulltest M11-07】非字符串 / 空字节会让 realpath 抛异常 → 500
        return jsonify({'error': 'invalid prefix'}), 400
    rp = os.path.realpath(prefix)
    if not rp.startswith(base + os.sep) or '__' in os.path.basename(rp):
        return jsonify({'error': 'invalid prefix'}), 400
    fp = rp + '__' + fname
    if not os.path.realpath(fp).startswith(base + os.sep) or not os.path.isfile(fp):
        return jsonify({'error': 'not found'}), 404
    import flask
    return flask.send_file(fp, as_attachment=True, download_name=os.path.basename(fp),
                           mimetype='application/octet-stream' if fname.endswith('.parquet') else 'application/json')


@api_bp.route('/vendor_result_delete', methods=['DELETE'])
def vendor_result_delete():
    """删除 vendor 结果五件套（{prefix}__* 全部后缀；审计 N5：引擎结果零治理终结）。
    body {prefix}；realpath 限定 _vnd_dir 下防穿越。"""
    data = _body()
    prefix = data.get('prefix') or ''
    if not prefix:
        return jsonify({'error': 'prefix 必填'}), 400
    base = os.path.realpath(_vnd_dir())
    if not isinstance(prefix, str) or '\x00' in prefix:   # 【fulltest M11-07】非字符串 / 空字节会让 realpath 抛异常 → 500
        return jsonify({'error': 'invalid prefix'}), 400
    rp = os.path.realpath(prefix)
    if not rp.startswith(base + os.sep) or '__' in os.path.basename(rp):
        return jsonify({'error': 'invalid prefix'}), 400
    import glob as _glob
    removed = 0
    for f in _glob.glob(rp + '__*'):
        try:
            os.remove(f)
            removed += 1
        except OSError:
            pass
    return jsonify({'ok': True, 'removed': removed})


# ===================== unitrader 模拟盘（paper 三张表，Mode C） =====================

def _paper_root():
    """{BASE_DIR}/data/paper/（PaperLedger 约定根，见 trader/unitrader/paper_ledger.py）。"""
    from runtime.constant import BASE_DIR
    return os.path.join(BASE_DIR, 'data', 'paper')


def _paper_run_dir(run_id):
    """run_id → 目录（sanitize 防路径穿越：只留 [A-Za-z0-9._-]，realpath 限定在 paper 根内）。"""
    from finhack.trader.unitrader.paper_ledger import sanitize_run_id
    rid = sanitize_run_id(run_id or '')
    root = os.path.realpath(_paper_root())
    d = os.path.realpath(os.path.join(root, rid))
    if not d.startswith(root + os.sep) or not os.path.isdir(d):
        return None
    return d


def _paper_nav_summary(run_dir):
    """paper run 首末 nav → 区间收益摘要（parquet 优先 csv 兜底；失败返回全 None 键）。"""
    import pandas as _pd
    out = {'ret_pct': None, 'nav_end': None, 'nav_start': None, 'last_date': None}
    if not run_dir:
        return out
    try:
        pq = os.path.join(run_dir, 'snapshots.parquet')
        cs = os.path.join(run_dir, 'snapshots.csv')
        df = None
        if os.path.exists(pq):
            df = _pd.read_parquet(pq, columns=['date', 'nav'])
        elif os.path.exists(cs):
            df = _pd.read_csv(cs, usecols=['date', 'nav'])
        if df is not None and not df.empty and 'nav' in df.columns:
            nav = _pd.to_numeric(df['nav'], errors='coerce').dropna()
            if len(nav) >= 1:
                out['nav_start'] = round(float(nav.iloc[0]), 2)
                out['nav_end'] = round(float(nav.iloc[-1]), 2)
                out['last_date'] = str(df['date'].iloc[-1])[:10]
                if out['nav_start']:
                    out['ret_pct'] = round((out['nav_end'] / out['nav_start'] - 1) * 100, 2)
    except Exception:
        pass
    return out


@api_bp.route('/paper/runs')
def paper_runs():
    """模拟盘 run 列表（run_meta 摘要 + snapshots 首末 nav → 区间收益，倒序）。
    「哪个模拟盘赚钱」不必逐个点详情——列表直接给期末 nav/收益率。"""
    from runtime.constant import BASE_DIR
    from finhack.trader.unitrader.paper_ledger import list_runs, paper_root
    runs = list_runs(BASE_DIR)[:100]
    root = paper_root(BASE_DIR)
    for r in runs:
        r.update(_paper_nav_summary(os.path.join(root, r['run_id'])))
    return nj(runs)


@api_bp.route('/paper/run')
def paper_run():
    """单个 paper run 概览：run_meta + 日终账户序列（nav/cash/持仓数）+ 三张表计数。
    GET /paper/run?run_id=<id>"""
    from finhack.trader.unitrader.paper_ledger import load_meta, load_tables
    run_id = request.args.get('run_id', '')
    d = _paper_run_dir(run_id)
    if not d:
        return jsonify({'error': f'paper run 不存在: {run_id}'}), 404
    meta = load_meta(d)
    tables = load_tables(d)
    dates, nav, cash, n_pos = [], [], [], []
    snaps = tables.get('snapshots')
    if snaps is not None and not snaps.empty:
        acct = snaps[snaps['kind'] == 'account'] if 'kind' in snaps.columns else snaps
        for _, r in acct.iterrows():
            dates.append(str(r.get('date'))[:10])
            nav.append(float(r['nav']) if r.get('nav') is not None else None)
            cash.append(float(r['cash']) if r.get('cash') is not None else None)
            n_pos.append(int(r['n_positions']) if r.get('n_positions') is not None else 0)
    counts = {k: (0 if t is None else int(len(t))) for k, t in tables.items()}
    return nj({'run_id': os.path.basename(d), 'dir': d, 'meta': meta,
               'counts': counts, 'dates': dates, 'nav': nav, 'cash': cash,
               'n_positions': n_pos})


@api_bp.route('/paper/table')
def paper_table():
    """paper 三张表明细分页。GET /paper/table?run_id=&table=orders|fills|snapshots&page=&size="""
    from finhack.trader.unitrader.paper_ledger import load_tables
    run_id = request.args.get('run_id', '')
    table = request.args.get('table', 'orders')
    if table not in ('orders', 'fills', 'snapshots'):
        return jsonify({'error': f'未知表 {table}（orders/fills/snapshots）'}), 400
    d = _paper_run_dir(run_id)
    if not d:
        return jsonify({'error': f'paper run 不存在: {run_id}'}), 404
    df = load_tables(d).get(table)
    if df is None or df.empty:
        return nj({'run_id': os.path.basename(d), 'table': table, 'columns': [],
                   'rows': [], 'total': 0, 'page': 1, 'size': 50})
    import pandas as _pd
    df = df.where(_pd.notna(df), None)          # NaN → None（JSON null）
    total = int(len(df))
    page = _int_arg('page', 1, lo=1)
    size = _int_arg('size', 50, lo=1, hi=500)
    chunk = df.iloc[(page - 1) * size: page * size]
    rows = chunk.to_dict('records')
    for r in rows:                              # ts 列 iso 化（Timestamp 不可 JSON）
        for k, v in list(r.items()):
            if hasattr(v, 'isoformat'):
                r[k] = v.isoformat()
    return nj({'run_id': os.path.basename(d), 'table': table,
               'columns': [str(c) for c in df.columns], 'rows': rows,
               'total': total, 'page': page, 'size': size})


@api_bp.route('/paper/run', methods=['DELETE'])
def paper_run_delete():
    """删除 paper run 目录（含其内部 recon_history 对账归档）。
    body={run_id, confirm}——confirm 必须回显 run_id（防手滑）；
    目录须含 run_meta.json 才视为 paper run（拒绝误删意外目录）。"""
    import shutil as _shutil
    body = _body()
    run_id = str(body.get('run_id', ''))
    confirm = str(body.get('confirm', ''))
    if not run_id:
        return jsonify({'error': 'run_id 必填'}), 400
    if confirm != run_id:
        return jsonify({'error': 'confirm 须回显 run_id（防误删）'}), 400
    d = _paper_run_dir(run_id)
    if not d:
        return jsonify({'error': f'paper run 不存在: {run_id}'}), 404
    if not os.path.exists(os.path.join(d, 'run_meta.json')):
        return jsonify({'error': '目录缺少 run_meta.json（非 paper run），拒绝删除'}), 400
    n_files = sum(len(fs) for _, _, fs in os.walk(d))
    rh = os.path.join(d, 'recon_history')
    n_recon = len(os.listdir(rh)) if os.path.isdir(rh) else 0
    try:
        _shutil.rmtree(d)
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': f'删除失败: {e}'}), 500
    return jsonify({'ok': True, 'deleted': os.path.basename(d),
                    'files_removed': n_files, 'recon_archives_dropped': n_recon})


@api_bp.route('/paper/reconcile', methods=['POST'])
def paper_reconcile_ep():
    """paper run vs 回测基线对账（trader/unitrader/paper_reconcile 包装）。
    body={run_id, bt_prefix} 对指定 VendorResult；body={run_id, baseline:'native'}
    从 paper run_meta.ctx 现跑 native 基线再对账。
    结果落 {paper_run_dir}/recon/（recon_daily.csv / recon_report.md / attribution.md），
    任务 result 返回报告摘要 + 日差表 rows。"""
    data = _body()
    run_id = str(data.get('run_id', ''))
    bt_prefix = str(data.get('bt_prefix', ''))
    baseline = str(data.get('baseline', ''))
    if not bt_prefix and baseline != 'native':
        return jsonify({'error': '需要 bt_prefix（VendorResult 前缀）或 baseline=native（现跑基线）'}), 400
    d = _paper_run_dir(run_id)
    if not d:
        return jsonify({'error': f'paper run 不存在: {run_id}'}), 404
    if bt_prefix:
        base = os.path.realpath(_vnd_dir())
        rp = os.path.realpath(bt_prefix)
        if not (rp.startswith(base + os.sep) and '__' not in os.path.basename(rp)
                and os.path.exists(rp + '__result.json')):
            return jsonify({'error': f'bt_prefix 无效: {bt_prefix}'}), 400
        bt_prefix = rp

    def _run():
        import time as _t
        from loguru import logger as _l
        bp = bt_prefix
        if not bp:
            from finhack.trader.unitrader.paper_ledger import load_meta
            ctx = (load_meta(d).get('ctx') or {})
            if not ctx.get('strategy'):
                raise ValueError('paper run_meta.ctx 缺 strategy，无法推导 native 基线窗口')
            import argparse as _ap
            ns = _ap.Namespace(vendor='backtest', project_path=None,
                               market=ctx.get('market', 'cn_stock'), freq=ctx.get('freq', '1d'),
                               start_time=ctx.get('start_time', ''), end_time=ctx.get('end_time', ''),
                               strategy=ctx.get('strategy', ''), cash=ctx.get('cash', 1000000),
                               account_type=ctx.get('account_type', 'stock'),
                               benchmark=ctx.get('benchmark') or None,
                               universe=ctx.get('universe') or None)
            keep = os.path.join(_vnd_dir(), 'compare', _t.strftime('%Y%m%d_%H%M%S') + '_native')
            _l.info(f"[paper-recon] 现跑 native 基线: {ns.market} {ns.strategy} {ns.start_time}~{ns.end_time}")
            from finhack.trader.vendor_common import native_host
            native_res = native_host.run_native(ns, keep_dir=keep)
            bp = native_res.meta.get('cli', {}).get('dump_prefix')
            if not bp or not os.path.exists(bp + '__result.json'):
                raise RuntimeError('native 基线未产出 VendorResult')
        from finhack.trader.unitrader.paper_reconcile import reconcile
        _l.info(f'[paper-recon] paper={d}')
        _l.info(f'[paper-recon] bt={bp}')
        rep = reconcile(d, bp, alert_hook=lambda m: _l.info('[recon-alert] ' + m))
        daily = rep.pop('daily', None)
        rep.pop('fills_matched_rows', None)
        rows = []
        if daily is not None and not daily.empty:
            rows = _native(daily.where(daily.notna(), None).to_dict('records'))
        rep['daily'] = rows
        if isinstance(rep.get('premise'), list):
            rep['premise'] = _native(rep['premise'])
        if isinstance(rep.get('alerts'), list):
            rep['alerts'] = [str(a) for a in rep['alerts']]
        rep['run_id'] = os.path.basename(d)
        # 归档本次对账到 recon_history/{ts}/（recon/ 目录会被下次覆盖，历史可回看）
        od = rep.get('out_dir')
        if od and os.path.isdir(od):
            import shutil as _sh
            arc = os.path.join(d, 'recon_history', _t.strftime('%Y%m%d_%H%M%S'))
            os.makedirs(os.path.dirname(arc), exist_ok=True)
            try:
                _sh.copytree(od, arc, dirs_exist_ok=True)
            except Exception as _e:
                _l.warning(f'[paper-recon] 归档失败(不影响结果): {_e}')
        _l.info(f"[paper-recon] done: breaches={rep.get('breaches')} "
                f"fills_matched={rep.get('fills_matched')}/{rep.get('fills_matched', 0) + rep.get('paper_only', 0)}")
        return rep

    from finhack.server.default.tasks import create_task
    task_id = create_task(_run)
    return jsonify({'task_id': task_id})


@api_bp.route('/paper/recon/list')
def paper_recon_list():
    """paper run 的对账报告历史：当前 recon/（latest）+ 归档 recon_history/{ts}/，倒序。
    列表项附摘要字段（breaches/days/match_mode），供详情页历史列表直接渲染。"""
    import time as _t
    run_id = request.args.get('run_id', '')
    d = _paper_run_dir(run_id)
    if not d:
        return jsonify({'error': f'paper run 不存在: {run_id}'}), 404
    entries = []
    cur = os.path.join(d, 'recon')
    if os.path.exists(os.path.join(cur, 'recon_summary.json')):
        entries.append({'ts': 'latest', 'mtime': os.path.getmtime(os.path.join(cur, 'recon_summary.json')), 'dir': cur})
    hist = os.path.join(d, 'recon_history')
    if os.path.isdir(hist):
        for sub in sorted(os.listdir(hist), reverse=True):
            if not _is_id(sub, r'^[\w.-]+$'):
                continue
            sd = os.path.join(hist, sub)
            if os.path.exists(os.path.join(sd, 'recon_summary.json')):
                entries.append({'ts': sub, 'mtime': os.path.getmtime(os.path.join(sd, 'recon_summary.json')), 'dir': sd})
    for e in entries:
        e['created'] = _t.strftime('%Y-%m-%d %H:%M', _t.localtime(e['mtime']))
        try:
            with open(os.path.join(e['dir'], 'recon_summary.json'), 'r', encoding='utf-8') as f:
                s = json.load(f)
            e.update({'breaches': s.get('breaches'), 'days': s.get('days'),
                      'match_mode': s.get('match_mode'), 'threshold_bp': s.get('threshold_bp'),
                      'fills_matched': s.get('fills_matched'), 'price_diff_bp_mean': s.get('price_diff_bp_mean')})
        except Exception:
            pass
    return nj(entries)


@api_bp.route('/paper/recon')
def paper_recon_get():
    """读单份对账报告（summary + daily rows）。ts 省略=当前 recon/；
    ts=recon_history 子目录名（sanitize 防穿越）。"""
    run_id = request.args.get('run_id', '')
    ts = request.args.get('ts', '') or 'latest'
    d = _paper_run_dir(run_id)
    if not d:
        return jsonify({'error': f'paper run 不存在: {run_id}'}), 404
    if not _is_id(ts, r'^[\w.-]+$'):
        return jsonify({'error': 'invalid ts'}), 400
    sub = os.path.join(d, 'recon') if ts == 'latest' else os.path.join(d, 'recon_history', ts)
    if not os.path.realpath(sub).startswith(os.path.realpath(d) + os.sep):
        return jsonify({'error': 'invalid ts'}), 400
    sp = os.path.join(sub, 'recon_summary.json')
    if not os.path.exists(sp):
        return jsonify({'error': '该 run 暂无对账报告（先跑一次 vs Native 对账）'}), 404
    try:
        with open(sp, 'r', encoding='utf-8') as f:
            summary = json.load(f)
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': f'读取失败: {e}'}), 500
    rows = []
    dp = os.path.join(sub, 'recon_daily.csv')
    if os.path.exists(dp):
        try:
            import pandas as _pd
            df = _pd.read_csv(dp)
            df = df.where(_pd.notna(df), None)
            rows = _native(df.to_dict('records'))
        except Exception:
            rows = []
    return nj({'ts': ts, 'created': summary.get('created'), 'summary': summary, 'daily': rows})


@api_bp.route('/paper/recon/file')
def paper_recon_file():
    """对账报告原文（产物查看/下载）：recon_report.md / attribution.md / recon_daily.csv。"""
    run_id = request.args.get('run_id', '')
    ts = request.args.get('ts', '') or 'latest'
    name = request.args.get('name', 'recon_report.md')
    if name not in ('recon_report.md', 'attribution.md', 'recon_daily.csv'):
        return jsonify({'error': 'name 仅允许 recon_report.md / attribution.md / recon_daily.csv'}), 400
    d = _paper_run_dir(run_id)
    if not d:
        return jsonify({'error': f'paper run 不存在: {run_id}'}), 404
    if not _is_id(ts, r'^[\w.-]+$'):
        return jsonify({'error': 'invalid ts'}), 400
    sub = os.path.join(d, 'recon') if ts == 'latest' else os.path.join(d, 'recon_history', ts)
    fp = os.path.realpath(os.path.join(sub, name))
    if not fp.startswith(os.path.realpath(d) + os.sep) or not os.path.isfile(fp):
        return jsonify({'error': 'not found'}), 404
    try:
        with open(fp, 'r', encoding='utf-8', errors='replace') as f:
            content = f.read()
        if request.args.get('raw'):
            # A7(产物归档)：原文 attachment 下载（recon_report.md / attribution.md / recon_daily.csv）
            import flask
            return flask.send_file(fp, as_attachment=True, download_name=name,
                                   mimetype='text/markdown' if name.endswith('.md') else 'text/csv')
        return jsonify({'name': name, 'ts': ts, 'content': content})
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)}), 500


@api_bp.route('/vendor_compare/list')
def vendor_compare_list():
    """已存对账报告列表（{BASE_DIR}/backtest/compare/*__compare.json，倒序）。"""
    out = []
    for p in sorted(glob.glob(os.path.join(_vnd_dir(), 'compare', '*__compare.json')),
                    key=os.path.getmtime, reverse=True)[:100]:
        try:
            with open(p, 'r', encoding='utf-8') as f:
                d = json.load(f)
            d['file'] = os.path.basename(p)
            d['mtime'] = os.path.getmtime(p)
            out.append(d)
        except Exception:
            continue
    return jsonify(out)


@api_bp.route('/vendor_compare', methods=['POST'])
def vendor_compare():
    """跨引擎对账。两种用法：
    ① body={a_prefix, b_prefix}：对两个已存 VendorResult 对账（a 为基线）。
    ② body={baseline:'native', b_prefix}：用 b 的窗口现跑 native 基线
       （native_host.run_native，CLI 子进程）再对账 —— "外部引擎 vs 内置引擎"一键互证。
    结果存 {BASE_DIR}/backtest/compare/<ts>__compare.json 并返回。"""
    data = _body()
    a_prefix = data.get('a_prefix', '')
    b_prefix = data.get('b_prefix', '')
    baseline = data.get('baseline', '')
    if not b_prefix:
        return jsonify({'error': '缺少必填参数: b_prefix'}), 400
    if not a_prefix and baseline != 'native':
        return jsonify({'error': '需要 a_prefix（对账基线）或 baseline=native（现跑基线）'}), 400
    base = os.path.realpath(_vnd_dir())

    def _safe(prefix):
        rp = os.path.realpath(prefix)
        return rp if (rp.startswith(base + os.sep) and '__' not in os.path.basename(rp)
                      and os.path.exists(rp + '__result.json')) else None

    def _run():
        import time as _t
        from loguru import logger as _l
        from finhack.trader.vendor_common.base import VendorResult
        from finhack.trader.vendor_common.compare import compare_results, render_report, CompareOptions
        from finhack.trader.vendor_common import native_host

        bp = _safe(b_prefix)
        if not bp:
            raise ValueError(f'b_prefix 无效: {b_prefix}')
        ap = _safe(a_prefix) if a_prefix else None
        if not ap and baseline == 'native':
            # 从 b 的窗口现跑 native 基线（CLI 子进程 + FINHACK_VENDOR_DUMP 落盘）
            ctx = {}
            try:
                with open(bp + '__result.json', 'r', encoding='utf-8') as f:
                    ctx = (json.load(f).get('meta') or {}).get('ctx', {})
            except Exception:
                pass
            if not ctx.get('strategy'):
                raise ValueError('b 结果缺 meta.ctx，无法推导 native 基线窗口')
            import argparse as _ap
            ns = _ap.Namespace(vendor='backtest', project_path=None,
                               market=ctx.get('market', 'cn_stock'), freq=ctx.get('freq', '1d'),
                               start_time=ctx.get('start_time', ''), end_time=ctx.get('end_time', ''),
                               strategy=ctx.get('strategy', ''), cash=ctx.get('cash', 1000000),
                               account_type=ctx.get('account_type', 'stock'),
                               benchmark=ctx.get('benchmark') or None,
                               universe=ctx.get('universe') or None)
            cmp_dir = os.path.join(_vnd_dir(), 'compare')
            os.makedirs(cmp_dir, exist_ok=True)
            keep = os.path.join(cmp_dir, _t.strftime('%Y%m%d_%H%M%S') + '_native')
            _l.info(f"[compare] 现跑 native 基线: {ns.market} {ns.strategy} {ns.start_time}~{ns.end_time}")
            native_res = native_host.run_native(ns, keep_dir=keep)
            ap = native_res.meta.get('cli', {}).get('dump_prefix')
            if not ap or not os.path.exists(ap + '__result.json'):
                raise RuntimeError('native 基线未产出 VendorResult')
        if not ap:
            raise ValueError('需 a_prefix 或 baseline=native')
        _l.info(f'[compare] a={ap}')
        _l.info(f'[compare] b={bp}')
        a, b = VendorResult.load(ap), VendorResult.load(bp)
        rep = compare_results(a, b, opts=CompareOptions())
        text = render_report(rep, os.path.basename(ap), os.path.basename(bp),
                             a.summary or {}, b.summary or {})
        rec = {'a': os.path.basename(ap), 'b': os.path.basename(bp),
               'a_prefix': ap, 'b_prefix': bp, 'report': rep.to_dict(), 'text': text,
               'ts': _t.strftime('%Y-%m-%d %H:%M:%S')}
        cmp_dir = os.path.join(_vnd_dir(), 'compare')
        os.makedirs(cmp_dir, exist_ok=True)
        fp = os.path.join(cmp_dir, _t.strftime('%Y%m%d_%H%M%S') + '__compare.json')
        with open(fp, 'w', encoding='utf-8') as f:
            json.dump(rec, f, ensure_ascii=False, indent=2, default=str)
        _l.info(f'[compare] verdict={rep.verdict} gap={rep.equity_gap_bp}bp')
        return rec

    from finhack.server.default.tasks import create_task
    task_id = create_task(_run)
    return jsonify({'task_id': task_id})


# ===================== 指标管理（indicator：因子之源） =====================
# 指标是函数式派生字段（indicators/{market}/x{freq}/*.py），计算产物即因子 pkl
# （命名 {func}_0）。此前 webui 只能只读查看源码，本区块补齐：模块/函数清单、
# 源码编辑、新建模块、批量计算（kind='indicator'）、作为因子跳转深度分析。

def _indicator_scan_dirs(market, freq):
    """模块扫描目录（与 indicatorEngine.getIndicatorInfo 的 _cands 一致）。"""
    from runtime.constant import INDICATORS_DIR
    dirs = [os.path.join(INDICATORS_DIR, market, 'x' + freq),
            os.path.join(INDICATORS_DIR, '_common', 'x' + freq)]
    if freq != '1d':
        dirs.append(os.path.join(INDICATORS_DIR, '_common', 'x1d'))
    return dirs


def _parse_module_funcs(src):
    """AST 解析模块顶层函数：[{name, doc, fields}]。fields=函数内 df['xxx'] 赋值列
    （纯结构遍历：Subscript(value=Name('df')|Attribute(value=Name('df')), slice=Constant(str))）。"""
    import ast
    funcs = []
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return funcs

    def _df_key(tgt):
        """赋值目标是 df['key'] / df.loc[:,'key'] 形态时返回 key，否则 None。"""
        if not isinstance(tgt, ast.Subscript):
            return None
        v = tgt.value
        base = None
        if isinstance(v, ast.Name):
            base = v.id
        elif isinstance(v, ast.Attribute) and isinstance(v.value, ast.Name):
            base = v.value.id                      # df.loc[...] 等
        if base != 'df':
            return None
        sl = tgt.slice
        if isinstance(sl, ast.Constant) and isinstance(sl.value, str):
            return sl.value
        if isinstance(sl, ast.Tuple):              # df.loc[:, 'x']
            for e in sl.elts:
                if isinstance(e, ast.Constant) and isinstance(e.value, str):
                    return e.value
        return None

    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            doc = (ast.get_docstring(node) or '').strip().split('\n')[0]
            fields = set()
            for sub in ast.walk(node):
                if not isinstance(sub, ast.Assign):
                    continue
                for tgt in sub.targets:
                    k = _df_key(tgt)
                    if k:
                        fields.add(k)
            funcs.append({'name': node.name, 'doc': doc, 'fields': sorted(fields)})
    return funcs


@api_bp.route('/indicators')
def indicators():
    """指标模块清单 + 函数列表 + 函数级入库状态（{func}_0 是否已在因子库）+
    indicatorlist 计算清单内容。?market=&freq="""
    market = request.args.get('market', 'cn_stock')
    freq = request.args.get('freq', '1d')
    if not _is_name(market) or not _is_name(freq):
        return jsonify({'error': 'invalid market/freq'}), 400
    from runtime.constant import CONFIG_DIR

    # 因子库已有名集合（判断 {func}_0 入库状态）
    try:
        lib, _, _ = _cached_factor_inspect(market, freq)
        lib_names = {f['name'] for f in lib}
    except Exception:
        lib_names = set()

    modules = []
    seen = set()
    for d in _indicator_scan_dirs(market, freq):
        if not os.path.isdir(d):
            continue
        src_root = d.split(os.sep + 'indicators' + os.sep)[-1]
        for fn in sorted(os.listdir(d)):
            if not fn.endswith('.py') or fn.startswith('__') or fn in seen:
                continue
            seen.add(fn)
            path = os.path.join(d, fn)
            try:
                with open(path, 'r', encoding='utf-8', errors='ignore') as f:
                    src = f.read()
            except OSError:
                continue
            funcs = _parse_module_funcs(src)
            for fu in funcs:
                fu['factor'] = fu['name'] + '_0'
                fu['in_lib'] = (fu['name'] + '_0') in lib_names
            modules.append({'module': fn[:-3], 'file': fn, 'dir': src_root,
                            'size': os.path.getsize(path), 'mtime': os.path.getmtime(path),
                            'funcs': funcs, 'func_count': len(funcs),
                            'in_lib_count': sum(1 for fu in funcs if fu['in_lib'])})

    # indicatorlist 计算清单（getIndicatorList 的输入）
    lists = []
    ldirs = [os.path.join(CONFIG_DIR, 'factorlist', 'indicatorlist', market, 'x' + freq),
             os.path.join(CONFIG_DIR, 'factorlist', 'indicatorlist', market, freq),
             os.path.join(CONFIG_DIR, 'factorlist', 'indicatorlist', '_common', 'x' + freq)]
    for d in ldirs:
        if not os.path.isdir(d):
            continue
        for fn in sorted(os.listdir(d)):
            p = os.path.join(d, fn)
            if not os.path.isfile(p):
                continue
            try:
                with open(p, 'r', encoding='utf-8') as f:
                    lines = [l.strip() for l in f.readlines() if l.strip()]
            except OSError:
                continue
            lists.append({'name': fn,
                          'dir': os.path.relpath(d, os.path.join(CONFIG_DIR, 'factorlist', 'indicatorlist')),
                          'count': len(lines), 'items': lines[:500]})
    dedup = {}
    for l in lists:
        dedup.setdefault(l['name'], l)
    return jsonify({'market': market, 'freq': freq, 'modules': modules,
                    'indicatorlists': sorted(dedup.values(), key=lambda x: x['name'])})


def _find_indicator_module_file(market, freq, module):
    """按扫描序定位指标模块 .py。返回绝对路径或 None。"""
    for d in _indicator_scan_dirs(market, freq):
        p = os.path.join(d, module + '.py')
        if os.path.isfile(p):
            return p
    return None


@api_bp.route('/indicator_file')
def indicator_file_get():
    """读指标模块源码。GET ?market=&freq=&module="""
    module = request.args.get('module', '')
    if not _is_name(module):
        return jsonify({'error': 'invalid module'}), 400
    p = _find_indicator_module_file(request.args.get('market', 'cn_stock'),
                                    request.args.get('freq', '1d'), module)
    if not p:
        return jsonify({'error': f'未找到指标模块 {module}'}), 404
    with open(p, 'r', encoding='utf-8') as f:
        return jsonify({'module': module, 'file': p, 'content': f.read()})


@api_bp.route('/indicator_module', methods=['DELETE'])
def indicator_module_delete():
    """删除指标模块 .py。body={market,freq,module,confirm}——confirm 须回显模块名；
    引用预检：indicatorlist 配置中出现 module. 前缀则 400；快照 .versions/ 保留。"""
    import glob as _g2
    from runtime.constant import BASE_DIR as _BD
    data = _body()
    market = str(data.get('market', 'cn_stock'))
    freq = str(data.get('freq', '1d'))
    module = str(data.get('module', ''))
    confirm = str(data.get('confirm', ''))
    if not module:
        return jsonify({'error': 'module 必填'}), 400
    if confirm != module:
        return jsonify({'error': 'confirm 须回显模块名（防误删）'}), 400
    if not _is_name(module):
        return jsonify({'error': 'invalid module'}), 400
    p = _find_indicator_module_file(market, freq, module)
    if not p:
        return jsonify({'error': f'未找到指标模块 {module}'}), 404
    # indicatorlist 引用预检（项目根 + config 目录常见位置，有限扫描）
    hits = []
    for f in (_g2.glob(os.path.join(_BD, 'indicatorlist*'))
              + _g2.glob(os.path.join(_BD, 'config', '**', 'indicatorlist*'), recursive=True)
              + _g2.glob(os.path.join(_BD, '**', 'indicatorlist*.txt'), recursive=False)):
        try:
            if module + '.' in open(f, encoding='utf-8', errors='ignore').read():
                hits.append(os.path.relpath(f, _BD))
        except Exception:
            continue
    if hits:
        return jsonify({'error': '该模块被 indicatorlist 引用，拒绝删除：' + ', '.join(hits[:8]),
                        'refs': hits}), 400
    try:
        os.remove(p)
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': f'删除失败: {e}'}), 500
    return jsonify({'ok': True, 'deleted': module, 'file': p,
                    'note': '快照 .versions/ 保留，可反悔'})


@api_bp.route('/sched/history')
def sched_history():
    """任务运行历史（S2-O2）：解析调度日志目录，返回最近 N 次运行的成败/时长。
    GET /sched/history?task=<name>&limit=20"""
    import re as _re
    import glob as _g
    task = request.args.get('task', '')
    limit = _int_arg('limit', 20, lo=1, hi=100)
    if not task or not _is_id(task, r'^[\w.-]+$'):
        return jsonify({'error': 'task 必填（名称仅允许字母数字._-）'}), 400
    # 调度日志目录：logs/sched/{task}/*.log（按调度器约定）
    from runtime.constant import BASE_DIR as _BD
    cand = [os.path.join(_BD, 'logs', 'sched', task),
            os.path.join(_BD, 'logs', 'scheduler', task),
            os.path.join(_BD, 'log', 'sched')]
    ldir = next((d for d in cand if os.path.isdir(d)), None)
    if not ldir:
        # 兜底：logs 下模糊匹配
        hits = _g.glob(os.path.join(_BD, 'logs', '**', task + '*.log'), recursive=True)[:50]
        if not hits:
            return nj({'task': task, 'runs': [], 'note': '未找到该任务的日志目录'})
        files = sorted(hits, key=os.path.getmtime, reverse=True)[:limit]
    else:
        files = sorted(_g.glob(os.path.join(ldir, '*.log')), key=os.path.getmtime, reverse=True)[:limit]
    runs = []
    for f in files:
        try:
            sz = os.path.getsize(f)
            tail = ''
            with open(f, 'r', errors='ignore') as fh:
                fh.seek(max(0, sz - 4000))
                tail = fh.read()
            ok_flag = ('error' in tail.lower() or 'traceback' in tail.lower() or '失败' in tail)
            runs.append({'file': os.path.basename(f), 'mtime': os.path.getmtime(f),
                         'size': sz, 'ok': not ok_flag,
                         'tail': tail[-300:] if tail else ''})
        except Exception:
            continue
    return nj({'task': task, 'runs': runs, 'total': len(runs)})


@api_bp.route('/indicator_precheck', methods=['POST'])
def indicator_precheck():
    """指标变更预检（S2-F6）：包 finhack.factor.default.preCheck.checkIndicatorsChange
    —— 检测指标函数变动及受影响下游，保存前前端调用展示影响面。"""
    try:
        from finhack.factor.default.preCheck import preCheck as _pc
        res = _pc.checkIndicatorsChange()
        return nj({'ok': True, 'result': res if res is not None else [],
                   'note': '检测因子函数变动（含受影响下游清单）；结果为空=无变动影响'})
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        # 预检引擎不可用（如环境缺 indicatorCompute）≠ 服务器错误：降级 200+ok:false，
        # 前端据此跳过预检直接保存（不阻塞正常流程）
        return nj({'ok': False, 'error': f'预检不可用: {e}',
                   'note': '预检引擎在本环境不可用（缺依赖），已跳过预检直接保存'})


@api_bp.route('/factor_health', methods=['GET'])
def factor_health():
    """因子库体检（S2-F7）：扫当前市场/频率 factors 目录——
    ①坏档（pkl 加载失败/0 字节）②断年（目录年份不连续）③超大（>200MB）。
    返回清单供前端展示与处置（删除复用现有 delFactor）。重建能力明确不做。"""
    import pickle as _pkl
    from runtime.constant import BASE_DIR as _BD
    market = request.args.get('market', 'cn_stock')
    freq = request.args.get('freq', '1d')
    # 【fulltest M11-03 2026-12-20】market/freq 直接拼进因子目录并逐目录读 pkl，此前不校验：未认证 GET 可把扫描
    # （含 pickle 加载）指向任意目录，畸形值还会把 PermissionError 之类直接抛成 500。
    if not _is_name(market) or not _is_name(freq):
        return jsonify({'error': 'invalid market/freq'}), 400
    fdir = os.path.join(_BD, 'data', 'factors', market, freq)
    if not os.path.isdir(fdir):
        return nj({'ok': True, 'items': [], 'note': f'无因子目录 {market}/{freq}'})
    items = []
    for name in os.listdir(fdir):
        fp = os.path.join(fdir, name)
        if not os.path.isdir(fp):
            continue
        sz = 0
        bad_years = []
        years = []
        for y in os.listdir(fp):
            yp = os.path.join(fp, y)
            if not os.path.isdir(yp):
                continue
            try:
                years.append(int(y))
            except ValueError:
                continue
            for f in os.listdir(yp):
                ffp = os.path.join(yp, f)
                try:
                    sz += os.path.getsize(ffp)
                except OSError:
                    pass
                if f.endswith('.pkl') and os.path.getsize(ffp) > 0:
                    try:
                        with open(ffp, 'rb') as fh:
                            _pkl.load(fh)
                    except Exception:
                        bad_years.append(y)
        years.sort()
        gaps = [f'{years[i]}-{years[i+1]}' for i in range(len(years)-1)
                if years[i+1] - years[i] > 1] if years else []
        sev = 'error' if bad_years else ('warn' if gaps or sz > 200*1024*1024 else 'ok')
        if sev != 'ok':
            items.append({'name': name, 'market': market, 'freq': freq,
                          'size_mb': round(sz/1024/1024, 1), 'years': years,
                          'bad_years': sorted(set(bad_years)), 'year_gaps': gaps, 'sev': sev})
    items.sort(key=lambda x: {'error': 0, 'warn': 1}.get(x['sev'], 2))
    return nj({'ok': True, 'items': items[:200], 'total': len(items)})


@api_bp.route('/indicator_file/save', methods=['POST'])
def indicator_file_save():
    """保存指标模块源码：compile 语法校验 → 快照 .versions/ → 原子写回 → 清 lru_cache。
    body: {market, freq, module, code}"""
    import time as _t
    data = _body()
    market = data.get('market', 'cn_stock')
    freq = data.get('freq', '1d')
    module = data.get('module', '')
    code = data.get('code', '')
    if not _is_name(module) or not _is_name(market) or not _is_name(freq):
        return jsonify({'error': 'invalid module/market/freq'}), 400
    p = _find_indicator_module_file(market, freq, module)
    if not p:
        return jsonify({'error': f'未找到指标模块 {module}'}), 404
    if not code.strip():
        return jsonify({'error': '源码不能为空'}), 400
    try:
        compile(code, p, 'exec')
    except SyntaxError as e:
        return jsonify({'error': f'语法错误: {e.msg} (line {e.lineno})'}), 400
    vd = os.path.join(os.path.dirname(p), '.versions')
    os.makedirs(vd, exist_ok=True)
    ts = _t.strftime('%Y%m%d_%H%M%S')
    try:
        with open(p, 'r', encoding='utf-8') as f:
            old = f.read()
        with open(os.path.join(vd, f'{module}.{ts}.py.bak'), 'w', encoding='utf-8') as f:
            f.write(old)
    except OSError:
        ts = None
    tmp = p + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        f.write(code)
    os.replace(tmp, p)
    try:
        from finhack.factor.default.indicatorEngine import indicatorEngine
        indicatorEngine.getIndicatorInfo.cache_clear()
        indicatorEngine.getIndicatorList.cache_clear()
    except Exception:
        pass
    return jsonify({'ok': True, 'snapshot': ts, 'file': p})


@api_bp.route('/indicator_module/new', methods=['POST'])
def indicator_module_new():
    """新建指标模块：脚手架 .py 落到 indicators/{market}/x{freq}/，并同步创建
    同名 indicatorlist 计算清单（写入全部 {func}_0，供 computeIndicatorBatch 直接算）。
    body: {market, freq, module, code?}"""
    from runtime.constant import INDICATORS_DIR, CONFIG_DIR
    data = _body()
    market = data.get('market', 'cn_stock')
    freq = data.get('freq', '1d')
    module = data.get('module', '')
    if data.get('code') is not None and not isinstance(data.get('code'), str):   # 【fulltest M11-06】非字符串的 code 进 .strip() → AttributeError → 500
        return jsonify({'error': 'code 须为字符串'}), 400
    code = (data.get('code') or '').strip() or (
        f'# -*- coding: utf-8 -*-\n"""\n{module} 指标模块（dashboard 新建）。\n'
        f'指标函数约定：func(df, p) → df（单 code 时序，返回需包含新列 df["<列名>"]）。\n"""\n'
        'import numpy as np\nimport pandas as pd\n\n\n'
        f'def {module}_demo(df, p):\n'
        f'    """示例指标：{(module)}_0"""\n'
        f"    df['{module}_0'] = df['close'] / df['close'].rolling(5).mean()\n"
        '    return df\n')
    if not _is_name(module) or not _is_name(market) or not _is_name(freq):
        return jsonify({'error': 'module/market/freq 仅允许字母数字下划线'}), 400
    try:
        compile(code, module, 'exec')
    except SyntaxError as e:
        return jsonify({'error': f'源码语法错误: {e.msg} (line {e.lineno})'}), 400
    mdir = os.path.join(INDICATORS_DIR, market, 'x' + freq)
    os.makedirs(mdir, exist_ok=True)
    p = os.path.join(mdir, module + '.py')
    if os.path.exists(p):
        return jsonify({'error': f'模块已存在: {p}'}), 400
    with open(p, 'w', encoding='utf-8') as f:
        f.write(code if code.endswith('\n') else code + '\n')
    # 同步 indicatorlist（计算入口清单）
    funcs = [fu['name'] for fu in _parse_module_funcs(code)]
    items = [f + '_0' if '_' not in f and f not in ('open', 'high', 'low', 'close', 'volume') else f
             for f in funcs]
    ldir = os.path.join(CONFIG_DIR, 'factorlist', 'indicatorlist', market, 'x' + freq)
    os.makedirs(ldir, exist_ok=True)
    lp = os.path.join(ldir, module)
    wrote_list = False
    if items and not os.path.exists(lp):
        with open(lp, 'w', encoding='utf-8') as f:
            f.write('\n'.join(items) + '\n')
        wrote_list = True
    return jsonify({'ok': True, 'file': p, 'indicatorlist': lp if wrote_list else None,
                    'funcs': funcs})


@api_bp.route('/run/compute_indicators', methods=['POST'])
def run_compute_indicators():
    """批量计算指标（kind='indicator'，产物即 {func}_0 因子入库）。
    body: {task_list:['basics',...], market, freq, start_date, end_date}"""
    data = _body()
    task_list = data.get('task_list') or []
    if not isinstance(task_list, list) or not task_list \
            or not all(_is_name(str(t)) for t in task_list):
        return jsonify({'error': 'task_list 需为 indicatorlist 名数组'}), 400
    from finhack.server.default.tasks import create_task
    market = str(data.get('market', 'cn_stock'))
    freq = str(data.get('freq', '1d'))

    def _run():
        from loguru import logger as _l
        from finhack.api.functional import compute_factors
        _l.info(f"[indicator] 计算 {task_list} → {market} {freq}")
        compute_factors([str(t) for t in task_list], market=market, freq=freq,
                        start_date=str(data.get('start_date', '')),
                        end_date=str(data.get('end_date', '')), kind='indicator')
        # 指标产物入因子库 → 失效 inspect 缓存让因子管理列表刷新
        _FACTOR_INSPECT_CACHE.pop((market, freq), None)
        return {'ok': True, 'task_list': task_list}

    task_id = create_task(_run)
    return jsonify({'task_id': task_id})


# ===================== 数据运维：采集(collector) / K线缓存(kline cache) =====================
# 框架的 collector（tushare 增量采集/修复）与 kline cache（缓存重建）此前只有 CLI，
# webui 数据页只能"看"不能"修" —— 本区块补动作入口（全部子进程 + 日志转发）。

def _cli_task(argv, cwd, label):
    """通用 CLI 子进程异步任务：stdout 逐行经 loguru 进任务日志抽屉。"""
    from finhack.server.default.tasks import create_task

    def _run():
        import subprocess
        from loguru import logger as _l
        _l.info(f'[{label}] {" ".join(argv)}')
        from collections import deque
        from finhack.server.default.tasks import TaskFailure
        tail = deque(maxlen=8)          # 子进程最后几行：CLI 在退出前打印的「缺什么、怎么办」就在这里（B26）
        proc = subprocess.Popen(argv, cwd=cwd, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, bufsize=1)
        for line in proc.stdout:
            line = line.rstrip()
            if line:
                _l.info(line)
                if ' - DEBUG - ' not in line and ' - INFO - ' not in line:
                    tail.append(line)
        proc.wait()
        if proc.returncode != 0:
            msg = f'{label} 子进程退出码 {proc.returncode}'
            if tail:
                msg += '\n' + '\n'.join(list(tail)[-6:])
            raise TaskFailure(msg)
        return {'ok': True, 'label': label}

    return create_task(_run)


@api_bp.route('/run/collector', methods=['POST'])
def run_collector():
    """tushare 数据采集/修复。body: {action:'run'|'fix', start_date?, end_date?, auto?}"""
    from runtime.constant import BASE_DIR
    # 【合并整理修正】run 入口的非对象 JSON 请求体：按 m1 的对赌用「返回 400」而不是 abort——
    # m1 的测试直接调用视图函数（绕过 before_request 守卫），要求视图不得抛异常。
    data = _json_silent()
    if data is None:
        data = {}
    if not isinstance(data, dict):
        return jsonify({'error': '请求体须为 JSON 对象'}), 400
    action = str(data.get('action', '') or '')
    if not action:
        return jsonify({'error': '缺少必填参数: action（run/fix/stop/count）'}), 400
    if action not in ('run', 'fix', 'stop', 'count'):
        return jsonify({'error': 'action 仅支持 run/fix/stop/count'}), 400
    if action == 'stop':
        # core CLI 未分发 stop 且项目级 stub loader 崩（finhack.library.class_loader
        # 已不存在），改进程内实现：按 /proc cmdline 匹配本项目的采集子进程发 SIGTERM。
        from finhack.server.default.tasks import create_task

        def _stop():
            from loguru import logger as _l
            pids = []
            for pid, cmd in _iter_cmdlines():
                joined = ' '.join(cmd)
                if ('finhack.core.command.finhack' in joined and 'collector' in cmd
                        and ('run' in cmd or 'fix' in cmd) and BASE_DIR in joined):
                    pids.append(int(pid))
            for p in pids:
                try:
                    os.kill(p, 15)
                    _l.info(f'[collector:stop] SIGTERM -> {p}')
                except OSError as e:
                    _l.info(f'[collector:stop] kill {p} 失败: {e}')
            _l.info(f'[collector:stop] 终止 {len(pids)} 个采集子进程' if pids
                    else '[collector:stop] 无在跑的采集子进程')
            return {'ok': True, 'stopped': pids}

        tid = create_task(_stop)
        return jsonify({'task_id': tid})
    argv = [sys.executable, '-m', 'finhack.core.command.finhack', 'collector', action,
            '--vendor=tushare', f'--project_path={BASE_DIR}']
    for k in ('start_date', 'end_date'):
        v = data.get(k)
        if v is None or v == '':
            continue
        # 【2026-12-20 全面测试】日期原样拼进 argv、无校验（列表/路径/超长串都能进来）→ 只收 YYYYMMDD
        if not (isinstance(v, str) and re.fullmatch(r'[0-9]{8}', v)):
            return jsonify({'error': f'invalid {k}（须为 YYYYMMDD）'}), 400
        argv.append(f'{k}={v}')
    if data.get('auto'):
        argv.append('auto=true')
    task_id = _cli_task(argv, BASE_DIR, f'collector:{action}')
    return jsonify({'task_id': task_id})


@api_bp.route('/run/kline_cache', methods=['POST'])
def run_kline_cache():
    """K线缓存重建。body: {market?, freq?, year?, force?}（缺省=全市场全频率）。"""
    from runtime.constant import BASE_DIR
    # 【合并整理修正】run 入口的非对象 JSON 请求体：按 m1 的对赌用「返回 400」而不是 abort——
    # m1 的测试直接调用视图函数（绕过 before_request 守卫），要求视图不得抛异常。
    data = _json_silent()
    if data is None:
        data = {}
    if not isinstance(data, dict):
        return jsonify({'error': '请求体须为 JSON 对象'}), 400
    argv = [sys.executable, '-m', 'finhack.core.command.finhack', 'kline', 'cache',
            f'--project_path={BASE_DIR}']
    for k in ('market', 'freq', 'year'):
        if data.get(k):
            v = str(data[k])
            # r2：\w 含 Unicode 字母，中文市场名能进 argv（要等子进程才报未知市场）→ 只收 ASCII
            if not re.match(r'^[A-Za-z0-9_,]+$', v):
                return jsonify({'error': f'invalid {k}'}), 400
            argv.append(f'{k}={v}')
    if data.get('force'):
        argv.append('force=true')
    task_id = _cli_task(argv, BASE_DIR, 'kline_cache')
    return jsonify({'task_id': task_id})


# ===================== M5 ML 训练工作包：滚动训练/推理日更/评估/搜索/对比/监控 =====================

@api_bp.route('/trainer/options')
def trainer_options():
    """标签与 processor 注册表（训练表单下拉数据源）。"""
    from finhack.api.functional import trainer_options as _to
    return nj(_to())


@api_bp.route('/model/evaluate')
def model_evaluate():
    """M5-F 模型评估：IC 序列/衰减/分组多空/换手。query: model_id, market?, freq?, n_quantiles?"""
    from finhack.api.functional import evaluate_model
    mid = request.args.get('model_id', '')
    if not _is_name(mid):
        return jsonify({'error': 'invalid model_id'}), 400
    try:
        nq = _int_arg('n_quantiles', 10)      # 非整数 → 400 且不回显 int() 原始异常（webui D2）；下面保留 m11 的 ≥ 2 校验
        if nq < 2:
            raise ValueError('n_quantiles 必须 ≥ 2')
        out = evaluate_model(mid, market=request.args.get('market', 'cn_stock'),
                             freq=request.args.get('freq', '1d'), n_quantiles=nq)
        return nj(out)
    except ValueError as e:          # 【2026-12-20 全面测试 F1】客户端参数错误回 400（原来一律 500）
        return jsonify({'error': str(e)[:300]}), 400
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)[:300]}), 500


@api_bp.route('/model/compare')
def model_compare():
    """M5-C3 实验对比。query: ids=a,b,c（缺省=最近 limit 条）+ limit + order_by(score_ic/created_at)"""
    from finhack.api.functional import compare_runs
    ids = [x for x in (request.args.get('ids') or '').split(',') if _is_name(x)]
    order = request.args.get('order_by', 'created_at')
    if order not in ('created_at', 'score_ic', 'rank_ic'):
        order = 'created_at'
    return nj(compare_runs(model_ids=ids or None,
                           limit=_int_arg('limit', 30), order_by=order))


@api_bp.route('/model/daily_toggle', methods=['POST'])
def model_daily_toggle():
    """M5-A 日更开关。body: {model_id, on:true/false}"""
    from finhack.api.functional import daily_toggle
    data = _body()
    mid = str(data.get('model_id', ''))
    if not _is_name(mid):
        return jsonify({'error': 'invalid model_id'}), 400
    try:
        return nj(daily_toggle(mid, bool(data.get('on', True))))
    except ValueError as e:          # 【2026-12-20 全面测试 F1】客户端参数错误回 400（原来一律 500）
        return jsonify({'error': str(e)[:300]}), 400
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)[:300]}), 500


@api_bp.route('/models/daily_status')
def models_daily_status():
    """M5-A 日更链状态：preds_daily_status.json + 在册 daily_pred 模型清单。"""
    import os as _os
    from finhack.library.db import DB
    from finhack.trainer.daily import get_daily_status
    status = get_daily_status()
    models = []
    try:
        from finhack.trainer import recorder
        recorder.ensure_tables()
        df = DB.select_to_df(
            "SELECT hash, algorithm, market, freq, daily_pred FROM auto_train "
            "WHERE daily_pred=1 ORDER BY created_at DESC LIMIT 200", 'finhack')
        if df is not None and not df.empty:
            models = df.to_dict('records')
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        models = [{'error': str(e)[:200]}]
    return nj({'status': status, 'models': models})


@api_bp.route('/model/monitor')
def model_monitor():
    """M5-H 漂移监控状态（只读最近一次结果 + 可触发即时检查 ?refresh=1）。"""
    import os as _os
    from finhack.trainer.monitor import monitor_models
    if request.args.get('refresh'):
        try:
            p = monitor_models(today=request.args.get('today') or None)
            return nj(p)
        except ValueError as e:      # 【2026-12-20 全面测试 F1】客户端参数错误回 400（原来一律 500）
            return jsonify({'error': str(e)[:300]}), 400
        except HTTPException:
            raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
        except Exception as e:
            return jsonify({'error': str(e)[:300]}), 500
    try:
        from runtime.constant import DATA_DIR
        p = _os.path.join(DATA_DIR, 'logs', 'model_monitor_status.json')
        if _os.path.exists(p):
            with open(p) as f:
                return nj(json.load(f))
        return nj({'level': 'NONE', 'note': '尚未运行监控（每日 08:35 自动 / ?refresh=1 手动）'})
    except HTTPException:
        raise   # abort 抛的 4xx 不是服务器错误：原样向上，不被下面的 except Exception 吞成 500（合并整理修正）
    except Exception as e:
        return jsonify({'error': str(e)[:300]}), 500


@api_bp.route('/run/train_rolling', methods=['POST'])
def run_train_rolling():
    """M5-B 滚动训练（异步任务）。body: factor_list, market, freq, start_date, end_date,
    label, shift, loss, train_len, valid_len, step, param, processors, model_type"""
    from finhack.api.functional import train_rolling
    from finhack.server.default.tasks import create_task
    data = _body()
    task_id = create_task(train_rolling, **data)
    return jsonify({'task_id': task_id})


@api_bp.route('/run/pred_daily', methods=['POST'])
def run_pred_daily():
    """M5-A 手动触发推理日更（异步）。body: {models?, today?, dry_run?, min_codes?}"""
    from finhack.api.functional import pred_daily
    from finhack.server.default.tasks import create_task

    def _run(**kw):
        from finhack.api.functional import pred_daily as _pd
        r = _pd(**kw)
        if r.get('results') and r.get('ok', 0) == 0 and any(
                x.get('status') == 'error' for x in r['results']):
            raise RuntimeError('pred_daily 全部失败: ' + '; '.join(
                x.get('reason', x.get('status', '')) for x in r['results'] if x.get('status') == 'error')[:300])
        return r
    data = _body()
    task_id = create_task(_run, **data)
    return jsonify({'task_id': task_id})


@api_bp.route('/run/search_hyper', methods=['POST'])
def run_search_hyper():
    """M5-G 超参搜索（异步）。body: factor_list, start/valid/end_date, label, shift, loss,
    n_trials, search_space?, processors?"""
    from finhack.api.functional import search_hyper
    from finhack.server.default.tasks import create_task
    data = _body()
    task_id = create_task(search_hyper, **data)
    return jsonify({'task_id': task_id})
