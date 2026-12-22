"""行情 → 基础字段入库（`finhack factor init`）。

公式类因子（alpha）依赖 open/high/low/close/volume/amount/vwap/returns 这些「基础字段」的
matrix pkl。这一步原来只存在于框架仓外的脚本里（生产日更链 update_all.sh 第 6 步调用
finhack-dev/test/setup_factors_parallel.py，项目路径写死），新项目按文档走到
`finhack factor run` 时会「全空且 exit 0」（B06）。本模块把同一件事纳入框架。

产物布局与仓外脚本逐字段一致：
    {factors}/matrix/{market}/{freq}/{year}/{code}/{field}.pkl
    每个 pkl 是一条 pd.Series（index=time）。A 股另存后复权列 *_hfq。

用法（在项目目录下）：
    finhack factor init                                   # 默认 market=cn_stock freq=1d，全部历史
    finhack factor init market=global_cryptospot          # 其它市场
    finhack factor init start_date=2024-01-01 end_date=2024-03-31    # 只算一个窗口
    finhack factor init codes=600036.SH,000001.SZ         # 只算指定标的（小范围验证用）
"""
import multiprocessing as mp
import os
import sys
import time

import numpy as np
import pandas as pd

try:
    from runtime.constant import *      # BASE_DIR 等项目内路径
except ImportError:                     # 单测/仓外脚本：需要显式传 project_path
    BASE_DIR = None

FIELDS = ['open', 'high', 'low', 'close', 'volume', 'amount', 'vwap', 'returns']
HFQ_FIELDS = ['open_hfq', 'high_hfq', 'low_hfq', 'close_hfq', 'vwap_hfq']
ADJ = 'front'                           # 与仓外脚本一致：基础字段按前复权入库，另存 *_hfq（后复权）
# A 股行情的量以「手」为单位、金额为元：金额/量 得到的是每手均价，×10 才是每股 vwap
VWAP_SCALE = {'cn_stock': 10.0, 'cn_fund': 10.0}
TIME_COLS = ['time', 'datetime', 'date', 'trade_time']
KEEP_COLS = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']

_state = {}


def default_process_num(process_num='auto'):
    """auto = min(8, max(2, 核数-2))：全量入库是 IO 型任务，不必打满整机（B23 的教训）。"""
    if str(process_num) == 'auto':
        return min(8, max(2, (os.cpu_count() or 4) - 2))
    return max(1, int(process_num))


def available_memory_gb(meminfo='/proc/meminfo'):
    """可用内存（GB）。【B126 2026-12-15】原来在 posix 上取 os.sysconf('SC_AVPHYS_PAGES')——那是 MemFree，
    不含可回收的页缓存：跑过一轮回测 / 读过一批 pkl 的机器 MemFree 只剩十几 GB、MemAvailable 有七八十 GB，
    auto 被压到 1～2 个进程。现在：Linux 读 /proc/meminfo 的 MemAvailable；读不到（非 Linux）用 psutil；
    都不行再退回 sysconf；都取不到返回 None（调用方不按内存封顶）。"""
    try:
        with open(meminfo) as fh:
            for line in fh:
                if line.startswith('MemAvailable:'):
                    return int(line.split()[1]) / 2 ** 20        # kB → GiB
    except (OSError, ValueError, IndexError):
        pass
    try:
        import psutil
        return psutil.virtual_memory().available / 2 ** 30
    except Exception:
        pass
    try:
        if os.name == 'posix' and hasattr(os, 'sysconf'):
            return os.sysconf('SC_AVPHYS_PAGES') * os.sysconf('SC_PAGE_SIZE') / 2 ** 30
    except Exception:
        return None
    return None


def auto_process_num(per_proc_gb=2.0, cap=8):
    """factor run / factor alpha 的 process_num=auto 统一口径（【走查 B23 2026-12-14】）：
    default_process_num 给出 2～8，再按「可用内存 ÷ 每个进程预估占用」封顶，至少 1 个。
    原来指标 / alpha 引擎各取「核数 - 1」（32 核 = 31 个进程、每个都装一份全市场帧），内存峰值无人约束。
    可用内存取 available_memory_gb（MemAvailable，见 B126）。"""
    n = default_process_num('auto')
    avail_gb = available_memory_gb()
    if avail_gb is not None:
        n = min(n, max(1, int(avail_gb // float(per_proc_gb))))
    return max(1, min(int(cap), n))


def embellish(di, df, market, freq):
    """给一份原始行情（索引 time, code；列 open / high / low / close / volume / amount）加上 vwap、复权、*_hfq、returns。

    基础字段的口径只在这里定义一次：`finhack factor init` 与 `factor run` 的基础字段组（模板 indicators/_common/x1d/mix_ohlcv.py）
    都调它。【2026-12-12 走查 B57】原来两处各写一份——factor init 写前复权，基础字段组写原始价；加载字段 close 时
    「有 close.pkl 读它、没有就读 close_0.pkl」，于是同一个字段在「做过 factor init」和「只跑过 factor run」的项目里口径不一样。
    有复权因子的市场（市场配置里的 adj）价格按前复权（ADJ），A 股另存后复权列 *_hfq；没有复权因子的市场保持原始价。
    返回的列 = FIELDS + HFQ_FIELDS 里存在的那些。"""
    if 'amount' in df.columns and 'volume' in df.columns:
        df['vwap'] = df['amount'] / df['volume'].replace(0, np.nan) * VWAP_SCALE.get(market, 1.0)
    if ADJ != 'none' and 'close' in df.columns:
        raw = df.copy()
        # 【B66】标的多的帧走整表版（算法相同；全市场从 7 分钟到几十秒），没有这个方法、或标的很少（factor init 是一只一只算的）就走逐标的版
        _fast = getattr(di, '_apply_adjustment_fast', None)
        _adj = (_fast if (_fast is not None and df.index.get_level_values('code').nunique() >= 30) else di._apply_adjustment)
        df = _adj(df, market, ADJ)
        if market in ('cn_stock', 'cn_fund'):
            hfq = _adj(raw, market, 'back')
            for c in ('open', 'high', 'low', 'close', 'vwap'):
                if c in hfq.columns:
                    df[f'{c}_hfq'] = hfq[c]
    if 'close' in df.columns:
        df['returns'] = df.groupby('code')['close'].pct_change()
    return df[[c for c in FIELDS + HFQ_FIELDS if c in df.columns]]


def build_base_fields(di, code, market, freq, start_date, end_date):
    """单只标的：取行情 → 算 vwap/复权/returns → 返回 (code, status, rows)。

    status: 'ok' | 'empty' | 'err:<类型>:<信息>'。任何异常都转成状态串，不让一个标的拖垮整批。
    """
    try:
        kl = di.get_klines(codes=code, market=market, freq=freq,
                           start_date=start_date, end_date=end_date)
        if kl is None or kl.empty:
            return (code, 'empty')
        if not isinstance(kl.index, pd.RangeIndex):
            kl = kl.reset_index()
        else:
            kl = kl.copy()
        tcol = next((c for c in TIME_COLS if c in kl.columns), None)
        if tcol is None and 'index' in kl.columns:
            tcol = 'index'
        if tcol is None:
            kl = kl.reset_index(names='time')
            tcol = 'time'
        kl = kl.rename(columns={tcol: 'time'})
        kl['time'] = pd.to_datetime(kl['time'])
        kl['code'] = code
        keep = [c for c in KEEP_COLS if c in kl.columns]
        df = kl[keep].set_index(['time', 'code']).sort_index().astype(float)
        if df.index.duplicated().any():
            df = df[~df.index.duplicated(keep='last')]
        df = embellish(di, df, market, freq)
        cols = list(df.columns)
        di.save_factors(df[cols], cols, market=market, freq=freq, factor_type='matrix')
        return (code, 'ok', len(df))
    except Exception as e:  # noqa: BLE001
        return (code, f'err:{type(e).__name__}:{e}')


def _init_worker(project_path, market, freq, start_date, end_date):
    from finhack.library.data import DataInterface
    _state['di'] = DataInterface(project_path=project_path)
    _state['ctx'] = (market, freq, start_date, end_date)


def _process_worker(code):
    di = _state['di']
    market, freq, start_date, end_date = _state['ctx']
    return build_base_fields(di, code, market, freq, start_date, end_date)


def _kline_layout(market_data_dir, market, freq):
    """行情目录概况（【v19】）：{'codebased': bool, 'timebased': bool, 'years': [年份…], 'codes': set | None}。

    codebased 两种布局都认：年份目录下的每标的文件（{年}/{代码}.csv）、年分片（{年}.parquet）；
    timebased：{年}/{月}/{日}/ 下的日文件。codes 是 codebased 里出现过的标的（年分片读不出 code 列时为 None = 不知道）。
    """
    import os as _os
    out = {'codebased': False, 'timebased': False, 'years': [], 'codes': None}
    kb = _os.path.join(str(market_data_dir), 'kline', 'codebased', str(market), str(freq))
    have = set()
    if _os.path.isdir(kb):
        for name in _os.listdir(kb):
            p = _os.path.join(kb, name)
            if name.isdigit() and _os.path.isdir(p):
                files = [f for f in _os.listdir(p) if f.endswith(('.csv', '.parquet'))]
                if files:
                    out['codebased'] = True
                    out['years'].append(name)
                    have.update(f.rsplit('.', 1)[0] for f in files)
            elif len(name) == 12 and name[:4].isdigit() and name.endswith('.parquet'):   # {YYYY}.parquet

                out['codebased'] = True
                out['years'].append(name[:4])
                if have is not None:                             # 已有一个分片读不出 code 列 → 整体按「不知道」处理
                    try:
                        import pandas as _pd
                        have.update(str(c) for c in _pd.read_parquet(p, columns=['code'])['code'].unique())
                    except Exception:
                        have = None                               # 读不出 code 列：不知道有哪些标的
    out['codes'] = None if have is None else have
    tb = _os.path.join(str(market_data_dir), 'kline', 'timebased', str(market), str(freq))
    if _os.path.isdir(tb):
        ys = [n for n in _os.listdir(tb) if n.isdigit() and _os.path.isdir(_os.path.join(tb, n))]
        if ys:
            out['timebased'] = True
            out['years'].extend(ys)
    out['years'] = sorted(set(out['years']))
    return out


NO_KLINE_HINT = ('【finhack】factor init 没有开始：data/market/kline/ 下没有 {market}/{freq} 的行情文件'
                 '（codebased / timebased 两个目录都是空的）。\n'
                 '  最省事：finhack demo init（仓库自带的演示数据包，100 只 A 股 + 8 个指数 2019～2025；零网络、不用 token）；\n'
                 '  自己采：finhack collector run --vendor=akshare limit=50（免费；有 token 用 --vendor=tushare）；\n'
                 '  已有行情文件就直接拷到 data/market/kline/（格式见 docs/数据格式.md），再重跑 finhack factor init')


def _codes_without_klines(market_data_dir, market, freq, codes):
    """返回 codes 里在 codebased/{market}/{freq}/ 下没有行情文件的标的（两种布局：年份目录 / 年分片 parquet）。

    目录不存在（timebased 布局 / 还没采过行情）、一个文件都没有、或年分片读不出 code 列时返回 []——不过滤。
    """
    layout = _kline_layout(market_data_dir, market, freq)
    have = layout['codes']
    if not have:
        return []
    return [c for c in codes if c not in have]


def init_base_fields(market, freq='1d', start_date=None, end_date=None, code_list=None,
                     process_num='auto', project_path=None, log=print):
    """把一个市场（或指定标的）的行情转成基础字段 pkl。

    返回 {'ok','empty','err','rows','seconds','errors'(前 20 条),'codes'(处理的标的数),'processes'}。
    标的列表为空时直接返回（ok=0），由调用方决定退出码。
    """
    project_path = project_path or BASE_DIR
    if not project_path:
        raise ValueError("未指定 project_path 且当前不在项目目录下（runtime 不可用）")
    project_path = os.path.realpath(project_path)
    from finhack.library.data import DataInterface

    di0 = DataInterface(project_path=project_path)
    bad = [name for name in ('project_path', 'data_dir', 'market_data_dir', 'factors_data_dir')
           if not str(getattr(di0, name, '')).startswith(project_path)]
    if bad:
        raise ValueError(f"数据目录不在项目内（{bad}），已中止以免写到别处")
    layout = _kline_layout(di0.market_data_dir, market, freq)
    if not layout['codebased'] and not layout['timebased']:
        # 【v19 2026-12-16】一行行情都没有时原来照常把股票列表里的几千只逐只逐年跑一遍：24 万行「读取…失败 /
        # 文件不存在」、几十秒、最后一行「ok=0 err=0 empty=5582」+ 退出码 3——没说该怎么办。现在开工前就看一眼目录。
        hint = NO_KLINE_HINT.format(market=market, freq=freq)
        log(hint)
        return {'ok': 0, 'empty': 0, 'err': 0, 'rows': 0, 'seconds': 0.0, 'errors': [], 'codes': 0,
                'processes': 0, 'hint': hint}
    # 【v19】不带 start_date = 全部历史。原来「不限」实际只入库 2024 年起（DataInterface.get_klines 的缺省起点写死
    # 2024-01-01）：100 只 × 2019～2025 的行情只入库 2024、2025 两年（48,450 行），README 的第 3 步因此对不上第 4 步。
    # 现在从行情里最早的年份开始；header 里写明。
    start_note = ''
    if not start_date:
        y0 = layout['years'][0] if layout['years'] else ''
        start_date = f'{y0}0101' if y0 else '19900101'
        start_note = f'（{y0} 是行情里最早的年份；不写 start_date = 全部历史）' if y0 else ''
    if code_list:
        codes = [str(c) for c in code_list]
    else:
        lst = di0.get_stock_list(market=market, use_cache=False)
        if lst is None or lst.empty:
            log(f"【finhack】取不到 {market} 的标的列表：请先采集/拷入行情到 data/market/kline/，"
                f"并确认 data/market/list/ 下有该市场的标的清单")
            return {'ok': 0, 'empty': 0, 'err': 0, 'rows': 0, 'seconds': 0.0, 'errors': [],
                    'codes': 0, 'processes': 0}
        codes = lst['code'].tolist()
        # 【B145 2026-12-15】股票列表是全市场的、但只有部分标的有行情文件时（`collector run --vendor=akshare limit=50`
        # 之后直接 factor init），没行情的 5,000 多只会逐只逐年地「读取…失败: No such file」，两万多行噪音、白占进程。
        # 现在先按「任一年份目录里有该标的的行情文件」过滤，结束时一句汇总。一个文件都没有时不过滤（保留原来的报错路径）。
        missing = _codes_without_klines(di0.market_data_dir, market, freq, codes)
        if missing and len(missing) < len(codes):
            drop = set(missing)
            codes = [c for c in codes if c not in drop]
            log(f"[factor init] 股票列表 {len(codes) + len(missing)} 只，其中 {len(missing)} 只在 "
                f"data/market/kline/codebased/{market}/{freq}/ 下没有任何行情文件，已跳过 "
                f"（要算它们先把行情采 / 拷进来）")
        elif missing and len(missing) == len(codes) and len(codes) > 0:
            # 【v19】列表里的标的一个都没有行情文件（年分片 parquet 读不出 code 列时不会走到这里）：
            # 等于「没有这个市场的行情」，不再逐只去跑
            hint = NO_KLINE_HINT.format(market=market, freq=freq)
            log(hint)
            return {'ok': 0, 'empty': 0, 'err': 0, 'rows': 0, 'seconds': 0.0, 'errors': [], 'codes': 0,
                    'processes': 0, 'hint': hint}

    nproc = default_process_num(process_num)
    log(f"[factor init] project={project_path}")
    log(f"[factor init] {market}/{freq}: {len(codes)} 个标的, "
        f"start_date={start_date or '不限'}{start_note} end_date={end_date or '不限'}, {nproc} 进程")
    t0 = time.time()
    ok = empty = err = rows = 0
    errors = []
    ctx = mp.get_context('spawn')
    with ctx.Pool(nproc, initializer=_init_worker,
                  initargs=(project_path, market, freq, start_date, end_date),
                  maxtasksperchild=50) as pool:
        for i, r in enumerate(pool.imap_unordered(_process_worker, codes, chunksize=8)):
            code, st = r[0], r[1]
            if st == 'ok':
                ok += 1
                rows += r[2] if len(r) > 2 else 0
            elif st == 'empty':
                empty += 1
            else:
                err += 1
                errors.append((code, st))
            if (i + 1) % 100 == 0:
                log(f"  进度 {i + 1}/{len(codes)} ok={ok} err={err} empty={empty} ({time.time() - t0:.0f}s)")
    secs = time.time() - t0
    log(f"[factor init] 完成: {market}/{freq} ok={ok} err={err} empty={empty} rows={rows} 耗时 {secs:.0f}s")
    for c, s in errors[:20]:
        log(f"  ERR {c}: {s}")
    return {'ok': ok, 'empty': empty, 'err': err, 'rows': rows, 'seconds': secs,
            'errors': errors, 'codes': len(codes), 'processes': nproc}


if __name__ == '__main__':
    # python -m finhack.factor.default.baseFields <market> [freq] [start_date] [end_date]
    argv = sys.argv[1:]
    res = init_base_fields(*(argv[:1] or ['cn_stock']), **(
        {'freq': argv[1]} if len(argv) > 1 else {}),
        **({'start_date': argv[2]} if len(argv) > 2 else {}),
        **({'end_date': argv[3]} if len(argv) > 3 else {}))
    sys.exit(0 if res['err'] == 0 and res['ok'] > 0 else (3 if res['ok'] == 0 else 1))
