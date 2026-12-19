# -*- coding: utf-8 -*-
"""预加载的代码过滤下推（F11 对赌回归，2026-12-19）。

背景：`DataCenter._load_year_months` 把 codebased 整年 parquet 全量 `pq.read_table` → `to_pandas`
之后才在 pandas 侧按时间/代码过滤。cn_stock 1m 2024 是 4.5 GB / 332 组 / 3.1 亿行，row group 的
code min/max 统计覆盖几乎整个代码空间（按统计裁剪命中 331/332 组）——按 row group 裁不掉；
单标的 3 日窗口也要把整年全市场读进内存（verify v13a 实测 RSS 30 GB+ 仍在涨，为保共享机器
手动终止）。

修复：把 `code in universe` 下推给 Parquet 读取器（`pq.read_table(filters=...)`，扫描时只保留
命中行；单标的实测 0.2s / 峰值 RSS 0.36 GB）。无 universe / 期货（按 base code 匹配，精确串会
误裁）不过滤；过滤下推被文件拒掉时退回整读（宁慢勿漏）；pandas 侧的时间/代码过滤原样保留兜底。

对赌：spying「读出来的行数」与「是否下推」——修前整文件物化（本合成文件 960 行）且无 filters；
修后只物化命中行（240 行）且 filters 带 code in 谓词。
合成 parquet 结构仿生产：4 只代码 × 240 根 1m bar（120 根在 5 月、120 根在 6 月），时间带 +08:00 时区。

【2026-12-20 补充】下推条件里现在还带月份范围（只带代码条件时，几百只票的股票池仍要物化「这些票的整年数据」；
见 tests/test_preload_time_filter_pushdown.py）。这里加载的是 5、6 两个月，文件里的 bar 全在窗口内，
所以「物化行数 = 命中行」的断言不变，只是期望的 filters 多了时间上界 / 下界两个子句（_expected_filter）。
"""
import datetime as dt
import os

import pandas as pd
import pytest

CODES = ['000001.SZ', '000002.SZ', '600000.SH', '600519.SH']
PER_CODE = 240                      # 120 根在 5 月、120 根在 6 月
TOTAL = PER_CODE * len(CODES)       # 960
COLS = ['open', 'high', 'low', 'close', 'volume', 'amount']


def _empty_bars():
    idx = pd.MultiIndex.from_tuples([], names=['time', 'code'])
    return pd.DataFrame({c: pd.Series(dtype='float64') for c in COLS}, index=idx)


def _year_frame(codes=CODES):
    frames = []
    for code in codes:
        t0 = pd.Timestamp('2024-05-01 09:31', tz='Asia/Shanghai')
        t1 = pd.Timestamp('2024-06-03 09:31', tz='Asia/Shanghai')
        times = [t0 + pd.Timedelta(minutes=i) for i in range(PER_CODE // 2)] + \
                [t1 + pd.Timedelta(minutes=i) for i in range(PER_CODE // 2)]
        frames.append(pd.DataFrame({'time': times, 'code': code, **{c: 1.0 for c in COLS}}))
    return pd.concat(frames, ignore_index=True)


def _write_parquet(root, market, codes=CODES):
    import pyarrow as pa
    import pyarrow.parquet as pq
    path = os.path.join(str(root), 'kline', 'codebased', market, '1m', '2024.parquet')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.Table.from_pandas(_year_frame(codes), preserve_index=False), path,
                   row_group_size=PER_CODE)
    return path


class _Spy:
    """记录每次 pq.read_table 的 filters 入参与读出的行数。"""

    def __init__(self):
        self.calls = []      # [(filters, rows)]；读取抛错时 rows 为异常对象
        self.fail_filtered = False


@pytest.fixture
def spy(monkeypatch):
    import pyarrow.parquet as pq
    s = _Spy()
    orig = pq.read_table

    def read_table(*a, **k):
        filters = k.get('filters')
        if s.fail_filtered and filters:
            s.calls.append((filters, ValueError('filtered read unsupported')))
            raise ValueError('filtered read unsupported')
        t = orig(*a, **k)
        s.calls.append((filters, t.num_rows))
        return t
    monkeypatch.setattr(pq, 'read_table', read_table)
    return s


def _load(dc, fake, root, market, universe):
    fake.market_data_dir = str(root)
    path = os.path.join(str(root), 'kline', 'codebased', market, '1m', '2024.parquet')
    if not os.path.exists(path):                 # 用例未自带合成文件时写默认 4 只代码的
        _write_parquet(root, market)
    dc._load_year_months(market, 2024, [(2024, 6), (2024, 5)], universe, '1m')


def _expected_filter(root, market, codes):
    """期望的下推条件：月份范围 [2024-05-01, 2024-07-01) + code in (...)（时间标量按文件 time 列的类型与时区构造）。"""
    import pyarrow.parquet as pq
    from finhack.library.parquet_filter import time_scalar
    path = os.path.join(str(root), 'kline', 'codebased', market, '1m', '2024.parquet')
    ttype = pq.read_schema(path).field('time').type
    conj = [('time', '>=', time_scalar(ttype, dt.datetime(2024, 5, 1))),
            ('time', '<', time_scalar(ttype, dt.datetime(2024, 7, 1)))]
    if codes:
        conj.append(('code', 'in', sorted(set(codes))))
    return [conj]


# ---------------------------------------------------------------------------
# 对赌主断言：单标的只读出命中行，且过滤确实下推
# ---------------------------------------------------------------------------

def test_preload_pushes_code_filter_down(dc_factory, spy, tmp_path):
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    _load(dc, fake, tmp_path, 'cn_stock', ['000002.SZ'])

    assert len(spy.calls) == 1
    filters, rows = spy.calls[0]
    assert filters == _expected_filter(tmp_path, 'cn_stock', ['000002.SZ'])
    assert rows == PER_CODE, f'物化行数应止于命中行: {spy.calls}'
    may = dc.kline_cache['cn_stock_1m_2024-05']
    jun = dc.kline_cache['cn_stock_1m_2024-06']
    assert len(may) == len(jun) == PER_CODE // 2
    assert set(may.index.get_level_values('code')) == {'000002.SZ'}
    assert may.index.get_level_values('time').tz is None                # 时区剥离保持原契约


def test_preload_multi_code_filter_is_sorted_and_deduped(dc_factory, spy, tmp_path):
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    _load(dc, fake, tmp_path, 'cn_stock', ['600519.SH', '000002.SZ', '000002.SZ'])

    filters, rows = spy.calls[0]
    assert filters == _expected_filter(tmp_path, 'cn_stock', ['600519.SH', '000002.SZ', '000002.SZ'])
    assert rows == PER_CODE * 2
    assert set(dc.kline_cache['cn_stock_1m_2024-06'].index.get_level_values('code')) == {'000002.SZ', '600519.SH'}


def test_preload_absent_code_reads_empty_and_marks_loaded(dc_factory, spy, tmp_path):
    """universe 代码不在文件里：读出 0 行，月份照样标记已加载（避免反复扫描）。"""
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    _load(dc, fake, tmp_path, 'cn_stock', ['999999.SZ'])

    assert spy.calls[0][0] == _expected_filter(tmp_path, 'cn_stock', ['999999.SZ'])
    assert spy.calls[0][1] == 0, spy.calls
    assert dc.preloaded_months['cn_stock']['2024-05']
    assert dc.preloaded_months['cn_stock']['2024-06']


# ---------------------------------------------------------------------------
# 不过滤 / 退回整读的情形（对照）
# ---------------------------------------------------------------------------

def test_preload_full_market_reads_whole_file_without_code_filter(dc_factory, spy, tmp_path):
    """无 universe：不按代码过滤（文件里的 bar 全在加载的月份范围内 → 整文件的行都会物化）。"""
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    _load(dc, fake, tmp_path, 'cn_stock', None)

    assert spy.calls == [(_expected_filter(tmp_path, 'cn_stock', None), TOTAL)]
    assert set(dc.kline_cache['cn_stock_1m_2024-05'].index.get_level_values('code')) == set(CODES)


def test_preload_future_keeps_base_code_matching_without_code_filter(dc_factory, spy, tmp_path):
    """期货按 base code 匹配（universe 'IF2603' ↔ 文件 'IF2603.CFX'）：代码条件不下推，只下推月份范围，base 匹配照常。"""
    _write_parquet(tmp_path, 'cn_future', codes=['IF2603.CFX', 'IC2603.CFX'])
    dc, fake = dc_factory(_empty_bars(), market='cn_future', freq='1m')
    _load(dc, fake, tmp_path, 'cn_future', ['IF2603'])

    assert spy.calls == [(_expected_filter(tmp_path, 'cn_future', None), PER_CODE * 2)]
    cached = dc.kline_cache['cn_future_1m_2024-06']
    assert set(cached.index.get_level_values('code')) == {'IF2603'}     # 统一成 universe 写法
    assert len(cached) == PER_CODE // 2


def test_preload_filtered_read_failure_falls_back_to_whole_read(dc_factory, spy, tmp_path):
    """过滤下推被文件拒掉：退回整读，缓存内容与整读后过滤一致。"""
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    spy.fail_filtered = True
    _load(dc, fake, tmp_path, 'cn_stock', ['000002.SZ'])

    assert spy.calls[0][0] == _expected_filter(tmp_path, 'cn_stock', ['000002.SZ'])   # 先带过滤（抛错）→ 再整读
    assert spy.calls[1] == (None, TOTAL)
    assert set(dc.kline_cache['cn_stock_1m_2024-05'].index.get_level_values('code')) == {'000002.SZ'}


def test_filter_failure_without_universe_is_not_swallowed(dc_factory, spy, tmp_path):
    """对照：退回后的整读若也失败，异常原样上抛（不被「退回整读」分支吞掉）。"""
    import pyarrow.parquet as pq
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    fake.market_data_dir = str(tmp_path)
    _write_parquet(tmp_path, 'cn_stock')

    def boom(*a, **k):
        raise RuntimeError('disk gone')
    spy.fail_filtered = True
    spy.calls.clear()
    monkey = pytest.MonkeyPatch()
    monkey.setattr(pq, 'read_table', boom)
    try:
        with pytest.raises(RuntimeError):
            dc._load_year_months('cn_stock', 2024, [(2024, 6)], None, '1m')
    finally:
        monkey.undo()
