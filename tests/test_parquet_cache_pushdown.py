# -*- coding: utf-8 -*-
"""`DataInterface._try_load_parquet_cache` 的过滤条件下推（对赌回归，2026-12-20）。

背景：这个函数是 1m parquet 的两条入口共用的读法——>50 码的 parquet 主路径，以及 ≤50 码逐码读 CSV
「结果全空」后的兜底（全是无行情的代码，或窗口里没有行，如周末 / 节假日）。它把整年文件读进内存、
转成 pandas 之后才按时间和代码过滤：cn_stock 1m 2024 是 4.8 GB / 3.1 亿行，一次全空查询实测 18~72 秒、
峰值 38~43 GB，最后返回 0 行。

修复：读 parquet 时带上「时间窗口 + 代码集合」（finhack/library/parquet_filter.py），扫描时只物化窗口内的行；
pandas 侧原有过滤原样保留兜底；过滤条件造不出来或带过滤的读取失败 → 退回整读（这个函数对每年的读取
本来就包了「告警后 continue」，读失败会静默变成空结果——所以回退必须真的回到整读，不能把异常漏出去）。

对赌：spy「是否下推」与「物化行数」。合成文件的 bar 贴着窗口边界（00:30 / 23:30），对 8 小时的时区错位敏感。
"""
import datetime as dt
import os

import pandas as pd
import pytest

from finhack.library.data import DataInterface

CODES = ['000001.SZ', '000002.SZ', '600000.SH']
COLS = ['open', 'high', 'low', 'close', 'volume', 'amount']
BARS = ['2024-05-31 23:30', '2024-06-01 00:30', '2024-06-03 09:31', '2024-06-28 23:30', '2024-06-30 23:30',
        '2024-07-01 00:30', '2024-07-01 09:31']
IN_WINDOW = ['2024-06-01 00:30', '2024-06-03 09:31', '2024-06-28 23:30', '2024-06-30 23:30']
WINDOW = (pd.Timestamp('2024-06-01 00:00:00'), pd.Timestamp('2024-06-30 23:59:59'))
FIELDS = COLS


def _write_year(root, market, year, bars=BARS, codes=CODES, tz='+08:00', freq='1m'):
    import pyarrow as pa
    import pyarrow.parquet as pq
    n = len(bars) * len(codes)
    df = pd.DataFrame({'time': [pd.Timestamp(t) for t in bars for _ in codes] * 1, 'code': [c for _ in bars for c in codes]})
    df = df[['time', 'code']].assign(**{c: [float(i + 1) for i in range(n)] for c in COLS})   # 从 1 起：第 0 行的 0 价会被读取层当坏行丢掉（M3-15）
    df['time'] = pd.to_datetime(df['time']).dt.tz_localize(tz) if tz else pd.to_datetime(df['time'])
    path = os.path.join(root, 'kline', 'codebased', market, freq, f'{year}.parquet')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)
    return path


class _Spy:
    def __init__(self):
        self.calls = []          # [(filters, rows 或异常)]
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


@pytest.fixture
def interface(tmp_path):
    itf = DataInterface(project_path=str(tmp_path))
    yield itf
    itf.thread_pool.shutdown(wait=False)


def _load(interface, codes, window=WINDOW, market='cn_stock', year=2024):
    return interface._try_load_parquet_cache(market, '1m', window[0], window[1], list(codes), FIELDS)


def _no_pushdown(monkeypatch):
    """让过滤条件造不出来 → 产品代码退回整读（= 修前行为），用作对照基准。"""
    import finhack.library.data as data_mod
    from finhack.library.parquet_filter import KlinePushdownError

    def _boom(*a, **k):
        raise KlinePushdownError('对照：禁用下推')
    monkeypatch.setattr(data_mod, 'build_kline_filter', _boom)


def _times(df):
    return sorted({str(t)[:16] for t in df.index.get_level_values('time')})


# ---------------------------------------------------------------------------
# 对赌主断言：只物化窗口内的行，贴界的 bar 归属正确
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('tz', ['+08:00', 'Asia/Shanghai'])
def test_pushdown_reads_only_window_rows(interface, spy, tmp_path, tz):
    _write_year(interface.market_data_dir, 'cn_stock', 2024, tz=tz)
    out = _load(interface, ['000001.SZ'])

    assert len(spy.calls) == 1
    filters, rows = spy.calls[0]
    assert filters and [c[0] for c in filters[0]] == ['time', 'time', 'code']
    assert filters[0][1][1] == '<='                                   # 本函数的时间上界含端点（与 pandas 侧 <= 一致）
    assert rows == len(IN_WINDOW), f'只应物化窗口内的行（整读是 {len(BARS)} 行；偏 8 小时会丢/多贴界的 bar）: {spy.calls}'
    assert _times(out) == IN_WINDOW
    assert set(out.index.get_level_values('code')) == {'000001.SZ'}


def test_absent_codes_return_none_without_materializing_the_year(interface, spy, tmp_path):
    _write_year(interface.market_data_dir, 'cn_stock', 2024)
    out = _load(interface, ['999999.SZ'])

    assert out is None                                                  # 原契约：没有数据返回 None
    assert spy.calls[0][1] == 0, spy.calls                              # 对赌：修前这里物化整年（本文件 21 行）


# ---------------------------------------------------------------------------
# 等价：下推与否，返回值逐值相同
# ---------------------------------------------------------------------------

def test_pushdown_result_equals_whole_read_then_pandas_filter(interface, spy, tmp_path, monkeypatch):
    _write_year(interface.market_data_dir, 'cn_stock', 2024)
    got = _load(interface, CODES[:2])
    _no_pushdown(monkeypatch)
    ref = _load(interface, CODES[:2])
    assert spy.calls[1][0] is None                                      # 对照基准确实是整读
    pd.testing.assert_frame_equal(ref, got, check_exact=True)
    assert _times(got) == IN_WINDOW and len(got) == len(IN_WINDOW) * 2


def test_cross_year_reads_each_year_with_its_own_window(interface, spy, tmp_path, monkeypatch):
    _write_year(interface.market_data_dir, 'cn_stock', 2023,
                bars=['2023-12-28 23:30', '2023-12-31 23:30', '2024-01-01 00:30'] if False else
                ['2023-12-28 23:30', '2023-12-31 23:30'])
    _write_year(interface.market_data_dir, 'cn_stock', 2024, bars=['2024-01-01 00:30', '2024-01-05 09:31', '2024-01-08 00:30'])
    window = (pd.Timestamp('2023-12-29 00:00:00'), pd.Timestamp('2024-01-05 23:59:59'))
    got = _load(interface, ['000001.SZ'], window=window)
    assert len(spy.calls) == 2 and all(c[0] for c in spy.calls)          # 两个年文件各带各的窗口
    assert spy.calls[0][1] == 1 and spy.calls[1][1] == 2                 # 2023 只物化 12-31；2024 物化 01-01、01-05
    assert _times(got) == ['2023-12-31 23:30', '2024-01-01 00:30', '2024-01-05 09:31']
    _no_pushdown(monkeypatch)
    pd.testing.assert_frame_equal(_load(interface, ['000001.SZ'], window=window), got, check_exact=True)


def test_future_pushes_time_range_only_and_keeps_base_code_matching(interface, spy, tmp_path, monkeypatch):
    _write_year(interface.market_data_dir, 'cn_future', 2024, codes=['IF2603.CFX', 'IC2603.CFX'])
    got = _load(interface, ['IF2603'], market='cn_future')
    filters, rows = spy.calls[0]
    assert filters and [c[0] for c in filters[0]] == ['time', 'time']   # 期货：代码按 base code 匹配，不下推精确串
    assert rows == len(IN_WINDOW) * 2
    assert set(got.index.get_level_values('code')) == {'IF2603'}        # 代码统一成查询写法（原契约）
    _no_pushdown(monkeypatch)
    pd.testing.assert_frame_equal(_load(interface, ['IF2603'], market='cn_future'), got, check_exact=True)


def test_naive_time_column_is_supported_too(interface, spy, tmp_path):
    _write_year(interface.market_data_dir, 'cn_stock', 2024, tz=None)
    out = _load(interface, ['000001.SZ'])
    assert spy.calls[0][1] == len(IN_WINDOW) and _times(out) == IN_WINDOW


# ---------------------------------------------------------------------------
# 回退：带过滤的读取失败 → 整读，结果一致；整读也失败 → 保持原契约（告警后返回 None）
# ---------------------------------------------------------------------------

def test_filtered_read_failure_falls_back_to_whole_read(interface, spy, tmp_path, monkeypatch):
    _write_year(interface.market_data_dir, 'cn_stock', 2024)
    spy.fail_filtered = True
    got = _load(interface, ['000001.SZ'])
    assert [bool(c[0]) for c in spy.calls] == [True, False]             # 先带过滤（抛错）→ 再整读
    assert spy.calls[1][1] == len(BARS) * len(CODES)
    spy.fail_filtered = False
    spy.calls.clear()
    _no_pushdown(monkeypatch)
    pd.testing.assert_frame_equal(_load(interface, ['000001.SZ']), got, check_exact=True)


def test_unfiltered_read_failure_keeps_raising_as_before(interface, spy, tmp_path, monkeypatch):
    """对照：整年读本身失败 = 走「行情文件读不出来」策略（默认 error → 抛 UserFacingError）。
    修后回退的整年读也失败时必须还是同一条路，不能被「退回整读」分支吞掉、也不能变成别的异常。"""
    import pyarrow.parquet as pq
    from finhack.library.user_error import UserFacingError
    _write_year(interface.market_data_dir, 'cn_stock', 2024)

    def boom(*a, **k):
        raise OSError('disk gone')
    monkeypatch.setattr(pq, 'read_table', boom)
    with pytest.raises(UserFacingError):
        _load(interface, ['000001.SZ'])
    _no_pushdown(monkeypatch)
    with pytest.raises(UserFacingError):                                # 修前（整读）也是这一条
        _load(interface, ['000001.SZ'])


def test_filter_build_failure_reads_whole_year(interface, spy, tmp_path, monkeypatch):
    """过滤条件造不出来（如边界落在夏令时缺口）：整年读，结果与下推时一致。"""
    _write_year(interface.market_data_dir, 'cn_stock', 2024)
    got = _load(interface, ['000002.SZ'])
    _no_pushdown(monkeypatch)
    ref = _load(interface, ['000002.SZ'])
    assert spy.calls[1][0] is None and spy.calls[1][1] == len(BARS) * len(CODES)   # 对照 = 整读
    pd.testing.assert_frame_equal(ref, got, check_exact=True)
