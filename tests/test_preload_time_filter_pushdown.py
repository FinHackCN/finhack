# -*- coding: utf-8 -*-
"""预加载的时间范围下推（对赌回归，2026-12-20）。

背景：F11（2026-12-19）让 `DataCenter._load_year_months` 把 `code in universe` 下推给 Parquet 读取器，
单标的的整年读解决了；但只带代码条件时，几百只票的股票池仍要把「这些票的整年数据」全部物化
（500 只 × 一年 ≈ 2,800 万行）再在 pandas 里按月过滤——4 日 1m 探针里 2023 年那个文件实测 117 秒。
加上月份范围后只物化窗口内的行。

对赌用的是贴着月界的 bar（00:30 / 23:30）：
- 不带时间条件 → 次月首日 00:30 的 bar 也被物化（行数多）；
- 时间标量把 naive 当 UTC（偏 8 小时）→ 当月首日 00:30 的 bar 丢掉、次月首日 00:30 的 bar 进来。
A 股 bar 都在 09:30~15:00，对这种错位不敏感，所以这里必须用贴界的 bar。
过滤条件由 finhack/library/parquet_filter.py 构造（构造失败 → 整读，宁慢勿漏）。
"""
import datetime as dt
import os

import pandas as pd
import pytest

CODES = ['000001.SZ', '000002.SZ']
COLS = ['open', 'high', 'low', 'close', 'volume', 'amount']
BARS = ['2024-05-31 23:30', '2024-06-01 00:30', '2024-06-03 09:31', '2024-06-30 23:30',
        '2024-07-01 00:30', '2024-07-01 09:31']
IN_JUNE = ['2024-06-01 00:30', '2024-06-03 09:31', '2024-06-30 23:30']


def _frame(bars, codes=CODES):
    rows = [(pd.Timestamp(t), c) for t in bars for c in codes]
    return pd.DataFrame(rows, columns=['time', 'code']).assign(**{c: 1.0 for c in COLS})


def _write_parquet(root, market='cn_stock', bars=BARS, codes=CODES, tz='Asia/Shanghai', year=2024, freq='1m'):
    import pyarrow as pa
    import pyarrow.parquet as pq
    df = _frame(bars, codes)
    df['time'] = pd.to_datetime(df['time']).dt.tz_localize(tz) if tz else pd.to_datetime(df['time'])
    path = os.path.join(str(root), 'kline', 'codebased', market, freq, f'{year}.parquet')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)
    return path


@pytest.fixture
def spy(monkeypatch):
    """记录每次 pq.read_table 的 filters 入参与读出的行数。"""
    import pyarrow.parquet as pq
    calls = []
    orig = pq.read_table

    def read_table(*a, **k):
        t = orig(*a, **k)
        calls.append((k.get('filters'), t.num_rows))
        return t
    monkeypatch.setattr(pq, 'read_table', read_table)
    return calls


def _empty_bars():
    idx = pd.MultiIndex.from_tuples([], names=['time', 'code'])
    return pd.DataFrame({c: pd.Series(dtype='float64') for c in COLS}, index=idx)


def _month_times(dc, key):
    return sorted({str(t)[:16] for t in dc.kline_cache[key].index.get_level_values('time')})


# ---------------------------------------------------------------------------
# 对赌主断言：只物化月份范围内的行，贴着月界的 bar 归属正确
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('tz', ['Asia/Shanghai', '+08:00'])
def test_preload_pushes_month_range_and_materializes_only_window(dc_factory, spy, tmp_path, tz):
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    fake.market_data_dir = str(tmp_path)
    _write_parquet(tmp_path, tz=tz)
    dc._load_year_months('cn_stock', 2024, [(2024, 6)], ['000001.SZ'], '1m')

    assert len(spy) == 1
    filters, rows = spy[0]
    assert filters and [c[0] for c in filters[0]] == ['time', 'time', 'code']     # 时间下界 + 时间上界 + code
    assert filters[0][1][1] == '<'                                               # 上界开区间（下月 1 日 00:00 不含）
    assert rows == len(IN_JUNE), f'只应物化 6 月的行（不带时间条件是 {len(BARS)} 行；偏 8 小时会丢/多贴界的 bar）: {spy}'
    assert _month_times(dc, 'cn_stock_1m_2024-06') == IN_JUNE
    assert set(dc.kline_cache['cn_stock_1m_2024-06'].index.get_level_values('code')) == {'000001.SZ'}


def test_preload_year_end_window_excludes_next_year_first_bar(dc_factory, spy, tmp_path):
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    fake.market_data_dir = str(tmp_path)
    _write_parquet(tmp_path, bars=['2024-11-29 23:30', '2024-12-02 09:31', '2024-12-31 23:30', '2025-01-01 00:30'])
    dc._load_year_months('cn_stock', 2024, [(2024, 12)], ['000001.SZ'], '1m')

    assert spy[0][1] == 2
    assert _month_times(dc, 'cn_stock_1m_2024-12') == ['2024-12-02 09:31', '2024-12-31 23:30']


def test_preload_two_months_in_one_read(dc_factory, spy, tmp_path):
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    fake.market_data_dir = str(tmp_path)
    _write_parquet(tmp_path, bars=BARS + ['2024-04-30 23:30', '2024-05-02 09:31'])
    dc._load_year_months('cn_stock', 2024, [(2024, 6), (2024, 5)], None, '1m')      # 无 universe：只按时间过滤

    filters, rows = spy[0]
    assert filters and [c[0] for c in filters[0]] == ['time', 'time']
    assert rows == 5 * len(CODES)                                             # 8 根 bar 里 4 月末 1 根、7 月 2 根不在 [05-01, 07-01) 内
    assert _month_times(dc, 'cn_stock_1m_2024-05') == ['2024-05-02 09:31', '2024-05-31 23:30']
    assert _month_times(dc, 'cn_stock_1m_2024-06') == IN_JUNE


def test_preload_future_pushes_time_range_only(dc_factory, spy, tmp_path):
    """期货按 base code 匹配：代码条件不下推（精确串会误裁），时间条件下推。"""
    dc, fake = dc_factory(_empty_bars(), market='cn_future', freq='1m')
    fake.market_data_dir = str(tmp_path)
    _write_parquet(tmp_path, market='cn_future', codes=['IF2603.CFX', 'IC2603.CFX'])
    dc._load_year_months('cn_future', 2024, [(2024, 6)], ['IF2603'], '1m')

    filters, rows = spy[0]
    assert filters and [c[0] for c in filters[0]] == ['time', 'time']
    assert rows == len(IN_JUNE) * 2
    assert set(dc.kline_cache['cn_future_1m_2024-06'].index.get_level_values('code')) == {'IF2603'}


# ---------------------------------------------------------------------------
# 回退：过滤条件造不出来 → 整读，结果一致
# ---------------------------------------------------------------------------

def test_preload_falls_back_to_whole_read_when_filter_cannot_be_built(dc_factory, spy, tmp_path, monkeypatch):
    import finhack.trader.backtest.core.data_center as dc_mod
    from finhack.library.parquet_filter import KlinePushdownError
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    fake.market_data_dir = str(tmp_path)
    _write_parquet(tmp_path)

    def _boom(*a, **k):
        raise KlinePushdownError('时区认不出')
    monkeypatch.setattr(dc_mod, 'build_kline_filter', _boom)
    dc._load_year_months('cn_stock', 2024, [(2024, 6)], ['000001.SZ'], '1m')

    assert spy == [(None, len(BARS) * len(CODES))]                                   # 整读（pandas 侧过滤兜底）
    assert _month_times(dc, 'cn_stock_1m_2024-06') == IN_JUNE


# ---------------------------------------------------------------------------
# 旧接口 preload_monthly_data（单月加载）同款整年读，一并下推
# ---------------------------------------------------------------------------

def test_legacy_preload_monthly_data_pushes_month_range(dc_factory, spy, tmp_path):
    """旧接口的窗口是「月初前 1 天 ~ 月末 23:59:59」（1m 前移一天以捕获前一天文件里的早盘数据），下推沿用同一窗口。"""
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    fake.market_data_dir = str(tmp_path)
    _write_parquet(tmp_path)
    dc.preload_monthly_data('cn_stock', 2024, 6, ['000001.SZ'], '1m')

    filters, rows = spy[0]
    assert filters and [c[0] for c in filters[0]] == ['time', 'time', 'code']
    assert filters[0][1][1] == '<='                                               # 该接口的窗口含月末 23:59:59
    assert str(filters[0][0][2])[:10] == '2024-05-31' and filters[0][0][2].as_py().hour == 0   # 下界 = 月初前 1 天 00:00（墙上时间）
    assert rows == len(IN_JUNE) + 1, f'窗口内的行 = 5 月末 23:30 那根 + 6 月的行: {spy}'
    assert _month_times(dc, 'cn_stock_1m_2024-06') == IN_JUNE
