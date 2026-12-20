# -*- coding: utf-8 -*-
"""全面测试班 2026-12-20（finhack-m2 · 存储与缓存）新增回归测试。

对赌：以下每条在修复前为红、修复后为绿。

- D1 日线 CSV 时间戳无时分秒（``YYYY-MM-DD``）被整文件判成「读不出来」并抛错
  （同文件的区间快跳 ``_get_cb_daterange`` 却接受该格式，两处口径不一致）。
- D2 ``get_trading_calendar`` 传 int 日期 → ``UnboundLocalError``。
- D3 ``get_trading_calendar`` 非零填充日期（``2024-1-2``）被错误解析成 ``202412`` 后静默返回空。
- D4 ``get_quotes`` / ``get_minute_prices`` 的 ``time`` 传字符串 → ``AttributeError``。
"""
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import pytest

from finhack.library.data import DataInterface, LRUCache
from finhack.library.user_error import UserFacingError


def _di(tmp_path):
    """绕过 __init__ 构造最小 DataInterface（零磁盘预加载、零后台线程池之外的资源）。"""
    di = object.__new__(DataInterface)
    di.project_path = str(tmp_path)
    di.data_dir = str(tmp_path / 'data')
    di.market_data_dir = str(tmp_path / 'data' / 'market')
    di.reference_data_dir = str(tmp_path / 'data' / 'market' / 'reference')
    di.kline_cache = LRUCache(100, 3600)
    di.factor_cache = LRUCache(100, 3600)
    di.reference_cache = LRUCache(100, 3600)
    di.calendar_cache = LRUCache(100, 3600)
    di.metadata_cache = LRUCache(10, 3600)
    di.adj_factors_cache = {}
    di.thread_pool = ThreadPoolExecutor(max_workers=2)
    di._tb_file_df_cache = OrderedDict()
    di._tb_file_df_cache_max = 4
    di._tb_index_dir = None
    di._cb_daterange_cache = {}
    return di


def _write_daily_csv(tmp_path, time_fmt):
    d = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024'
    d.mkdir(parents=True)
    lines = []
    for day, c in (('2024-01-02', 10.2), ('2024-01-03', 10.5), ('2024-01-04', 10.4)):
        t = f'{day} 00:00:00' if time_fmt == 'hms' else day
        lines.append(f'{t},000001.SZ,{c - 0.2:.3f},{c + 0.2:.3f},{c - 0.4:.3f},{c:.3f},1000,10200')
    (d / '000001.SZ.csv').write_text('\n'.join(lines) + '\n', encoding='utf-8')


KW = dict(codes=['000001.SZ'], market='cn_stock', freq='1d', start_date='2024-01-01',
          end_date='2024-01-05', adj_type='none', use_cache=False)


# ---------------------------------------------------------------- D1
@pytest.mark.parametrize('fmt', ['hms', 'date'])
def test_d1_daily_csv_timestamp_with_or_without_hms_is_readable(tmp_path, fmt):
    """采集器写出的带时分秒、以及自备/第三方导出的 ``YYYY-MM-DD`` 日线 CSV 都必须可读。"""
    di = _di(tmp_path)
    _write_daily_csv(tmp_path, fmt)
    csv = tmp_path / 'data/market/kline/codebased/cn_stock/1d/2024/000001.SZ.csv'
    assert di._get_cb_daterange(str(csv)) is not None, '前置：区间快跳认可该文件的时间格式'
    try:
        df = di.get_klines(**KW)
    except UserFacingError as e:
        pytest.fail(f'完好的日线 CSV 被判「读不出来」（D1）：{e}')
    assert len(df) == 3
    assert str(df.index.get_level_values('time').min()) == '2024-01-02 00:00:00'
    assert float(df['close'].iloc[1]) == pytest.approx(10.5)


def test_d1_truly_broken_row_is_still_rejected(tmp_path):
    """[guard] 真正的坏行（时间正常但列被截断、没有收盘价——写到一半被掐断）仍按原口径报错，不被 D1 放行。"""
    di = _di(tmp_path)
    d = tmp_path / 'data/market/kline/codebased/cn_stock/1d/2024'
    d.mkdir(parents=True)
    (d / '000001.SZ.csv').write_text('2024-01-02 00:00:00,000001.SZ,10.2,10.4,10.0\n', encoding='utf-8')
    with pytest.raises(UserFacingError):
        di.get_klines(**KW)


def test_s4_window_lower_bound_is_enforced(tmp_path, monkeypatch):
    """【变异抽查 M2 补测】请求窗口的下界必须由 get_klines 入口裁剪来保证。

    变异「入口裁剪去掉下界（只留 <= end）」原先 33 例全过：CSV / parquet 路径自己会按
    start 过滤，那些夹具的数据也都不早于 start。只有 timebased 路径不裁时间——它按日挑
    文件，日文件里早于 start 的 bar 只能靠入口裁剪去掉。
    """
    monkeypatch.setenv('DISABLE_TIMEBASED_EARLY_EXIT', '1')
    di = _di(tmp_path)
    monkeypatch.setattr(di, '_get_tb_byte_index', lambda p: None)
    for day, c in (('02', 9.9), ('03', 10.1), ('04', 10.4), ('05', 10.6)):
        d = tmp_path / 'data/market/kline/timebased/cn_stock/1d/2024/01' / day
        d.mkdir(parents=True)
        (d / 'cn_stock_kline_1d.csv').write_text(
            f'2024-01-{day} 09:30:00,000001.SZ,{c - 0.1},{c + 0.1},{c - 0.2},{c},1000,10000\n',
            encoding='utf-8')
    df = di.get_klines(codes=['000001.SZ'], market='cn_stock', freq='1d',
                       start_date='2024-01-03 12:00:00', end_date='2024-01-04 23:59:59',
                       adj_type='none', use_cache=False)
    times = [str(t)[:16] for t in df.index.get_level_values('time')]
    assert times == ['2024-01-04 09:30'], times      # 01-03 09:30 早于下界，01-05 晚于上界


def test_d8_cache_key_does_not_glue_adjacent_args(tmp_path):
    """【深测 D8】缓存键对相邻入参必须一一对应：("A|B","C") 与 ("A","B|C") 原来是同一个键。"""
    di = _di(tmp_path)
    k = di._generate_cache_key
    assert k('A|B', 'C', '1d', 'x', 'y', 'z', 'none') != k('A', 'B|C', '1d', 'x', 'y', 'z', 'none')
    assert k('a', 'b') == k('a', 'b')                # 同入参同键


# ---------------------------------------------------------------- D2 / D3
def _write_calendar(tmp_path):
    d = tmp_path / 'data' / 'market' / 'reference' / 'cn_stock'
    d.mkdir(parents=True)
    (d / 'cn_stock_calendar.csv').write_text(
        'cal_date,is_open\n20240102,1\n20240103,1\n20240104,1\n20240105,1\n20240106,0\n20240108,1\n',
        encoding='utf-8')


@pytest.mark.parametrize('start,end,expect', [
    ('2024-01-02', '2024-01-05', ['2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05']),
    ('20240102', '20240105', ['2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05']),
    (20240102, 20240105, ['2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05']),      # D2
    (20240103, None, ['2024-01-03', '2024-01-04', '2024-01-05', '2024-01-08']),            # D2
    ('2024-1-2', '2024-1-5', ['2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05']),     # D3
    ('2024-01-02', '2024-1-5', ['2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05']),   # D3
    ('2024-01-02 09:30:00', '2024-01-05 15:00:00',
     ['2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05']),
])
def test_d2_d3_calendar_accepts_common_date_forms(tmp_path, start, end, expect):
    """int / 紧凑串 / 非零填充 / 带时间的日期都解析成同一个交易日列表（周末 01-06 不出现）。"""
    di = _di(tmp_path)
    _write_calendar(tmp_path)
    days = [str(x) for x in di.get_trading_calendar('cn_stock', start, end, use_cache=False)]
    assert days == expect


@pytest.mark.parametrize('bad', ['not-a-date', '2024-13-45', '2024-02-30', '2024013'])
def test_d3_calendar_rejects_bad_dates_clearly(tmp_path, bad):
    """非法日期必须清晰报错，不能静默返回空或抛 UnboundLocalError。"""
    di = _di(tmp_path)
    _write_calendar(tmp_path)
    with pytest.raises(ValueError):
        di.get_trading_calendar('cn_stock', bad, '2024-01-05', use_cache=False)


# ---------------------------------------------------------------- D4
def test_d4_get_quotes_accepts_time_string(tmp_path):
    di = _di(tmp_path)
    _write_daily_csv(tmp_path, 'hms')
    q = di.get_quotes(['000001.SZ'], 'cn_stock', '1d', '2024-01-03 10:00:00')
    assert not q.empty and float(q.loc['000001.SZ', 'close']) == pytest.approx(10.5)
    with pytest.raises((ValueError, TypeError)):
        di.get_quotes(['000001.SZ'], 'cn_stock', '1d', 'not-a-time')


def test_d4_minute_prices_accepts_time_string():
    import finhack.trader.backtest.core.data_center as dc_mod
    dc = dc_mod.DataCenter('/tmp/dummy-project', 'cn_stock', '1m')
    try:
        assert dc.get_minute_prices(['000001.SZ'], 'cn_stock', '1m', '2024-01-03 10:00:00') == {}
        with pytest.raises((ValueError, TypeError)):
            dc.get_minute_prices(['000001.SZ'], 'cn_stock', '1m', 'not-a-time')
    finally:
        dc.close()
