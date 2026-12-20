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
from datetime import datetime
import os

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


# ---------------------------------------------------------------- D5 / D6 / D7（2026-12-21 用户裁决：修）
def _klines(di, **over):
    """get_klines 的默认入参 = 一只正常标的、2024-01-01 ~ 01-05、不走缓存；按需覆盖。"""
    kw = dict(codes=['000001.SZ'], market='cn_stock', freq='1d',
              start_date='2024-01-01', end_date='2024-01-05', adj_type='none', use_cache=False)
    kw.update(over)
    return di.get_klines(**kw)


def _write_leak_csv(tmp_path):
    """在数据目录之外（项目根下的 outside/）放一个 8 列 K 线格式的 .csv，模拟被穿越读取的文件。"""
    outside = tmp_path / 'outside'
    outside.mkdir()
    rows = [f'2024-01-0{d} 00:00:00,LEAK,1.0,1.0,1.0,1.0,100,100' for d in (2, 3)]
    p = outside / 'leak.csv'
    p.write_text('\n'.join(rows) + '\n', encoding='utf-8')
    return p


def test_d5_codes_with_path_traversal_are_rejected(tmp_path):
    """codes 会原样拼进 codebased/<market>/<freq>/<年>/<code>.csv：带 '/' 或 '..' 的代码必须被拒绝——
    修复前把数据目录之外的 leak.csv 当行情读了出来（2 行，code 列就是那串穿越路径）。"""
    di = _di(tmp_path)
    leak = _write_leak_csv(tmp_path)
    year_dir = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024'
    code = os.path.relpath(str(leak), str(year_dir))[:-4]          # ../../../../../../outside/leak
    assert code.startswith('../') and 'outside/leak' in code
    assert leak.exists()                                           # 被读的文件确实在数据目录之外
    for bad in (code, '../leak', '..', 'a/b', 'a\\b', '/etc/passwd', ''):
        with pytest.raises(ValueError):
            _klines(di, codes=[bad])
    with pytest.raises(ValueError):
        _klines(di, codes=None)
    with pytest.raises(TypeError):
        _klines(di, codes=[123])
    with pytest.raises(ValueError):                      # codes=None 与 get_klines 同口径（空入参 = ValueError）
        di.get_quotes(None, 'cn_stock', '1d', datetime(2024, 1, 3))
    # 正常代码照常可读
    _write_daily_csv(tmp_path, 'hms')
    assert len(_klines(di)) == 3


@pytest.mark.parametrize('bad', ['../cn_stock', 'cn_stock/1d', '..', None, 123, ''])
def test_d5_market_and_freq_are_validated_everywhere(tmp_path, bad):
    """market / freq 同样拼进路径（codebased/<market>/<freq>/…、reference/<market>/…）：
    五个入口都必须清晰报错，不能静默返回空表（原来 None / 123 被吞成空表，'../x' 落到别的目录）。"""
    di = _di(tmp_path)
    _write_daily_csv(tmp_path, 'hms')
    with pytest.raises((ValueError, TypeError)):
        _klines(di, market=bad)
    with pytest.raises((ValueError, TypeError)):
        _klines(di, freq=bad)
    with pytest.raises((ValueError, TypeError)):
        di.get_quotes(['000001.SZ'], bad, '1d', datetime(2024, 1, 3))
    with pytest.raises((ValueError, TypeError)):
        di.get_quotes(['000001.SZ'], 'cn_stock', bad, datetime(2024, 1, 3))
    with pytest.raises((ValueError, TypeError)):
        di.get_stock_list(market=bad, use_cache=False)
    with pytest.raises((ValueError, TypeError)):
        di.get_trading_calendar(bad, use_cache=False)
    with pytest.raises((ValueError, TypeError)):
        di.get_adj_factors(market=bad, use_cache=False)


@pytest.mark.parametrize('over', [
    dict(start_date=''), dict(start_date='abc'), dict(start_date='2024-13-45'),
    dict(end_date=''), dict(end_date='abc'), dict(end_date='2024-02-30'),
    dict(start_date=True), dict(start_date=2024), dict(start_date=12345),
])
def test_d6_bad_arguments_raise_instead_of_empty_frame(tmp_path, over):
    """入参错了要清晰报错。修复前字符串这几例在 get_klines 的 try 里抛出、被兜底 except 吞成空 DataFrame
    （入口扫描的 SWALLOWED），调用方分不清「没数据」和「入参错了」。"""
    di = _di(tmp_path)
    _write_daily_csv(tmp_path, 'hms')
    with pytest.raises((ValueError, TypeError)):
        _klines(di, **over)


def test_d6_get_quotes_bad_freq_raises(tmp_path):
    """get_quotes 自己也有兜底 except：freq=None 修复前被吞成空表；校验必须放在它的 try 之外。"""
    di = _di(tmp_path)
    _write_daily_csv(tmp_path, 'hms')
    with pytest.raises((ValueError, TypeError)):
        di.get_quotes(['000001.SZ'], 'cn_stock', None, datetime(2024, 1, 3))


@pytest.mark.parametrize('start,end', [
    ('2024-01-02', '2024-01-03'),      # 基线写法
    ('20240102', '20240103'),          # 紧凑
    ('2024-1-2', '2024-1-3'),          # 非零填充：修复前 8 个字符被当紧凑串切坏，吞成空表
    (20240102, 20240103),              # int YYYYMMDD：修复前 len(int) 直接 TypeError
])
def test_d6_common_date_forms_all_load(tmp_path, start, end):
    """认得出的日期写法都要照常出数据（与交易日历 D2/D3 同口径），不是只会报错。"""
    di = _di(tmp_path)
    _write_daily_csv(tmp_path, 'hms')
    df = _klines(di, start_date=start, end_date=end)
    assert [str(t)[:10] for t in df.index.get_level_values('time')] == ['2024-01-02', '2024-01-03']


def _write_adj_csv(tmp_path):
    d = tmp_path / 'data' / 'market' / 'reference' / 'cn_stock'
    d.mkdir(parents=True)
    rows = ['code,date,factor'] + [f'000001.SZ,{day},1.0' for day in (20240102, 20240103, 20240104)]
    (d / 'cn_stock_adj.csv').write_text('\n'.join(rows) + '\n', encoding='utf-8')


@pytest.mark.parametrize('start,end,expect', [
    ('20240103', None, [20240103, 20240104]),
    (20240103, None, [20240103, 20240104]),            # int 下界生效（原被当成 1970 年的纳秒，等于不过滤）
    ('2024-1-3', None, [20240103, 20240104]),
    ('2024-01-03 09:30:00', None, [20240103, 20240104]),
    (None, 20240103, [20240102, 20240103]),            # 只给上界也要过滤（原来上界嵌在 if start_date 里，单独给不生效）
    (20240102, 20240103, [20240102, 20240103]),
])
def test_d7_adj_factor_date_filters_apply(tmp_path, start, end, expect):
    di = _di(tmp_path)
    _write_adj_csv(tmp_path)
    out = di.get_adj_factors(market='cn_stock', codes=None, start_date=start, end_date=end, use_cache=False)
    assert out['date'].tolist() == expect


@pytest.mark.parametrize('bad', [-1, 'abc', 2024, '2024013', True, '2024-13-45'])
def test_d7_adj_factor_bad_date_raises_clearly(tmp_path, bad):
    """认不出的日期必须清晰报错。修复前先警告、再退到「不过滤」——一个写错的日期静默返回全量因子。"""
    di = _di(tmp_path)
    _write_adj_csv(tmp_path)
    with pytest.raises(ValueError):
        di.get_adj_factors(market='cn_stock', start_date=bad, use_cache=False)
    with pytest.raises(ValueError):
        di.get_adj_factors(market='cn_stock', end_date=bad, use_cache=False)
