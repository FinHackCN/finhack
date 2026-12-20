# -*- coding: utf-8 -*-
"""全面测试 M6（2026-12-20，代码负责会话）找到的回归：parquet 过滤下推对 ndarray / Index / Series 形式的代码集合。

背景：`get_klines` 只把单个字符串包成 list，numpy 数组 / pandas Index / Series 原样往下传
（策略里 `df['code'].unique()`、`.values`、`.index` 都会给出这类容器）。12-20 的过滤下推之前，
parquet 路径在 pandas 侧按 `isin` 过滤，这些容器都正常；下推之后 `build_kline_filter` 里 `if codes:`
对多元素容器抛 ValueError，而 `_try_load_parquet_cache` / `_read_year_parquet` 只接 KlinePushdownError，
外层「按年告警后 continue」把它吞掉——那一年被静默跳过、返回空帧：策略看到的是「没有行情」，不是报错。

对赌：同一份合成年份文件，codes 用 list / tuple / ndarray / Index / Series / 生成器 读出的帧必须相同，
且确实走了下推；裸字符串按「一个代码」处理而不是拆成单字符。
"""
import os

import numpy as np
import pandas as pd
import pytest

from finhack.library.data import DataInterface
from finhack.library.parquet_filter import build_kline_filter

CODES = ['000001.SZ', '000002.SZ', '600000.SH']
OTHER = ['300001.SZ', '300002.SZ']
COLS = ['open', 'high', 'low', 'close', 'volume', 'amount']
BARS = ['2024-05-31 23:30', '2024-06-03 09:31', '2024-06-28 23:30', '2024-07-01 00:30']
WINDOW = (pd.Timestamp('2024-06-01 00:00:00'), pd.Timestamp('2024-06-30 23:59:59'))


def _write_year(root, market='cn_stock', freq='1m', year=2024, tz='+08:00'):
    """按年份写一个小的 K 线 parquet（time 带时区，行序打乱）：CODES + OTHER 各 4 根 bar。"""
    import pyarrow as pa
    import pyarrow.parquet as pq
    all_codes = CODES + OTHER
    rows = [(t, c) for t in BARS for c in all_codes]
    rng = np.random.default_rng(20261220)
    rng.shuffle(rows)
    n = len(rows)
    df = pd.DataFrame({'time': [r[0] for r in rows], 'code': [r[1] for r in rows]})
    vals = [float(i + 1) for i in range(n)]
    for c in COLS:
        df[c] = vals
    df['time'] = pd.to_datetime(df['time']).dt.tz_localize(tz) if tz else pd.to_datetime(df['time'])
    path = os.path.join(root, 'kline', 'codebased', market, freq, f'{year}.parquet')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)
    return path


@pytest.fixture
def itf(tmp_path):
    interface = DataInterface(project_path=str(tmp_path))
    _write_year(interface.market_data_dir)          # 年份文件在 <project>/data/market/kline/codebased/…
    yield interface
    interface.thread_pool.shutdown(wait=False)


def _containers():
    """codes 的各种容器形态：list / tuple / ndarray / Index / Series / 生成器 / set。"""
    return [
        pytest.param(lambda: list(CODES), id='list'),
        pytest.param(lambda: tuple(CODES), id='tuple'),
        pytest.param(lambda: np.array(CODES), id='ndarray'),
        pytest.param(lambda: np.array(CODES, dtype=object), id='ndarray-object'),
        pytest.param(lambda: pd.Index(CODES), id='Index'),
        pytest.param(lambda: pd.Series(CODES), id='Series'),
        pytest.param(lambda: (c for c in CODES), id='generator'),
        pytest.param(lambda: set(CODES), id='set'),
    ]


@pytest.mark.parametrize('make', _containers())
def test_build_kline_filter_accepts_any_iterable(tmp_path, make):
    """过滤条件：任何可迭代的代码集合都应等价于 list 形式（同一条 code 子句，不抛别的异常）。"""
    path = _write_year(tmp_path)
    expect = build_kline_filter(path, None, None, list(CODES))
    got = build_kline_filter(path, None, None, make())
    assert got == expect
    assert got[0][-1] == ('code', 'in', sorted(CODES))


def test_build_kline_filter_bare_string_is_one_code(tmp_path):
    """裸字符串是「一个代码」，不是一组单字符。"""
    path = _write_year(tmp_path)
    got = build_kline_filter(path, None, None, '600000.SH')
    assert got == [[('code', 'in', ['600000.SH'])]]


def test_build_kline_filter_non_iterable_scalar_is_one_code(tmp_path):
    """不可迭代的标量（如整数代码）同样按一个代码处理，不当成「不过滤」。"""
    path = _write_year(tmp_path)
    got = build_kline_filter(path, None, None, 600000)
    assert got == [[('code', 'in', ['600000'])]]


@pytest.mark.parametrize('make', _containers())
def test_try_load_parquet_cache_same_frame_for_containers(itf, make):
    """读出来的帧：容器形态与 list 形态逐位相同（修前：那一年被静默跳过，返回空帧）。"""
    ref = itf._try_load_parquet_cache('cn_stock', '1m', WINDOW[0], WINDOW[1], list(CODES), COLS)
    assert len(ref) == 2 * len(CODES)                       # 06-03 09:31、06-28 23:30 两根 bar × 3 个代码
    got = itf._try_load_parquet_cache('cn_stock', '1m', WINDOW[0], WINDOW[1], make(), COLS)
    pd.testing.assert_frame_equal(got, ref)


def test_try_load_parquet_cache_container_result_is_complete(itf):
    """ndarray 形态读出的帧：行数、索引、数值都与合成文件里窗口内的行一致（不是空、也不是少代码）。"""
    got = itf._try_load_parquet_cache('cn_stock', '1m', WINDOW[0], WINDOW[1], pd.Index(CODES), COLS)
    assert sorted(set(got.index.get_level_values('code'))) == sorted(CODES)
    # 本方法返回的 time 是去掉时区的墙钟时间（与修前一致）
    assert sorted(set(got.index.get_level_values('time'))) == sorted(
        pd.Timestamp(t) for t in ('2024-06-03 09:31', '2024-06-28 23:30'))


def test_get_klines_public_entry_accepts_container_codes(itf):
    """公开入口 get_klines：容器形态与 list 形态结果相同（1m、≤50 码：CSV 全空后走 parquet 兜底）。"""
    kw = dict(market='cn_stock', freq='1m', start_date='2024-06-01', end_date='2024-06-30',
              adj_type='none', use_cache=False)
    ref = itf.get_klines(list(CODES), **kw)
    assert len(ref) == 2 * len(CODES)
    for make in (lambda: np.array(CODES), lambda: pd.Index(CODES), lambda: pd.Series(CODES),
                 lambda: (c for c in CODES)):
        pd.testing.assert_frame_equal(itf.get_klines(make(), **kw), ref)


# ---------------------------------------------------------------------------
# 复权整表版：float32 价格列不能被提升成 float64（与逐标的版逐位等价）
# ---------------------------------------------------------------------------
_ADJ_DAYS = pd.bdate_range('2024-01-02', periods=20)


def _adj_bars(n_codes, dtype):
    codes = [f'{600000 + i}.SH' for i in range(n_codes)]
    idx = pd.MultiIndex.from_product([_ADJ_DAYS, codes], names=['time', 'code'])
    close = pd.Series(np.linspace(10.0, 10.0 + n_codes, len(idx)), index=idx)
    df = pd.DataFrame({'open': close, 'high': close + 1, 'low': close - 1, 'close': close, 'volume': 1000.0})
    return df.astype({c: dtype for c in ('open', 'high', 'low', 'close')}), codes


def _adj_factors_for(codes, change_on=_ADJ_DAYS[10]):
    all_codes = list(codes)

    def get_adj_factors(market=None, codes=None, start_date=None, end_date=None, use_cache=True):
        # 整表版用 codes=None 取「本次查询涉及的全部代码」。上一版夹具在这里对 None 迭代抛 TypeError，
        # 整表版内部回退到逐标的版——对赌测试带不带修复都通过（第二轮变异 M6 存活由此暴露）。
        wanted = all_codes if codes is None else [c for c in codes if c in set(all_codes)]
        rows = [(c, int(d.strftime('%Y%m%d')), 2.0 if d >= change_on else 1.0) for c in wanted for d in _ADJ_DAYS]
        return pd.DataFrame(rows, columns=['code', 'date', 'adj_factor'])
    return get_adj_factors


@pytest.mark.parametrize('dtype', ['float32', 'float64'])
@pytest.mark.parametrize('adj', ['front', 'back'])
def test_fast_adjustment_equals_per_symbol_incl_dtype(dtype, adj):
    """整表版（≥30 只走它）与逐标的版（<30 只走它）逐位相同、价格列 dtype 相同——结果不能取决于标的数。"""
    from finhack.library.data import DataInterface
    itf = DataInterface.__new__(DataInterface)
    df, codes = _adj_bars(40, dtype)
    itf.get_adj_factors = _adj_factors_for(codes)
    fallbacks = []
    orig_slow = DataInterface._apply_adjustment
    itf._apply_adjustment = (lambda self, x, m, a: (fallbacks.append(1), orig_slow(self, x, m, a))[1]).__get__(itf, DataInterface)
    slow = itf._apply_adjustment(df, 'cn_stock', adj)
    fallbacks.clear()
    fast = itf._apply_adjustment_fast(df, 'cn_stock', adj)
    assert fallbacks == []                                   # 整表版必须真的算到底，不能中途回退成逐标的版
    assert slow['close'].dtype == dtype and fast['close'].dtype == dtype
    pd.testing.assert_frame_equal(fast, slow, check_exact=True)


# ---------------------------------------------------------------------------
# 撮合：行情价不是有限正数时不得成交
# ---------------------------------------------------------------------------
def _cash_of(tc):
    a = tc.account
    for k in ('cash_available', 'cash', 'available_cash'):
        v = getattr(a, k, None)
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            return float(v)
    d = a.to_dict()
    return float(d.get('cash_available', d.get('cash')))


@pytest.mark.parametrize('bad_close', [float('nan'), float('inf'), None, 0, -1.0])
def test_matching_skips_invalid_market_price(cn_stock_tc, buy_order, bad_close):
    """此前 NaN / inf 能通过 `current_price <= 0` 并以该价格成交，账户现金被写成 NaN；None 直接 TypeError。"""
    from finhack.trader.backtest.models.enums import OrderStatus
    buy_order.update_status(OrderStatus.NEW)
    cn_stock_tc.active_orders[buy_order.order_id] = buy_order

    cn_stock_tc.try_match_orders_sync({'600000.SH': {'close': bad_close, 'volume': 100000}})

    assert buy_order.order_id in cn_stock_tc.active_orders        # 订单继续挂着，不算成交
    assert cn_stock_tc.trades == []
    assert _cash_of(cn_stock_tc) == 1_000_000.0
