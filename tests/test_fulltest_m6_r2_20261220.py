# -*- coding: utf-8 -*-
"""全面测试 finhack-m6 第二轮（2026-12-20，代码负责会话复核）。

B8（上一班 B1 的同类入口）：`DataInterface.get_adj_factors` / `get_factors` 这两个公开入口对 codes 直接做真值判断
（`tuple(sorted(codes)) if codes else None`、`clean_codes(codes) if codes else codes`）——numpy 数组 / pandas Index /
Series 形态的代码集合会抛「truth value is ambiguous」的 ValueError。上一班只归一了 get_klines / get_quotes。

收尾（上一班未确认项）：夏令时缺口 / 歧义边界必须被拒绝（抛 KlinePushdownError → 调用方整读），
跨夏令时切换的窗口命中行必须与 pandas 独立计算一致（含回拨那天两个 01:30）。
"""
import os
from datetime import date
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from finhack.library.data import DataInterface
from finhack.library.parquet_filter import KlinePushdownError, build_kline_filter

CODES = ['000001.SZ', '000002.SZ', '600000.SH']

_CONTAINERS = [
    pytest.param(lambda: list(CODES), id='list'),
    pytest.param(lambda: tuple(CODES), id='tuple'),
    pytest.param(lambda: np.array(CODES), id='ndarray'),
    pytest.param(lambda: pd.Index(CODES), id='Index'),
    pytest.param(lambda: pd.Series(CODES), id='Series'),
    pytest.param(lambda: (c for c in CODES), id='generator'),
]


@pytest.fixture
def itf(tmp_path):
    interface = DataInterface(project_path=str(tmp_path))
    yield interface
    interface.thread_pool.shutdown(wait=False)


def _write_adj_factors(interface):
    ref = os.path.join(interface.reference_data_dir, 'cn_stock')
    os.makedirs(ref, exist_ok=True)
    rows = [(c, d, float(1 + i)) for i, c in enumerate(CODES) for d in ('20240102', '20240103')]
    pd.DataFrame(rows, columns=['code', 'date', 'adj_factor']).to_csv(
        os.path.join(ref, 'cn_stock_adj.csv'), index=False)


# ---------------------------------------------------------------------------
# B8：两个公开入口对容器形态的代码集合
# ---------------------------------------------------------------------------
@pytest.mark.parametrize('make', _CONTAINERS)
def test_get_adj_factors_same_frame_for_containers(itf, make):
    """get_adj_factors：容器形态与 list 形态结果逐位相同（修前 ndarray / Index / Series 抛真值歧义）。"""
    _write_adj_factors(itf)
    ref = itf.get_adj_factors('cn_stock', codes=list(CODES), use_cache=False)
    assert len(ref) == 2 * len(CODES)
    pd.testing.assert_frame_equal(itf.get_adj_factors('cn_stock', codes=make(), use_cache=False), ref)


def _outcome(fn):
    try:
        r = fn()
        return ('ok', type(r).__name__, tuple(getattr(r, 'shape', ())))
    except Exception as ex:  # noqa: BLE001 —— 就是要把异常本身当成结果来比对
        return ('exc', type(ex).__name__, str(ex)[:120])


@pytest.mark.parametrize('make', _CONTAINERS[2:])
def test_get_factors_container_behaves_like_list(itf, make):
    """get_factors：空项目里 list 形态是什么结果，容器形态就必须是什么结果——不能因为容器类型多抛一种错。"""
    kw = dict(market='cn_stock', freq='1d', start_date='2024-01-02', end_date='2024-01-10', use_cache=False)
    ref = _outcome(lambda: itf.get_factors('close', codes=list(CODES), **kw))
    got = _outcome(lambda: itf.get_factors('close', codes=make(), **kw))
    assert got == ref
    assert 'truth value' not in got[2]


def test_get_factors_bare_string_is_one_code(itf):
    """裸字符串代码：与单元素 list 等价（不拆成单字符）。"""
    kw = dict(market='cn_stock', freq='1d', start_date='2024-01-02', end_date='2024-01-10', use_cache=False)
    ref = _outcome(lambda: itf.get_factors('close', codes=[CODES[0]], **kw))
    got = _outcome(lambda: itf.get_factors('close', codes=CODES[0], **kw))
    assert got == ref


# ---------------------------------------------------------------------------
# 收尾：夏令时缺口 / 歧义边界
# ---------------------------------------------------------------------------
NY = 'America/New_York'
_NY_TIMES = [
    pd.Timestamp('2024-03-08 10:00', tz=NY),
    pd.Timestamp('2024-03-10 01:30', tz=NY),                       # 切换前 EST
    pd.Timestamp('2024-03-10 03:30', tz=NY),                       # 切换后 EDT
    pd.Timestamp('2024-03-10 04:30', tz=NY),
    pd.Timestamp('2024-11-01 10:00', tz=NY),
    pd.Timestamp('2024-11-03 00:30', tz=NY),
    pd.Timestamp('2024-11-03 01:30').tz_localize(NY, ambiguous=True),    # 回拨：第一个 01:30（EDT，夏令时侧）
    pd.Timestamp('2024-11-03 01:30').tz_localize(NY, ambiguous=False),   # 回拨：第二个 01:30（EST，标准时侧）
    pd.Timestamp('2024-11-03 02:30', tz=NY),
]


@pytest.fixture
def ny_file(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    df = pd.DataFrame({'time': _NY_TIMES, 'code': 'A', 'close': [float(i) for i in range(len(_NY_TIMES))]})
    path = str(tmp_path / 'ny.parquet')
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path)
    return path


def _hit(path, start, end, inclusive_end=True):
    flt = build_kline_filter(path, start, end, None, inclusive_end)
    got = pq_hits(path, flt)
    return got


def pq_hits(path, flt):
    import pyarrow.parquet as pq
    return sorted(set(pq.read_table(path, filters=flt, columns=['time']).to_pandas()['time']))


def _expect(start, end, inclusive_end=True):
    s = pd.Timestamp(start, tz=NY) if start is not None else None
    e = pd.Timestamp(end, tz=NY) if end is not None else None
    return sorted(t for t in _NY_TIMES
                  if (s is None or t >= s) and (e is None or (t <= e if inclusive_end else t < e)))


def test_schema_keeps_named_timezone(ny_file):
    """前提：这种写法读回的 time 列带时区（否则后面的断言没有意义）。"""
    import pyarrow.parquet as pq
    assert str(pq.read_schema(ny_file).field('time').type) == f'timestamp[ns, tz={NY}]'


@pytest.mark.parametrize('boundary', ['2024-03-10 02:30', '2024-11-03 01:00', '2024-11-03 01:30'])
@pytest.mark.parametrize('side', ['start', 'end'])
def test_dst_gap_and_ambiguous_boundary_is_refused(ny_file, boundary, side):
    """夏令时缺口（02:30 不存在）/ 回拨歧义（01:30 有两个）必须拒绝 → KlinePushdownError，调用方整读。"""
    start, end = (boundary, None) if side == 'start' else (None, boundary)
    with pytest.raises(KlinePushdownError):
        build_kline_filter(ny_file, start, end, None, True)


def test_window_across_dst_gap_matches_pandas(ny_file):
    assert _hit(ny_file, '2024-03-10 01:00', '2024-03-10 04:00') == _expect('2024-03-10 01:00', '2024-03-10 04:00')
    assert _hit(ny_file, '2024-03-10 01:00', '2024-03-10 04:00', inclusive_end=False) == \
        _expect('2024-03-10 01:00', '2024-03-10 04:00', inclusive_end=False)


def test_window_across_dst_fallback_keeps_both_0130(ny_file):
    # 边界都取无歧义的时刻（01:00–01:59 那天出现两次，作边界会被拒绝，见上一条用例）
    assert _hit(ny_file, '2024-11-03 00:00', '2024-11-03 00:59') == _expect('2024-11-03 00:00', '2024-11-03 00:59')
    both = _hit(ny_file, '2024-11-03 00:00', '2024-11-03 02:00')
    assert len(both) == 3 and both == _expect('2024-11-03 00:00', '2024-11-03 02:00')
    assert len(_hit(ny_file, None, None)) == len(_NY_TIMES)


def _unused():        # 保持 import 不被 lint 清掉（SimpleNamespace 留给后续用例）
    return SimpleNamespace


# ---------------------------------------------------------------------------
# B9：A股涨跌停价的取整口径 = 四舍五入
# 交易所规则：涨跌幅限制价格 = 前收盘价 × (1 ± 涨跌幅比例)，计算结果按四舍五入取至最小变动单位。
# 真实行情（2024 年主板，logs/limit_round_2024.json）：取整有影响的 7,317 个涨停样本里实际价 = 四舍五入 7,262 个（99.2%）、
# = floor 仅 32 个；跌停 2,609 个里四舍五入 2,528 个、ceil 仅 31 个。本仓 ETF / 美股 / 加密规则表的 rounding_method 默认也是 round。
# ---------------------------------------------------------------------------
_LIM_DAY = date(2024, 5, 17)


@pytest.mark.parametrize('symbol, prev, up, down', [
    ('000002.SZ', 8.18, 9.00, 7.36),      # 8.998 / 7.362：2024-05-17 真实涨停价 9.00（修前算 8.99）
    ('000004.SZ', 9.96, 10.96, 8.96),     # 10.956 / 8.964：2024-07-15 真实涨停价 10.96（修前算 10.95）
    ('000002.SZ', 6.87, 7.56, 6.18),      # 7.557 / 6.183：2024-04-29 真实涨停价 7.56
    ('600000.SH', 10.05, 11.06, 9.05),    # 11.055 / 9.045：恰好的半分，四舍五入进位
    ('600000.SH', 1.15, 1.27, 1.04),      # 1.265 / 1.035：先走 float 再取整会把 1.035 算成 1.0349999…
    ('600000.SH', 10.03, 11.03, 9.03),    # 11.033 / 9.027：与原有用例一致
])
def test_cn_stock_limit_prices_round_half_up(symbol, prev, up, down):
    from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator
    r = StockPriceCalculator.calculate_limit_prices(symbol, prev, _LIM_DAY)
    assert (r['upper_limit'], r['lower_limit']) == (up, down)


def test_order_at_true_limit_up_price_is_accepted():
    """按真实涨停价 9.00 买入必须通过涨跌停校验（修前算出 8.99，真实可成交的委托被拒）；高一分才拒。"""
    from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator
    at_limit = StockPriceCalculator.validate_order_price('000002.SZ', 9.00, 'buy', 8.18, _LIM_DAY)
    above = StockPriceCalculator.validate_order_price('000002.SZ', 9.01, 'buy', 8.18, _LIM_DAY)
    assert at_limit['valid'] is True
    assert above['valid'] is False


def test_cn_stock_limit_prices_nan_prev_close_means_no_limit():
    """前收盘价是 NaN：按「没有前收盘」处理（无涨跌幅限制），不能算出一对 NaN 的涨跌停价。"""
    from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator
    r = StockPriceCalculator.calculate_limit_prices('600000.SH', float('nan'), _LIM_DAY)
    assert r['upper_limit'] == float('inf') and r['lower_limit'] == 0.0
