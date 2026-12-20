# -*- coding: utf-8 -*-
"""2026-12-20 晚用户裁决三项的锚定测试（「按建议来」）。

  M7-07  order_value / order_volume：金额或数量 <= 0 / NaN·inf / 非数 → 拒单（原来 0 会被「至少 1 手」变成买 1 手）；
         正数但不足一手仍买 1 手（既有设计，保留）
  M7-08  A 股涨跌停价取整：按交易所口径「计算结果四舍五入至价格最小变动单位」（原来涨停 floor / 跌停 ceil，
         1000 个随机前收盘价里 518 / 444 例差 1 个 tick）
  E-1    场内基金：改用自己的 ETFPriceCalculator，tick 0.001、涨跌停价四舍五入；cn_fund adapter 的封板判定
         与「委托价超涨停价」判定随之走 0.001 网格（原来复用股票计算器、tick 0.01，820 组里 596 组不一致）
对赌：修前红、修后绿（logs/M7_adjudicated_{red,green}.log）。
"""
import math
import random
import types
from datetime import date, datetime
from decimal import Decimal, ROUND_HALF_UP

import pandas as pd
import pytest

import conftest  # noqa: F401  (runtime 桩)
from finhack.library.market_context import resolve_market_fees


# ------------------------------------------------------------------ M7-07
class _Quotes:
    def __init__(self, px):
        self.px = px

    def get_quotes(self, codes, freq=None, time=None, **kw):
        return pd.DataFrame({'close': [self.px.get(c, 10.0) for c in codes]}, index=list(codes))


def _engine(market='cn_stock', px=10.0, cash=1_000_000.0):
    from finhack.trader.backtest.engine import backtest_engine as be
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    settings = {'market': market, 'freq': '1d', 'slip_type': 'pricerelated', 'slip_value': 0.0}
    settings.update(resolve_market_fees(market))
    settings['slip_value'] = 0.0
    ctx = {'account': {'account_id': 'ft', 'platform': 'BACKTEST', 'account_type': 'CASH', 'currency': 'CNY',
                       'total_assets': cash, 'cash_available': cash},
           'settings': settings, 'current_dt': datetime(2024, 3, 4, 10, 0)}
    tc = TradeCenter(ctx)
    eng = be.BacktestEngine.__new__(be.BacktestEngine)
    eng.context, eng.trade_center, eng.data_center = ctx, tc, _Quotes({'600000.SH': px, 'AAPL': px})
    eng.initialize_global_functions()
    return be, tc


@pytest.mark.parametrize('bad', [0, -1000, 0.0, float('nan'), float('inf'), 'x', None])
def test_m707_order_value_nonpositive_or_invalid_amount_is_rejected(bad):
    """0 元 / 负数 / NaN / inf / 字符串 / None 下单：拒单，不产生订单（修前 0 元会买 1 手，其余走异常分支）"""
    be, tc = _engine()
    assert be.order_value('600000.SH', bad, 'buy') is None
    assert be.order_value('600000.SH', bad, 'sell') is None      # 卖出方向：交给下单校验链拒（非正 / NaN·inf）
    assert tc.orders == {} and tc.active_orders == {}


@pytest.mark.parametrize('bad', [0, -5, float('nan'), float('inf')])
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_m707_order_volume_nonpositive_or_invalid_is_rejected(bad, side):
    """数量 <= 0 / NaN / inf：买卖两个方向都拒单（修前 buy 方向 0 会买 1 手、NaN 成为流单）"""
    be, tc = _engine()
    assert be.order_volume('600000.SH', bad, side) is None
    assert tc.orders == {} and tc.active_orders == {}


def test_m707_positive_amounts_and_sizes_unchanged():
    """对照：正数金额 / 数量的取整行为不变；不足一手的正金额仍买 1 手（既有设计保留）"""
    be, tc = _engine(px=10.0)
    oid = be.order_value('600000.SH', 10000, 'buy')
    assert oid is not None and tc.orders[oid].volume == 1000
    oid2 = be.order_value('600000.SH', 50, 'buy')          # 5 股 → 不足一手 → 买 1 手
    assert oid2 is not None and tc.orders[oid2].volume == 100
    oid3 = be.order_volume('600000.SH', 250, 'buy')        # 250 → 200
    assert oid3 is not None and tc.orders[oid3].volume == 200
    oid4 = be.order_volume('600000.SH', 150, 'sell')       # 卖出不取整（零股可卖），交给下单校验链
    assert oid4 is None                                       # 无持仓 → T+1 规则拦截（既有行为）
    oid5 = be.order_volume('600000.SH', 100.0, 'buy')
    assert oid5 is not None and tc.orders[oid5].volume == 100


# ------------------------------------------------------------------ M7-08
def _oracle(prev, ratio, tick):
    """交易所口径的独立实现：前收盘价 × (1 ± 比例)，四舍五入至最小变动单位（Decimal）"""
    p = Decimal(str(prev))
    up = (p * (Decimal(1) + Decimal(str(ratio)))).quantize(Decimal(str(tick)), rounding=ROUND_HALF_UP)
    lo = (p * (Decimal(1) - Decimal(str(ratio)))).quantize(Decimal(str(tick)), rounding=ROUND_HALF_UP)
    return float(up), float(lo)


def _stock_tick(symbol, prev):
    """与实现同源的 tick（科创/创业 ≥ 200 元取表里的 0.10 分段——该分段本身待核实，这里只镜像实现）"""
    from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator
    from finhack.trader.backtest.markets.cn_stock.cn_stock_trading_rules_versions import (
        LIMIT_PRICE_CALCULATION_VERSIONS, RuleVersion, get_stock_board_type)
    board = get_stock_board_type(symbol)
    calc = RuleVersion.get_applicable_rule(LIMIT_PRICE_CALCULATION_VERSIONS, board, date(2024, 6, 3))
    return StockPriceCalculator._get_tick_size(calc, prev)


@pytest.mark.parametrize('symbol, ratio', [('600000.SH', 0.10), ('688981.SH', 0.20), ('300750.SZ', 0.20)])
def test_m708_limit_prices_follow_exchange_rounding(symbol, ratio):
    """千例随机前收盘价：涨停价 / 跌停价 == 交易所口径（四舍五入至 tick）"""
    from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator
    rnd = random.Random(20261220)
    prevs = [1.25, 10.03, 10.05, 157.07, 288.19, 230.07] + [round(rnd.uniform(1, 300), 2) for _ in range(1000)]
    wrong = []
    for prev in prevs:
        tick = _stock_tick(symbol, prev)
        lim = StockPriceCalculator.calculate_limit_prices(symbol, prev, date(2024, 6, 3))
        up, lo = _oracle(prev, ratio, tick)
        if abs(lim['upper_limit'] - up) > 1e-9 or abs(lim['lower_limit'] - lo) > 1e-9:
            wrong.append((prev, lim['upper_limit'], up, lim['lower_limit'], lo))
    assert not wrong, f'{len(wrong)}/{len(prevs)} 例与交易所口径不一致，例如 {wrong[:3]}'


def test_m708_known_examples_and_st():
    """具体例子：157.07 → 172.78 / 141.36（修前 172.77）；10.05 → 11.06 / 9.05；ST 5%：10.03 → 10.53 / 9.53"""
    from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator
    C = StockPriceCalculator.calculate_limit_prices
    d = date(2024, 6, 3)
    r = C('600000.SH', 157.07, d)
    assert (r['upper_limit'], r['lower_limit']) == (172.78, 141.36)
    r = C('600000.SH', 10.05, d)
    assert (r['upper_limit'], r['lower_limit']) == (11.06, 9.05)
    r = C('600000.SH', 10.03, d, is_st=True)
    assert (r['upper_limit'], r['lower_limit']) == (10.53, 9.53)
    r = C('600519.SH', 100.00, d)
    assert (r['upper_limit'], r['lower_limit']) == (110.00, 90.00)


def test_m708_half_tick_tolerance_still_works_both_ways():
    """封板判定跟着新涨跌停价走：恰在涨停价拒买、低一个 tick 放行"""
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    from finhack.trader.backtest.models.enums import OrderType, Side
    from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator

    class _DC:
        def get_klines(self, codes, freq='1d', start_time=None, end_time=None, **kw):
            ts = pd.Timestamp('2024-06-02 15:00')
            return pd.DataFrame({'close': [157.07]}, index=pd.MultiIndex.from_tuples(
                [(ts, '600000.SH')], names=['time', 'code']))

    ctx = conftest._make_context('cn_stock', '1d', 100000)
    tc = TradeCenter(ctx, data_center=_DC())
    tc.context['settings']['rule_mode'] = 'versioned'
    lim = StockPriceCalculator.calculate_limit_prices('600000.SH', 157.07, date(2024, 6, 3))
    now = datetime(2024, 6, 3, 15, 0)
    o = types.SimpleNamespace(side=Side.BUY, order_type=OrderType.MARKET, symbol='600000.SH', price=None)
    assert tc._rab_check_limit(o, lim['upper_limit'], now) is False            # 172.78 封板
    assert tc._rab_check_limit(o, round(lim['upper_limit'] - 0.01, 2), now) is True   # 172.77 放行
    o2 = types.SimpleNamespace(side=Side.SELL, order_type=OrderType.MARKET, symbol='600000.SH', price=None)
    assert tc._rab_check_limit(o2, lim['lower_limit'], now) is False           # 141.36 封板
    assert tc._rab_check_limit(o2, round(lim['lower_limit'] + 0.01, 2), now) is True


# ------------------------------------------------------------------ E-1
def test_e1_etf_limit_prices_use_own_tick_and_rounding():
    """ETF 涨跌停价：tick 0.001、四舍五入（修前沿用股票表 tick 0.01：1.234 → 1.36，交易所 1.357）"""
    from finhack.trader.backtest.markets.cn_fund.etf_calculator import ETFPriceCalculator, ETF_TICK_SIZE
    assert ETF_TICK_SIZE == 0.001
    d = date(2024, 6, 3)
    for prev, up, lo in [(1.234, 1.357, 1.111), (0.985, 1.084, 0.887), (4.078, 4.486, 3.670), (3.333, 3.666, 3.000)]:
        r = ETFPriceCalculator.calculate_limit_prices('510300.SH', prev, d)
        assert (r['upper_limit'], r['lower_limit']) == (up, lo), (prev, r)
    rnd = random.Random(7)
    for _ in range(1000):
        prev = round(rnd.uniform(0.3, 6.0), 3)
        r = ETFPriceCalculator.calculate_limit_prices('510300.SH', prev, d)
        up, lo = _oracle(prev, 0.10, 0.001)
        assert abs(r['upper_limit'] - up) <= 1e-9 and abs(r['lower_limit'] - lo) <= 1e-9, (prev, r, up, lo)


class _FundDC:
    def __init__(self, prev, sym='510300.SH'):
        self.prev, self.sym = prev, sym

    def get_klines(self, codes, freq='1d', start_time=None, end_time=None, **kw):
        ts = pd.Timestamp('2024-06-02 15:00')
        return pd.DataFrame({'close': [self.prev]}, index=pd.MultiIndex.from_tuples(
            [(ts, self.sym)], names=['time', 'code']))


def _fund_adapter(prev):
    from finhack.trader.backtest.markets.cn_fund.cn_fund_adapter import CnFundMarketAdapter
    ad = CnFundMarketAdapter.__new__(CnFundMarketAdapter)
    ad._data_center = _FundDC(prev)
    ad._current_date = date(2024, 6, 3)
    ad.trading_limits = {}                       # 基类 validate_order 只看这两样
    ad.get_lot_size = lambda symbol: 100
    return ad


def test_e1_fund_adapter_validates_on_etf_grid():
    """cn_fund adapter 的涨跌停校验走 0.001 网格：1.357 封板拒买、1.356 放行、1.358 超涨停价拒；
    修前（股票计算器）涨停价算成 1.35：1.350 被当封板拒、1.356 被当「超涨停价」拒"""
    ad = _fund_adapter(1.234)
    ok, msg = ad.validate_order('510300.SH', 100, 1.350, 'buy')
    assert ok is True, msg
    ok, msg = ad.validate_order('510300.SH', 100, 1.356, 'buy')
    assert ok is True, msg
    ok, msg = ad.validate_order('510300.SH', 100, 1.357, 'buy')
    assert ok is False and '涨停' in msg
    ok, msg = ad.validate_order('510300.SH', 100, 1.358, 'buy')
    assert ok is False and '超过涨停价' in msg
    ok, msg = ad.validate_order('510300.SH', 100, 1.111, 'sell')
    assert ok is False and '跌停' in msg
    ok, msg = ad.validate_order('510300.SH', 100, 1.112, 'sell')
    assert ok is True, msg
    ok, msg = ad.validate_order('510300.SH', 100, 1.110, 'sell')
    assert ok is False and '低于跌停价' in msg


def test_e1_fund_adapter_without_data_center_still_passes_through():
    ad = _fund_adapter(1.234)
    ad._data_center = None
    assert ad.validate_order('510300.SH', 100, 99.0, 'buy') == (True, "")
