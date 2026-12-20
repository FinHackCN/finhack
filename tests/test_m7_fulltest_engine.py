# -*- coding: utf-8 -*-
"""M7 回测引擎全面测试（2026-12-20 班次 20261220-1801-finhack-m7）锚定测试。

每条用例锚定一个缺陷（bugs.md 同编号）：
  M7-01 撮合时拒单不解冻下单冻结的资金
  M7-02 撮合对 NaN/inf 收盘价放行成交
  M7-03 撮合行情为字符串 / None 时抛 TypeError 冲出撮合
  M7-04 versioned 涨跌停容差 0.1% 吞掉一个最小变动价位
  M7-05 NaN/inf 数量、NaN 限价被受理为永不成交流单
  M7-06 get_market_config 浅拷贝可污染全局 MARKET_CONFIG
对赌：修前红、修后绿（logs/red_before_fix.log / logs/green_after_fix.log）。
"""
import math
import random
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from finhack.library.market_context import MARKET_CONFIG, get_market_config, resolve_market_fees
from finhack.trader.backtest.engine.trade_center import TradeCenter
from finhack.trader.backtest.models.order import Order
from finhack.trader.backtest.models.enums import OrderStatus, OrderType, Side


def _ctx(market, cash=1_000_000.0, **extra):
    settings = {'market': market, 'freq': '1d', 'slip_type': 'pricerelated', 'slip_value': 0.0}
    settings.update(resolve_market_fees(market))
    settings.update(extra)
    return {'account': {'account_id': 'ft', 'platform': 'BACKTEST', 'account_type': 'CASH',
                        'currency': 'CNY', 'total_assets': cash, 'cash_available': cash},
            'settings': settings, 'current_dt': datetime(2024, 3, 4, 10, 0, 0)}


class _StubAdapter:
    """受控 adapter：reject=True 时 validate_order 判封板（撮合时刻拒单）"""
    t_plus_one = False

    def __init__(self, derivatives=False, lot=100.0):
        self.derivatives, self.lot, self.reject = derivatives, lot, False

    def get_lot_size(self, s):
        return self.lot

    def is_t_plus_one(self, s):
        return False

    def has_delivery(self):
        return False

    def has_funding_rate(self):
        return False

    def is_derivatives(self):
        return self.derivatives

    def get_contract_size(self, s):
        return 10.0 if self.derivatives else 1.0

    def get_margin_ratio(self, s):
        return 0.12 if self.derivatives else 1.0

    def validate_order(self, s, v, p, side):
        return (False, '封板') if self.reject else (True, '')


# ------------------------------------------------------------------ M7-01
def test_m701_limit_buy_rejected_at_match_releases_frozen_cash():
    """限价买单下单时冻结资金，撮合时被 adapter 判封板拒单 → 冻结必须释放（对照：现金回到初始）"""
    init = 1_000_000.0
    ctx = _ctx('hk_stock', cash=init)
    ad = _StubAdapter(derivatives=False, lot=100)
    tc = TradeCenter(ctx, market_adapter=ad)
    oid = tc.place_order_sync('HK1', Side.BUY, OrderType.LIMIT, 100, price=10.0)
    assert oid is not None
    frozen_before = tc.account.cash_frozen
    assert frozen_before > 1000.0            # 冻结 = 金额 + 佣金 + 监管费
    ad.reject = True
    tc.try_match_orders_sync({'HK1': {'close': 10.0, 'volume': 1e6}})
    assert tc.orders[oid].status == OrderStatus.REJECTED
    assert oid not in tc.active_orders
    assert tc.account.cash_frozen == pytest.approx(0.0, abs=1e-9)
    assert tc.account.cash_available == pytest.approx(init, abs=1e-6)
    assert tc.account.total_assets == pytest.approx(init, abs=1e-6)


def test_m701_margin_open_order_rejected_at_match_releases_frozen_margin():
    """保证金市场市价开仓单：下单冻结保证金，撮合时拒单 → 保证金必须回到可用现金"""
    init = 1_000_000.0
    ctx = _ctx('cn_future', cash=init)
    ad = _StubAdapter(derivatives=True, lot=1)
    tc = TradeCenter(ctx, market_adapter=ad)
    tc._get_last_price = lambda symbol: 4000.0      # 下单校验要有最新价才会冻结保证金
    oid = tc.place_order_sync('IF1', Side.BUY, OrderType.MARKET, 2)
    assert oid is not None
    assert tc.account.cash_frozen > 9000.0          # 2 手 × 4000 × 乘数 10 × 12% = 9600 + 费用
    ad.reject = True
    tc.try_match_orders_sync({'IF1': {'close': 4000.0, 'volume': 1e6}})
    assert tc.orders[oid].status == OrderStatus.REJECTED
    assert tc.account.cash_frozen == pytest.approx(0.0, abs=1e-9)
    assert tc.account.cash_available == pytest.approx(init, abs=1e-6)


def test_m701_normal_limit_buy_fill_is_unchanged():
    """对照：封板判定通过时限价买单照常成交，冻结资金转为扣款（修复不得改变正常路径）"""
    init = 1_000_000.0
    ctx = _ctx('hk_stock', cash=init)
    tc = TradeCenter(ctx, market_adapter=_StubAdapter(derivatives=False, lot=100))
    oid = tc.place_order_sync('HK1', Side.BUY, OrderType.LIMIT, 100, price=10.0)
    tc.try_match_orders_sync({'HK1': {'close': 10.0, 'volume': 1e6}})
    assert tc.orders[oid].status == OrderStatus.FILLED
    assert tc.account.cash_frozen == pytest.approx(0.0)
    fees = tc.trades[0].commission + tc.trades[0].tax
    assert tc.account.cash_available == pytest.approx(init - 1000.0 - fees)
    assert tc.positions['HK1'].volume == 100


# ------------------------------------------------------------------ M7-02 / M7-03
@pytest.mark.parametrize('market', ['cn_stock', 'us_stock', 'global_cryptospot'])
@pytest.mark.parametrize('bad_close', [float('nan'), float('inf'), float('-inf')])
def test_m702_match_skips_nonfinite_close(market, bad_close):
    """NaN / inf 收盘价不得成交：无成交、账户保持有限、订单仍在活跃队列"""
    tc = TradeCenter(_ctx(market))
    oid = tc.place_order_sync('X', Side.BUY, OrderType.MARKET, 100)
    assert oid is not None
    tc.try_match_orders_sync({'X': {'close': bad_close, 'volume': 1e6}})
    assert tc.trades == []
    assert math.isfinite(tc.account.cash_available)
    assert oid in tc.active_orders and tc.orders[oid].status == OrderStatus.NEW


@pytest.mark.parametrize('quote', [
    {'close': None, 'volume': 1e6}, {'close': 10.0, 'volume': None},
    {'close': 10.0, 'volume': float('nan')}, {'close': pd.NA, 'volume': 1e6},
    {'close': pd.NA, 'volume': pd.NA}, {'close': 'abc', 'volume': 1e6},
    {'close': 10.0, 'volume': 'x'}, {},
])
def test_m703_match_with_malformed_quote_does_not_raise(quote):
    """行情字段缺失 / 类型错误 / NA：撮合不得抛异常，按无效行情跳过（pd.NA 不得触发 bool(NA)）"""
    tc = TradeCenter(_ctx('us_stock'))
    oid = tc.place_order_sync('X', Side.BUY, OrderType.MARKET, 100)
    tc.try_match_orders_sync({'X': dict(quote)})
    assert tc.trades == []
    assert math.isfinite(tc.account.cash_available)
    assert oid in tc.active_orders


@pytest.mark.parametrize('quote', [{'close': '10', 'volume': 1e6}, {'close': 10.0, 'volume': '1e6'}])
def test_m703_numeric_string_quote_is_parsed_without_raising(quote):
    """数字字符串与主路径 _safe_float 同口径：可解析则照常撮合，账户保持有限"""
    tc = TradeCenter(_ctx('us_stock'))
    tc.place_order_sync('X', Side.BUY, OrderType.MARKET, 100)
    tc.try_match_orders_sync({'X': dict(quote)})
    # 成交价 = 10.0 × (1 + 市场默认滑点 0.001)：行情数值按主路径口径解析，滑点照常生效
    assert len(tc.trades) == 1
    assert tc.trades[0].price == pytest.approx(10.0 * (1 + tc.context['settings']['slip_value']))
    assert math.isfinite(tc.account.cash_available)


@pytest.mark.parametrize('market', ['cn_stock', 'us_stock', 'global_cryptospot'])
def test_m702_overflow_fill_amount_is_rejected(market):
    """有限但离谱的价（1e308）× 数量溢出成 inf：必须拒单，账户不得出现 inf / NaN"""
    tc = TradeCenter(_ctx(market))
    oid = tc.place_order_sync('X', Side.BUY, OrderType.MARKET, 100)
    tc.try_match_orders_sync({'X': {'close': 1e308, 'volume': 1e6}})
    assert tc.trades == []
    assert tc.orders[oid].status == OrderStatus.REJECTED
    assert math.isfinite(tc.account.cash_available) and tc.account.cash_available == pytest.approx(1e6)


@pytest.mark.parametrize('symbol', ['', '   ', None, 600000])
def test_m705_empty_or_nonstring_symbol_is_rejected(symbol):
    """空串 / 空白 / 非字符串标的：拒单，不生成永不成交的僵尸单"""
    tc = TradeCenter(_ctx('us_stock'))
    assert tc.place_order_sync(symbol, Side.BUY, OrderType.MARKET, 100) is None
    assert tc.orders == {} and tc.active_orders == {}


# ------------------------------------------------------------------ M7-04
class _PrevCloseDC:
    def __init__(self, prev, sym, d):
        ts = pd.Timestamp(d) - timedelta(days=1)
        self.df = pd.DataFrame({'close': [prev]},
                               index=pd.MultiIndex.from_tuples([(ts, sym)], names=['time', 'code']))

    def get_klines(self, codes, freq='1d', start_time=None, end_time=None, **kw):
        return self.df


def _rab_tc(prev, sym='600000.SH', d=date(2024, 6, 3)):
    ctx = _ctx('cn_stock')
    ctx['settings']['rule_mode'] = 'versioned'
    return TradeCenter(ctx, data_center=_PrevCloseDC(prev, sym, d))


def _rab_allows(tc, side, px, d=date(2024, 6, 3)):
    o = Order(account_id='ft', symbol='600000.SH', side=side, order_type=OrderType.MARKET,
              volume=100, order_id='o', price=None)
    return tc._rab_check_limit(o, px, datetime(2024, 6, 3, 15, 0))


def test_m704_rab_one_tick_below_limit_is_tradable():
    """涨停价下一个 tick 的买单、跌停价上一个 tick 的卖单都不是封板，必须放行"""
    from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator
    d, sym, tick = date(2024, 6, 3), '600000.SH', 0.01
    rnd = random.Random(20261220)
    wrong = 0
    for _ in range(300):
        prev = round(rnd.uniform(2, 300), 2)
        lim = StockPriceCalculator.calculate_limit_prices(sym, prev, d)
        tc = _rab_tc(prev, sym, d)
        if not _rab_allows(tc, Side.BUY, round(lim['upper_limit'] - tick, 2), d):
            wrong += 1
        if not _rab_allows(tc, Side.SELL, round(lim['lower_limit'] + tick, 2), d):
            wrong += 1
    assert wrong == 0, f'{wrong}/600 例「涨跌停价相邻 tick」被误判封板'


def test_m704_rab_at_limit_is_rejected_including_float32_bars():
    """恰在涨停价的买单 / 恰在跌停价的卖单仍拒单（含 float32 K 线尾差）"""
    from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator
    d, sym = date(2024, 6, 3), '600000.SH'
    prev = 203.78
    lim = StockPriceCalculator.calculate_limit_prices(sym, prev, d)
    tc = _rab_tc(prev, sym, d)
    assert not _rab_allows(tc, Side.BUY, lim['upper_limit'], d)
    assert not _rab_allows(tc, Side.SELL, lim['lower_limit'], d)
    assert not _rab_allows(tc, Side.BUY, float(np.float32(lim['upper_limit'])), d)
    assert _rab_allows(tc, Side.BUY, round(lim['upper_limit'] - 0.01, 2), d)
    assert _rab_allows(tc, Side.SELL, round(lim['lower_limit'] + 0.01, 2), d)
    # anachronistic（默认模式）只查询不判断：行为不变
    tc.context['settings']['rule_mode'] = 'anachronistic'
    assert _rab_allows(tc, Side.BUY, lim['upper_limit'], d)


# ------------------------------------------------------------------ M7-05
@pytest.mark.parametrize('market', ['cn_stock', 'us_stock', 'global_cryptospot'])
@pytest.mark.parametrize('volume', [float('nan'), float('inf'), -1.0, 0.0])
def test_m705_nonfinite_or_nonpositive_volume_is_rejected(market, volume):
    """NaN / inf / 非正数量（买卖两个方向）一律拒单，不得成为流单"""
    for side in (Side.SELL, Side.BUY):
        for otype in (OrderType.MARKET, OrderType.LIMIT):
            tc = TradeCenter(_ctx(market))
            oid = tc.place_order_sync('X', side, otype, volume, price=10.0)
            assert oid is None, (market, side, otype, volume)
            assert tc.active_orders == {} and tc.orders == {}


def test_m705_string_volume_is_rejected_without_error_path():
    tc = TradeCenter(_ctx('cn_stock'))
    assert tc.place_order_sync('X', Side.BUY, OrderType.MARKET, '100') is None
    assert tc.active_orders == {}


@pytest.mark.parametrize('market', ['cn_stock', 'us_stock'])
@pytest.mark.parametrize('price', [float('nan'), float('inf'), float('-inf'), 0.0, -1.0])
def test_m705_nonfinite_or_nonpositive_limit_price_is_rejected(market, price):
    tc = TradeCenter(_ctx(market))
    assert tc.place_order_sync('X', Side.BUY, OrderType.LIMIT, 100, price=price) is None
    assert tc.active_orders == {} and tc.orders == {}


def test_m705_normal_orders_still_accepted():
    """对照：正常数量与价格的订单照常受理"""
    tc = TradeCenter(_ctx('cn_stock'))
    assert tc.place_order_sync('600000.SH', Side.BUY, OrderType.MARKET, 100) is not None
    assert tc.place_order_sync('600000.SH', Side.BUY, OrderType.LIMIT, 200, price=10.5) is not None
    assert len(tc.active_orders) == 2


# ------------------------------------------------------------------ M7-06
def test_m706_get_market_config_returns_independent_copy():
    snapshot = {m: (dict(c['fees']), dict(c['funding']) if c.get('funding') else None)
                for m, c in MARKET_CONFIG.items()}
    for market in ('hk_stock', 'global_cryptoswap'):
        cfg = get_market_config(market)
        cfg['fees']['close_tax'] = 99.0
        cfg['fees']['new_key'] = 1
        if cfg.get('funding'):
            cfg['funding']['rate'] = 99.0
        cfg['t_plus'] = 99
    for m, (fees, funding) in snapshot.items():
        assert MARKET_CONFIG[m]['fees'] == fees
        assert (dict(MARKET_CONFIG[m]['funding']) if MARKET_CONFIG[m].get('funding') else None) == funding
    assert MARKET_CONFIG['hk_stock']['t_plus'] == 0


# ------------------------------------------------------------------ 变异抽查 M3 补测
@pytest.mark.parametrize('market, when, want', [
    ('cn_stock', datetime(2023, 8, 25, 15, 0), 0.001),       # 减半前最后一个交易日
    ('cn_stock', datetime(2023, 8, 27, 23, 59, 59), 0.001),   # 切换日前一刻
    ('cn_stock', datetime(2023, 8, 28, 0, 0, 0), 0.0005),     # 2023-08-28 起减半
    ('cn_stock', datetime(2023, 8, 28, 15, 0), 0.0005),
    ('hk_stock', datetime(2021, 7, 30, 16, 0), 0.0013),       # 港股 2021-08-01 前 0.13%
    ('hk_stock', datetime(2021, 8, 1, 0, 0, 0), 0.0010),
    ('hk_stock', datetime(2021, 8, 2, 16, 0), 0.0010),
])
def test_m709_versioned_stamp_tax_switch_dates(market, when, want):
    """versioned 模式印花税切换日逐刻钉死。

    变异抽查 M3（全面测试 2026-12-20）：把 A 股切换日 2023-08-28 挪到 08-29，既有测试全绿——
    没有任何用例贴着边界取时刻。本例在切换日前一刻 / 当刻 / 后续各取一点。
    """
    from finhack.library.market_context import calculate_regulatory_fees, get_fees
    tc = TradeCenter(_ctx(market))
    tc.context['settings']['rule_mode'] = 'versioned'
    tc.context['current_dt'] = when
    amount = 1_000_000.0
    tax = tc._calculate_tax(amount, Side.SELL) - calculate_regulatory_fees(amount, False, get_fees(market))
    assert tax / amount == pytest.approx(want, abs=1e-12)
    # 买入边永不收印花税（只有监管费）
    assert tc._calculate_tax(amount, Side.BUY) == pytest.approx(
        calculate_regulatory_fees(amount, True, get_fees(market)))
    # anachronistic（默认模式）恒用 settings 里的 close_tax，不随日期变
    tc.context['settings']['rule_mode'] = 'anachronistic'
    tax_a = tc._calculate_tax(amount, Side.SELL) - calculate_regulatory_fees(amount, False, get_fees(market))
    assert tax_a / amount == pytest.approx(get_fees(market)['close_tax'], abs=1e-12)
