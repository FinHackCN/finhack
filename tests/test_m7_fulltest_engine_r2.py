# -*- coding: utf-8 -*-
"""M7 回测引擎全面测试 · 第二轮锚定测试（2026-12-20 班次 20261220-2103-finhack-m7-r2）。

  R2-01 断点恢复丢 _frozen_amount：恢复后活跃单冻结额归零而 cash_frozen 照旧 → 冻结资金永不释放
  R2-02 拆股处理器破坏 T+1 冻结与批次台账（当日冻结股拆股后立即可卖、次日可用量超过持仓、能卖出幻影股）
  R2-03 公司行为事件接受 NaN/inf（账户被写成 NaN/inf、成本价被清零）
  R2-04 撤单改写终态（已成交 / 已拒单的订单被标成 CANCELLED）
  R2-05 get_funding_config 返回全局共享 dict（M7-06 同类）
对赌：修前红、修后绿（logs/red_before_fix.log / logs/green_after_fix.log）。
"""
import math
import types
from datetime import date, datetime, timedelta

import pandas as pd
import pytest

from finhack.library.market_context import MARKET_CONFIG, get_funding_config, resolve_market_fees
from finhack.trader.backtest.backtest_trader import BacktestTrader
from finhack.trader.backtest.engine import backtest_engine as be
from finhack.trader.backtest.engine.trade_center import TradeCenter
from finhack.trader.backtest.models.enums import OrderStatus, OrderType, Side
from finhack.trader.backtest.models.order import Order

SYM = '600000.SH'
D0 = date(2024, 3, 4)


def _ctx(market, cash=1_000_000.0):
    settings = {'market': market, 'freq': '1d', 'slip_type': 'pricerelated', 'slip_value': 0.0}
    settings.update(resolve_market_fees(market))
    settings['slip_value'] = 0.0
    return {'account': {'account_id': 'ft', 'platform': 'BACKTEST', 'account_type': 'CASH', 'currency': 'CNY',
                        'total_assets': cash, 'cash_available': cash},
            'settings': settings, 'current_dt': datetime(2024, 3, 4, 10, 0, 0)}


class _Stub:
    """非衍生品 adapter（限价买单走冻结路径）"""
    t_plus_one = False

    def get_lot_size(self, s): return 100.0
    def is_t_plus_one(self, s): return False
    def has_delivery(self): return False
    def has_funding_rate(self): return False
    def is_derivatives(self): return False
    def get_contract_size(self, s): return 1.0
    def get_margin_ratio(self, s): return 1.0
    def validate_order(self, s, v, p, side): return (True, '')


def _engine(tc):
    eng = be.BacktestEngine.__new__(be.BacktestEngine)
    eng.context, eng.trade_center, eng.data_center = tc.context, tc, None
    return eng


def _roll(eng, tc, day):
    tc.context['current_dt'] = datetime.combine(day, datetime.min.time()).replace(hour=8, minute=30)
    eng._handle_before_market_sync(None)


def _ev(action, symbol, day, **data):
    d = {'action_type': action, 'symbol': symbol, 'ex_date': day}
    d.update(data)
    return types.SimpleNamespace(data=d, event_time=datetime.combine(day, datetime.min.time()).replace(hour=8, minute=30))


def _buy(tc, sym=SYM, vol=100, px=10.0):
    tc.place_order_sync(sym, Side.BUY, OrderType.MARKET, vol)
    tc.try_match_orders_sync({sym: {'close': px, 'volume': 1e9}})
    return tc.positions[sym]


def _saved(tc):
    """与 BacktestEngine._save_context 的 trade_center_state 同构"""
    return {'context': dict(tc.context),
            'trade_center_state': {'account': tc.account.to_dict(),
                                   'positions': {k: v.to_dict() for k, v in tc.positions.items()},
                                   'orders': {k: v.to_dict() for k, v in tc.orders.items()},
                                   'order_id_counter': tc.order_id_counter, 'trade_id_counter': tc.trade_id_counter},
            'saved_end_date': '2024-03-04 14:00:00'}


# ------------------------------------------------------------------ R2-01
def test_r201_order_roundtrip_keeps_frozen_amount():
    init = 1_000_000.0
    tc = TradeCenter(_ctx('hk_stock', cash=init), market_adapter=_Stub())
    oid = tc.place_order_sync('HK1', Side.BUY, OrderType.LIMIT, 100, price=10.0)
    frozen = tc.account.cash_frozen
    assert frozen > 1000.0
    o2 = Order.from_dict(tc.orders[oid].to_dict())
    assert getattr(o2, '_frozen_amount', 0) == pytest.approx(frozen)


def test_r201_restored_active_order_releases_frozen_cash_on_cancel():
    """保存时仍有带冻结的限价买单（盘中模拟盘）→ 恢复 → 撤单：冻结必须回到可用现金"""
    init = 1_000_000.0
    tc = TradeCenter(_ctx('hk_stock', cash=init), market_adapter=_Stub())
    oid = tc.place_order_sync('HK1', Side.BUY, OrderType.LIMIT, 100, price=10.0)
    assert oid in tc.active_orders and tc.account.cash_frozen > 1000.0
    fresh = TradeCenter(_ctx('hk_stock'))
    _engine(fresh)._restore_from_saved_context(_saved(tc))
    assert oid in fresh.active_orders
    assert fresh.account.cash_frozen == tc.account.cash_frozen          # 账户侧照旧恢复
    fake = types.SimpleNamespace(engine=types.SimpleNamespace(trade_center=fresh), context=fresh.context)
    assert BacktestTrader.cancel_order_sync(fake, oid) is True
    assert fresh.account.cash_frozen == pytest.approx(0.0, abs=1e-9)
    assert fresh.account.cash_available == pytest.approx(init, abs=1e-6)


def test_r201_restore_without_new_key_still_works_and_t1_shares_become_available():
    """对照：旧格式（无 _frozen_amount 键）照常恢复；前一日买入的 A 股恢复后次日可卖（既有行为不变）"""
    tc = TradeCenter(_ctx('cn_stock'))
    _buy(tc, SYM, 400)
    assert tc.positions[SYM].available_volume == 0            # T+1 当日冻结
    saved = _saved(tc)
    for o in saved['trade_center_state']['orders'].values():
        o.pop('_frozen_amount', None)
    fresh = TradeCenter(_ctx('cn_stock'))
    _engine(fresh)._restore_from_saved_context(saved)
    assert fresh.positions[SYM].volume == 400
    _roll(_engine(fresh), fresh, D0 + timedelta(days=1))
    oid = fresh.place_order_sync(SYM, Side.SELL, OrderType.MARKET, 400)
    assert oid is not None
    fresh.try_match_orders_sync({SYM: {'close': 10.0, 'volume': 1e9}})
    assert SYM not in fresh.positions


# ------------------------------------------------------------------ R2-02
def test_r202_split_keeps_t1_frozen_shares_frozen_and_ledger_consistent():
    tc = TradeCenter(_ctx('cn_stock'))
    eng = _engine(tc)
    _buy(tc, SYM, 100)                                   # 当日买入：T+1 冻结
    assert tc.positions[SYM].available_volume == 0
    tc.handle_corporate_action(_ev('split', SYM, D0, split_ratio=2.0))
    p = tc.positions[SYM]
    assert p.volume == 200
    assert p.available_volume == 0, '当日买入的冻结股拆股后必须仍冻结'
    assert sum(v for _, v in p.buy_dates) == pytest.approx(200), '批次台账须同比例缩放'
    _roll(eng, tc, D0 + timedelta(days=1))
    p = tc.positions[SYM]
    assert p.available_volume == pytest.approx(200), '次日解冻后可用量 == 持仓量，不得超过'
    assert p.buy_dates == []
    assert tc.place_order_sync(SYM, Side.SELL, OrderType.MARKET, 300) is None, '不许卖出超过持仓的股数'
    oid = tc.place_order_sync(SYM, Side.SELL, OrderType.MARKET, 200)
    tc.try_match_orders_sync({SYM: {'close': 5.0, 'volume': 1e9}})
    assert SYM not in tc.positions
    assert sum(t.volume for t in tc.trades if t.side == Side.SELL) == 200


def test_r202_split_in_t0_market_keeps_ledger_sum_equal_to_volume():
    tc = TradeCenter(_ctx('us_stock'))
    _buy(tc, 'AAPL', 100)
    tc.handle_corporate_action(_ev('split', 'AAPL', D0, split_ratio=1.5))
    p = tc.positions['AAPL']
    assert p.volume == 150 and p.available_volume == 150
    assert sum(v for _, v in p.buy_dates) == pytest.approx(150)
    tc.handle_corporate_action(_ev('split', 'AAPL', D0, split_ratio=0.0))     # 非正比例：no-op（既有）
    assert tc.positions['AAPL'].volume == 150


# ------------------------------------------------------------------ R2-03
@pytest.mark.parametrize('bad', [float('nan'), float('inf'), float('-inf')])
def test_r203_corporate_action_ignores_nonfinite(bad):
    tc = TradeCenter(_ctx('cn_stock'))
    _buy(tc, SYM, 100)
    cash, cost, vol = tc.account.cash_available, tc.positions[SYM].cost_price, tc.positions[SYM].volume
    tc.handle_corporate_action(_ev('dividend', SYM, D0, dividend_per_share=bad, tax_rate=0.1))
    assert tc.positions[SYM].cost_price == pytest.approx(cost), '非有限分红不得清零成本价'
    assert math.isfinite(tc.account.cash_available)
    # 有效分红 + 非有限税率：分红照发，税率回默认 10%
    tc.handle_corporate_action(_ev('dividend', SYM, D0 + timedelta(days=1), dividend_per_share=0.5, tax_rate=bad))
    tc.handle_corporate_action(_ev('bonus', SYM, D0, bonus_ratio=bad))
    tc.handle_corporate_action(_ev('split', SYM, D0, split_ratio=bad))
    p = tc.positions[SYM]
    assert math.isfinite(tc.account.cash_available) and math.isfinite(p.cost_price)
    assert p.volume == vol, '非有限送股 / 拆股比例不得改变持仓'
    assert p.cost_price == pytest.approx(cost - 0.5)
    assert tc.account.cash_available == pytest.approx(cash + 100 * 0.5 * 0.9)


def test_r203_valid_corporate_actions_unchanged():
    """对照：正常分红 / 送股 / 拆股照常生效"""
    tc = TradeCenter(_ctx('cn_stock'))
    _buy(tc, SYM, 400, 10.0)
    _roll(_engine(tc), tc, D0 + timedelta(days=1))
    before = tc.account.cash_available + tc.positions[SYM].volume * tc.positions[SYM].cost_price
    tc.handle_corporate_action(_ev('dividend', SYM, D0 + timedelta(days=1), dividend_per_share=0.5, tax_rate=0.1))
    assert tc.account.cash_available + tc.positions[SYM].volume * tc.positions[SYM].cost_price == \
        pytest.approx(before - 0.1 * 400 * 0.5)
    tc.handle_corporate_action(_ev('bonus', SYM, D0 + timedelta(days=1), bonus_ratio=0.04))
    assert tc.positions[SYM].volume == 416
    tc.handle_corporate_action(_ev('split', SYM, D0 + timedelta(days=1), split_ratio=2.0))
    assert tc.positions[SYM].volume == 832 and tc.positions[SYM].available_volume == 832


# ------------------------------------------------------------------ R2-04
def test_r204_cancel_does_not_relabel_terminal_orders():
    tc = TradeCenter(_ctx('cn_stock'))
    fake = types.SimpleNamespace(engine=types.SimpleNamespace(trade_center=tc), context=tc.context)
    oid = tc.place_order_sync(SYM, Side.BUY, OrderType.MARKET, 100)
    tc.try_match_orders_sync({SYM: {'close': 10.0, 'volume': 1e9}})
    assert tc.orders[oid].status == OrderStatus.FILLED
    assert BacktestTrader.cancel_order_sync(fake, oid) is False
    assert tc.orders[oid].status == OrderStatus.FILLED
    oid2 = tc.place_order_sync(SYM, Side.BUY, OrderType.MARKET, 100)
    tc.orders[oid2].status = OrderStatus.REJECTED
    assert BacktestTrader.cancel_order_sync(fake, oid2) is False
    assert tc.orders[oid2].status == OrderStatus.REJECTED


def test_r204_cancel_active_order_still_works_and_releases_frozen():
    """对照：活跃限价买单撤单 → CANCELLED、冻结释放"""
    init = 1_000_000.0
    tc = TradeCenter(_ctx('hk_stock', cash=init), market_adapter=_Stub())
    fake = types.SimpleNamespace(engine=types.SimpleNamespace(trade_center=tc), context=tc.context)
    oid = tc.place_order_sync('HK1', Side.BUY, OrderType.LIMIT, 100, price=10.0)
    assert tc.account.cash_frozen > 1000.0
    assert BacktestTrader.cancel_order_sync(fake, oid) is True
    assert tc.orders[oid].status == OrderStatus.CANCELLED and oid not in tc.active_orders
    assert tc.account.cash_available == pytest.approx(init, abs=1e-6)


# ------------------------------------------------------------------ R2-05
def test_r205_get_funding_config_returns_independent_copy():
    snapshot = dict(MARKET_CONFIG['global_cryptoswap']['funding'])
    cfg = get_funding_config('global_cryptoswap')
    assert cfg == snapshot
    cfg['rate'] = 99.0
    assert MARKET_CONFIG['global_cryptoswap']['funding'] == snapshot
    assert get_funding_config('cn_stock') is None


# ------------------------------------------------------------------ R2-06
@pytest.mark.parametrize('raw, want', [
    ('NEW', OrderStatus.NEW), ('FILLED', OrderStatus.FILLED), ('CANCELLED', OrderStatus.CANCELLED),
    ('REJECTED', OrderStatus.REJECTED), ('PARTIALLY_FILLED', OrderStatus.PARTIALLY_FILLED),
    ('new', OrderStatus.NEW), ('filled', OrderStatus.FILLED), ('cancelled', OrderStatus.CANCELLED),
    (OrderStatus.FILLED, OrderStatus.FILLED),
])
def test_r206_order_status_from_value(raw, want):
    """规范名 / 旧版小写别名 / 成员 都要转回成员（修前：'FILLED' 抛 TypeError、'NEW' 返回 None）"""
    assert OrderStatus.from_value(raw) is want


def test_r206_order_status_unknown_value_follows_contract():
    assert OrderStatus.from_value('no_such_status', OrderStatus.OTHER) is OrderStatus.OTHER
    with pytest.raises(ValueError):
        OrderStatus.from_value('no_such_status')
    assert OrderStatus.from_value(None) is None


def test_r206_order_status_has_no_pseudo_members():
    """类体里的 dict / frozenset 不得成为枚举成员（修前多出 6 个伪成员）"""
    names = [m.name for m in OrderStatus]
    assert names == ['PENDING_NEW', 'NEW', 'PARTIALLY_FILLED', 'FILLED', 'CANCELLING', 'CANCELLED',
                     'REJECTED', 'EXPIRED', 'OTHER']
    assert isinstance(OrderStatus._COMPAT_MAP, dict)
    assert isinstance(OrderStatus.ACTIVE_STATUSES, frozenset)
    assert OrderStatus.NEW in OrderStatus.ACTIVE_STATUSES and OrderStatus.FILLED not in OrderStatus.ACTIVE_STATUSES
    assert OrderStatus.FILLED in OrderStatus.TERMINAL_STATUSES


def test_r206_restored_orders_keep_terminal_status():
    """断点恢复含已成交订单的上下文不再崩溃，且终态订单不进活跃队列"""
    tc = TradeCenter(_ctx('cn_stock'))
    oid = tc.place_order_sync(SYM, Side.BUY, OrderType.MARKET, 100)
    tc.try_match_orders_sync({SYM: {'close': 10.0, 'volume': 1e9}})
    fresh = TradeCenter(_ctx('cn_stock'))
    _engine(fresh)._restore_from_saved_context(_saved(tc))
    assert fresh.orders[oid].status is OrderStatus.FILLED
    assert fresh.active_orders == {}
    assert fresh.positions[SYM].volume == 100


# ------------------------------------------------------------------ 变异抽查 M5 补测
def test_r207_t1_same_day_sell_is_rejected_and_allowed_next_day():
    """T+1 当日买入当日卖出必须被拦（变异抽查 M5：去掉 place_order_sync 的 T+1 拦截，此前无既有测试能抓到）"""
    tc = TradeCenter(_ctx('cn_stock'))
    _buy(tc, SYM, 400)
    assert tc.positions[SYM].available_volume == 0
    assert tc.place_order_sync(SYM, Side.SELL, OrderType.MARKET, 100) is None
    assert tc.trades == [] or all(t.side == Side.BUY for t in tc.trades)
    _roll(_engine(tc), tc, D0 + timedelta(days=1))
    oid = tc.place_order_sync(SYM, Side.SELL, OrderType.MARKET, 400)
    assert oid is not None
    tc.try_match_orders_sync({SYM: {'close': 10.0, 'volume': 1e9}})
    assert SYM not in tc.positions
