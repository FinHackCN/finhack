# -*- coding: utf-8 -*-
"""期货/合约「持仓不足缩减卖出量」分支的成交记录重算（回测引擎审计 v2 §五 P3 项）。

背景：`_execute_trade_sync` 的 SELL 分支在可用持仓小于成交量且市场为保证金市场时，
把 fill_volume 缩减到可用量，并重算了 contract_value / commission / total_cost，
但 `fill_amount` 与 `tax` 两个局部变量仍是缩减前的值，于是：
  - `trade.amount` = 申请量 × 价格（虚高）；
  - `trade.tax` = 按申请量算的税（total_cost 用的是重算值，trade 记录与扣费口径不一致）；
  - `order.filled_amount` / `order.avg_fill_price` 随之虚高（均价 = 申请量价 / 实际量）。
现金结算走 trade.volume / trade.price，不受影响——所以是记录层缺陷（P3）。

数据均为内存构造（conftest 夹具上下文 + 直接调 _execute_trade_sync），不触碰真实行情。
"""
from datetime import datetime

import pytest

D1, D2 = datetime(2026, 3, 2, 15, 0), datetime(2026, 3, 4, 15, 0)
SYMBOL = 'IF2603.CFX'
PX = 10.0


def _fill(tc, side, volume, dt, price=PX):
    """模拟一笔成交（绕过撮合，聚焦成交记录）。返回 (order, trade)。"""
    from finhack.trader.backtest.models.enums import OrderStatus, OrderType
    from finhack.trader.backtest.models.order import Order
    order = Order(account_id='test_account', symbol=SYMBOL, side=side,
                  order_type=OrderType.MARKET, volume=volume,
                  order_id=f'o{len(tc.trades) + 1}', status=OrderStatus.NEW)
    tc.context['current_dt'] = dt
    tc._execute_trade_sync(order, price, volume)
    assert tc.trades, '成交未执行'
    return order, tc.trades[-1]


def test_reduced_sell_records_use_reduced_volume(cn_future_tc):
    """买 100 后申请卖 150：成交记录 / 订单累计额 / 均价都按实际 100 手算。"""
    from finhack.trader.backtest.models.enums import OrderStatus, Side
    tc = cn_future_tc
    tc.context['settings'].update(open_commission=0.0, close_commission=1e-4, min_commission=0.0)
    _fill(tc, Side.BUY, 100, D1)

    order, trade = _fill(tc, Side.SELL, 150, D2)

    assert trade.volume == 100                                   # 缩减到可用量
    assert trade.amount == pytest.approx(100 * PX)               # 修前：150 * PX
    assert trade.commission == pytest.approx(100 * PX * 1e-4)
    assert order.filled_volume == 100
    assert order.filled_amount == pytest.approx(100 * PX)        # 修前：150 * PX
    assert order.avg_fill_price == pytest.approx(PX)             # 修前：15.0
    assert order.status == OrderStatus.PARTIALLY_FILLED


def test_reduced_sell_tax_follows_reduced_amount(cn_future_tc, monkeypatch):
    """trade.tax 与 total_cost 同口径：按缩减后的成交额算（修前 trade.tax 仍按申请额）。"""
    from finhack.trader.backtest.models.enums import Side
    tc = cn_future_tc
    tc.context['settings'].update(open_commission=0.0, close_commission=1e-4, min_commission=0.0)
    monkeypatch.setattr(tc, '_calculate_tax', lambda amount, side: amount * 0.001)
    _fill(tc, Side.BUY, 100, D1)

    _, trade = _fill(tc, Side.SELL, 150, D2)

    assert trade.tax == pytest.approx(100 * PX * 0.001)          # 修前：150 * PX * 0.001


def test_reduced_sell_settles_like_direct_sell_of_available(cn_future_tc):
    """对照：缩减卖出 150→100 与直接卖 100 的现金 / 持仓终态一致（记录层修复不动的部分）。"""
    from conftest import _make_context
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    from finhack.trader.backtest.models.enums import Side
    ctx = _make_context('cn_future', '1d', 1_000_000)
    ctx['settings']['close_tax'] = 0.0
    tc_direct = TradeCenter(ctx)
    for tc in (cn_future_tc, tc_direct):
        tc.context['settings'].update(open_commission=0.0, close_commission=1e-4, min_commission=0.0)
        _fill(tc, Side.BUY, 100, D1)
    _fill(cn_future_tc, Side.SELL, 150, D2)
    _fill(tc_direct, Side.SELL, 100, D2)

    assert cn_future_tc.account.cash_available == pytest.approx(tc_direct.account.cash_available)
    assert cn_future_tc.account.market_value == pytest.approx(tc_direct.account.market_value)
    assert cn_future_tc.positions.keys() == tc_direct.positions.keys()
