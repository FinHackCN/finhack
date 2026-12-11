# -*- coding: utf-8 -*-
"""平今/平昨按成交量拆分计费 + 买入批次台账（F9 回归，2026-12-12）。

背景（回测引擎审计 v2 P2 项）：
  ① `_is_close_today`「持仓里任一笔当日买入即整单按平今费率」——分批建仓后部分平仓，
     历史仓位被多算平今费率（股指平今/平昨差 ~10 倍）；
  ② T+0 市场（期货/crypto）BUY 从不写 buy_dates，卖出消费也只扣 available_volume →
     平今判定恒 False，平今费率从未生效；
  ③ 平今费率未配置（conf / OrderCost 默认 0）时旧分支把 0 当「零费率」→ 整单只收
     最低佣金。

修复口径：
  - 买入批次台账全市场记账；卖出 FIFO 消费（先平旧仓后平今仓——与 API 默认
    close_today=False 的平昨优先语义、T+1「先扣 available 再 FIFO」一致；非「平今优先」）；
  - 平今量 = 本次卖出按 FIFO 触及的当日批次量；平今/平昨两段分别按各自费率计，
    min_commission 对整笔只兜底一次；
  - 平今费率未配置（None/0）或与平昨费率相同 → 整单按平昨费率、单次乘法（与历史
    结果逐位一致）。

数据均为内存构造（conftest 夹具上下文 + 直接调 _execute_trade_sync），不触碰真实行情。
"""
from datetime import datetime

import pytest

from conftest import _make_context

SYMBOL = 'IF2603.CFX'
D1, D2, D3 = (datetime(2026, 3, d, 15, 0) for d in (2, 4, 5))
PX = 10.0


def _tc(market, close=1e-4, today=1e-3, minc=0.0, open_=0.0):
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    ctx = _make_context(market, '1d', 1_000_000)
    ctx['settings'].update(open_commission=open_, close_commission=close,
                           close_today_commission=today, min_commission=minc)
    ctx['settings'].pop('close_tax', None)
    ctx['settings']['close_tax'] = 0.0
    return TradeCenter(ctx)


def _fill(tc, side, volume, dt, price=PX, symbol=SYMBOL):
    """模拟一笔成交（绕过撮合，聚焦费用与台账）。"""
    from finhack.trader.backtest.models.enums import OrderStatus, OrderType
    from finhack.trader.backtest.models.order import Order
    order = Order(account_id='test_account', symbol=symbol, side=side,
                  order_type=OrderType.MARKET, volume=volume,
                  order_id=f'o{len(tc.trades) + 1}', status=OrderStatus.NEW)
    tc.context['current_dt'] = dt
    tc._execute_trade_sync(order, price, volume)
    assert tc.trades, '成交未执行'
    return tc.trades[-1]


# ---------------------------------------------------------------------------
# FIFO 消费助手
# ---------------------------------------------------------------------------

def test_consume_lots_fifo_partial_and_overflow():
    from finhack.trader.backtest.engine.trade_center import _consume_lots_fifo
    lots = [(D1, 100), (D2, 100), (D3, 50)]
    remaining, closed = _consume_lots_fifo(lots, 150)
    assert closed == [(D1, 100), (D2, 50)]            # 旧批次先平
    assert remaining == [(D2, 50), (D3, 50)]
    assert lots == [(D1, 100), (D2, 100), (D3, 50)]   # 不就地修改入参
    # 卖出量超过台账总量：台账清空，不出负数
    remaining, closed = _consume_lots_fifo(lots, 1000)
    assert remaining == [] and sum(v for _, v in closed) == 250
    assert _consume_lots_fifo([], 10) == ([], [])


# ---------------------------------------------------------------------------
# T+0（期货）：批次台账 + FIFO 拆分
# ---------------------------------------------------------------------------

def test_t0_fifo_split_only_today_lots_get_close_today_rate(cn_future_tc):
    """跨日分批买入 100+100，当日再买 50：卖 150（FIFO=前两批）全按平昨；
    再卖 100（第二批余 50 + 当日 50）→ 平今 50/100。"""
    tc = cn_future_tc
    tc.context['settings'].update(open_commission=0.0, close_commission=1e-4,
                                  close_today_commission=1e-3, min_commission=0.0)
    from finhack.trader.backtest.models.enums import Side
    _fill(tc, Side.BUY, 100, D1)
    _fill(tc, Side.BUY, 100, D2)
    _fill(tc, Side.BUY, 50, D3)
    pos = tc.positions[SYMBOL]
    assert sum(v for _, v in pos.buy_dates) == pos.volume == 250    # 台账随买入累积

    t1 = _fill(tc, Side.SELL, 150, D3)
    assert t1.commission == pytest.approx(1500 * 1e-4)
    assert sum(v for _, v in pos.buy_dates) == pos.volume == 100     # 台账随卖出 FIFO 消费

    t2 = _fill(tc, Side.SELL, 100, D3)
    assert t2.commission == pytest.approx(500 * 1e-4 + 500 * 1e-3)   # 平昨 50 手 + 平今 50 手
    assert SYMBOL not in tc.positions


def test_t0_whole_day_round_trip_is_all_close_today(cn_future_tc):
    from finhack.trader.backtest.models.enums import Side
    tc = cn_future_tc
    tc.context['settings'].update(open_commission=0.0, close_commission=1e-4,
                                  close_today_commission=1e-3, min_commission=0.0)
    _fill(tc, Side.BUY, 100, D1)
    t = _fill(tc, Side.SELL, 100, D1)
    assert t.commission == pytest.approx(1000 * 1e-3)                 # 修前：恒按平昨 0.1


def test_t0_short_side_fifo_split(cn_future_tc):
    """空头同样记账：隔日开空 100 + 当日开空 100，当日平空 150 → 平今 50。"""
    from finhack.trader.backtest.models.enums import Side
    tc = cn_future_tc
    tc.context['settings'].update(open_commission=0.0, close_commission=1e-4,
                                  close_today_commission=1e-3, min_commission=0.0)
    _fill(tc, Side.SHORT_OPEN, 100, D1)
    _fill(tc, Side.SHORT_OPEN, 100, D2)
    t = _fill(tc, Side.SHORT_CLOSE, 150, D2)
    assert t.commission == pytest.approx(1000 * 1e-4 + 500 * 1e-3)
    assert sum(v for _, v in tc.positions[SYMBOL + '_SHORT'].buy_dates) == 50


# ---------------------------------------------------------------------------
# 平今费率未配置 / 与平昨相同：整单按平昨，逐位一致
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('today', [0.0, None, 1e-4])
def test_unconfigured_close_today_rate_equals_legacy(cn_future_tc, today):
    """conf 默认 close_today_commission=0：当日回转佣金 == 金额×平昨费率（逐位相等），
    不因台账生效而变成「只收最低佣金」（crypto 最低佣金为 0 → 整笔免佣）。"""
    from finhack.trader.backtest.models.enums import Side
    tc = cn_future_tc
    tc.context['settings'].update(open_commission=0.0, close_commission=1e-4,
                                  min_commission=0.0)
    if today is None:
        tc.context['settings'].pop('close_today_commission', None)   # 键不存在（未配置）
    else:
        tc.context['settings']['close_today_commission'] = today
    _fill(tc, Side.BUY, 100, D1)
    t = _fill(tc, Side.SELL, 100, D1)
    assert t.commission == 1000 * 1e-4          # 精确相等（单次乘法，无浮点尾差）


def test_min_commission_applies_once_per_fill(cn_future_tc):
    from finhack.trader.backtest.models.enums import Side
    tc = cn_future_tc
    tc.context['settings'].update(open_commission=0.0, close_commission=1e-4,
                                  close_today_commission=1e-3, min_commission=5.0)
    _fill(tc, Side.BUY, 1, D1)
    _fill(tc, Side.BUY, 1, D3)
    t = _fill(tc, Side.SELL, 2, D3)
    assert t.commission == 5.0                  # 两段合计 0.001+0.01 < 5 → 整笔兜底一次


def test_legacy_call_without_volume_unchanged(cn_future_tc):
    from finhack.trader.backtest.models.enums import Side
    tc = cn_future_tc
    tc.context['settings'].update(close_commission=1e-4, close_today_commission=1e-3, min_commission=0.0)
    # 不带成交数量的旧调用：无法拆分，整单按平昨费率（即使持仓里有当日批次）
    _fill(tc, Side.BUY, 100, D1)
    assert tc._calculate_commission(1000.0, Side.SELL) == 1000.0 * 1e-4
    assert tc._calculate_commission(1000.0, Side.SELL, SYMBOL) == 1000.0 * 1e-4
    assert tc._calculate_commission(1000.0, Side.BUY, SYMBOL) == 1000.0 * 0.0003
    assert tc._calculate_commission(1000.0, Side.SELL, SYMBOL, volume=100) == 1000.0 * 1e-3   # 对照：带量才拆


# ---------------------------------------------------------------------------
# T+1（A股）：卖出先消耗已解冻份额——只有动到当日冻结批次才算平今
# ---------------------------------------------------------------------------

def _t1_tc(today):
    tc = _tc('cn_stock', close=3e-4, today=today, minc=0.0)
    from finhack.trader.backtest.models.enums import Side
    _fill(tc, Side.BUY, 100, D1, symbol='600036.SH')
    pos = tc.positions['600036.SH']
    assert pos.available_volume == 0 and len(pos.buy_dates) == 1     # 当日买入冻结
    # 次日盘前解冻（BacktestEngine._handle_before_market_sync 的同款效果）
    pos.available_volume = pos.volume
    pos.buy_dates = []
    _fill(tc, Side.BUY, 50, D2, symbol='600036.SH')                   # 当日加仓 → 新冻结批次
    assert pos.available_volume == 100 and len(pos.buy_dates) == 1
    return tc


@pytest.mark.parametrize('today', [2e-3, 0.0])
def test_t1_selling_old_shares_after_same_day_buy_is_not_close_today(today):
    """当日买 50 后卖出旧仓 60 股：平今量 0 → 全按平昨费率 0.6×...；
    修前：整单按平今费率（配置 0.002 → 1.2；未配置 0 → 只收最低佣金 5.0）。"""
    from finhack.trader.backtest.models.enums import Side
    tc = _t1_tc(today)
    t = _fill(tc, Side.SELL, 60, D2, symbol='600036.SH')
    assert t.commission == pytest.approx(600 * 3e-4)
    pos = tc.positions['600036.SH']
    assert pos.volume == 90 and pos.available_volume == 40            # 可用 100-60
    assert len(pos.buy_dates) == 1 and pos.buy_dates[0][1] == 50      # 当日批次原样冻结


def test_t1_close_today_volume_mirrors_consumption(cn_stock_tc):
    """_close_today_volume 与卖出消费同序：可用 100、冻结 50 → 卖 60 平今 0；卖 130 平今 30。"""
    from finhack.trader.backtest.models.enums import Side
    tc = _t1_tc(2e-3)
    assert tc._close_today_volume('600036.SH', Side.SELL, 60) == 0
    assert tc._close_today_volume('600036.SH', Side.SELL, 130) == pytest.approx(30)
    assert tc._close_today_volume('600036.SH', Side.SELL, 200) == pytest.approx(50)   # 封顶于冻结量
    assert tc._close_today_volume('600036.SH', Side.BUY, 60) == 0
    assert tc._close_today_volume('000001.SZ', Side.SELL, 60) == 0                   # 无持仓
