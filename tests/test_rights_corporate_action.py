# -*- coding: utf-8 -*-
"""配股（rights）公司行为事件的显式处置（F4 回归，2026-12-12）。

背景（回测引擎审计 v2 P2 项）：handle_corporate_action 的 gate 含 'rights'，但内层只有
dividend / bonus / split / dividend_bonus 四个分支——配股事件无处理、无日志，却被加入
_processed_corporate_actions（防重复集合）标成「已处理」。回测不处理配股（视为放弃
认购）可以作为默认，但必须显式告知，且不污染防重复集合。

本文件锁：
  1. 持仓标的的配股事件 → INFO「配股不处理（回测视为放弃认购）」（含配股比例/配股价），
     持仓与现金不变，_processed_corporate_actions 保持为空；
  2. 未持仓标的的配股事件 → 安静跳过（与其他公司行为一致），同样不入集合；
  3. 同日同标的的分红事件不被配股事件「占位」：照常入账并入集合。
"""
from datetime import date, datetime
from types import SimpleNamespace

import pytest
from loguru import logger

SYMBOL = '600036.SH'
EX_DATE = date(2024, 4, 1)


@pytest.fixture
def log_sink():
    records = []
    hid = logger.add(lambda msg: records.append((msg.record['level'].name, msg.record['message'])),
                     level='DEBUG')
    yield records
    logger.remove(hid)


def _event(action_type, **extra):
    data = {'symbol': SYMBOL, 'action_type': action_type, 'ex_date': EX_DATE}
    data.update(extra)
    return SimpleNamespace(data=data, event_time=datetime(2024, 4, 1, 8, 30))


def _with_position(tc):
    from finhack.trader.backtest.models.enums import PositionSide
    from finhack.trader.backtest.models.position import Position
    tc.positions[SYMBOL] = Position(account_id='test_account', symbol=SYMBOL,
                                    position_side=PositionSide.LONG, volume=1000,
                                    available_volume=1000, cost_price=30.0)
    return tc.positions[SYMBOL]


def test_rights_event_logged_and_not_recorded(cn_stock_tc, log_sink):
    tc = cn_stock_tc
    pos = _with_position(tc)
    cash_before = tc.account.cash_available

    tc.handle_corporate_action(_event('rights', rights_ratio=0.1, rights_price=5.0))

    infos = [m for lv, m in log_sink if lv == 'INFO' and '配股不处理' in m]
    assert len(infos) == 1
    for needle in (SYMBOL, '每10股配1股', '配股价5.00', '放弃认购'):
        assert needle in infos[0], infos[0]
    assert tc._processed_corporate_actions == set(), '配股不应污染防重复集合'
    assert (pos.volume, pos.available_volume, pos.cost_price) == (1000, 1000, 30.0)
    assert tc.account.cash_available == cash_before


def test_rights_not_held_is_quiet(cn_stock_tc, log_sink):
    tc = cn_stock_tc
    tc.handle_corporate_action(_event('rights', rights_ratio=0.1, rights_price=5.0))
    assert not [m for lv, m in log_sink if '配股' in m]
    assert tc._processed_corporate_actions == set()


def test_dividend_same_day_still_processed_after_rights(cn_stock_tc, log_sink):
    tc = cn_stock_tc
    pos = _with_position(tc)
    tc.handle_corporate_action(_event('rights', rights_ratio=0.1, rights_price=5.0))

    tc.handle_corporate_action(_event('dividend', dividend_per_share=1.0, tax_rate=0.10))

    assert tc.account.cash_available == pytest.approx(1000000.0 + 900.0)   # 1000 股 × 1 元 × (1-10%)
    assert pos.cost_price == pytest.approx(29.0)
    assert tc._processed_corporate_actions == {(SYMBOL, str(EX_DATE), 'dividend')}
