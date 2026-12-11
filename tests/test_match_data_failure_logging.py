# -*- coding: utf-8 -*-
"""撮合行情获取失败的可见性（F2 回归，2026-12-12）。

背景（回测引擎审计 v2 P2 项）：TradeCenter.try_match_orders（事件驱动撮合接口）在
1m 下从 DataCenter 取行情失败时 `except Exception: pass` → market_data 为空 → 本时点
全部活跃订单不撮合，且没有任何日志。数据层任何异常（缓存键错/列缺失/路径坏）都表现
为「策略零成交且无日志可查」——与已修的 us 黑洞 #2 同族。

本文件锁：
  1. 取行情抛异常 → WARNING 落日志（含标的/频率/时间窗/异常摘要），撮合不执行、
     订单状态与活跃队列原样保留（不静默丢单，下一时点仍可撮合）；
  2. 连续失败 >=3 次升 ERROR，成功后计数归零（再次失败回到 WARNING）；
  3. 成功路径行为不变：行情照常提取并交给 try_match_orders_sync。
"""
from types import SimpleNamespace

import pandas as pd
import pytest
from loguru import logger

SYMBOL = 'ZN2611.SHF'
OTHER = 'CU2612.SHF'


@pytest.fixture
def log_sink():
    """捕获 loguru 日志（TradeCenter 经 finhack.library.log.Log.logger 写 loguru）。"""
    records = []
    hid = logger.add(lambda msg: records.append((msg.record['level'].name, msg.record['message'])),
                     level='DEBUG')
    yield records
    logger.remove(hid)


def _tc_with_active_order(cn_future_1m_tc):
    from finhack.trader.backtest.models.enums import OrderStatus, OrderType, Side
    from finhack.trader.backtest.models.order import Order
    tc = cn_future_1m_tc
    order = Order(account_id='test_account', symbol=SYMBOL, side=Side.BUY,
                  order_type=OrderType.MARKET, volume=2, order_id='o1',
                  status=OrderStatus.NEW)
    tc.orders[order.order_id] = order
    tc.active_orders[order.order_id] = order
    return tc, order


class _RaisingDataCenter:
    def __init__(self):
        self.calls = 0

    def get_klines(self, **kw):
        self.calls += 1
        raise RuntimeError('cache key boom')


class _OkDataCenter:
    def __init__(self):
        self.calls = 0

    def get_klines(self, **kw):
        self.calls += 1
        idx = pd.MultiIndex.from_tuples(
            [(pd.Timestamp('2026-01-05 09:34'), SYMBOL), (pd.Timestamp('2026-01-05 09:34'), OTHER)],
            names=['time', 'code'])
        return pd.DataFrame({'close': [24440.0, 71000.0], 'volume': [100.0, 50.0]}, index=idx)


def test_failure_logs_warning_and_keeps_orders(cn_future_1m_tc, log_sink, monkeypatch):
    tc, order = _tc_with_active_order(cn_future_1m_tc)
    tc.data_center = _RaisingDataCenter()
    synced = []
    monkeypatch.setattr(tc, 'try_match_orders_sync', lambda md: synced.append(md))

    tc.try_match_orders(SimpleNamespace())          # 事件不带 market_data → 走 DataCenter 取数

    assert synced == [], '行情失败时不应调用撮合'
    assert order.status.value == 'NEW' and order.order_id in tc.active_orders
    warns = [m for lv, m in log_sink if lv == 'WARNING' and '撮合行情获取失败' in m]
    assert len(warns) == 1
    for needle in ('连续第 1 次', 'codes=', SYMBOL, 'freq=1m', '窗口=', 'RuntimeError: cache key boom'):
        assert needle in warns[0], f'日志缺字段 {needle!r}: {warns[0]}'


def test_streak_escalates_to_error_and_resets(cn_future_1m_tc, log_sink, monkeypatch):
    tc, _ = _tc_with_active_order(cn_future_1m_tc)
    bad = _RaisingDataCenter()
    tc.data_center = bad
    synced = []
    monkeypatch.setattr(tc, 'try_match_orders_sync', lambda md: synced.append(md))

    for _ in range(3):
        tc.try_match_orders(SimpleNamespace())
    levels = [lv for lv, m in log_sink if '撮合行情获取失败' in m]
    assert levels == ['WARNING', 'WARNING', 'ERROR']
    assert synced == [] and tc._match_data_fail_streak == 3

    tc.data_center = _OkDataCenter()                 # 恢复：撮合照常、计数归零
    tc.try_match_orders(SimpleNamespace())
    assert len(synced) == 1 and tc._match_data_fail_streak == 0

    tc.data_center = bad                              # 再次失败回到 WARNING
    n_before = len([1 for lv, m in log_sink if '撮合行情获取失败' in m])
    tc.try_match_orders(SimpleNamespace())
    tail = [lv for lv, m in log_sink if '撮合行情获取失败' in m][n_before:]
    assert tail == ['WARNING'] and tc._match_data_fail_streak == 1


def test_success_path_unchanged(cn_future_1m_tc, monkeypatch):
    tc, order = _tc_with_active_order(cn_future_1m_tc)
    tc.data_center = _OkDataCenter()
    synced = []
    monkeypatch.setattr(tc, 'try_match_orders_sync', lambda md: synced.append(md))

    tc.try_match_orders(SimpleNamespace())

    assert len(synced) == 1
    assert synced[0] == {SYMBOL: {'close': 24440.0, 'volume': 100.0}}
    assert tc._match_data_fail_streak == 0


def test_empty_result_is_not_counted_as_failure(cn_future_1m_tc, log_sink, monkeypatch):
    """窗口内无 bar（空结果、无异常）不算失败：不告警、计数不增、不撮合。"""
    tc, _ = _tc_with_active_order(cn_future_1m_tc)

    class _Empty:
        def get_klines(self, **kw):
            return pd.DataFrame()

    tc.data_center = _Empty()
    monkeypatch.setattr(tc, 'try_match_orders_sync', lambda md: pytest.fail('空行情不应撮合'))
    tc.try_match_orders(SimpleNamespace())
    assert not [m for lv, m in log_sink if '撮合行情获取失败' in m]
    assert tc._match_data_fail_streak == 0
