# -*- coding: utf-8 -*-
"""v18（2026-12-15）：回测策略看到的 context['account'] / context['positions'] 必须是实时状态。

  B148  默认回测引擎里 context['account'] 自初始化后恒为初始资金、context['positions'] 从不存在（恒空）：
        按 README 写的策略（读 context['positions'][code]['volume']、context['account']['cash_available']）
        会从不卖出、每次调仓都按初始资金下单然后被撮合中心以「资金不足」拒掉。
        现在 _process_event_sync 每个事件分发前把撮合中心的账户 / 持仓写回 context。
"""
import types
from datetime import datetime, date


class TestB148:
    def _engine(self):
        from finhack.trader.backtest.engine.backtest_engine import BacktestEngine
        e = BacktestEngine.__new__(BacktestEngine)
        e._last_synced_date = None
        e.context = {'settings': {}, 'account': {'cash_available': 1_000_000.0, 'total_assets': 1_000_000.0}}
        held = types.SimpleNamespace(volume=100, available_volume=100, cost_price=10.0, last_price=12.0,
                                     market_value=1200.0, unrealized_pnl=200.0, position_side='long')
        dust = types.SimpleNamespace(volume=1e-6, available_volume=0, cost_price=1.0, last_price=1.0,
                                     market_value=0.0, unrealized_pnl=0.0, position_side='long')
        acct = types.SimpleNamespace(total_assets=1_012_000.0, cash_available=1_010_800.0, cash_frozen=0.0,
                                     market_value=1200.0, pnl_unrealized=200.0, pnl_realized=0.0)
        e.trade_center = types.SimpleNamespace(account=acct, positions={'600000.SH': held, '000001.SZ': dust},
                                               market_adapter=None)
        return e

    def test_sync_context_state_copies_account_and_positions(self):
        e = self._engine()
        e._sync_context_state()
        acc = e.context['account']
        assert acc['cash_available'] == 1_010_800.0            # 修前：恒为初始资金 1,000,000
        assert acc['total_assets'] == 1_012_000.0 and acc['market_value'] == 1200.0
        assert set(e.context['positions']) == {'600000.SH'}     # 尘埃持仓不列；修前：这个键根本不存在
        p = e.context['positions']['600000.SH']
        assert p['volume'] == 100 and p['avg_price'] == 10.0 and p['cost_price'] == 10.0
        assert p['last_close'] == 12.0 and p['total_value'] == 1200.0 and p['side'] == 'long'

    def test_process_event_refreshes_state_before_dispatch(self):
        from finhack.trader.backtest.events import EventTypeEnum
        e = self._engine()
        ev = types.SimpleNamespace(event_type=EventTypeEnum.ON_TIME, event_time=datetime(2024, 1, 2, 14, 50))
        e._process_event_sync(ev, strategy=None)
        assert e.context['current_dt'] == ev.event_time
        assert e.context['account']['cash_available'] == 1_010_800.0
        assert '600000.SH' in e.context['positions']

    def test_no_trade_center_is_tolerated(self):
        e = self._engine()
        e.trade_center = None
        e._sync_context_state()                                 # 不抛
        assert e.context['account']['cash_available'] == 1_000_000.0
