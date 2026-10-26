# -*- coding: utf-8 -*-
"""
FinhackBridgeStrategy：nautilus Strategy 子类，把 finhack 策略宿主挂进 nautilus 事件循环。

v2 模式（参照官方 examples/backtest/synthetic_data_pnl_test.py）：
StrategyConfig 子类携带宿主引用 → Strategy.__init__(config)。

- on_start：订阅全部标的日线 bar（EXTERNAL 聚合源）+ host.on_strategy_start
- on_bar：每交易日首根 bar 触发一次 host.on_bar_close（bar ts_event = 收盘时刻）
- on_stop：host.on_strategy_end
"""
from __future__ import annotations

from typing import Any, List


class FinhackBridgeStrategy:
    def __new__(cls, host, bar_types):
        from nautilus_trader.config import StrategyConfig
        from nautilus_trader.trading import Strategy

        class _BridgeConfig(StrategyConfig):
            def __new__(cls, *args, **kwargs):
                # msgspec __new__ 会按结构校验位置/关键字参数，先丢弃非结构字段
                kwargs.pop("host", None)
                kwargs.pop("bar_types", None)
                return super().__new__(cls)

            def __init__(self, host, bar_types):
                super().__init__()
                self.host = host
                self.bar_types = bar_types

        class _Impl(Strategy):
            def __init__(self, config: _BridgeConfig):
                super().__init__(config)
                self._host = config.host
                self._bar_types = config.bar_types
                self._fired: set = set()

            def on_start(self):
                for bt in self._bar_types:
                    self.subscribe_bars(bt)
                self._host.on_strategy_start()

            def on_stop(self):
                self._host.on_strategy_end()

            def on_bar(self, bar):
                # 日线 bar 到达 → 当日收盘事件：按交易日去重（多标的同日只触发一次调度）
                ts_ms = bar.ts_event // 1_000_000
                day_key = ts_ms // 86_400_000  # UTC 日界
                if day_key in self._fired:
                    return
                self._fired.add(day_key)
                from datetime import datetime, timezone
                dt = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).replace(tzinfo=None)
                # host 以“当日视角”驱动（日线 bar 的收盘时刻）
                self._host.on_bar_close(dt)

        impl = _Impl(_BridgeConfig(host=host, bar_types=bar_types))
        return impl


def make_bar_type(instrument_id_str: str, timeframe: str = "1-DAY"):
    """构造 BarType（<instrument>-1-DAY-LAST-EXTERNAL）。"""
    from nautilus_trader.model import BarType
    return BarType.from_str(f"{instrument_id_str}-1-DAY-LAST-EXTERNAL")
