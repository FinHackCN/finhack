"""
FinHack回测模块

基于事件驱动的量化交易回测框架，核心组件：
- BacktestTrader: 回测入口编排（参数/组件装配/策略加载与API注入）
- BacktestEngine: 主回测引擎（事件主循环，内含 TradeCenter 撮合核心）
- EventCenter: 事件中心
- DataCenter: 数据中心
- ContextManager: 上下文管理器

历史注记：core/trade_center.py（废弃并行实现）、trader/old/（第一代引擎）、
events/hooks 与 event_manager（第三代 hook 框架）、performance/、scheduler、
strategy_executor、matching/、instrument.py 均已清理（见 pre-cleanup-20261026 tag）。
"""

from .backtest_trader import BacktestTrader
from .engine.backtest_engine import BacktestEngine, TradeCenter
from .engine.context_manager import ContextManager
from .core.event_center import EventCenter
from .core.data_center import DataCenter

__version__ = "1.0.0"
__author__ = "FinHack Team"

__all__ = [
    "BacktestTrader",
    "BacktestEngine",
    "TradeCenter",
    "ContextManager",
    "EventCenter",
    "DataCenter",
]
