"""
回测核心组件模块

包含核心组件：
- EventCenter: 事件中心
- DataCenter: 数据中心
- StrategyExecutor: 策略执行器

TradeCenter 已移至 engine/backtest_engine.py（唯一真身，适配器驱动）。
"""

from .event_center import EventCenter
from .data_center import DataCenter
from .strategy_executor import StrategyExecutor

__all__ = [
    "EventCenter",
    "DataCenter",
    "StrategyExecutor"
] 