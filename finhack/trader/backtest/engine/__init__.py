"""
回测引擎核心模块

包含：
- BacktestEngine: 主回测引擎（内含 TradeCenter）
- ContextManager: 上下文管理器
"""

from .backtest_engine import BacktestEngine, TradeCenter
from .context_manager import ContextManager

__all__ = [
    "BacktestEngine",
    "TradeCenter",
    "ContextManager",
]
