"""
中国股票市场适配器

包含：
- CnStockAdapter: 股票市场适配器（费率/涨跌停等规则在 cn_stock_trading_rules_versions.py 版本化维护）

（原 events_config.py / trading_rules.py 仅被本 __init__ 导出、全库零使用，
属早期骨架残留，已删除——见 pre-struct2-20261026 tag。）
"""

from .cn_stock_adapter import CnStockAdapter

__all__ = [
    "CnStockAdapter",
]
