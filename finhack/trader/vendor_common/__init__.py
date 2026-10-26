# -*- coding: utf-8 -*-
"""统一回测 Vendor SPI 公共层。

路由约定：`finhack trader run --vendor=X` 由 core BaseLoader 路由到
`finhack/trader/X/X_trader.py::XTrader`（与 backtest/default 同构），
本包提供跨 vendor 共享的协议（VendorContext/VendorResult/ITraderHost）、
策略 API 绑定件（bind_strategy_apis）、标准绩效（compute_summary）与
能力矩阵（capability_matrix）。
"""
from finhack.trader.vendor_common.base import (
    VendorContext,
    VendorResult,
    ITraderHost,
    bind_strategy_apis,
    compute_summary,
    capability_matrix,
)

__all__ = [
    "VendorContext",
    "VendorResult",
    "ITraderHost",
    "bind_strategy_apis",
    "compute_summary",
    "capability_matrix",
]
