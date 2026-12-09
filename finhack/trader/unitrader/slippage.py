# -*- coding: utf-8 -*-
"""滑点模型（paper 与回测共用公式，M8-3b「参数同源」）。

与回测引擎 `finhack.trader.backtest.engine.trade_center.TradeCenter
._apply_slippage` 保持同一公式与同一参数名（slip_type/slip_value）：
  pricerelated: BUY/SHORT_CLOSE → price*(1+v)；SELL/SHORT_OPEN → price*(1-v)
  fixed:        BUY/SHORT_CLOSE → price+v；  SELL/SHORT_OPEN → price-v
  其他类型：不滑

期货 tick_size 取整（不利方向）在 paper 股票语义下不启用（tick_size=0），
与回测对非期货市场的行为一致。

等价性由 test/paper/test_paper_matching.py::test_slippage_equivalence
对回测实现逐参数网格断言——改任何一侧必须先改测试。
"""
from __future__ import annotations

from typing import Optional


def apply_slippage(price: float, side: str, slip_type: str = 'pricerelated',
                   slip_value: float = 0.001,
                   tick_size: Optional[float] = None) -> float:
    """应用滑点（公式与回测 trade_center._apply_slippage 逐分支一致）。"""
    import math as _math

    s = str(getattr(side, 'value', side)).upper()
    if slip_type == 'pricerelated':
        if s in ('BUY', 'SHORT_CLOSE'):
            result = price * (1 + slip_value)
        else:  # SELL / SHORT_OPEN
            result = price * (1 - slip_value)
    elif slip_type == 'fixed':
        if s in ('BUY', 'SHORT_CLOSE'):
            result = price + slip_value
        else:
            result = price - slip_value
    else:
        return price

    if tick_size and tick_size > 0:
        if s in ('BUY', 'SHORT_CLOSE'):
            result = _math.ceil(result / tick_size) * tick_size
        else:
            result = _math.floor(result / tick_size) * tick_size
    return result


def slip_bps(px_raw: float, price: float) -> float:
    """滑点幅度（bp，带符号）：正=买方向多付/卖方向少收的量级。"""
    if not px_raw:
        return 0.0
    return (price - px_raw) / px_raw * 1e4
