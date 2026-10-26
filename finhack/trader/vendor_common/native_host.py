# -*- coding: utf-8 -*-
"""
NativeHost：把 finhack 内置回测引擎（trader/backtest）适配为 ITraderHost，
产出与外部 vendor 同构的 VendorResult —— 对账流水线的基线方。

用法（编程式）：
    from finhack.trader.vendor_common.native_host import run_native
    res = run_native(args_namespace_like)   # 同 CLI 参数语义

提取路径（全部现成结构，无重复撮合）：
    orders    → context['trade_center'].orders（order_id → Order dataclass 全历史）
    equity    → context['logs']['daily_history']（engine L1532 逐日记录）
    positions → context['trade_center'].positions
    summary   → compute_summary(equity_df, trades_df)（与外部 vendor 同一算子 → 口径唯一）
"""
from __future__ import annotations

import traceback
from typing import Any, Dict, List, Optional

import pandas as pd

from finhack.trader.vendor_common.base import (
    VendorResult, compute_summary, capability_matrix,
)


def _norm_side(v: Any) -> str:
    s = str(getattr(v, 'value', v))
    return s.upper()


def _orders_df(tc) -> pd.DataFrame:
    rows = []
    for oid, o in (getattr(tc, 'orders', None) or {}).items():
        rows.append({
            'order_id': oid,
            'symbol': o.symbol,
            'side': _norm_side(o.side),
            'type': str(getattr(o.order_type, 'value', o.order_type)),
            'price': o.price,
            'volume': float(o.volume),
            'filled_volume': float(o.filled_volume or 0),
            'avg_fill_price': float(o.avg_fill_price or 0),
            'status': str(getattr(o.status, 'value', o.status)),
            'submit_ts': str(o.created_time),
            'fill_ts': str(o.updated_time),
        })
    return pd.DataFrame(rows)


def _order_log(tc) -> List[Dict[str, Any]]:
    """提交序列（与外部 vendor meta.order_log 同构：对账主键）。"""
    out = []
    items = sorted((getattr(tc, 'orders', None) or {}).items(),
                   key=lambda kv: str(getattr(kv[1], 'created_time', '')))
    for oid, o in items:
        out.append({
            'order_ref': oid, 'symbol': o.symbol, 'side': _norm_side(o.side),
            'type': str(getattr(o.order_type, 'value', o.order_type)),
            'price': o.price, 'volume': int(o.volume),
            'ts': str(o.created_time),
        })
    return out


def _equity_df(daily_history: List[Dict[str, Any]]) -> pd.DataFrame:
    rows = []
    prev = None
    for d in daily_history or []:
        total = float(d.get('total_assets') or 0)
        rows.append({
            'date': str(d.get('date')),
            'cash': float(d.get('cash_available', d.get('cash', 0)) or 0),
            'market_value': float(d.get('market_value', 0) or 0),
            'total': total,
            'returns': (total / prev - 1) if prev else 0.0,
        })
        prev = total
    return pd.DataFrame(rows)


def _positions_df(tc) -> pd.DataFrame:
    rows = []
    for sym, p in (getattr(tc, 'positions', None) or {}).items():
        vol = getattr(p, 'volume', None) or getattr(p, 'total_volume', 0)
        if not vol:
            continue
        rows.append({
            'date': '', 'symbol': sym,
            'volume': float(vol),
            'avg_price': float(getattr(p, 'avg_price', 0) or 0),
            'market_value': float(getattr(p, 'market_value', 0) or 0),
        })
    return pd.DataFrame(rows)


def run_native(args, ctx_meta: Optional[Dict[str, Any]] = None) -> VendorResult:
    """驱动 native BacktestTrader 并回收 VendorResult。

    args：与 `finhack trader run --vendor=backtest` 同参数的 Namespace-like 对象。
    """
    from finhack.trader.backtest.backtest_trader import BacktestTrader
    from finhack.trader.vendor_common.base import VendorContext

    ctx = VendorContext.from_args(args, vendor='native')
    bt = BacktestTrader(args)
    bt.run()

    # run 后提取（BacktestTrader.context 存活）
    context = bt.context or {}
    tc = context.get('trade_center')
    res = VendorResult()
    res.orders_df = _orders_df(tc)
    res.equity_df = _equity_df((context.get('logs') or {}).get('daily_history'))
    res.positions_df = _positions_df(tc)
    trades = res.orders_df
    # trades 表：成交订单投影（native 以订单为粒度；filled_volume>0 即有成交）
    if not trades.empty:
        res.trades_df = trades[trades['filled_volume'] > 0][
            ['order_id', 'symbol', 'side', 'avg_fill_price', 'filled_volume']].rename(
            columns={'avg_fill_price': 'price', 'filled_volume': 'volume'})
        res.trades_df = res.trades_df.assign(commission=0.0, tax=0.0,
                                             ts=trades.loc[res.trades_df.index, 'submit_ts'])
    res.summary = compute_summary(res.equity_df, res.trades_df)
    res.summary['orders_submitted'] = int(len(res.orders_df))
    res.meta = {
        'ctx': dict(ctx_meta or ctx.snapshot()),
        'fills_semantics': {'entry_price': 'current_bar_close',
                            'partial_fill': True, 'liquidity': False,
                            't_plus_1': True, 'modify': False},
        'capability': capability_matrix('native'),
        'order_log': _order_log(tc),
    }
    return res
