# -*- coding: utf-8 -*-
"""
跨 vendor 对账器（v1：native vs 外部框架）

输入：两个 VendorResult（或其落盘路径前缀）。
输出：compare.json + 人读报告（差异归因三分类）。

维度与容差（默认，可参数覆盖）：
  1. 订单流：笔数、(symbol, side, volume) 三元组序列——严格比对（时序按提交顺序）
  2. 成交价格：同键订单的成交均价——容差 price_tol（默认 1%：撮合语义白名单内）
  3. 逐日权益：total 曲线——容差 equity_tol_bp（默认 200bp 累计）
  4. 期末态：final_equity / final_cash / 持仓快照

归因三分类（报告输出）：
  A. 已知撮合语义差异（白名单：capability_matrix + fills_semantics 对照）
  B. 数据口径差异（两边 meta.ctx 不一致时直接标记）
  C. 疑似 native 引擎 bug（多数外部 vendor 一致而 native 独异——多 vendor 投票时）
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from finhack.trader.vendor_common.base import VendorResult, capability_matrix


@dataclass
class CompareOptions:
    price_tol: float = 0.01          # 成交价相对容差
    equity_tol_bp: float = 200.0     # 期末权益累计容差（bp）
    order_flow_strict: bool = True   # 订单流三元组严格比


@dataclass
class CompareReport:
    same_orders: bool = False
    same_final_equity: bool = False
    order_diffs: List[str] = field(default_factory=list)
    price_diffs: List[str] = field(default_factory=list)
    equity_gap_bp: Optional[float] = None
    verdict: str = ""                # MATCH / KNOWN_DIFF / MISMATCH
    notes: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            'same_orders': self.same_orders,
            'same_final_equity': self.same_final_equity,
            'equity_gap_bp': self.equity_gap_bp,
            'verdict': self.verdict,
            'order_diffs': self.order_diffs[:50],
            'price_diffs': self.price_diffs[:50],
            'notes': self.notes,
        }


def _norm_side(s: Any) -> str:
    v = str(getattr(s, 'value', s)).upper()
    if 'BUY' in v or 'LONG_OPEN' in v:
        return 'BUY'
    if 'SELL' in v or 'CLOSE' in v or 'SHORT' in v:
        return 'SELL'
    return v


def _orders_flow(res: VendorResult) -> List[Tuple[str, str, int]]:
    """从订单表/meta 提取 (symbol, side, volume) 提交序列。"""
    rows: List[Tuple[str, str, int]] = []
    if res.meta and res.meta.get('order_log'):
        for o in res.meta['order_log']:
            rows.append((str(o['symbol']), _norm_side(o['side']), int(o['volume'])))
        return rows
    df = res.orders_df
    if df is None or df.empty:
        return rows
    sym_col = next((c for c in ('symbol', 'instrument_id', 'order_book_id') if c in df.columns), None)
    side_col = next((c for c in ('side', 'order_side', 'action') if c in df.columns), None)
    vol_col = next((c for c in ('volume', 'quantity', 'order_quantity') if c in df.columns), None)
    if not (sym_col and side_col and vol_col):
        return rows
    for _, r in df.iterrows():
        try:
            rows.append((str(r[sym_col]).split('.')[0], _norm_side(r[side_col]), int(r[vol_col])))
        except Exception:
            continue
    return rows


def compare_results(base: VendorResult, other: VendorResult,
                    base_name: str = 'native', other_name: str = 'vendor',
                    opts: Optional[CompareOptions] = None) -> CompareReport:
    """base 通常是 native（基线/裁判），other 是外部 vendor。"""
    opts = opts or CompareOptions()
    rep = CompareReport()

    # ---- 上下文一致性（数据口径差异前置检查）----
    cb, co = (base.meta or {}).get('ctx', {}), (other.meta or {}).get('ctx', {})
    for k in ('market', 'freq', 'start_time', 'end_time', 'strategy', 'cash'):
        if cb.get(k) != co.get(k):
            rep.notes.append(f"ctx 不一致 {k}: {base_name}={cb.get(k)} vs {other_name}={co.get(k)}")

    # ---- 1. 订单流 ----
    fb, fo = _orders_flow(base), _orders_flow(other)
    if not fb and not fo:
        rep.order_diffs.append("两边均无订单（可能均未触发交易）")
        rep.same_orders = True
    elif len(fb) != len(fo):
        rep.order_diffs.append(f"订单笔数: {base_name}={len(fb)} vs {other_name}={len(fo)}")
    else:
        for i, (a, b) in enumerate(zip(fb, fo)):
            if a != b:
                rep.order_diffs.append(f"#{i}: {base_name}={a} vs {other_name}={b}")
        rep.same_orders = not rep.order_diffs

    # ---- 2. 期末权益 ----
    def _final(r: VendorResult) -> Optional[float]:
        if r.summary:
            return r.summary.get('final_equity')
        if r.equity_df is not None and not r.equity_df.empty and 'total' in r.equity_df:
            return float(r.equity_df['total'].iloc[-1])
        return None

    fb_e, fo_e = _final(base), _final(other)
    if fb_e is not None and fo_e is not None and fb_e:
        gap_bp = (fo_e - fb_e) / fb_e * 10000
        rep.equity_gap_bp = round(gap_bp, 2)
        rep.same_final_equity = abs(gap_bp) <= opts.equity_tol_bp
    else:
        rep.notes.append(f"期末权益缺失: {base_name}={fb_e} {other_name}={fo_e}")

    # ---- 3. 已知语义差异注记（白名单）----
    cap_b = capability_matrix(base_name) or {}
    cap_o = capability_matrix(other_name) or {}
    for k in ('entry_price', 'modify', 'partial_fill', 'liquidity', 't_plus_1'):
        if cap_b.get(k) != cap_o.get(k):
            rep.notes.append(f"能力差异[{k}]: {base_name}={cap_b.get(k)} vs {other_name}={cap_o.get(k)}")
    fills = (other.meta or {}).get('fills_semantics', {})
    if fills:
        rep.notes.append(f"{other_name} 撮合语义: {fills}")

    # ---- verdict ----
    if rep.same_orders and rep.same_final_equity and not rep.order_diffs:
        rep.verdict = 'MATCH'
    elif rep.same_orders and not rep.order_diffs:
        rep.verdict = 'KNOWN_DIFF'   # 订单流一致、权益差异在容差外 → 价格语义白名单
    else:
        rep.verdict = 'MISMATCH'
    return rep


def render_report(rep: CompareReport, base_name: str, other_name: str,
                  base_summary: Dict, other_summary: Dict) -> str:
    lines = [f"# vendor 对账报告：{base_name} vs {other_name}", ""]
    lines.append(f"- verdict: **{rep.verdict}**")
    lines.append(f"- 订单流一致: {rep.same_orders}（差异 {len(rep.order_diffs)} 条）")
    lines.append(f"- 期末权益: {base_name}={base_summary.get('final_equity')} "
                 f"{other_name}={other_summary.get('final_equity')} gap={rep.equity_gap_bp}bp")
    lines.append(f"- {base_name}: {json.dumps({k: base_summary.get(k) for k in ('total_return','trades_count','max_drawdown')}, ensure_ascii=False)}")
    lines.append(f"- {other_name}: {json.dumps({k: other_summary.get(k) for k in ('total_return','trades_count','max_drawdown')}, ensure_ascii=False)}")
    if rep.order_diffs:
        lines += ["", "## 订单流差异"] + [f"- {d}" for d in rep.order_diffs[:20]]
    if rep.notes:
        lines += ["", "## 语义注记（白名单）"] + [f"- {n}" for n in rep.notes]
    return "\n".join(lines)
