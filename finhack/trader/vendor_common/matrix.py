# -*- coding: utf-8 -*-
"""
多 vendor 对账矩阵 + 投票归因（C 类判定自动化）。

设计（artifacts/vendor-spi-design.md 三分类归因）：
  A. 已知撮合语义差异（capability/fills_semantics 白名单 → KNOWN_DIFF）
  B. 数据口径差异（ctx 不一致前置标记）
  C. 疑似 native 引擎 bug：多数外部 vendor 相互一致而 native 独异

C 类判定（native_suspect）：
  1. 外部一致性：≥2 个外部 vendor 的成交流（symbol, side, volume 序列）两两一致
     （形成多数派）；
  2. native 独异：native 的成交流与多数派不一致；
  3. 且多数派各自对 native 的 verdict = MISMATCH（非白名单可解释）。
  三条同时成立 → native_suspect=True（引擎 bug 候选，进入人工复核清单）。

用法：
    from finhack.trader.vendor_common.matrix import compare_matrix, render_matrix
    rep = compare_matrix(native, {'rqalpha': r1, 'veighna': r2, ...})
    print(render_matrix(rep))
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import pandas as pd

from finhack.trader.vendor_common.base import VendorResult
from finhack.trader.vendor_common.compare import (
    CompareOptions, CompareReport, _filled_flow, compare_results,
)


@dataclass
class MatrixRow:
    vendor: str
    trades: Optional[int]
    orders: Optional[int]
    total_return: Optional[float]
    gap_bp: Optional[float]
    verdict: str
    cascade: bool
    same_as_majority: Optional[bool] = None   # 成交流是否属多数派（native 行为 None）


@dataclass
class MatrixReport:
    base_name: str = 'native'
    rows: List[MatrixRow] = field(default_factory=list)
    reports: Dict[str, CompareReport] = field(default_factory=dict)
    majority: List[str] = field(default_factory=list)     # 成交流多数派 vendor 名
    native_in_majority: Optional[bool] = None
    native_suspect: bool = False                          # C 类：native 引擎 bug 候选
    notes: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            'base': self.base_name,
            'rows': [r.__dict__ for r in self.rows],
            'majority': self.majority,
            'native_in_majority': self.native_in_majority,
            'native_suspect': self.native_suspect,
            'notes': self.notes,
        }


def _flow_signature(res: VendorResult):
    """成交流签名（可比对的三元组序列；忽略价格）。

    round 与 compare._filled_flow 同规则（引擎浮点尾差 0.99999999 不得
    在投票层二次取整产生伪分歧）。"""
    return [(s, side, round(float(v))) for s, side, v, *_ in _filled_flow(res)]


def _flows_equal(a, b) -> bool:
    return a == b


def compare_matrix(base: VendorResult, others: Dict[str, VendorResult],
                   base_name: str = 'native',
                   opts: Optional[CompareOptions] = None) -> MatrixReport:
    """native vs N 外部 vendor：逐对对账 + 成交流多数派投票 + C 类判定。"""
    opts = opts or CompareOptions()
    rep = MatrixReport(base_name=base_name)

    b_summary = base.summary or {}
    b_orders = 0 if base.orders_df is None else len(base.orders_df)
    b_trades = b_summary.get('trades_count')
    if b_trades is None and base.trades_df is not None:
        b_trades = len(base.trades_df)
    rep.rows.append(MatrixRow(
        vendor=base_name, trades=b_trades, orders=b_orders,
        total_return=b_summary.get('total_return'), gap_bp=None,
        verdict='BASE', cascade=False))

    # ---- 逐对对账 ----
    for name, r in others.items():
        cr = compare_results(base, r, base_name, name, opts=opts)
        rep.reports[name] = cr
        s = r.summary or {}
        trades = s.get('trades_count')
        if trades is None and r.trades_df is not None:
            trades = len(r.trades_df)
        rep.rows.append(MatrixRow(
            vendor=name, trades=trades,
            orders=0 if r.orders_df is None else len(r.orders_df),
            total_return=s.get('total_return'),
            gap_bp=cr.equity_gap_bp,
            verdict=cr.verdict, cascade=bool(cr.cascade_root)))

    # ---- 成交流多数派投票 ----
    sigs: Dict[str, list] = {base_name: _flow_signature(base)}
    for name, r in others.items():
        sigs[name] = _flow_signature(r)
    names = list(sigs.keys())

    # 每个引擎的"同盟数"（与自己成交流一致的引擎数，含自身）
    allies = {n: [m for m in names if _flows_equal(sigs[n], sigs[m])] for n in names}
    majority_names = max(allies.items(), key=lambda kv: len(kv[1]))[1]
    majority_names = sorted(majority_names)
    rep.majority = [n for n in majority_names if n != base_name]
    rep.native_in_majority = base_name in majority_names
    for row in rep.rows:
        if row.vendor != base_name:
            row.same_as_majority = row.vendor in majority_names

    # ---- C 类判定 ----
    # S7（方法学复盘）：全零成交时流签名恒等（空==空），"多数派一致"是空真——
    # 投票无检验力，C 类判定不触发并显式注记
    if all(not sigs[n] for n in names):
        rep.notes.append("全零成交：成交流签名恒等（空=空），多数派投票无检验力，"
                         "C 类判定不触发（native_suspect 恒 False）")
        return rep
    ext_majority = rep.majority
    if len(others) >= 2 and len(ext_majority) >= 2 and not rep.native_in_majority:
        all_mismatch = all(rep.reports[n].verdict == 'MISMATCH' for n in ext_majority)
        if all_mismatch:
            rep.native_suspect = True
            rep.notes.append(
                f"C 类候选：多数派 {ext_majority} 成交流相互一致，native 独异且"
                f"无白名单可解释（全部 MISMATCH）——进入 native 引擎人工复核清单")
        else:
            rep.notes.append(
                f"多数派 {ext_majority} 一致而 native 独异，但差异可白名单归因"
                f"（非全部 MISMATCH）——判定为语义差异而非引擎 bug")
    elif not rep.native_in_majority and len(others) == 1:
        rep.notes.append("仅 1 个外部 vendor，无法投票（C 类判定需 ≥2）")
    return rep


def render_matrix(rep: MatrixReport) -> str:
    rows = ["# vendor 对账矩阵（多数派投票 + C 类归因）", ""]
    rows.append(f"- 基线：**{rep.base_name}**")
    rows.append(f"- 成交流多数派：{rep.majority + ([rep.base_name] if rep.native_in_majority else [])}"
                f"（native 属多数派: {rep.native_in_majority}）")
    rows.append(f"- native_suspect（C 类引擎 bug 候选）: **{rep.native_suspect}**")
    rows.append("")
    rows.append("| 引擎 | 订单 | 成交 | 收益% | gap_bp | verdict | 级联归因 | 属多数派 |")
    rows.append("|---|---|---|---|---|---|---|---|")
    for r in rep.rows:
        rows.append(
            f"| {r.vendor} | {r.orders} | {r.trades} | {r.total_return} | "
            f"{r.gap_bp if r.gap_bp is not None else '—'} | {r.verdict} | "
            f"{'✓' if r.cascade else ''} | {'' if r.same_as_majority is None else r.same_as_majority} |")
    for name, cr in rep.reports.items():
        if cr.notes:
            for n in cr.notes[:3]:
                rows.append(f"- [{name}] {n}")
    if rep.notes:
        rows += ["", "## 判定"] + [f"- {n}" for n in rep.notes]
    return "\n".join(rows)
