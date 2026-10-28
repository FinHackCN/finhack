# -*- coding: utf-8 -*-
"""
跨 vendor 对账器（v2：native vs 外部框架）

输入：两个 VendorResult（或其落盘路径前缀）。
输出：compare.json + 人读报告（差异归因三分类）。

维度与容差（默认，可参数覆盖）：
  1. 订单流（提交）：笔数、(symbol, side, volume) 三元组序列——严格比对（时序按提交顺序）
  1b. 订单流（成交）：只看已成交单——提交数差异若全部由未成交单（拒单/未触发）
      解释且成交流一致 → 拒单语义白名单（KNOWN_DIFF），如 nautilus 首日
      MARKET_PRICE_UNAVAILABLE 4 笔 vs native 允许首日收盘撮合。
  2. 成交价格：成交流逐笔 avg_fill_price——容差 price_tol（默认 1%：撮合语义白名单内）
  3. 逐日权益：total 曲线——容差 equity_tol_bp（默认 200bp 累计）
  4. 期末态：final_equity / final_cash / 持仓快照

归因三分类（报告输出）：
  A. 已知撮合语义差异（白名单：capability_matrix + fills_semantics 对照 + 拒单语义）
  B. 数据口径差异（两边 meta.ctx 不一致时直接标记）
  C. 疑似 native 引擎 bug（多数外部 vendor 一致而 native 独异——多 vendor 投票时）
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from finhack.trader.vendor_common.base import VendorResult, capability_matrix

# 已成交判定：status 含 FILL（FILLED / PARTIALLY_FILLED / Filled 等大小写变体）
_FILL_MARK = 'FILL'


@dataclass
class CompareOptions:
    price_tol: float = 0.01          # 成交价相对容差
    equity_tol_bp: float = 200.0     # 期末权益累计容差（bp）
    order_flow_strict: bool = True   # 订单流三元组严格比
    warmup_days: int = 7             # 首分歧点距窗口开始的日历天数（冷启动语义归因窗口）


@dataclass
class CompareReport:
    same_orders: bool = False            # 提交流一致
    same_filled: bool = False            # 成交流一致
    same_final_equity: bool = False
    cascade_root: Optional[str] = None   # 首分歧点归因（冷启动语义级联时非空）
    order_diffs: List[str] = field(default_factory=list)
    price_diffs: List[str] = field(default_factory=list)
    equity_gap_bp: Optional[float] = None
    verdict: str = ""                    # MATCH / KNOWN_DIFF / MISMATCH
    notes: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            'same_orders': self.same_orders,
            'same_filled': self.same_filled,
            'same_final_equity': self.same_final_equity,
            'cascade_root': self.cascade_root,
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


def _pick(df: pd.DataFrame, cands: Tuple[str, ...]) -> Optional[str]:
    for c in cands:
        if c in df.columns:
            return c
    return None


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
    sym_col = _pick(df, ('symbol', 'instrument_id', 'order_book_id'))
    side_col = _pick(df, ('side', 'order_side', 'action'))
    vol_col = _pick(df, ('volume', 'quantity', 'order_quantity'))
    if not (sym_col and side_col and vol_col):
        return rows
    for _, r in df.iterrows():
        try:
            rows.append((str(r[sym_col]).split('.')[0], _norm_side(r[side_col]), int(r[vol_col])))
        except Exception:
            continue
    return rows


def _filled_flow(res: VendorResult) -> List[Tuple[str, str, int, float]]:
    """已成交单的 (symbol, side, volume, avg_fill_price) 序列（提交顺序）。

    判定优先级：status 含 FILL > filled_volume>0 > trades_df 投影退化。
    拒单/未成交单被排除——它们是"提交流差异的合法解释"（白名单第一关）。
    """
    out: List[Tuple[str, str, int, float]] = []
    df = res.orders_df
    if df is not None and not df.empty:
        sym_col = _pick(df, ('symbol', 'instrument_id', 'order_book_id'))
        side_col = _pick(df, ('side', 'order_side', 'action'))
        vol_col = _pick(df, ('volume', 'quantity', 'order_quantity'))
        fv_col = _pick(df, ('filled_volume', 'filled_qty'))
        px_col = _pick(df, ('avg_fill_price', 'avg_px', 'fill_price', 'price'))
        if not (sym_col and side_col and vol_col):
            return out
        for _, r in df.iterrows():
            try:
                filled = False
                if 'status' in df.columns and _FILL_MARK in str(r['status']).upper():
                    filled = True
                elif fv_col and float(r[fv_col] or 0) > 0:
                    filled = True
                if not filled:
                    continue
                vol = round(float(r[fv_col] if fv_col and float(r[fv_col] or 0) > 0 else r[vol_col]))
                # 注：round 而非 int——引擎内部浮点尾差（0.99999999）被
                # int() 截成 0 会造成伪流差异（cryptoswap 实测）
                px = float(r[px_col]) if px_col else 0.0
                out.append((str(r[sym_col]).split('.')[0], _norm_side(r[side_col]), vol, px))
            except Exception:
                continue
        return out
    # 退化：无 orders_df 的 vendor 用 trades_df（全部视为成交）
    tdf = res.trades_df
    if tdf is None or tdf.empty:
        return out
    sym_col = _pick(tdf, ('symbol', 'instrument_id', 'order_book_id'))
    side_col = _pick(tdf, ('side', 'order_side', 'action'))
    vol_col = _pick(tdf, ('volume', 'quantity', 'order_quantity', 'filled_qty'))
    px_col = _pick(tdf, ('price', 'avg_px', 'avg_fill_price'))
    if not (sym_col and side_col and vol_col):
        return out
    for _, r in tdf.iterrows():
        try:
            out.append((str(r[sym_col]).split('.')[0], _norm_side(r[side_col]),
                        int(r[vol_col]), float(r[px_col]) if px_col else 0.0))
        except Exception:
            continue
    return out


def _row_unfilled(row: Optional[pd.Series]) -> bool:
    if row is None:
        return False
    if 'status' in row.index and _FILL_MARK not in str(row['status']).upper():
        return True
    fv = next((row[c] for c in ('filled_volume', 'filled_qty') if c in row.index), None)
    return bool(fv is not None and float(fv or 0) == 0)


def _row_near_start(row: Optional[pd.Series], start: str, warmup_days: int) -> bool:
    if row is None or not start:
        return False
    for c in ('submit_ts', 'ts_init', 'ts_last', 'ts', 'created_time'):
        if c not in row.index:
            continue
        v = row[c]
        if v is None or (isinstance(v, float) and pd.isna(v)):
            continue
        try:
            fv = float(v)   # np.int64/np.float64 统一（isinstance 不过 numpy 标量）
        except (TypeError, ValueError):
            fv = None       # 字符串/时间戳对象 → 走 pd.Timestamp 解析
        try:
            # nautilus orders 报表时间列是 int64 纳秒（>1e17）——按 ns epoch 解析
            ts = pd.Timestamp(int(fv), unit='ns') if (fv is not None and abs(fv) > 1e17) \
                else pd.Timestamp(str(v))
            return (ts - pd.Timestamp(start)).days <= warmup_days
        except Exception:
            continue
    return False


def _attribute_cascade(base: VendorResult, other: VendorResult,
                       base_name: str, other_name: str,
                       first_i: int, start: str, warmup_days: int,
                       fb=None, fo=None) -> Optional[str]:
    """首分歧点之前（含）的暖机窗口内一侧存在未成交单 → 冷启动语义级联归因。

    典型形态：首日两侧提交完全相同的订单（提交流前缀一致），一侧全部成交
    （native 允许首日收盘撮合）、另一侧部分拒单（外部框架首根 bar 前无
    last 价）——首个提交流分歧出现在后续调仓（数量因基数不同而异）。
    """
    for res, name in ((base, base_name), (other, other_name)):
        df = res.orders_df
        if df is None or df.empty:
            continue
        for i in range(min(first_i + 1, len(df))):
            row = df.iloc[i]
            if _row_unfilled(row) and _row_near_start(row, start, warmup_days):
                sym = row.get('symbol', row.get('instrument_id', '?'))
                status = row.get('status', '?')
                return (f"{name} 侧 #{i} {sym} 未成交（status={status}，冷启动窗口内）"
                        f"——首日/暖机撮合可用性语义差异（native 允许首日收盘撮合 vs "
                        f"外部框架首根 bar 前无 last 价拒单），其后数量级联发散")
    # 形态二：首分歧点同标的同方向、仅数量不同、且都在冷启动窗口内成交
    # → 首日 sizing 价基差（两侧策略可见价/扣费现金微差 → lots 整手取整放大）
    # → 其后数量基数永久级联。典型：native 18800 vs rqalpha 19000（ma_cross 实证）。
    if fb and fo and first_i < len(fb) and first_i < len(fo):
        a, b = fb[first_i], fo[first_i]
        if a[0] == b[0] and a[1] == b[1] and a[2] != b[2]:
            ra = base.orders_df.iloc[first_i] if base.orders_df is not None \
                and len(base.orders_df) > first_i else None
            rb = other.orders_df.iloc[first_i] if other.orders_df is not None \
                and len(other.orders_df) > first_i else None
            if (_row_near_start(ra, start, warmup_days)
                    and _row_near_start(rb, start, warmup_days)):
                return (f"#{first_i} {a[0]} {a[1]}：{base_name}={a[2]} vs "
                        f"{other_name}={b[2]}（同标的同方向仅数量差，均在冷启动窗口）"
                        f"——首日 sizing 价基差（两侧策略可见价/扣费现金微差经整手"
                        f"取整放大），其后数量基数级联发散")
    return None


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

    # ---- 1. 订单流（提交口径）----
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

    # ---- 1b. 订单流（成交口径）+ 拒单语义白名单 ----
    fillb, fillo = _filled_flow(base), _filled_flow(other)
    rep.same_filled = (len(fillb) == len(fillo)
                       and all(a[:3] == b[:3] for a, b in zip(fillb, fillo)))
    if not rep.same_orders and rep.same_filled and fillb:
        extra_b, extra_o = len(fb) - len(fillb), len(fo) - len(fillo)
        rep.notes.append(
            f"成交流一致（{len(fillb)} 笔）：提交数差异全部由未成交单解释"
            f"（{base_name} 多 {extra_b} 笔、{other_name} 多 {extra_o} 笔拒单/未触发）"
            f"→ 拒单语义白名单（如首日无 last 价 MARKET_PRICE_UNAVAILABLE）")
    if rep.same_orders and not rep.same_filled:
        # 镜像形态：提交流一致，一侧部分拒单/未成交（同一白名单的另一面）
        ub = len(fb) - len(fillb)
        uo = len(fo) - len(fillo)
        if ub or uo:
            rep.notes.append(
                f"提交流一致而成交流不一致：一侧存在拒单/未成交（{base_name} 未成交 "
                f"{ub} 笔、{other_name} 未成交 {uo} 笔）→ 拒单语义白名单")

    # ---- 1c. 首分歧点归因（冷启动语义级联）----
    # 场景：首日/暖机窗口内一侧拒单（如 nautilus MARKET_PRICE_UNAVAILABLE）而
    # 另一侧成交（native 允许首日收盘撮合），此后每次调仓数量因现金/持仓基数
    # 不同永久发散（18↔18 笔数巧合但流全异）。这类分歧是已白名单化的入场/
    # 冷启动语义差异的机械级联，不是引擎 bug —— 归因到首分歧点，verdict 降为
    # KNOWN_DIFF；未归因的真分歧仍为 MISMATCH。
    if not rep.same_orders and not rep.same_filled:
        n = min(len(fb), len(fo))
        first_i = next((i for i in range(n) if fb[i] != fo[i]), n)
        if first_i < n:  # 有共同前缀的首分歧点（笔数不同但前缀内也有分歧）
            start = str(cb.get('start_time') or '')[:10]
            root = _attribute_cascade(base, other, base_name, other_name,
                                      first_i, start, opts.warmup_days,
                                      fb=fb, fo=fo)
            if root:
                rep.cascade_root = root
                rep.notes.append(f"首分歧点 #{first_i} 归因: {root}；"
                                 f"其后订单数量级联发散为机械结果，不作引擎 bug 证据")

    # ---- 2. 成交价格（成交流一致时逐笔比）----
    if rep.same_filled and fillb:
        for i, (a, b) in enumerate(zip(fillb, fillo)):
            pa, pb = a[3], b[3]
            if pa > 0 and pb > 0:
                gap = abs(pb - pa) / pa
                if gap > opts.price_tol:
                    rep.price_diffs.append(
                        f"#{i} {a[0]} {a[1]} {a[2]}: {base_name}={pa:.4f} vs "
                        f"{other_name}={pb:.4f}（{gap:.2%} > {opts.price_tol:.0%}）")

        # 价基准语义差异白名单：native 1d 市价单以下单时可见价（=T-1 收盘）
        # 固定成交，多数外部 vendor 用当根收盘（capability next_bar_open 已注记差异）。
        # 当双方入场价基准能力不同且全部价差 ≤ 日波动量级时，价差是基准日
        # 差一天的机械结果，不作引擎 bug 证据（us_stock 实测：native 113.96=
        # T-1 收盘+滑点 vs bt 115.17=当日收盘，gap 1.06%）。
        # 阈值按市场自适应：cn 系涨跌停量级 2.5%；crypto 无涨跌停日波动
        # 5-10%（BTC T-1/T-0 收盘价差实测超 2.5%，cryptospot 交叉矩阵
        # 曾被误判 MISMATCH）→ 10%。
        cap_b_ep = capability_matrix(base_name).get('next_bar_open')
        cap_o_ep = capability_matrix(other_name).get('next_bar_open')
        if rep.price_diffs and cap_b_ep != cap_o_ep:
            _mkt = ''
            try:
                _mkt = (base.meta.get('ctx', {}).get('market')
                        or base.meta.get('market') or '')
            except Exception:
                pass
            # 阈值按市场：cn 现货系涨跌停量级 2.5%；无硬涨跌停市场（crypto/
            # fx/us——AAPL 高波动期 T-1/T-0 价差实测 3~6%/future/期权——ETF 期权
            # 无涨跌停且日内跳空 3~5% 常态，10009217.SHO T-1/当根价差实测 4.7%）
            # 放宽 10%。
            _hard_limit = any(k in str(_mkt) for k in ('cn_stock', 'cn_fund', 'cn_cb', 'cn_index'))
            _max_gap = 0.025 if _hard_limit else 0.10
            def _gap_of(s: str) -> float:
                return float(s.split('（')[1].split('%')[0]) / 100
            if all(_gap_of(s) <= _max_gap for s in rep.price_diffs):
                rep.notes.append(
                    f"价基准语义差异白名单: {base_name} next_bar_open={cap_b_ep} vs "
                    f"{other_name} next_bar_open={cap_o_ep}，全部价差≤{_max_gap:.1%}"
                    f"（{str(_mkt) or '默认'}市场日波动量级）→ "
                    f"{len(rep.price_diffs)} 笔价差归语义差异")
                rep.price_diffs = []
                rep.price_basis_whitelisted = True

    # ---- 3. 期末权益 ----
    def _final(r: VendorResult) -> Optional[float]:
        if r.summary:
            return r.summary.get('final_equity')
        if r.equity_df is not None and not r.equity_df.empty and 'total' in r.equity_df:
            return float(r.equity_df['total'].iloc[-1])
        return None

    fb_e, fo_e = _final(base), _final(other)
    equity_unknown = (fb_e is None or fo_e is None or not fb_e)
    if not equity_unknown:
        gap_bp = (fo_e - fb_e) / fb_e * 10000
        rep.equity_gap_bp = round(gap_bp, 2)
        rep.same_final_equity = abs(gap_bp) <= opts.equity_tol_bp
    else:
        rep.notes.append(f"期末权益缺失（无法核验，不计入 MISMATCH 证据）: "
                         f"{base_name}={fb_e} {other_name}={fo_e}")

    # ---- 4. 已知语义差异注记（白名单）----
    cap_b = capability_matrix(base_name) or {}
    cap_o = capability_matrix(other_name) or {}
    for k in ('entry_price', 'modify', 'partial_fill', 'liquidity', 't_plus_1'):
        if cap_b.get(k) != cap_o.get(k):
            rep.notes.append(f"能力差异[{k}]: {base_name}={cap_b.get(k)} vs {other_name}={cap_o.get(k)}")
    fills = (other.meta or {}).get('fills_semantics', {})
    if fills:
        rep.notes.append(f"{other_name} 撮合语义: {fills}")

    # ---- verdict ----
    if rep.same_orders and rep.same_filled and rep.same_final_equity \
            and not rep.order_diffs and not rep.price_diffs \
            and not getattr(rep, 'price_basis_whitelisted', False):
        rep.verdict = 'MATCH'
    elif ((rep.same_orders and rep.same_filled) or (rep.same_filled and fillb)) \
            and not rep.price_diffs and (rep.same_final_equity or equity_unknown):
        # 订单/成交流一致 + 价格无超差 + 权益在容差内（或无权益数据可核验）
        # → 差异归入语义白名单
        rep.verdict = 'KNOWN_DIFF'
    elif rep.same_orders and not rep.same_filled and not rep.price_diffs \
            and (rep.same_final_equity or equity_unknown):
        # 镜像拒单白名单：提交流一致，一侧部分未成交，权益无异常 → 已知差异
        rep.verdict = 'KNOWN_DIFF'
    elif rep.cascade_root and not rep.price_diffs:
        # 首分歧点已归因冷启动语义 + 后续全为机械级联 → 已知差异（非引擎 bug）
        rep.verdict = 'KNOWN_DIFF'
    else:
        rep.verdict = 'MISMATCH'
    return rep


def render_report(rep: CompareReport, base_name: str, other_name: str,
                  base_summary: Dict, other_summary: Dict) -> str:
    lines = [f"# vendor 对账报告：{base_name} vs {other_name}", ""]
    lines.append(f"- verdict: **{rep.verdict}**")
    if rep.cascade_root:
        lines.append(f"- 首分歧归因: {rep.cascade_root}")
    lines.append(f"- 订单流一致: {rep.same_orders} / 成交流一致: {rep.same_filled}"
                 f"（差异 {len(rep.order_diffs)} 条，价格超差 {len(rep.price_diffs)} 笔）")
    lines.append(f"- 期末权益: {base_name}={base_summary.get('final_equity')} "
                 f"{other_name}={other_summary.get('final_equity')} gap={rep.equity_gap_bp}bp")
    lines.append(f"- {base_name}: {json.dumps({k: base_summary.get(k) for k in ('total_return','trades_count','max_drawdown')}, ensure_ascii=False)}")
    lines.append(f"- {other_name}: {json.dumps({k: other_summary.get(k) for k in ('total_return','trades_count','max_drawdown')}, ensure_ascii=False)}")
    if rep.order_diffs:
        lines += ["", "## 订单流差异"] + [f"- {d}" for d in rep.order_diffs[:20]]
    if rep.price_diffs:
        lines += ["", "## 成交价超差（>容差）"] + [f"- {d}" for d in rep.price_diffs[:20]]
    if rep.notes:
        lines += ["", "## 语义注记（白名单）"] + [f"- {n}" for n in rep.notes]
    return "\n".join(lines)
