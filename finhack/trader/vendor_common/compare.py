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
    same_filled: bool = False            # 成交流一致（逐位置）
    same_filled_set: bool = False        # 成交流集合一致（按日桶 (sym,side,vol)——顺序差白名单）
    set_aligned_swaps: int = 0           # 集合对齐成立时的逐位置顺序差处数（审计留档）
    same_final_equity: bool = False
    cascade_root: Optional[str] = None   # 首分歧点归因（冷启动语义级联时非空）
    schedule_divergence: bool = False    # 调度模型差归因（日历驱动 vs 数据驱动，fx 实证 2026-10-29）
    signal_timing: bool = False          # 信号触发时点差归因（数据微差×阈值敏感策略临界翻转，donchian 族 2026-11-01）
    order_diffs: List[str] = field(default_factory=list)
    price_diffs: List[str] = field(default_factory=list)
    equity_gap_bp: Optional[float] = None
    verdict: str = ""                    # MATCH / KNOWN_DIFF / MISMATCH / NO_TRADES
    branch: str = ""                     # verdict 判定支标签（审计：哪条规则放行）
    price_basis_whitelisted: bool = False   # 价基准白名单是否吸收了价差
    whitelisted_price_diffs: List[str] = field(default_factory=list)
                                          # 被吸收的价差明细（审计留档，不清空不可见）
    notes: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            'same_orders': self.same_orders,
            'same_filled': self.same_filled,
            'same_filled_set': self.same_filled_set,
            'set_aligned_swaps': self.set_aligned_swaps,
            'same_final_equity': self.same_final_equity,
            'cascade_root': self.cascade_root,
            'schedule_divergence': self.schedule_divergence,
            'signal_timing': self.signal_timing,
            'equity_gap_bp': self.equity_gap_bp,
            'verdict': self.verdict,
            'branch': self.branch,
            'order_diffs': self.order_diffs[:50],
            'price_diffs': self.price_diffs[:50],
            'whitelisted_price_diffs': self.whitelisted_price_diffs[:50],
            'notes': self.notes,
        }


def _norm_side(s: Any) -> str:
    v = str(getattr(s, 'value', s)).upper()
    # 做空语义修正（2026-10-30 G1 做空用例首跑即抓）：SHORT_CLOSE/CLOSE_SHORT
    # 是买入平空、LONG_CLOSE/CLOSE_LONG 是卖出平多——平仓方向由动作决定而非
    # 字面 CLOSE/SHORT。原实现 SHORT_CLOSE 落 'CLOSE' in v → SELL，做空用例
    # 提交流 [SELL,SELL] vs bt [SELL,BUY] 伪断裂（做空此前从未进对账矩阵，
    # bug 潜伏至今）。
    if 'BUY' in v or 'LONG_OPEN' in v or 'SHORT_CLOSE' in v or 'CLOSE_SHORT' in v:
        return 'BUY'
    if 'SELL' in v or 'LONG_CLOSE' in v or 'CLOSE_LONG' in v \
            or 'SHORT_OPEN' in v or 'OPEN_SHORT' in v:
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
            # round 统一（B1 补漏）：cryptoswap 卖单 volume=0.999953（费率扣量）
            # 被 int() 截 0 → 提交流伪差异（'SELL 0' vs 'SELL 1'），曾伪装成
            # 拒单语义白名单（S4 审计留档炸出的真因）
            rows.append((str(o['symbol']), _norm_side(o['side']),
                         round(float(o['volume']))))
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
            rows.append((str(r[sym_col]).split('.')[0], _norm_side(r[side_col]),
                         round(float(r[vol_col]))))
        except Exception:
            continue
    return rows


def _filled_flow(res: VendorResult, with_date: bool = False):
    """已成交单的 (symbol, side, volume, avg_fill_price) 序列（提交顺序）。

    with_date=True 时返回 (date, symbol, side, volume, avg_fill_price) 5 元组
    ——集合对齐（_set_align_fills）的按日分桶原料；date 取 fill_ts 优先
    （_row_fill_date），解析失败 ''（未知日桶）。

    判定优先级：status 含 FILL > filled_volume>0 > trades_df 投影退化。
    拒单/未成交单被排除——它们是"提交流差异的合法解释"（白名单第一关）。
    """
    out: List[tuple] = []

    def _emit(row, sym, side, vol, px):
        if with_date:
            out.append((_row_fill_date(row), sym, side, vol, px))
        else:
            out.append((sym, side, vol, px))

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
                _emit(r, str(r[sym_col]).split('.')[0], _norm_side(r[side_col]), vol, px)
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
            # round 与 orders_df 路径一致（引擎浮点尾差 0.99999999 被 int()
            # 截 0 的伪流差异，两路径须同规则）
            _emit(r, str(r[sym_col]).split('.')[0], _norm_side(r[side_col]),
                  round(float(r[vol_col])), float(r[px_col]) if px_col else 0.0)
        except Exception:
            continue
    return out


def _set_align_fills(db, do, base_name: str, other_name: str):
    """(symbol, side, volume) 按成交日桶多重集合对齐（多标的组合适配）。

    D4 首战缺口（2026-10-30 多标的矩阵实证）：buyhold_top 组合的卖出顺序两侧
    不同（native 按 get_positions 序、bt 按提交序）→ 逐位置比对天然断裂，但
    两流是同一批成交的排列。按成交日分桶、桶内 (symbol,side,vol) 多重集合
    完全相等 → 判「内容一致仅顺序差」；否则不吸收（见边界）。

    防滥用边界（方法学）——集合对齐是顺序差白名单，不是内容差吸尘器：
      1. 成交日桶集合须相同——跨日内容差不吸收（fx 调度差形态 native 3-02
         vs bt 3-03 的同内容不同日会被桶集合差挡下）；
      2. 桶内多重集合须完全相等——缺标的/多标的/数量差不吸收（级联/拒单
         差异走原路径，vol 跟 symbol 绑定故数量级联不进白名单）；
      3. 对齐后仍须过桶内配对比价（§2）与期末权益两关——顺序差不豁免价差。

    返回 (aligned, swaps, pairs, mismatch_notes)：
      aligned  集合对齐是否成立；
      swaps    逐位置顺序差处数（审计留档）；
      pairs    桶内按 (symbol,side,vol) 配对的 (a,b) 列表（比价原料）；
      notes    对齐不成立的桶差明细（前 10 条）。
    """
    from collections import Counter

    def _bucket(flow):
        b: Dict[str, list] = {}
        for x in flow:
            b.setdefault(x[0], []).append(x)
        return b

    bb, bo = _bucket(db), _bucket(do)
    notes: List[str] = []
    if set(bb) != set(bo):
        ob_ = sorted(set(bb) - set(bo))[:5]
        oo_ = sorted(set(bo) - set(bb))[:5]
        notes.append(f"成交日桶集合不同: {base_name} 独有 {ob_} / {other_name} 独有 {oo_}")
        return False, 0, None, notes
    pairs, mism, swaps = [], [], 0
    for day in sorted(bb):
        lb, lo = bb[day], bo[day]
        cb = Counter((x[1], x[2], x[3]) for x in lb)
        co = Counter((x[1], x[2], x[3]) for x in lo)
        if cb != co:
            kb, ko = dict(cb - co), dict(co - cb)
            mism.append(f"[{day or '未知日'}] {base_name} 独有 {kb} / {other_name} 独有 {ko}")
            continue
        for a, b_ in zip(lb, lo):
            if a[1:4] != b_[1:4]:
                swaps += 1
        gb, go = {}, {}
        for x in lb:
            gb.setdefault((x[1], x[2], x[3]), []).append(x)
        for x in lo:
            go.setdefault((x[1], x[2], x[3]), []).append(x)
        for k in sorted(gb):
            # pairs 产 4 元组 (sym,side,vol,px)——与 §2 比价循环的索引语义
            # 对齐（a[3]=px）；剥掉桶日期，防 5 元组错位取 vol 当价（首跑单测
            # 即抓：配对成功但 gap 恒 0 的静默假象）
            pairs.extend(zip((x[1:] for x in gb[k]), (y[1:] for y in go[k])))
    if mism:
        return False, swaps, None, mism[:10]
    return True, swaps, pairs, notes


def _row_unfilled(row: Optional[pd.Series]) -> bool:
    if row is None:
        return False
    if 'status' in row.index and _FILL_MARK not in str(row['status']).upper():
        return True
    fv = next((row[c] for c in ('filled_volume', 'filled_qty') if c in row.index), None)
    return bool(fv is not None and float(fv or 0) == 0)


def _parse_ts(v) -> Optional[pd.Timestamp]:
    """时间列值归一解析（iso 串 / datetime / int64 纳秒——nautilus orders 报表
    时间列是 int64 ns，>1e17 按 epoch ns 解）。失败返回 None。"""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    try:
        fv = float(v)   # np.int64/np.float64 统一（isinstance 不过 numpy 标量）
    except (TypeError, ValueError):
        fv = None       # 字符串/时间戳对象 → 走 pd.Timestamp 解析
    try:
        return pd.Timestamp(int(fv), unit='ns') if (fv is not None and abs(fv) > 1e17) \
            else pd.Timestamp(str(v))
    except Exception:
        return None


def _row_near_start(row: Optional[pd.Series], start: str, warmup_days: int) -> bool:
    if row is None or not start:
        return False
    for c in ('submit_ts', 'ts_init', 'ts_last', 'ts', 'created_time'):
        if c not in row.index:
            continue
        ts = _parse_ts(row[c])
        if ts is not None:
            return (ts - pd.Timestamp(start)).days <= warmup_days
    return False


_DATE_COLS = ('fill_ts', 'submit_ts', 'ts_init', 'ts_last', 'ts',
              'created_time', 'trade_at', 'created_at')


def _row_fill_date(row: Optional[pd.Series]) -> str:
    """行成交日期 YYYY-MM-DD（fill_ts 优先，提交时间回退；解析失败 ''）。"""
    if row is None:
        return ''
    for c in _DATE_COLS:
        if c not in row.index:
            continue
        ts = _parse_ts(row[c])
        if ts is not None:
            return str(ts)[:10]
    return ''


def _row_fill_px(row: Optional[pd.Series]) -> Optional[float]:
    """行成交价（>0 才算；未成交/缺失返回 None）。"""
    if row is None:
        return None
    for c in ('avg_fill_price', 'avg_px', 'fill_price', 'price'):
        if c in row.index:
            try:
                v = float(row[c] or 0)
            except (TypeError, ValueError):
                continue
            if v > 0:
                return v
    return None


def _unfilled_summary(res: VendorResult, limit: int = 5) -> str:
    """未成交单 (symbol/status) 摘要——拒单语义白名单的审计留档（S4）。"""
    df = res.orders_df
    if df is None or df.empty:
        return '0'
    items = []
    for _, r in df.iterrows():
        if _row_unfilled(r):
            items.append(f"{r.get('symbol', '?')}/{r.get('status', '?')}")
    if not items:
        return '0'
    more = f"(+{len(items) - limit})" if len(items) > limit else ''
    return f"{len(items)} 笔[{','.join(items[:limit])}{more}]"


def _find_order_row(res: VendorResult, idx: int, flow_key) -> Optional[pd.Series]:
    """按提交流三元组 (symbol, side, volume) 定位 orders_df 行。

    位置索引 iloc[idx] 仅作回退——两侧提交流序（order_log 按 created_time
    排序）与 orders_df 表序（native 为 dict 序）不保证一致，级联归因的
    成交价/时间窗口校验必须取对行（对错行会把归因做成摆设）。
    """
    df = res.orders_df
    if df is None or df.empty:
        return None
    sym, side, vol = flow_key[0], flow_key[1], flow_key[2]
    sym_col = _pick(df, ('symbol', 'instrument_id', 'order_book_id'))
    side_col = _pick(df, ('side', 'order_side', 'action'))
    vol_col = _pick(df, ('volume', 'quantity', 'order_quantity'))
    if sym_col and side_col and vol_col:
        for _, r in df.iterrows():
            try:
                if (str(r[sym_col]).split('.')[0] == sym
                        and _norm_side(r[side_col]) == side
                        and round(float(r[vol_col])) == vol):
                    return r
            except Exception:
                continue
    return df.iloc[idx] if len(df) > idx else None


def _trade_dates(res: 'VendorResult') -> List[str]:
    """首笔成交日期列表（YYYY-MM-DD 升序）——调度差归因用。"""
    df = res.trades_df
    if df is None or getattr(df, 'empty', True):
        return []
    col = _pick(df, ('ts', 'trade_at', 'fill_ts', 'created_at'))
    if col is None:
        return []
    return sorted(str(x)[:10] for x in df[col].tolist())


def _equity_dates(res: 'VendorResult') -> set:
    """equity 曲线日期集（YYYY-MM-DD）——调度差归因用（某日无 equity 点=该引擎当日无调度）。"""
    df = res.equity_df
    if df is None or getattr(df, 'empty', True):
        return set()
    if 'date' in getattr(df, 'columns', []):
        return set(str(x)[:10] for x in df['date'].tolist())
    return set(str(i)[:10] for i in df.index)


def _attribute_schedule_divergence(base: 'VendorResult', other: 'VendorResult',
                                   base_name: str, other_name: str) -> Optional[str]:
    """首笔成交日不同且 base 首笔日在 other 的无调度日 → 调度模型差归因。

    实证形态（fx AUDCAD 2018-03 窗口，2026-10-29）：native 日历驱动——
    周五无 bar 仍调度回调（equity 有 13 个 bt 没有的周五点）且首单成交于
    03-02（bt 该日无 equity 点=无调度）；bt 数据驱动有 bar 才 next，首单
    顺延至次个数据日 03-03（周六）。此后信号窗口错位一天、级联发散。
    非引擎 bug：两家调度模型对同一数据的合法行为差异。
    """
    bd, od = _trade_dates(base), _trade_dates(other)
    if not bd or not od or bd[0] == od[0]:
        return None
    oe = _equity_dates(other)
    if oe and bd[0] not in oe:
        # 加强条件：other 首单日须晚于 base 首单日（顺延方向），防误归类
        if od[0] > bd[0]:
            return (f"调度模型差：{base_name} 日历驱动（{bd[0]} 为 {other_name} 的"
                    f"无数据日仍调度回调并成交）vs {other_name} 数据驱动"
                    f"（有 bar 才调度，首单顺延至次个数据日 {od[0]}）"
                    f"——两引擎调度语义差异，其后级联为机械结果，非引擎 bug")
    return None


def _attribute_signal_timing_divergence(base: 'VendorResult', other: 'VendorResult',
                                        base_name: str, other_name: str) -> Optional[str]:
    """一侧早入场（对侧首笔前已有 1-2 笔同标的成交）→ 信号触发时点差归因。

    实证形态（data 2c0270a donchian 族 5 用例，2026-11-01 新基线首跑）：
    数据层微差（时区归一/CSV 优先）改变回看窗边界值，阈值敏感策略（donchian
    突破）的触发日在两侧相差数日——cn_future：bt 01-06/01-15 两笔早入场 vs
    native 首笔 01-27（同一突破信号的不同触发时点），其后路径机械分叉。
    非引擎 bug：引擎锚点零漂移（v19 强平/ma_cross 逐字一致实证）。
    判据（防吸尘器）：①早入场笔数 1-2；②早入场 symbol ⊆ 对侧成交 symbol 集
    （同一信号族）；③两侧首成交日差 ≤40 个自然日（donchian 窗口内信号漂移量级）；④提交流不存在内容差
    （由调用处 same_orders=False 且集合对齐已失败的前提保证形态约束）。
    """
    try:
        bd = _trade_dates(base)
        od = _trade_dates(other)
        if not bd or not od:
            return None
        bf = base.trades_df
        of = other.trades_df
        if bf is None or of is None or bf.empty or of.empty:
            return None
        bsyms = set(str(x) for x in bf['symbol'].tolist())
        osyms = set(str(x) for x in of['symbol'].tolist())
        from datetime import datetime as _dt
        for late_d, early_d, early_df, early_syms, late_name, early_name in (
                (bd[0], od[0], of, osyms, base_name, other_name),
                (od[0], bd[0], bf, bsyms, other_name, base_name)):
            if early_d >= late_d:
                continue
            gap = (_dt.strptime(str(late_d)[:10], '%Y-%m-%d')
                   - _dt.strptime(str(early_d)[:10], '%Y-%m-%d')).days
            if not (0 < gap <= 40):
                continue
            _tcol = _pick(early_df, ('ts', 'trade_at', 'fill_ts', 'created_at'))
            if _tcol is None:
                continue
            early_rows = early_df[early_df[_tcol].astype(str).str[:10] < str(late_d)[:10]]
            n = len(early_rows)
            if not (1 <= n <= 2):
                continue
            esyms = set(str(x) for x in early_rows['symbol'].tolist())
            late_syms = osyms if early_name == other_name else bsyms
            if esyms and esyms.issubset(late_syms):
                return (f"信号触发时点差：{early_name} 早入场 {n} 笔"
                        f"（{sorted(esyms)}，首笔 {early_d}）vs {late_name} 首笔 {late_d}"
                        f"（相差 {gap} 天≤40，同一阈值信号的不同触发时点——数据层微差×"
                        f"阈值敏感策略的临界翻转，引擎锚点零漂移前提下非引擎 bug）")
    except Exception:
        return None
    return None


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
    #
    # S2 定量方向校验（2026-10-28 方法学复盘）：sizing 价基差的机械含义是
    # "同样的钱买更贵的价 → 手数更少"——两侧成交价差与数量差必须反向。
    # 价相同而数量不同（如费率/现金核算错误导致的基数差）不是价基差形态，
    # 不得白名单化；价缺失无法验证时保守不归因（保持 MISMATCH 待人工）。
    # 无此校验时本归因是"万能吸尘器"：任何首日数量差都会被吸收。
    if fb and fo and first_i < len(fb) and first_i < len(fo):
        a, b = fb[first_i], fo[first_i]
        if a[0] == b[0] and a[1] == b[1] and a[2] != b[2]:
            ra = _find_order_row(base, first_i, a)
            rb = _find_order_row(other, first_i, b)
            if (_row_near_start(ra, start, warmup_days)
                    and _row_near_start(rb, start, warmup_days)):
                pa, pb = _row_fill_px(ra), _row_fill_px(rb)
                if pa is None or pb is None:
                    return None      # 无法定量验证 → 不归因
                dpx, dvol = pb - pa, b[2] - a[2]
                if abs(dpx) / max(pa, 1e-12) <= 1e-9 or dpx * dvol >= 0:
                    return None      # 价相同 or 方向不反（非价基差形态）
                return (f"#{first_i} {a[0]} {a[1]}：{base_name}={a[2]}@{pa:.4f} vs "
                        f"{other_name}={b[2]}@{pb:.4f}（同标的同方向仅数量差，"
                        f"价差与数量差反向，均在冷启动窗口）"
                        f"——首日 sizing 价基差（两侧策略可见价/扣费现金微差经整手"
                        f"取整放大），其后数量基数级联发散")
    return None


def _cascade_signature_check(fb, fo, start_i, base_name, other_name) -> List[str]:
    """D4 级联尾部签名检验（2026-10-30 对账优化路线图）：首点根因归因后，
    被吸收的尾部逐位置分歧仍须满足级联签名——同 symbol、同方向（数量/价格
    差是级联的自然形态）。签名断裂（位置 i 两侧 symbol 不同或方向不同）=
    根因解释不了的独立分歧 → 第二 bug 候选，显性化标记不静默吸收。
    注：尾部长度差（一侧多出的单）不校验——级联可自然产生不同次数的调仓
    （fx 实证 9 vs 13 笔）；只校验两侧共有的逐位置对齐段。
    """
    breaks = []
    for i in range(max(start_i, 0), min(len(fb), len(fo))):
        a, b = fb[i], fo[i]
        if a[0] != b[0]:      # symbol 不同——级联改数量不改标的
            breaks.append(f"#{i}: symbol {base_name}={a[0]} vs {other_name}={b[0]}")
        elif a[1] != b[1]:    # 方向翻转——同标的反方向非数量级联形态
            breaks.append(f"#{i}: {a[0]} side {base_name}={a[1]} vs {other_name}={b[1]}")
    return breaks[:10]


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
        # S4 审计留档：未成交单状态明细（中段拒单 vs 冷启动拒单的区分依据，
        # 供白名单收紧决策；当前本支无位置约束——已知放宽度，靠明细可追溯）
        rep.notes.append(f"未成交明细留档: {base_name}={_unfilled_summary(base)}；"
                         f"{other_name}={_unfilled_summary(other)}")
    if rep.same_orders and not rep.same_filled:
        # 镜像形态：提交流一致，一侧部分拒单/未成交（同一白名单的另一面）
        ub = len(fb) - len(fillb)
        uo = len(fo) - len(fillo)
        if ub or uo:
            rep.notes.append(
                f"提交流一致而成交流不一致：一侧存在拒单/未成交（{base_name} 未成交 "
                f"{ub} 笔、{other_name} 未成交 {uo} 笔）→ 拒单语义白名单")

    # ---- 1b'. (symbol,side,vol) 按成交日桶集合对齐（多标的组合适配）----
    # D4 首战缺口（2026-10-30 多标的矩阵实证）：buyhold_top 组合卖出顺序两侧
    # 不同（native get_positions 序 vs bt 提交序）→ 逐位置比对天然断裂，但
    # 两流是同一批成交的排列。集合对齐成立 → set_aligned_order 白名单；
    # 边界（防吸尘器化）：跨日内容差/桶内集合差不吸收，对齐后仍过比价+权益两关。
    set_pairs = None
    if not rep.same_filled and fillb and fillo:
        db, do = _filled_flow(base, with_date=True), _filled_flow(other, with_date=True)
        aligned, swaps, set_pairs, set_mism = _set_align_fills(db, do, base_name, other_name)
        if aligned:
            rep.same_filled_set = True
            rep.set_aligned_swaps = swaps
            rep.notes.append(
                f"成交流集合对齐成立（按成交日桶 (symbol,side,vol) 多重集合完全"
                f"一致，{len(fillb)} 笔，逐位置顺序差 {swaps} 处）：多标的组合"
                f"调仓顺序跨引擎不保证一致（native 持仓序 vs {other_name} 提交序）"
                f"→ 顺序语义白名单（非引擎 bug）")
        else:
            rep.notes.append("集合对齐不成立（保持逐位置分歧路径）: "
                             + "; ".join(set_mism[:3]))

    # ---- 1c. 首分歧点归因（冷启动语义级联）----
    # 场景：首日/暖机窗口内一侧拒单（如 nautilus MARKET_PRICE_UNAVAILABLE）而
    # 另一侧成交（native 允许首日收盘撮合），此后每次调仓数量因现金/持仓基数
    # 不同永久发散（18↔18 笔数巧合但流全异）。这类分歧是已白名单化的入场/
    # 冷启动语义差异的机械级联，不是引擎 bug —— 归因到首分歧点，verdict 降为
    # KNOWN_DIFF；未归因的真分歧仍为 MISMATCH。
    if not rep.same_orders and not rep.same_filled:
        # 调度差归因（判据独立于流前缀形态：首笔成交日在 other 无调度日即可，
        # 不要求 first_i<n——fx 实证 9 vs 13 笔时前缀三元组可全同、分歧只在尾部长度）
        sched = _attribute_schedule_divergence(base, other, base_name, other_name)
        if sched:
            rep.cascade_root = sched
            rep.schedule_divergence = True
            rep.notes.append(f"首分歧归因: {sched}；"
                             f"其后订单数量级联发散为机械结果，不作引擎 bug 证据")
        else:
            sig = _attribute_signal_timing_divergence(base, other, base_name, other_name)
            if sig:
                rep.cascade_root = sig
                rep.signal_timing = True
                rep.notes.append(f"首分歧归因: {sig}；"
                                 f"其后路径分叉为机械结果，不作引擎 bug 证据")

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
        # D4 级联尾部签名检验：归因成立 ≠ 尾部全部可信——逐位置校验被吸收
        # 尾部的级联签名（同 symbol 同方向），断裂处=根因解释不了的独立分歧
        # （第二 bug 候选），显性化标记（unexplained_residual）不阻断：历史级联
        # 形态中调仓序列 symbol/side 应完全同构，仅数量随基数发散。
        # 集合对齐成立时跳过：两侧已是同批成交的排列（集合相等），逐位置断裂
        # 是顺序表象——排序后逐位置必然一致，检验无信息量（防误导性断裂报告）。
        if rep.cascade_root and rep.same_filled_set:
            rep.notes.append("级联尾部签名检验跳过：集合对齐已确认两侧为同批成交"
                             "的排列，逐位置断裂为顺序差表象而非第二分歧候选")
        elif rep.cascade_root:
            n2 = min(len(fb), len(fo))
            first2 = next((i for i in range(n2) if fb[i] != fo[i]), n2)
            breaks = _cascade_signature_check(fb, fo, first2, base_name, other_name)
            if breaks:
                rep.notes.append(
                    f"级联尾部签名断裂 {len(breaks)} 处（第二分歧候选，建议人工"
                    f"复核）：" + "; ".join(breaks[:5]))
                # residual 进 notes + order_diffs 留档（branch 由 verdict 段
                # 统一定，保持 KNOWN_DIFF 语义——residual 是显性化不阻断）
                rep.order_diffs = (rep.order_diffs or []) + breaks

    # ---- 2. 成交价格（逐位置一致时按序比；集合对齐时按桶内 key 配对比）----
    if rep.same_filled and fillb:
        price_pairs = list(zip(fillb, fillo))
    elif rep.same_filled_set and set_pairs:
        price_pairs = set_pairs
    else:
        price_pairs = []
    if price_pairs:
        for i, (a, b) in enumerate(price_pairs):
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
                # S5 审计留档：被吸收的价差明细先存档再清空（原实现直接清空，
                # 白名单化的价差在报告里不可见，无法事后复核）
                rep.whitelisted_price_diffs = list(rep.price_diffs)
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
    # S1（方法学复盘）：双零成交是"零对账检验力"——只证明两侧数据可加载、
    # 策略可运行，对撮合/账务正确性无任何证据力。独立状态 NO_TRADES：
    # 不计 MATCH，矩阵汇总分列报告（曾以 KNOWN_DIFF 计入"全通"战绩，
    # 夸大实际验证覆盖）。
    if not fb and not fo and not fillb and not fillo:
        rep.verdict = 'NO_TRADES'
        rep.branch = 'zero_trades'
        rep.notes.append("双零成交：无成交流可对账（检验力为零），"
                         "不构成撮合/账务正确性证据")
        return rep
    if rep.same_orders and rep.same_filled and rep.same_final_equity \
            and not rep.order_diffs and not rep.price_diffs \
            and not rep.price_basis_whitelisted:
        rep.verdict = 'MATCH'
        rep.branch = 'strict_match'
    elif (((rep.same_orders and rep.same_filled) or (rep.same_filled and fillb)
           or (rep.same_filled_set and fillb))
            and not rep.price_diffs and (rep.same_final_equity or equity_unknown)):
        # 订单/成交流一致（含集合对齐形态）+ 价格无超差 + 权益在容差内
        # （或无权益数据可核验）→ 差异归入语义白名单
        rep.verdict = 'KNOWN_DIFF'
        if rep.price_basis_whitelisted:
            rep.branch = 'price_basis_whitelist'
        elif rep.same_filled_set and not rep.same_filled:
            rep.branch = 'set_aligned_order'
        elif rep.same_filled and fillb and not rep.same_orders:
            rep.branch = 'rejected_orders_whitelist'
        else:
            rep.branch = 'flow_consistent'
    elif rep.same_orders and not rep.same_filled and not rep.price_diffs \
            and rep.same_final_equity:
        # 镜像拒单白名单：提交流一致，一侧部分未成交，权益差异在容差内。
        # S3（方法学复盘）：权益缺失（equity_unknown）时不再放行——成交与
        # 未成交的权益后果无从核验，保守 MISMATCH 待人工（原实现
        # `or equity_unknown` 是假阴性通道）。
        rep.verdict = 'KNOWN_DIFF'
        rep.branch = 'mirror_rejected'
    elif rep.cascade_root and not rep.price_diffs:
        # 首分歧点已归因冷启动语义（含 S2 定量方向校验）或调度模型差
        # + 后续全为机械级联 → 已知差异（非引擎 bug）
        rep.verdict = 'KNOWN_DIFF'
        rep.branch = ('schedule_divergence' if rep.schedule_divergence
                      else 'signal_timing' if rep.signal_timing
                      else 'cascade_attributed')
        # 2026-10-30 宽幅闸门（用户质疑「尾部认级联会否藏第二分歧」触发）：
        # 级联形态下权益差超容差是合法的（两套基数各自演化，不加硬闸）——
        # 但超宽 gap（>1000bp）时尾部藏着级联之外第二独立分歧的概率上升，
        # 不得无声放行：branch 加 wide_gap 标记 + notes 强制提示人工复核
        # （镜像拒单分支的权益闸是 S3 加的；本分支此前完全无权益检查——
        # 首个被吸收尾部的显性化通道）。
        if not rep.same_final_equity and abs(rep.equity_gap_bp or 0) > 1000:
            rep.branch += '_wide_gap'
            rep.notes.append(
                f"级联归因下期末权益差 {rep.equity_gap_bp}bp 超宽（>1000bp）："
                f"级联形态本身合法，但尾部可能藏有级联之外的第二独立分歧——"
                f"建议人工复核被吸收的尾部成交明细（order_diffs 全量已留档）")
    else:
        rep.verdict = 'MISMATCH'
        rep.branch = 'unexplained'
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
