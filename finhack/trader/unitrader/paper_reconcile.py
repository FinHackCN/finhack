# -*- coding: utf-8 -*-
"""Paper NAV vs 回测 NAV 每日对账（M8-2）。

输入：paper run（data/paper/{run_id}/ 三张表）+ 回测基线（VendorResult
落盘前缀，native_host.run_native 产物）。同策略同区间为前提（脚本校验
区间/策略一致性并写进报告头部）。

产出（{run_dir}/recon/）：
  recon_daily.csv   日差报表：NAV差/成交价差/成交率差/未成交原因/归因分解
  recon_report.md   汇总 + 阈值告警（首版 50bp/日，只告警不阻断）+ 样本量说明
  attribution.md    归因模板：逐差异事件自动预分类 + 人工归因栏（未归因
                    差异禁止调参收敛——M8 注意事项 1）

差异归因类别（M8-2c）：
  MATCHING_ASSUMPTION   撮合假设差：同日同标的同向成交价差（滑点/入场价语义）
  TIMING_DIFF           时点差：±1 日窗口才匹配上的成交价差（T+1 bar 回放）
  FEES                  费用差：回测侧费用 vs paper 侧费用
  PAPER_ONLY_FILL       paper 成交而回测未成交（量差，含流动性/涨跌停语义）
  BT_ONLY_FILL          回测成交而 paper 未成交
  OTHER_UNATTRIBUTED    分解后的残差（必须人工归因后才能调参）
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd

from finhack.trader.unitrader.paper_ledger import (
    load_meta, load_tables, paper_root)
from finhack.trader.vendor_common.base import VendorResult

DEFAULT_THRESHOLD_BP = 50.0   # 首版阈值：50bp/日，只告警不阻断
MIN_DAYS_FULL_VERDICT = 20    # 积累 20+ 交易日样本后才允许定严判据


def _d(v) -> str:
    return str(v)[:10]


def _cash_delta(side: str, px: float, vol: float, comm: float, tax: float) -> float:
    """单笔成交对现金的影响（BUY 为负、SELL 为正）。"""
    amt = px * vol
    # 【fulltest-r2 L-3】未知 side 此前静默当 SELL（现金方向算反）；枚举形态 Side.BUY 也识别
    s = str(getattr(side, 'value', side)).upper().rsplit('.', 1)[-1]
    if s in ('BUY', 'SHORT_CLOSE'):
        return -(amt + comm + tax)
    if s in ('SELL', 'SHORT_OPEN'):
        return amt - comm - tax
    raise ValueError(f'未知 side: {side!r}（期望 BUY/SELL）')


def _match_fills(paper: pd.DataFrame, bt: pd.DataFrame
                 ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]],
                            List[Dict[str, Any]]]:
    """成交配对：先精确 (symbol,side,date)，再 ±1 日（标 TIMING_DIFF）。

    返回 (matched, paper_only, bt_only)，元素为填过 _idx 的 Series 视图。
    用索引簿记而非对象相等（pandas Series 的 == 是逐元素，不能做 remove）。
    """
    matched: List[Dict[str, Any]] = []

    def _key(sym, side, date):
        return (str(sym), str(side).upper(), _d(date))

    p_rows: List[Dict[str, Any]] = ([{'i': i, 'r': r, 'used': False}
                                     for i, r in paper.iterrows()]
                                    if not paper.empty else [])
    b_rows: List[Dict[str, Any]] = ([{'i': i, 'r': r, 'used': False}
                                     for i, r in bt.iterrows()]
                                    if not bt.empty else [])
    # 第一轮：精确 (symbol, side, date)
    bt_by_key: Dict[Tuple, List[Dict[str, Any]]] = {}
    for b in b_rows:
        bt_by_key.setdefault(_key(b['r']['symbol'], b['r']['side'],
                                  b['r'].get('ts')), []).append(b)
    for p in p_rows:
        k = _key(p['r']['symbol'], p['r']['side'], p['r'].get('ts'))
        cand = next((b for b in bt_by_key.get(k, []) if not b['used']), None)
        if cand is not None:
            p['used'] = cand['used'] = True
            matched.append({'p': p['r'], 'b': cand['r'], 'timing': 'same_day'})
    # 第二轮：±1 日窗口（TIMING_DIFF）
    for p in p_rows:
        if p['used']:
            continue
        found = None
        for b in b_rows:
            if b['used']:
                continue
            if (str(b['r']['symbol']) != str(p['r']['symbol'])
                    or str(b['r']['side']).upper() != str(p['r']['side']).upper()):
                continue
            try:
                gap = abs((pd.Timestamp(_d(p['r']['ts']))
                           - pd.Timestamp(_d(b['r']['ts']))).days)
            except Exception:
                gap = 999
            if gap == 1:
                found = b
                break
        if found is not None:
            p['used'] = found['used'] = True
            matched.append({'p': p['r'], 'b': found['r'], 'timing': 'next_day'})
    p_only = [p['r'] for p in p_rows if not p['used']]
    b_only = [b['r'] for b in b_rows if not b['used']]
    return matched, p_only, b_only


def reconcile(paper_run_dir: str, bt_prefix: str,
              threshold_bp: float = DEFAULT_THRESHOLD_BP,
              alert_hook: Optional[Callable[[str], None]] = None,
              write: bool = True) -> Dict[str, Any]:
    """执行对账并落盘报表。返回结构化结果 dict。"""
    meta = load_meta(paper_run_dir)
    tables = load_tables(paper_run_dir)
    orders = tables.get('orders', pd.DataFrame())
    fills = tables.get('fills', pd.DataFrame())
    snaps = tables.get('snapshots', pd.DataFrame())
    bt = VendorResult.load(bt_prefix)

    alerts: List[str] = []

    def alert(msg: str) -> None:
        alerts.append(msg)
        print(f"[RECON-ALERT] {msg}", flush=True)
        if alert_hook:
            try:
                alert_hook(msg)
            except Exception:
                pass

    # ---------- 前提校验：同策略同区间 ----------
    pctx = meta.get('ctx', {})
    bctx = (bt.meta.get('ctx') or {})
    premise = []
    for k in ('strategy', 'start_time', 'end_time', 'market', 'freq'):
        pv, bv = str(pctx.get(k)), str(bctx.get(k))
        if pv and bv and pv[:10] != bv[:10]:
            alert(f"前提不一致 {k}: paper={pv[:19]} vs bt={bv[:19]}（对账无效，先核对运行参数）")
        premise.append({'param': k, 'paper': pv[:19], 'bt': bv[:19]})

    # ---------- 日 NAV 对齐 ----------
    acct = snaps[snaps['kind'] == 'account'].copy() if not snaps.empty \
        else pd.DataFrame()
    nav_p = {_d(r['date']): float(r['nav']) for _, r in acct.iterrows()}
    nav_b = {}
    if not bt.equity_df.empty:
        for _, r in bt.equity_df.iterrows():
            nav_b[_d(r['date'])] = float(r['total'])
    dates = sorted(set(nav_p) | set(nav_b))

    # ---------- 成交配对与归因分解 ----------
    matched, p_only, b_only = _match_fills(fills, bt.trades_df)

    # 逐日分量（现金流量差分解：nav_diff ≈ Σ 现金流差 + 持仓/标记残差）
    comp: Dict[str, Dict[str, float]] = {d: {
        'price_diff': 0.0, 'timing_diff': 0.0, 'fees': 0.0,
        'paper_only': 0.0, 'bt_only': 0.0} for d in dates}
    price_diffs_bp: List[float] = []
    match_rows: List[Dict[str, Any]] = []
    for m in matched:
        p, b = m['p'], m['b']
        d = _d(p['ts'])
        vp, vb = float(p['volume']), float(b['volume'])
        pv, bv = float(p['price']), float(b['price'])
        v = min(vp, vb)
        px_diff_val = ((bv - pv) * v if str(p['side']).upper() == 'BUY'
                       else (pv - bv) * v)
        if bv > 0 and v > 0:
            price_diffs_bp.append((pv - bv) / bv * 1e4)
        fee_val = (float(b.get('commission') or 0) + float(b.get('tax') or 0)) \
            - (float(p.get('commission') or 0) + float(p.get('tax') or 0))
        key = 'timing_diff' if m['timing'] == 'next_day' else 'price_diff'
        if d in comp:
            comp[d][key] += px_diff_val
            comp[d]['fees'] += fee_val
        match_rows.append({
            'date': d, 'symbol': p['symbol'], 'side': p['side'],
            'paper_ts': str(p['ts']), 'bt_ts': str(b.get('ts')),
            'timing': m['timing'], 'paper_px': pv, 'bt_px': bv,
            'price_diff_bp': round((pv - bv) / bv * 1e4, 2) if bv else None,
            'paper_vol': vp, 'bt_vol': vb,
            'category': 'TIMING_DIFF' if m['timing'] == 'next_day'
            else 'MATCHING_ASSUMPTION'})
    for p in p_only:
        d = _d(p['ts'])
        val = _cash_delta(p['side'], float(p['price']), float(p['volume']),
                          float(p.get('commission') or 0), float(p.get('tax') or 0))
        if d in comp:
            comp[d]['paper_only'] += val
    for b in b_only:
        d = _d(b['ts'])
        val = -_cash_delta(b['side'], float(b['price']), float(b['volume']),
                           float(b.get('commission') or 0), float(b.get('tax') or 0))
        if d in comp:
            comp[d]['bt_only'] += val

    # ---------- 日差表 ----------
    rows = []
    breaches = 0
    nav0 = float(pctx.get('cash', 1_000_000))
    for d in dates:
        np_, nb_ = nav_p.get(d), nav_b.get(d)
        if np_ is None or nb_ is None or nb_ == 0:
            rows.append({'date': d, 'nav_paper': np_, 'nav_bt': nb_,
                         'diff_bp': None, 'cum_diff_bp': None,
                         **{k: None for k in ('price_diff', 'timing_diff',
                                              'fees', 'paper_only', 'bt_only',
                                              'residual', 'breach', 'top_component')}})
            continue
        diff_bp = (np_ - nb_) / nb_ * 1e4
        c = comp[d]
        explained = sum(c.values())
        residual = (np_ - nb_) - explained
        cats = {'MATCHING_ASSUMPTION': c['price_diff'],
                'TIMING_DIFF': c['timing_diff'], 'FEES': c['fees'],
                'PAPER_ONLY_FILL': c['paper_only'], 'BT_ONLY_FILL': c['bt_only'],
                'OTHER_UNATTRIBUTED': residual}
        top = max(cats, key=lambda k: abs(cats[k]))
        breach = abs(diff_bp) > threshold_bp
        if breach:
            breaches += 1
            alert(f"{d} NAV差 {diff_bp:+.1f}bp 超阈值 {threshold_bp:.0f}bp"
                  f"（主导分量 {top}）——先归因再谈收敛，禁止调撮合参数凑数")
        rows.append({'date': d, 'nav_paper': round(np_, 2), 'nav_bt': round(nb_, 2),
                     'diff_bp': round(diff_bp, 2),
                     'cum_diff_bp': round((np_ - nav0) - (nb_ - nav0), 2),
                     'price_diff': round(c['price_diff'], 2),
                     'timing_diff': round(c['timing_diff'], 2),
                     'fees': round(c['fees'], 2),
                     'paper_only': round(c['paper_only'], 2),
                     'bt_only': round(c['bt_only'], 2),
                     'residual': round(residual, 2),
                     'breach': bool(breach), 'top_component': top})
    daily = pd.DataFrame(rows)

    # ---------- 成交率 / 未成交原因 ----------
    p_total = 0 if orders.empty else len(orders)
    p_filled = 0 if orders.empty else int((orders['status'].isin(
        ('FILLED', 'PARTIALLY_FILLED'))).sum())
    b_total = 0 if bt.orders_df.empty else len(bt.orders_df)
    b_filled = 0 if bt.orders_df.empty else int((bt.orders_df['status'].isin(
        ('FILLED', 'PARTIALLY_FILLED'))).sum())
    unfilled_reasons: Dict[str, int] = {}
    if not orders.empty:
        unf = orders[orders['status'].isin(('REJECTED', 'CANCELLED'))]
        for _, r in unf.iterrows():
            k = f"{r['status']}:{r.get('reason') or '未知'}"
            unfilled_reasons[k] = unfilled_reasons.get(k, 0) + 1

    n_days = len([r for r in rows if r.get('diff_bp') is not None])
    report = {
        'paper_run': paper_run_dir, 'bt_prefix': bt_prefix,
        'match_mode': meta.get('match_mode'),
        'premise': premise,
        'days': n_days, 'breaches': breaches,
        'threshold_bp': threshold_bp,
        'fills_matched': len(matched), 'paper_only': len(p_only),
        'bt_only': len(b_only),
        'price_diff_bp_mean': (round(sum(price_diffs_bp) / len(price_diffs_bp), 2)
                               if price_diffs_bp else None),
        'price_diff_bp_max': (round(max(price_diffs_bp, key=abs), 2)
                              if price_diffs_bp else None),
        'fill_rate_paper': round(p_filled / p_total, 4) if p_total else None,
        'fill_rate_bt': round(b_filled / b_total, 4) if b_total else None,
        'unfilled_reasons': unfilled_reasons,
        'sample_note': (f'样本 {n_days} 日 < {MIN_DAYS_FULL_VERDICT}：'
                        '阈值只告警不阻断，积累 20+ 交易日后再定严判据'
                        if n_days < MIN_DAYS_FULL_VERDICT else
                        f'样本 {n_days} 日 ≥ {MIN_DAYS_FULL_VERDICT}：可评估收敛判据'),
        'alerts': alerts,
    }

    out_dir = None
    if write:
        out_dir = os.path.join(paper_run_dir, 'recon')
        os.makedirs(out_dir, exist_ok=True)
        daily.to_csv(os.path.join(out_dir, 'recon_daily.csv'), index=False)
        pd.DataFrame(match_rows).to_csv(
            os.path.join(out_dir, 'recon_fills_matched.csv'), index=False)
        with open(os.path.join(out_dir, 'recon_report.md'), 'w',
                  encoding='utf-8') as f:
            f.write(render_report(report, daily))
        with open(os.path.join(out_dir, 'attribution.md'), 'w',
                  encoding='utf-8') as f:
            f.write(render_attribution(report, daily, match_rows))
        with open(os.path.join(out_dir, 'recon_summary.json'), 'w',
                  encoding='utf-8') as f:
            json.dump(report, f, ensure_ascii=False, indent=2, default=str)
    report['daily'] = daily
    report['fills_matched_rows'] = match_rows
    report['out_dir'] = out_dir
    return report


def render_report(rep: Dict[str, Any], daily: pd.DataFrame) -> str:
    lines = [
        '# Paper NAV vs 回测 NAV 每日对账报告',
        '',
        f'- 生成时间：{datetime.now().isoformat(timespec="seconds")}',
        f'- paper run：`{rep["paper_run"]}`（match_mode={rep["match_mode"]}）',
        f'- 回测基线：`{rep["bt_prefix"]}`',
        f'- 对账天数：{rep["days"]} ｜ 阈值 {rep["threshold_bp"]:.0f}bp/日'
        f' ｜ 超阈 {rep["breaches"]} 日（只告警不阻断）',
        '',
        '## 前提校验（同策略同区间）',
        '',
        '| 参数 | paper | 回测 |',
        '|---|---|---|',
    ]
    for p in rep['premise']:
        lines.append(f"| {p['param']} | {p['paper']} | {p['bt']} |")
    lines += [
        '',
        '## 成交对比',
        '',
        f'- 配对成交 {rep["fills_matched"]} 笔'
        f'（价差均值 {rep["price_diff_bp_mean"]}bp / 最大 {rep["price_diff_bp_max"]}bp）',
        f'- paper 独有 {rep["paper_only"]} 笔 ｜ 回测独有 {rep["bt_only"]} 笔',
        f'- 成交率：paper {rep["fill_rate_paper"]} vs 回测 {rep["fill_rate_bt"]}',
        '',
        '## 未成交原因分类（paper）',
        '',
    ]
    if rep['unfilled_reasons']:
        for k, v in sorted(rep['unfilled_reasons'].items(), key=lambda kv: -kv[1]):
            lines.append(f'- {k}: {v}')
    else:
        lines.append('- （无拒单/撤单）')
    lines += [
        '',
        '## 超阈日（先归因再谈收敛）',
        '',
    ]
    br = daily[daily.get('breach') == True] if 'breach' in daily else pd.DataFrame()  # noqa: E712
    if br.empty:
        lines.append('- （无超阈日）')
    else:
        lines.append('| 日期 | diff_bp | 主导分量 | 残差 |')
        lines.append('|---|---|---|---|')
        for _, r in br.iterrows():
            lines.append(f"| {r['date']} | {r['diff_bp']:+.1f} | "
                         f"{r['top_component']} | {r['residual']} |")
    lines += [
        '',
        f'## 样本量说明',
        '',
        f'- {rep["sample_note"]}',
        '',
        '## 告警记录',
        '',
    ]
    lines += [f'- {a}' for a in rep['alerts']]
    if not rep['alerts']:
        lines.append('- （无）')
    return '\n'.join(lines) + '\n'


def render_attribution(rep: Dict[str, Any], daily: pd.DataFrame,
                       match_rows: List[Dict[str, Any]]) -> str:
    """归因模板（M8-2c）：自动预分类 + 人工归因栏。"""
    lines = [
        '# 差异归因记录（模板）',
        '',
        '> 规则：每笔超阈差异必须完成归因（自动分类 + 人工复核）后才允许调整',
        '> 撮合/策略参数；**禁止未归因直接调参让数字好看**。',
        '',
        '## 自动归因类别说明',
        '',
        '- MATCHING_ASSUMPTION：同日同标的同向成交价差（滑点/入场价假设）',
        '- TIMING_DIFF：±1 日窗口匹配的成交价差（T+1 bar 回放 vs 当日收盘）',
        '- FEES：费用差（回测费用模型 vs paper 费用开关）',
        '- PAPER_ONLY_FILL / BT_ONLY_FILL：单侧成交（流动性/涨跌停/撮合假设差异）',
        '- OTHER_UNATTRIBUTED：分解残差（数据差/标记价差等——必须人工定性）',
        '',
        '## 超阈日归因表',
        '',
        '| 日期 | diff_bp | 自动分类 | 分量明细 | 人工归因（必填） | 处置 |',
        '|---|---|---|---|---|---|',
    ]
    br = daily[(daily.get('breach') == True)] if 'breach' in daily else pd.DataFrame()  # noqa: E712
    for _, r in br.iterrows():
        detail = (f"price={r.get('price_diff')}, timing={r.get('timing_diff')}, "
                  f"fees={r.get('fees')}, p_only={r.get('paper_only')}, "
                  f"b_only={r.get('bt_only')}, residual={r.get('residual')}")
        lines.append(f"| {r['date']} | {r['diff_bp']:+.1f} | {r['top_component']} "
                     f"| {detail} | （待填） | （待填） |")
    if br.empty:
        lines.append('| （无超阈日） | | | | | |')
    lines += [
        '',
        '## 大额价差成交明细（|diff_bp| > 10bp）',
        '',
        '| 日期 | 标的 | 方向 | paper价 | 回测价 | 价差bp | 类别 | 人工归因 |',
        '|---|---|---|---|---|---|---|---|',
    ]
    n = 0
    for m in match_rows:
        if m.get('price_diff_bp') is not None and abs(m['price_diff_bp']) > 10:
            lines.append(f"| {m['date']} | {m['symbol']} | {m['side']} "
                         f"| {m['paper_px']} | {m['bt_px']} "
                         f"| {m['price_diff_bp']:+.1f} | {m['category']} | （待填） |")
            n += 1
    if n == 0:
        lines.append('| （无 >10bp 价差成交） | | | | | | | |')
    return '\n'.join(lines) + '\n'


def _positive_float(s: str) -> float:
    """argparse 类型：阈值须为有限正数（此前 0/负/NaN/inf 被静默接受）。"""
    import argparse
    import math
    v = float(s)
    if not (math.isfinite(v) and v > 0):
        raise argparse.ArgumentTypeError(f'须为有限正数，得到 {s!r}')
    return v


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description='paper vs 回测 NAV 对账（M8-2）')
    ap.add_argument('--project', default='.', help='demo_project 根目录')
    ap.add_argument('--run_id', required=True, help='paper run_id')
    ap.add_argument('--bt_prefix', required=True,
                    help='回测基线 VendorResult 落盘前缀（<dir>/<name>）')
    ap.add_argument('--threshold_bp', type=_positive_float, default=DEFAULT_THRESHOLD_BP)
    args = ap.parse_args(argv)
    from finhack.trader.unitrader.paper_ledger import resolve_run_dir
    try:
        run_dir = resolve_run_dir(args.project, args.run_id)
    except ValueError as e:
        ap.error(str(e))
    rep = reconcile(run_dir, args.bt_prefix, threshold_bp=args.threshold_bp)
    print(f"[RECON] 报告落盘: {rep['out_dir']}")
    print(f"[RECON] days={rep['days']} breaches={rep['breaches']} "
          f"matched={rep['fills_matched']} p_only={rep['paper_only']} "
          f"b_only={rep['bt_only']}")
    if rep.get('days', 0) == 0:
        # 【fulltest-r2】回测基线/paper 表缺失时此前静默 rc=0（0 天对账被当成功）
        import sys
        print(f"[RECON] 对账 0 天：paper 表或回测基线缺失/无交集（run={run_dir} bt={args.bt_prefix}）",
              file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
