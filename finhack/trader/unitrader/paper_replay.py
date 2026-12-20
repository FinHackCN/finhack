# -*- coding: utf-8 -*-
"""Paper 回放工具（M8-1c）：按 run_id + 日期重建任一时点组合状态。

能力：
  - replay_state(run_dir, upto_date)：从三张表重放 fills 至指定日，
    重建 持仓/挂单/现金/净值（与快照互为校验——独立重放路径，不读通道内存态）
  - validate_against_snapshots(run_dir)：逐日重放 vs snapshots 表对账
    （日日校验现金/持仓/NAV，浮点容差 0.01 元）
  - CLI：--list 枚举 run；--run_id X --date YYYY-MM-DD 重建；--validate 全量校验

用法：
  python -m finhack.trader.unitrader.paper_replay --project <demo_project> --list
  python -m finhack.trader.unitrader.paper_replay --project <demo_project> \
      --run_id paper_20261104_... --date 2024-03-15
  python -m finhack.trader.unitrader.paper_replay --project <demo_project> \
      --run_id paper_20261104_... --validate
"""
from __future__ import annotations

import argparse
import json
from typing import Any, Dict, List, Optional

import pandas as pd

from finhack.trader.unitrader.paper_ledger import (
    list_runs, load_meta, load_tables, paper_root)

TOL = 0.01  # 元级浮点容差（逐笔加减的舍入累积上限远小于此）


def _date_str(v) -> Optional[str]:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    return str(v)[:10]


class _ReplayState:
    """独立重放账本（只消费三张表，不复用撮合代码——互为验证）。"""

    def __init__(self, cash0: float):
        self.cash = float(cash0)
        self.positions: Dict[str, Dict[str, float]] = {}
        self.n_fills = 0

    def apply_fill(self, f: pd.Series) -> None:
        sym = str(f.get('symbol'))
        side = str(f.get('side'))
        px = float(f.get('price') or 0)
        vol = float(f.get('volume') or 0)
        comm = float(f.get('commission') or 0)
        tax = float(f.get('tax') or 0)
        pos = self.positions.setdefault(
            sym, {'volume': 0.0, 'cost': 0.0, 'avg': 0.0})
        if side == 'BUY':
            total = px * vol + comm + tax
            pos['cost'] += px * vol + comm  # 成本含买入费用
            pos['volume'] += vol
            self.cash -= total
        else:
            pos['volume'] -= vol
            self.cash += px * vol - comm - tax
        if pos['volume'] <= 1e-9:
            pos['volume'], pos['cost'], pos['avg'] = 0.0, 0.0, 0.0
        else:
            pos['avg'] = pos['cost'] / pos['volume']
        self.n_fills += 1

    def mark(self, last_prices: Dict[str, float]) -> float:
        mv = 0.0
        for sym, pos in self.positions.items():
            px = last_prices.get(sym, pos['avg'])
            mv += pos['volume'] * px
        return self.cash + mv


def replay_state(run_dir: str, upto_date: Optional[str] = None,
                 verbose: bool = False) -> Dict[str, Any]:
    """重建 upto_date 日终（含当日）的组合状态。

    返回：{date, cash, positions, pending_orders, nav, last_prices,
           n_fills_applied, meta}
    """
    meta = load_meta(run_dir)
    tables = load_tables(run_dir)
    fills = tables.get('fills', pd.DataFrame())
    orders = tables.get('orders', pd.DataFrame())
    snaps = tables.get('snapshots', pd.DataFrame())

    cash0 = float((meta.get('ctx') or {}).get('cash', 1_000_000))
    state = _ReplayState(cash0)

    # 1. 按 ts 顺序重放 fills（≤ upto_date）
    if not fills.empty:
        f = fills.copy()
        f['_d'] = f['ts'].astype(str).str[:10]
        if upto_date:
            f = f[f['_d'] <= upto_date]
        f = f.sort_values('ts', kind='stable')
        for _, row in f.iterrows():
            state.apply_fill(row)

    # 2. 日终标记价：取 ≤ upto_date 的最近快照持仓行 last_price
    last_prices: Dict[str, float] = {}
    date_ref = upto_date
    if not snaps.empty:
        s = snaps[snaps['kind'] == 'position'].copy()
        s['_d'] = s['date'].astype(str).str[:10]
        if date_ref is None:
            date_ref = str(snaps['date'].max())[:10]
        s = s[s['_d'] <= date_ref].sort_values('_d')
        for _, row in s.iterrows():
            if row.get('last_price') is not None and not pd.isna(row.get('last_price')):
                last_prices[str(row['symbol'])] = float(row['last_price'])

    # 3. 挂单（截至日仍 PENDING/PARTIALLY_FILLED 的委托）
    pending: List[Dict[str, Any]] = []
    if not orders.empty:
        o = orders.copy()
        o['_d'] = o['ts_submit'].astype(str).str[:10]
        if upto_date:
            o = o[o['_d'] <= upto_date]
        for _, row in o[o['status'].isin(
                ('PENDING', 'PARTIALLY_FILLED', 'SUBMITTED'))].iterrows():
            pending.append({'order_id': row['order_id'],
                            'symbol': row['symbol'], 'side': row['side'],
                            'order_type': row['order_type'],
                            'price': row.get('price'),
                            'volume': float(row['volume']),
                            'filled_volume': float(row.get('filled_volume') or 0),
                            'ts_submit': row['ts_submit']})

    nav = state.mark(last_prices)
    positions = {sym: {'volume': p['volume'], 'avg_price': round(p['avg'], 6)}
                 for sym, p in state.positions.items() if p['volume'] > 1e-9}
    if verbose:
        print(f"[replay] {run_dir} @ {date_ref}: cash={state.cash:.2f} "
              f"nav={nav:.2f} fills={state.n_fills} positions={len(positions)} "
              f"pending={len(pending)}")
    return {'date': date_ref, 'cash': round(state.cash, 2),
            'nav': round(nav, 2), 'positions': positions,
            'pending_orders': pending, 'last_prices': last_prices,
            'n_fills_applied': state.n_fills, 'meta': meta}


def validate_against_snapshots(run_dir: str,
                               tol: float = TOL) -> Dict[str, Any]:
    """逐日独立重放 vs snapshots 表对账（M8-1d 验收口径）。

    每个快照日：重放现金 == snapshot cash；重放持仓(量) == snapshot 持仓；
    重放 NAV 与 snapshot nav 允许 tol 容差（标记价来源相同则应严格一致）。
    返回 {'ok': bool, 'days': N, 'failures': [...]}。
    """
    tables = load_tables(run_dir)
    snaps = tables.get('snapshots', pd.DataFrame())
    if snaps.empty:
        return {'ok': False, 'days': 0, 'failures': ['snapshots 表为空']}
    meta = load_meta(run_dir)
    cash0 = float((meta.get('ctx') or {}).get('cash', 1_000_000))
    state = _ReplayState(cash0)
    fills = tables.get('fills', pd.DataFrame())
    if not fills.empty:
        fills = fills.copy()
        fills['_d'] = fills['ts'].astype(str).str[:10]
        fills = fills.sort_values('ts', kind='stable')
    account_days = sorted({str(d)[:10] for d in snaps[snaps['kind'] == 'account']['date']})
    failures: List[str] = []
    checked = 0
    for d in account_days:
        # 应用当日成交
        if not fills.empty:
            for _, row in fills[fills['_d'] == d].iterrows():
                state.apply_fill(row)
        day_acct = snaps[(snaps['kind'] == 'account')
                         & (snaps['date'].astype(str).str[:10] == d)]
        day_pos = snaps[(snaps['kind'] == 'position')
                        & (snaps['date'].astype(str).str[:10] == d)]
        if day_acct.empty:
            continue
        checked += 1
        snap_cash = float(day_acct.iloc[0]['cash'])
        snap_nav = float(day_acct.iloc[0]['nav'])
        if abs(state.cash - snap_cash) > tol:
            failures.append(f"{d}: cash 重放 {state.cash:.2f} != 快照 {snap_cash:.2f}")
        snap_pos = {str(r['symbol']): float(r['volume'])
                    for _, r in day_pos.iterrows()}
        for sym, p in state.positions.items():
            if p['volume'] > 1e-9 and abs(snap_pos.get(sym, 0.0) - p['volume']) > tol:
                failures.append(f"{d}: {sym} 持仓重放 {p['volume']} != 快照 "
                                f"{snap_pos.get(sym, 0.0)}")
        for sym, v in snap_pos.items():
            if v > tol and state.positions.get(sym, {'volume': 0})['volume'] <= 1e-9:
                failures.append(f"{d}: {sym} 快照有仓 {v}，重放无仓")
        # NAV 校验（标记价取当日快照行）
        last_px = {str(r['symbol']): float(r['last_price'])
                   for _, r in day_pos.iterrows()
                   if r.get('last_price') is not None and not pd.isna(r.get('last_price'))}
        nav = state.mark(last_px)
        if abs(nav - snap_nav) > tol:
            failures.append(f"{d}: NAV 重放 {nav:.2f} != 快照 {snap_nav:.2f}")
    return {'ok': not failures, 'days': checked, 'failures': failures}


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description='paper 三张表回放工具（M8-1c）')
    ap.add_argument('--project', default='.', help='demo_project 根目录')
    ap.add_argument('--list', action='store_true', help='枚举全部 paper run')
    ap.add_argument('--run_id', help='指定 run')
    ap.add_argument('--date', help='重建至该日（YYYY-MM-DD，缺省=末日）')
    ap.add_argument('--validate', action='store_true',
                    help='逐日重放 vs 快照全量校验')
    ap.add_argument('--json', action='store_true', help='JSON 输出')
    args = ap.parse_args(argv)

    if args.list:
        runs = list_runs(args.project)
        if not runs:
            print('(无 paper run)')
            return 0
        for r in runs:
            print(f"{r['run_id']}  mode={r.get('match_mode')}  "
                  f"created={r.get('created_at')}  counts={r.get('counts')}")
        return 0

    if not args.run_id:
        ap.error('需要 --run_id（或 --list）')
    if args.date:
        # 【fulltest 2026-12-20 M-8】非法日期此前静默接受（rc=0 且输出与合法日期相同）
        try:
            args.date = pd.Timestamp(args.date).strftime('%Y-%m-%d')
        except (ValueError, TypeError, OverflowError):
            ap.error(f'--date 非法日期：{args.date!r}（须为 YYYY-MM-DD）')
    from finhack.trader.unitrader.paper_ledger import resolve_run_dir
    try:
        run_dir = resolve_run_dir(args.project, args.run_id)
    except ValueError as e:
        ap.error(str(e))
    if args.validate:
        rep = validate_against_snapshots(run_dir)
        print(json.dumps(rep, ensure_ascii=False, indent=2)
              if args.json else
              (f"validate: {'PASS' if rep['ok'] else 'FAIL'} "
               f"days={rep['days']} failures={len(rep['failures'])}"))
        for line in rep['failures'][:20]:
            print(f"  - {line}")
        return 0 if rep['ok'] else 1

    st = replay_state(run_dir, upto_date=args.date, verbose=not args.json)
    if args.json:
        st.pop('meta', None)
        print(json.dumps(st, ensure_ascii=False, indent=2, default=str))
    else:
        print(f"== {args.run_id} @ {st['date']} ==")
        print(f"cash={st['cash']}  nav={st['nav']}  "
              f"fills_applied={st['n_fills_applied']}")
        for sym, p in st['positions'].items():
            print(f"  持仓 {sym}: vol={p['volume']} avg={p['avg_price']}")
        for po in st['pending_orders']:
            print(f"  挂单 {po['order_id']} {po['symbol']} {po['side']} "
                  f"{po['order_type']} vol={po['volume']}/{po['filled_volume']}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
