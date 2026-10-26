#!/usr/bin/env python3
"""market_matrix.py — native 引擎全市场 smoke 矩阵。

对 11 个市场逐个跑 buyhold 探针（native CLI 子进程），收集
pass/fail + 成交笔数 + SMOKE 日志关键行，输出汇总 JSON + 控制台表。

用法（dev env python）：
  python tests/vendor_pipeline/market_matrix.py [--markets a,b,c] [--out DIR]
退出码：0=全部 pass；1=有 fail（详情看 out JSON）；2=运行错误。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import traceback

# 市场窗口配置：market -> (start, end, freq, cash, account_type)
WINDOWS = {
    'cn_stock':          ('2024-03-01', '2024-03-20', '1d', 100_000, 'stock'),
    'cn_fund':           ('2024-03-01', '2024-03-20', '1d', 100_000, 'stock'),
    'cn_future':         ('2026-03-02', '2026-03-20', '1d', 100_000, 'futures'),
    'cn_index':          ('2018-05-07', '2018-05-25', '1d', 100_000, 'stock'),
    'cn_cb':             ('2018-03-19', '2018-04-10', '1d', 100_000, 'stock'),
    'cn_option':         ('2025-10-13', '2025-10-16', '1m', 100_000, 'stock'),
    'global_cryptospot': ('2024-05-10', '2024-05-30', '1d', 100_000, 'stock'),
    'global_cryptoswap': ('2024-05-10', '2024-05-30', '1d', 100_000, 'stock'),
    'global_fx':         ('2018-04-24', '2018-05-15', '1d', 100_000, 'stock'),
    'hk_stock':          ('2017-09-19', '2017-10-10', '1d', 100_000, 'stock'),
    'us_stock':          ('2020-11-24', '2020-12-10', '1d', 100_000, 'stock'),
}


def run_one(market: str, out_dir: str) -> dict:
    from finhack.trader.vendor_common.native_host import run_native
    import argparse as ap

    start, end, freq, cash, acct = WINDOWS[market]
    args = ap.Namespace(
        vendor='backtest', module='trader', action='run',
        market=market, start_time=start, end_time=end, freq=freq,
        strategy='buyhold', cash=cash, account_type=acct,
        project_path='/mnt/ssd2/finhack-dev/demo_project',
        benchmark=None, universe=None)
    keep = os.path.join(out_dir, market)
    os.makedirs(keep, exist_ok=True)
    try:
        res = run_native(args, timeout=420, keep_dir=keep)
    except Exception as e:
        tb = traceback.format_exc()[-2000:]
        return {'market': market, 'pass': False, 'error': str(e)[:800],
                'traceback': tb}
    s = res.summary or {}
    trades = res.trades_df
    n_trades = 0 if trades is None else len(trades)
    ret = s.get('total_return')
    return {'market': market, 'pass': True, 'trades': n_trades,
            'orders': s.get('orders_submitted'), 'return_pct': ret,
            'final_value': s.get('final_value'),
            'smoke_lines': _smoke_lines(res)}


def _smoke_lines(res) -> list:
    """从 meta.cli.log 提取 [SMOKE] 行（策略打印的探针证据）。"""
    cli = (res.meta or {}).get('cli') or {}
    log = cli.get('log')
    lines = []
    if log and os.path.exists(log):
        with open(log, encoding='utf-8', errors='replace') as f:
            for ln in f:
                if '[SMOKE]' in ln:
                    lines.append(ln.strip())
    return lines


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--markets', default=','.join(WINDOWS))
    ap.add_argument('--out', default='/tmp/market_matrix')
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    results = []
    fails = []
    for m in [x for x in a.markets.split(',') if x]:
        print(f'\n===== {m} =====', flush=True)
        r = run_one(m, a.out)
        results.append(r)
        ok = r['pass']
        status = 'PASS' if ok else 'FAIL'
        extra = f"trades={r.get('trades')} ret={r.get('return_pct')}%" if ok \
            else f"err={r.get('error', '')[:120]}"
        print(f'[{status}] {m}: {extra}', flush=True)
        if not ok:
            fails.append(m)
        elif not r.get('trades'):
            print(f'    (warn) {m} 跑通但零成交——撮合/规则链路待查', flush=True)

    # 汇总
    path = os.path.join(a.out, 'market_matrix.json')
    with open(path, 'w', encoding='utf-8') as f:
        json.dump({'results': results, 'fails': fails}, f,
                  ensure_ascii=False, indent=2)
    n_pass = len(results) - len(fails)
    print(f'\n===== 矩阵汇总: {n_pass}/{len(results)} pass | fails={fails or "无"}')
    print(f'[out] {path}')
    return 1 if fails else 0


if __name__ == '__main__':
    sys.exit(main())
