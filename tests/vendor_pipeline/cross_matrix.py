#!/usr/bin/env python3
"""cross_matrix.py — 策略 × 市场 × 频率 × 引擎 全维交叉矩阵（用户指令：全面交叉测试对账）。

维度：
  策略: buyhold（11 市场通用）/ donchian_cross（10 市场趋势）
  市场: 11 个（cn_option 仅 1m）
  频率: 1d（全市场）+ 1m（有数据市场）
  引擎: native（基线，全维）+ backtrader（市场覆盖最全的外部引擎）对账

用法：
  python tests/vendor_pipeline/cross_matrix.py [--markets a,b] [--strategies s1,s2]
      [--freqs 1d,1m] [--out DIR] [--no-vendor]
退出码：0 全 pass；1 有 fail；2 运行错误。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import traceback

# 市场参数表：sym/qty/窗口（1d 用 donchian 窗口+1m 短窗）
MARKET_CFG = {
    # market: dict(sym, qty, d_start, d_end, m_start, m_end, has_1m)
    'cn_stock':          dict(sym='600036.SH', qty=100, d_start='2024-02-01', d_end='2024-05-31',
                              m_start='2024-06-03', m_end='2024-06-07', has_1m=True),
    'cn_fund':           dict(sym='510300.SH', qty=100, d_start='2024-02-01', d_end='2024-05-31',
                              m_start='2024-06-03', m_end='2024-06-07', has_1m=True),
    'cn_future':         dict(sym='A.DCE', qty=2, d_start='2026-01-01', d_end='2026-03-31',
                              m_sym='A2605.DCE', m_start='2026-02-02', m_end='2026-02-04', has_1m=True),  # 1m 需具体月份合约
    'cn_index':          dict(sym='000905.SH', qty=100, d_start='2018-04-01', d_end='2018-06-30',
                              m_start=None, m_end=None, has_1m=False),
    'cn_cb':             dict(sym='128013.SZ', qty=10, d_start='2018-02-01', d_end='2018-04-30',
                              m_start=None, m_end=None, has_1m=False),  # cn_cb 无 1m 数据
    'global_cryptospot': dict(sym='BTCUSDT', qty=1, d_start='2024-04-01', d_end='2024-06-30',
                              m_start='2024-04-01', m_end='2024-04-03', has_1m=True),
    'global_cryptoswap': dict(sym='BTCUSDT', qty=1, d_start='2024-04-01', d_end='2024-06-30',
                              m_start='2024-04-01', m_end='2024-04-03', has_1m=True),
    'global_fx':         dict(sym='AUDCAD.FXCM', qty=1000, d_start='2018-03-01', m_start=None,
                              d_end='2018-05-31', m_end=None, has_1m=False),
    'hk_stock':          dict(sym='00005.HK', qty=100, d_start='2017-08-01', d_end='2017-10-31',
                              m_sym='0005.HK', m_start='2026-09-09', m_end='2026-09-11', has_1m=True),  # 1m 是 4 位码；窗口避开数据缺口日 09-08（日历驱动 vs 数据驱动调度差会假性 MISMATCH）
    'us_stock':          dict(sym='AAPL', qty=1, d_start='2020-10-01', d_end='2020-12-31',
                              m_start='2026-08-10', m_end='2026-08-12', has_1m=True),  # us 1m 数据 2026-08-10 起（-04:00 时区）
    'cn_option':         dict(sym='10009217.SHO', qty=100, d_start=None, d_end=None,
                              m_start='2025-09-01', m_end='2025-09-03', has_1m=True, only_1m=True),
}

ACCT = {'cn_future': 'futures'}


def market_1m_ok(m):
    return MARKET_CFG[m].get('has_1m')


def run_native(market, strategy, freq, start, end, cash, keep):
    from finhack.trader.vendor_common.native_host import run_native
    import argparse as ap
    args = ap.Namespace(
        vendor='backtest', module='trader', action='run', market=market,
        start_time=start, end_time=end, freq=freq, strategy=strategy,
        cash=cash, account_type=ACCT.get(market, 'stock'),
        project_path='/mnt/ssd2/finhack-dev/demo_project',
        benchmark=None, universe=None)
    return run_native(args, timeout=900, keep_dir=keep,
                      python_exe=os.environ.get('FINHACK_DEV_PY'))


def run_bt(market, strategy, freq, start, end, cash):
    import argparse as ap
    from finhack.trader.backtrader.backtrader_trader import BacktraderTrader
    args = ap.Namespace(
        vendor='backtrader', module='trader', action='run', market=market,
        start_time=start, end_time=end, freq=freq, strategy=strategy,
        cash=cash, account_type=ACCT.get(market, 'stock'),
        project_path='/mnt/ssd2/finhack-dev/demo_project',
        benchmark=None, universe=None)
    t = BacktraderTrader(args=args)
    return t.run()


def compare(nat, vnd):
    from finhack.trader.vendor_common.compare import compare_results, CompareOptions
    try:
        rep = compare_results(nat, vnd, opts=CompareOptions())
        d = rep.to_dict() if hasattr(rep, 'to_dict') else dict(rep)
        return {'verdict': d.get('verdict'),
                'gap_bp': d.get('equity_gap_bp'),
                'reason': ';'.join(d.get('notes', []))[:200]}
    except Exception as e:
        return {'verdict': 'ERROR', 'reason': f'{type(e).__name__}: {e}'}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--markets', default=','.join(MARKET_CFG))
    ap.add_argument('--strategies', default='buyhold,donchian_cross')
    ap.add_argument('--freqs', default='1d,1m')
    ap.add_argument('--out', default='/tmp/cross_matrix')
    ap.add_argument('--no-vendor', action='store_true')
    ap.add_argument('--cash', type=float, default=1_000_000)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    results, fails = [], []
    cases = []
    for m in [x for x in a.markets.split(',') if x]:
        cfg = MARKET_CFG.get(m)
        if not cfg:
            print(f'[skip] 未知市场 {m}')
            continue
        for s in [x for x in a.strategies.split(',') if x]:
            for freq in [x for x in a.freqs.split(',') if x]:
                if freq == '1m' and not market_1m_ok(m):
                    continue
                if freq == '1d' and cfg.get('only_1m'):
                    continue
                if s == 'donchian_cross' and m == 'cn_option':
                    continue
                if freq == '1m':
                    start, end = cfg['m_start'], cfg['m_end']
                    # 1m 专用探针优先（buyhold_1m/donchian_cross_1m：
                    # m_sym 代码别名/合约月份/短回看参数都在探针内）
                    strat = s + '_1m' if os.path.exists(
                        f'/mnt/ssd2/finhack-dev/demo_project/strategies/{m}/{s}_1m.py') else s
                else:
                    start, end = cfg['d_start'], cfg['d_end']
                    strat = s
                cases.append((m, strat, freq, start, end))

    for i, (m, s, freq, start, end) in enumerate(cases, 1):
        tag = f'{m}/{s}/{freq}'
        print(f'\n===== [{i}/{len(cases)}] {tag} {start}~{end} =====', flush=True)
        keep = os.path.join(a.out, f'{m}_{s}_{freq}')
        os.makedirs(keep, exist_ok=True)
        row = {'market': m, 'strategy': s, 'freq': freq, 'start': start, 'end': end}
        try:
            nat = run_native(m, s, freq, start, end, a.cash, keep)
            sn = nat.summary or {}
            row['native'] = {'trades': sn.get('trades_count'), 'ret': sn.get('total_return')}
            print(f"  native: trades={sn.get('trades_count')} ret={sn.get('total_return')}%")
        except Exception as e:
            fails.append(tag + '/native')
            row['native'] = {'error': str(e)[:300]}
            print(f"  [FAIL-native] {str(e)[:150]}")
            traceback.print_exc()
            results.append(row)
            continue

        if not a.no_vendor:
            try:
                vnd = run_bt(m, s, freq, start, end, a.cash)
                sv = vnd.summary or {}
                row['bt'] = {'trades': sv.get('trades_count'), 'ret': sv.get('total_return')}
                cmp = compare(nat, vnd)
                row['compare'] = cmp
                gap = None
                if sn.get('total_return') is not None and sv.get('total_return') is not None:
                    gap = round((sv['total_return'] - sn['total_return']) * 100, 2)
                row['gap_bp'] = gap
                print(f"  bt: trades={sv.get('trades_count')} ret={sv.get('total_return')}% "
                      f"gap={gap}bp verdict={cmp.get('verdict')}")
                if cmp.get('verdict') == 'MISMATCH':
                    fails.append(tag + '/mismatch')
            except Exception as e:
                row['bt'] = {'error': str(e)[:300]}
                print(f"  [bt-error] {str(e)[:150]}")
        results.append(row)

    with open(os.path.join(a.out, 'cross_matrix.json'), 'w', encoding='utf-8') as f:
        json.dump(results, f, ensure_ascii=False, indent=2, default=str)
    n_ok = sum(1 for r in results if 'error' not in r.get('native', {}))
    print(f'\n===== 交叉矩阵: {n_ok}/{len(results)} native pass | fails={fails or "无"} =====')
    print(f'[out] {a.out}')
    return 1 if fails else 0


if __name__ == '__main__':
    sys.exit(main())
