#!/usr/bin/env python3
"""strategy_matrix.py — 官方策略 × native 矩阵（多策略常态化）。

逐策略跑 native 基线窗口，汇总 pass/fail + trades/return，输出 JSON。
用法：python tests/vendor_pipeline/strategy_matrix.py [--strategies a,b] [--out DIR]
退出码：0 全 pass；1 有 fail；2 运行错误。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import traceback

# 策略清单（cn_stock 1d 基线窗口；确定性与非确定性策略都在矩阵内，
# 后者记录其固有漂移带即可——B1/B2 修复后官方策略可复现）
STRATEGIES = {
    'ma_cross': dict(market='cn_stock', start='2024-03-01', end='2024-06-30',
                     cash=1_000_000, acct='stock'),
    'momentum_topn': dict(market='cn_stock', start='2024-03-01', end='2024-06-30',
                          cash=1_000_000, acct='stock'),
    'cn_stock_1d_realistic': dict(market='cn_stock', start='2024-03-01',
                                  end='2024-06-30', cash=1_000_000, acct='stock'),
    # cn_stock_1d_base 是纯抽象基类（全方法 NotImplementedError）——不入默认矩阵
    'comprehensive_test_strategy': dict(market='cn_stock', start='2024-03-01',
                                        end='2024-06-30', cash=1_000_000, acct='stock'),
    'cn_fund_test': dict(market='cn_fund', start='2024-03-01', end='2024-06-30',
                         cash=1_000_000, acct='stock'),
    'cn_future_1d_realistic': dict(market='cn_future', start='2026-01-01',
                                   end='2026-03-31', cash=1_000_000, acct='futures'),
    'donchian_breakout': dict(market='cn_future', start='2026-01-01', end='2026-03-31',
                              cash=1_000_000, acct='futures'),
}


def run_one(name: str, cfg: dict, out_dir: str) -> dict:
    from finhack.trader.vendor_common.native_host import run_native
    import argparse as ap

    args = ap.Namespace(
        vendor='backtest', module='trader', action='run',
        market=cfg['market'], start_time=cfg['start'], end_time=cfg['end'],
        freq='1d', strategy=name, cash=cfg['cash'], account_type=cfg['acct'],
        project_path='/mnt/ssd2/finhack-dev/demo_project',
        benchmark=None, universe=None)
    keep = os.path.join(out_dir, name)
    os.makedirs(keep, exist_ok=True)
    # 跨环境编排：在 vendor env 跑本矩阵时，native CLI 仍用 dev env python
    # （FINHACK_DEV_PY，与 e2e_matrix 同约定）；dev env 下跑则缺省同解释器。
    dev_py = os.environ.get('FINHACK_DEV_PY')
    try:
        res = run_native(args, timeout=900, keep_dir=keep, python_exe=dev_py)
    except Exception as e:
        return {'strategy': name, 'market': cfg['market'], 'pass': False,
                'error': str(e)[:600], 'traceback': traceback.format_exc()[-1500:]}
    s = res.summary or {}
    return {'strategy': name, 'market': cfg['market'], 'pass': True,
            'trades': s.get('trades_count'), 'orders': s.get('orders_submitted'),
            'return_pct': s.get('total_return'),
            'max_drawdown': s.get('max_drawdown'),
            'sharpe': s.get('sharpe'),
            'final_value': s.get('final_equity')}


def run_one_vendor(name: str, cfg: dict, out_dir: str) -> dict:
    """backtrader（通用 23-API 桥）跑同一策略窗口 → 与 native 对账。"""
    import argparse as ap
    from finhack.trader.backtrader.backtrader_trader import BacktraderTrader

    args = ap.Namespace(
        vendor='backtrader', module='trader', action='run',
        market=cfg['market'], start_time=cfg['start'], end_time=cfg['end'],
        freq='1d', strategy=name, cash=cfg['cash'], account_type=cfg['acct'],
        project_path='/mnt/ssd2/finhack-dev/demo_project',
        benchmark=None, universe=None)
    try:
        trader = BacktraderTrader(args=args)
        res = trader.run()
    except Exception as e:
        return {'strategy': name, 'vendor': 'backtrader', 'pass': False,
                'error': str(e)[:500]}
    s = res.summary or {}
    return {'strategy': name, 'vendor': 'backtrader', 'pass': True,
            'trades': s.get('trades_count'),
            'return_pct': s.get('total_return')}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--strategies', default=','.join(STRATEGIES))
    ap.add_argument('--out', default='/tmp/strategy_matrix')
    ap.add_argument('--with-vendor', action='store_true',
                    help='同步跑 backtrader 对每策略对账（多策略×多引擎常态化）')
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    results, fails = [], []
    for name in [x for x in a.strategies.split(',') if x]:
        cfg = STRATEGIES.get(name)
        if not cfg:
            print(f'[skip] 未知策略 {name}')
            continue
        print(f'\n===== {name} ({cfg["market"]}) =====', flush=True)
        r = run_one(name, cfg, a.out)
        results.append(r)
        if r['pass']:
            print(f"[PASS] {name}: trades={r.get('trades')} "
                  f"ret={r.get('return_pct')}% dd={r.get('max_drawdown')}%")
        else:
            fails.append(name)
            print(f"[FAIL] {name}: {r.get('error', '')[:150]}")
        if a.with_vendor:
            rv = run_one_vendor(name, cfg, a.out)
            rv['native'] = {'trades': r.get('trades'),
                            'return_pct': r.get('return_pct')}
            results.append(rv)
            if rv['pass']:
                gap = None
                if rv.get('return_pct') is not None and r.get('return_pct') is not None:
                    gap = round((rv['return_pct'] - r['return_pct']) * 100, 2)
                print(f"[bt ] {name}: trades={rv.get('trades')} "
                      f"ret={rv.get('return_pct')}% gap={gap}bp")
            else:
                print(f"[bt-FAIL] {name}: {rv.get('error', '')[:120]}")

    with open(os.path.join(a.out, 'strategy_matrix.json'), 'w', encoding='utf-8') as f:
        json.dump({'results': results, 'fails': fails}, f,
                  ensure_ascii=False, indent=2)
    print(f'\n===== 策略矩阵: {len(results)-len(fails)}/{len(results)} pass | fails={fails or "无"}')
    return 1 if fails else 0


if __name__ == '__main__':
    sys.exit(main())
