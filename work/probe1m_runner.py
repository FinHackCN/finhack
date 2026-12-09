#!/usr/bin/env python3
"""donchian1m probe 编排：native/bt 双端跑 us_stock 08-10~20 窗口，对照每日 09:35 窗口形态。"""
import sys
import argparse as ap

sys.path.insert(0, '/mnt/ssd2/finhack-dev/finhack')

SIDE = sys.argv[1] if len(sys.argv) > 1 else 'native'

ARGS = dict(
    vendor='backtest', module='trader', action='run', market='us_stock',
    start_time='2026-08-10', end_time='2026-08-20', freq='1m',
    strategy='donchian1m_probe', cash=1000000, account_type='stock',
    project_path='/mnt/ssd2/finhack-dev/demo_project',
    benchmark=None, universe=None)

if SIDE == 'native':
    from finhack.trader.vendor_common.native_host import run_native
    res = run_native(ap.Namespace(**ARGS), timeout=900,
                     keep_dir='/tmp/probe1m_native',
                     python_exe='/root/anaconda3/envs/finhack-dev/bin/python')
    print('== native done', res.summary if hasattr(res, 'summary') else res)
else:
    from finhack.trader.backtrader.backtrader_trader import BacktraderTrader
    ARGS['vendor'] = 'backtrader'
    t = BacktraderTrader(args=ap.Namespace(**ARGS))
    t.run()
    print('== bt done')
