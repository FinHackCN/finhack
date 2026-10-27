#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""一把梭：vendor 对账流水线（native + 外部 vendor + 矩阵投票 + 严格探针）。

用法（三种角色，同一脚本）：
  # 全流程编排（默认 dev 环境 python 跑）：
  python tests/vendor_pipeline/e2e_matrix.py [--window baseline|probe] [--vendors a,b,c]

  # 单阶段（编排器以对应环境 python 调起自身）：
  python e2e_matrix.py --stage native      --out DIR   # dev env
  python e2e_matrix.py --stage nautilus    --out DIR   # dev env
  python e2e_matrix.py --stage vendor:rqalpha --out DIR  # vendor env
  python e2e_matrix.py --stage matrix      --out DIR   # dev env（汇总+退出码）

退出码（matrix 阶段）：0=无 C 类候选；1=native_suspect（引擎 bug 候选）；
2=阶段运行错误。

环境变量：
  FINHACK_DEV_PY  跑 native/nautilus/matrix 的解释器（默认 conda finhack-dev）
  FINHACK_PY      跑外部 vendor 的解释器（默认 conda finhack）
  E2E_START/E2E_END/E2E_STRATEGY/E2E_CASH  覆盖窗口参数
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile

BASELINE = dict(
    market='cn_stock', start_time='2024-03-01', end_time='2024-06-30', freq='1d',
    strategy='ma_cross', cash=1_000_000, account_type='stock',
    project_path='/mnt/ssd2/finhack-dev/demo_project', benchmark='000300.SH')
PROBE = dict(BASELINE, strategy='v1_lookahead', start_time='2024-06-03',
             end_time='2024-06-14', cash=100_000)
VENDORS = ['nautilus', 'rqalpha', 'veighna', 'backtrader', 'zipline',
           'freqtrade', 'lean']
# 各 vendor 运行环境：dev=conda finhack-dev（nautilus/lean 需 dotnet+SDK10），
# vendor=conda finhack（rqalpha/bt/vn/zp/freqtrade）
DEV_ENV_VENDORS = {'nautilus', 'lean'}


def _dump_json(res, path: str) -> None:
    d = {'summary': res.summary, 'meta': res.meta}
    for attr in ('orders_df', 'trades_df', 'equity_df'):
        df = getattr(res, attr)
        d[attr] = json.loads(df.to_json(orient='records')) if df is not None and not df.empty else []
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(d, f, ensure_ascii=False)


def _load_json(path: str):
    from finhack.trader.vendor_common.base import VendorResult
    import pandas as pd
    r = VendorResult()
    with open(path, encoding='utf-8') as f:
        d = json.load(f)
    r.orders_df = pd.DataFrame(d['orders_df'])
    r.trades_df = pd.DataFrame(d['trades_df'])
    r.equity_df = pd.DataFrame(d['equity_df'])
    r.summary, r.meta = d['summary'], d['meta']
    return r


def _ns(vendor: str, window: dict) -> argparse.Namespace:
    return argparse.Namespace(vendor=vendor, module='trader', action='run', **window)


# ============================================================
# 各阶段
# ============================================================

def stage_native(out_dir: str, window: dict) -> int:
    from finhack.trader.vendor_common.native_host import run_native
    res = run_native(_ns('backtest', window))
    _dump_json(res, os.path.join(out_dir, 'native.json'))
    s = res.summary or {}
    print(f"[stage native] trades={s.get('trades_count')} orders={s.get('orders_submitted')} "
          f"return={s.get('total_return')}%")
    return 0


def stage_nautilus(out_dir: str, window: dict) -> int:
    from finhack.trader.nautilus.nautilus_trader import NautilusTrader
    res = NautilusTrader(_ns('nautilus', window)).run()
    _dump_json(res, os.path.join(out_dir, 'nautilus.json'))
    s = res.summary or {}
    print(f"[stage nautilus] orders={s.get('orders_submitted')} return={s.get('total_return')}%")
    return 0


def stage_vendor(name: str, out_dir: str, window: dict) -> int:
    # 探针专用桥（buyhold 语义）对其他策略无意义——优雅退出码 3（编排归 skip）
    PROBE_ONLY = {'freqtrade': ('buyhold',), 'lean': ('buyhold',)}
    if name in PROBE_ONLY and window.get('strategy') not in PROBE_ONLY[name]:
        print(f"[stage {name}] 探针专用桥不支持 strategy={window.get('strategy')}，跳过"
              f"（支持: {PROBE_ONLY[name]}）")
        return 3
    mod = {
        'rqalpha': 'finhack.trader.rqalpha.rqalpha_trader.RqalphaTrader',
        'veighna': 'finhack.trader.veighna.veighna_trader.VeighnaTrader',
        'backtrader': 'finhack.trader.backtrader.backtrader_trader.BacktraderTrader',
        'zipline': 'finhack.trader.zipline.zipline_trader.ZiplineTrader',
        'freqtrade': 'finhack.trader.freqtrade.freqtrade_trader.FreqtradeTrader',
        'lean': 'finhack.trader.lean.lean_trader.LeanTrader',
    }[name]
    pkg, cls = mod.rsplit('.', 1)
    trader = getattr(__import__(pkg, fromlist=[cls]), cls)(args=_ns(name, window))
    res = trader.run()
    _dump_json(res, os.path.join(out_dir, f'{name}.json'))
    s = res.summary or {}
    print(f"[stage {name}] orders={s.get('orders_submitted')} return={s.get('total_return')}%")
    return 0


def stage_matrix(out_dir: str, vendors) -> int:
    from finhack.trader.vendor_common.matrix import compare_matrix, render_matrix
    native = _load_json(os.path.join(out_dir, 'native.json'))
    others = {}
    for name in vendors:
        p = os.path.join(out_dir, f'{name}.json')
        if not os.path.exists(p):
            print(f"[stage matrix] 缺 {name} 结果，跳过", file=sys.stderr)
            continue
        others[name] = _load_json(p)
    if not others:
        print("[stage matrix] 无外部 vendor 结果", file=sys.stderr)
        return 2
    rep = compare_matrix(native, others)
    print(render_matrix(rep))
    with open(os.path.join(out_dir, 'matrix_report.json'), 'w', encoding='utf-8') as f:
        json.dump(rep.to_dict(), f, ensure_ascii=False, indent=2)
    return 1 if rep.native_suspect else 0


# ============================================================
# 编排（跨环境子进程）
# ============================================================

def orchestrate(window: dict, vendors, tag: str) -> int:
    dev_py = os.environ.get('FINHACK_DEV_PY', '/root/anaconda3/envs/finhack-dev/bin/python')
    ven_py = os.environ.get('FINHACK_PY', '/root/anaconda3/envs/finhack/bin/python')
    me = os.path.abspath(__file__)
    out_dir = os.environ.get('E2E_OUT_DIR') or tempfile.mkdtemp(prefix=f'vendor_e2e_{tag}_')
    os.makedirs(out_dir, exist_ok=True)
    env = dict(os.environ,
               E2E_START=window['start_time'], E2E_END=window['end_time'],
               E2E_STRATEGY=window['strategy'], E2E_CASH=str(window['cash']),
               E2E_MARKET=window.get('market', ''),
               E2E_FREQ=window.get('freq', ''),
               E2E_ACCOUNT=window.get('account_type', ''))

    def run(py, stage):
        cmd = [py, me, '--stage', stage, '--out', out_dir, '--window', tag]
        print(f'>>> {stage} ({os.path.basename(os.path.dirname(py))})', flush=True)
        r = subprocess.run(cmd, env=env)
        if r.returncode not in (0, 3):  # 3=探针能力外 skip
            print(f'!!! {stage} 失败 exit={r.returncode}', file=sys.stderr)
        return r.returncode

    fails = []
    if run(dev_py, 'native'):
        fails.append('native')
    run_list = []
    skipped = []
    for v in vendors:
        if v in DEV_ENV_VENDORS:
            py, stage = dev_py, (v if v == 'nautilus' else f'vendor:{v}')
        else:
            py, stage = ven_py, f'vendor:{v}'
        rc = run(py, stage)
        if rc == 0:
            run_list.append(v)
        elif rc == 3:
            print(f'>>> {stage} 探针能力外，skip')
            skipped.append(v)
        else:
            fails.append(v)
    rc = stage_matrix(out_dir, run_list)
    print(f'\n[out] {out_dir} | fails={fails or "无"} | matrix_exit={rc}')
    return 2 if fails else rc


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--stage', default=None,
                    help='native / nautilus / vendor:<name> / matrix；缺省=全流程编排')
    ap.add_argument('--out', default='/tmp/vendor_e2e')
    ap.add_argument('--window', default='baseline', choices=['baseline', 'probe'])
    ap.add_argument('--vendors', default=','.join(VENDORS))
    a = ap.parse_args()

    # E2E_* 环境变量覆盖窗口（market/freq/account 支持多市场扩展）
    window = dict(PROBE if a.window == 'probe' else BASELINE)
    for k, env_k in (('start_time', 'E2E_START'), ('end_time', 'E2E_END'),
                     ('strategy', 'E2E_STRATEGY'), ('cash', 'E2E_CASH'),
                     ('market', 'E2E_MARKET'), ('freq', 'E2E_FREQ'),
                     ('account_type', 'E2E_ACCOUNT'), ('benchmark', 'E2E_BENCHMARK')):
        if os.environ.get(env_k):
            window[k] = os.environ[env_k] if k != 'cash' else float(os.environ[env_k])

    os.makedirs(a.out, exist_ok=True)
    if a.stage == 'native':
        return stage_native(a.out, window)
    if a.stage == 'nautilus':
        return stage_nautilus(a.out, window)
    if a.stage and a.stage.startswith('vendor:'):
        return stage_vendor(a.stage.split(':', 1)[1], a.out, window)
    if a.stage == 'matrix':
        return stage_matrix(a.out, [v for v in a.vendors.split(',') if v])
    # 编排（含 nautilus；nautilus 在 dev env）
    return orchestrate(window, [v for v in a.vendors.split(',') if v], a.window)


if __name__ == '__main__':
    sys.exit(main())
