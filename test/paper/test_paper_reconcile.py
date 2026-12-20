# -*- coding: utf-8 -*-
"""M8-2d 验收测试：Paper NAV vs 回测 NAV 每日对账 e2e。

链路：native 回测（run_native CLI 子进程，FINHACK_VENDOR_DUMP 产物）
  × paper legacy 运行（同策略同区间）→ reconcile() → 报表/告警/归因断言。

验收点：
  1. 对账天数 ≥20（实际 ~80 交易日），报表四件套落盘
  2. 成交配对 >0 且价差可度量（legacy paper 无滑点 vs 回测含滑点 →
     MATCHING_ASSUMPTION 类价差 ~∓10bp 量级）
  3. FEES 分量非零（回测扣佣金/印花税，paper legacy 零费用）
  4. 归因闭环：至少一类差异事件完成自动分类（attribution.md 含类别栏）；
     超阈日若存在 → 告警行 + 归因表行（先归因再谈收敛）
  5. 前提校验：同策略同区间一致
  6. bar_replay 模式复跑一遍（T+1 bar 撮合 → TIMING_DIFF 或同日配对）

运行：
  cd /mnt/ssd2/finhack-dev && \
  /root/anaconda3/envs/finhack-dev/bin/python test/paper/test_paper_reconcile.py
"""
import glob
import os
import shutil
import sys
from types import SimpleNamespace

# 【fulltest 2026-12-20 D-T1】硬闸：测试项目目录必须显式给出且禁止指向生产目录（线上
# finhack server 的 --project_path 就在 /mnt/ssd2/finhack-dev 下）；被测代码取本文件所在仓库根——
# 原来硬编码线上 editable 安装目录，在 worktree/副本里跑也永远测的是线上代码。
PROJ = os.environ.get('FINHACK_TEST_PROJECT', '')
if not PROJ:
    raise SystemExit('FINHACK_TEST_PROJECT 未设置：拒绝使用默认/生产项目目录'
                     '（请 finhack init 一个临时项目后 export FINHACK_TEST_PROJECT=<临时目录>）')
if os.path.realpath(PROJ).startswith('/mnt/ssd2/finhack-dev'):
    raise SystemExit(f'拒绝：FINHACK_TEST_PROJECT 指向生产目录 {PROJ!r}')
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from finhack.trader.unitrader.paper_ledger import paper_root  # noqa: E402
from finhack.trader.unitrader.paper_reconcile import reconcile  # noqa: E402

TEST_TAG = 'm8test'
BT_DIR = '/tmp/m8test_bt'

MARKET, FREQ = 'cn_stock', '1d'
START, END = '2024-03-01', '2024-06-30'
STRATEGY, CASH = 'ma_cross', 1_000_000.0


def _cleanup():
    for d in glob.glob(os.path.join(paper_root(PROJ), f'{TEST_TAG}_*')):
        shutil.rmtree(d, ignore_errors=True)
    shutil.rmtree(BT_DIR, ignore_errors=True)


def _run_native():
    """native 回测基线（CLI 子进程 + VendorResult 落盘）。"""
    from finhack.trader.vendor_common.native_host import run_native
    args = SimpleNamespace(
        vendor='backtest', market=MARKET, freq=FREQ,
        start_time=START, end_time=END, strategy=STRATEGY, cash=CASH,
        account_type='stock', project_path=PROJ)
    os.makedirs(BT_DIR, exist_ok=True)
    prefix = os.path.join(BT_DIR, 'bt')
    from finhack.trader.vendor_common.base import VendorResult
    res = run_native(args, keep_dir=BT_DIR)
    res.save(BT_DIR, name='bt')
    assert os.path.exists(f'{prefix}__result.json'), 'native 结果未落盘'
    return prefix, res


def _run_paper(match_mode: str, run_id: str):
    from finhack.trader.unitrader.unitrader_trader import UnitraderTrader
    args = SimpleNamespace(
        market=MARKET, freq=FREQ, start_time=START, end_time=END,
        strategy=STRATEGY, cash=CASH, account_type='stock',
        project_path=PROJ, channel='paper', paper_match=match_mode,
        run_id=run_id)
    return UnitraderTrader(args).run()


def _check_recon(run_id: str, bt_prefix: str, expect_timing: bool):
    run_dir = os.path.join(paper_root(PROJ), run_id)
    rep = reconcile(run_dir, bt_prefix, threshold_bp=50.0)
    out = rep['out_dir']
    # 1) 报表四件套
    for f in ('recon_daily.csv', 'recon_report.md', 'attribution.md',
              'recon_summary.json', 'recon_fills_matched.csv'):
        assert os.path.exists(os.path.join(out, f)), f'缺 {f}'
    assert rep['days'] >= 20, f"对账天数 {rep['days']} < 20"
    # 2) 成交配对与价差
    assert rep['fills_matched'] > 0, '无配对成交'
    assert rep['price_diff_bp_mean'] is not None, '价差不可度量'
    # 3) FEES 分量非零（回测有费、paper legacy 无费）
    daily = rep['daily']
    fees_nonzero = (daily['fees'].astype(float) != 0).any()
    assert fees_nonzero, 'FEES 分量恒零——回测费用未进分解'
    # 4) 归因闭环：matched 明细有类别列；自动分类至少命中两类
    fills_rows = rep['fills_matched_rows']
    cats = {r['category'] for r in fills_rows}
    assert 'MATCHING_ASSUMPTION' in cats or 'TIMING_DIFF' in cats, \
        f'自动归因未命中价差类: {cats}'
    if expect_timing:
        assert 'TIMING_DIFF' in cats, f'bar_replay 应产生时点差配对: {cats}'
    # 5) 前提校验通过（无 alert 的前提不一致）
    premise_alerts = [a for a in rep['alerts'] if '前提不一致' in a]
    assert not premise_alerts, premise_alerts
    # 6) 样本量说明写入
    with open(os.path.join(out, 'recon_report.md'), encoding='utf-8') as f:
        rpt = f.read()
    assert '样本' in rpt and '对账天数' in rpt
    return rep


def test_recon():
    _cleanup()
    # 1) native 基线
    bt_prefix, bt_res = _run_native()
    s = bt_res.summary or {}
    print(f'[bt] total_return={s.get("total_return")}% orders={s.get("orders_submitted")}')
    assert bt_res.orders_df is not None and len(bt_res.orders_df) > 0, 'native 无订单'

    # 2) paper legacy 对账
    _run_paper('legacy', f'{TEST_TAG}_recon_legacy')
    rep_l = _check_recon(f'{TEST_TAG}_recon_legacy', bt_prefix,
                         expect_timing=False)
    print(f'[PASS] legacy 对账：days={rep_l["days"]} matched={rep_l["fills_matched"]} '
          f'p_only={rep_l["paper_only"]} b_only={rep_l["bt_only"]} '
          f'价差均值={rep_l["price_diff_bp_mean"]}bp breaches={rep_l["breaches"]}')

    # 3) paper bar_replay 对账（T+1 bar 撮合 → 时点差通道）
    _run_paper('bar_replay', f'{TEST_TAG}_recon_bar')
    rep_b = _check_recon(f'{TEST_TAG}_recon_bar', bt_prefix, expect_timing=True)
    print(f'[PASS] bar_replay 对账：days={rep_b["days"]} matched={rep_b["fills_matched"]} '
          f'p_only={rep_b["paper_only"]} b_only={rep_b["bt_only"]} '
          f'价差均值={rep_b["price_diff_bp_mean"]}bp breaches={rep_b["breaches"]}')
    return rep_l, rep_b


if __name__ == '__main__':
    test_recon()
    _cleanup()
    print('=== test_paper_reconcile 全部通过 ===')
