# -*- coding: utf-8 -*-
"""M8-3c 校准管线测试：calibrate() 配对/统计/报告产出正确性。

实盘通道未接通（禁 mock 红线），用 **paper 自身成交**作为实盘侧输入做
管线验证——同源对拍价差应恒 0（配对/统计/落盘全链路正确性的充分检验）。
真实校准待 unitrader 实盘通道启用后执行（见 模拟盘上线检查单 v1 第 5 项）。

运行：
  cd /mnt/ssd2/finhack-dev && \
  /root/anaconda3/envs/finhack-dev/bin/python test/paper/test_paper_calibration.py
"""
import os
import sys
import tempfile
from datetime import date

# 【fulltest 2026-12-20 D-T1 补齐】原为 sys.path.insert(0, '/mnt/ssd2/finhack-dev/finhack')（线上部署目录）：
# 在副本/worktree 里跑测的是线上代码而非被测副本。改为按 __file__ 推导被测仓库根。
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from finhack.trader.unitrader.channels import PaperChannel  # noqa: E402
from finhack.trader.unitrader.paper_ledger import PaperLedger  # noqa: E402
from finhack.trader.unitrader.paper_calibration import calibrate  # noqa: E402


def _make_paper_run(tmp: str):
    """真实代码路径造一个含成交的 paper run（通道驱动，非项目数据）。"""
    ch = PaperChannel()
    ch.connect({'cash': 1_000_000, 'match_mode': 'bar_replay',
                'fees': {'enabled': True}})
    ledger = PaperLedger(tmp, 'm8cal', meta={'ctx': {'cash': 1_000_000}})
    ch.attach_ledger(ledger)
    D1, D2 = date(2024, 3, 1), date(2024, 3, 4)
    ch.on_day_start(D1)
    ch.on_bar('A.SH', '2024-03-01 09:30:00', 10, 10.1, 9.9, 10.0, 1_000_000)
    ch.place_order('A.SH', 'BUY', 500)
    ch.on_day_start(D2)
    ch.on_bar('A.SH', '2024-03-04 09:30:00', 10.2, 10.3, 10.1, 10.2, 1_000_000)
    ch.place_order('A.SH', 'SELL', 500)
    ch.on_day_start(date(2024, 3, 5))
    ch.on_bar('A.SH', '2024-03-05 09:30:00', 10.1, 10.2, 10.0, 10.1, 1_000_000)
    ledger.finalize()
    return ledger.dir


def test_calibration_pipeline():
    tmp = tempfile.mkdtemp(prefix='m8cal_')
    run_dir = _make_paper_run(tmp)
    fills_csv = os.path.join(tmp, 'real_side.csv')
    import pandas as pd
    # 实盘侧 = paper fills 原样（同源自对拍；价差应恒 0）
    pdf = pd.read_parquet(os.path.join(run_dir, 'fills.parquet'))
    pdf[['symbol', 'side', 'price', 'volume', 'ts']].to_csv(fills_csv, index=False)

    stats = calibrate(run_dir, fills_csv, out_dir=os.path.join(tmp, 'reports'))
    assert stats['ok'], stats.get('reason')
    assert stats['n_pairs'] == len(pdf), f"配对不齐 {stats['n_pairs']}/{len(pdf)}"
    assert stats['mean_bp'] == 0.0 and stats['max_abs_bp'] == 0.0, stats
    assert stats['verdict'] == 'ACCEPT'
    out = os.path.join(tmp, 'reports')
    for f in ('paper_calibration_m8cal.csv', 'paper_calibration_m8cal.json',
              'paper_calibration_m8cal.md'):
        assert os.path.exists(os.path.join(out, f)), f'缺 {f}'

    # 单侧扰动：实盘价 +0.5% → 价差应约 -50bp（paper 价低于实盘）
    pdf2 = pdf.copy()
    pdf2['price'] = pdf2['price'] * 1.005
    csv2 = os.path.join(tmp, 'real_side2.csv')
    pdf2[['symbol', 'side', 'price', 'volume', 'ts']].to_csv(csv2, index=False)
    stats2 = calibrate(run_dir, csv2, out_dir=os.path.join(tmp, 'reports'))
    assert abs(stats2['mean_bp'] + 50.0) < 1.0, stats2['mean_bp']
    assert stats2['verdict'] == 'REVIEW', '超阈应 REVIEW'
    print(f"[PASS] 校准管线：自对拍 0bp/ACCEPT；+0.5% 扰动 → "
          f"{stats2['mean_bp']}bp/REVIEW")


if __name__ == '__main__':
    test_calibration_pipeline()
    print('=== test_paper_calibration 通过 ===')
