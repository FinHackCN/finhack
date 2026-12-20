# -*- coding: utf-8 -*-
"""M8-3c 校准闭环：paper 假设价 vs 实盘真实成交价对拍。

输入：
  - paper fills 表（data/paper/{run_id}/fills.parquet，含假设价/px_raw/
    slip_bps/assumption 字段）
  - 实盘真实成交（CSV/parquet：symbol, side, price, volume, ts 必填列——
    来自 unitrader 实盘通道成交回报导出，或券商对账单转制）

输出（落 reports/paper_calibration_{run_id}.md + json）：
  - 按 (symbol, side, 时间窗) 配对后的价差分布：mean/median/p95/bps
  - 滑点模型偏差：paper slip_bps vs 实际实现滑点（实盘价 vs 当日基准）
  - 结论字段：|mean|≤10bp 且 |p95|≤30bp → 「趋势收敛可接受」初判

注：实盘通道接通前本函数无法产出真实对拍报告（禁止 mock）——单测用
paper 自身对拍验证管线正确性（价差应恒 0），真实校准待 unitrader 实盘
通道启用后执行（见 模拟盘上线检查单 v1 第 5 项）。
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from typing import Any, Dict, List, Optional

import pandas as pd

from finhack.trader.unitrader.paper_ledger import load_tables

# 初判阈值（首版；积累样本后按检查单流程修订）
MEAN_TOL_BP = 10.0
P95_TOL_BP = 30.0


def _pair(paper: pd.DataFrame, real: pd.DataFrame) -> pd.DataFrame:
    """按 (symbol, side, date) 就近配对，每侧至多一次。"""
    rows: List[Dict[str, Any]] = []
    used = set()
    if paper.empty or real.empty:
        return pd.DataFrame(rows)
    real = real.copy()
    real['_d'] = real['ts'].astype(str).str[:10]
    for _, p in paper.iterrows():
        d = str(p['ts'])[:10]
        cand = real[(~real.index.isin(used))
                    & (real['symbol'] == p['symbol'])
                    & (real['side'].astype(str).str.upper()
                       == str(p['side']).upper())
                    & (real['_d'] == d)]
        if cand.empty:  # ±1 日兜底
            for dd in (-1, 1):
                try:
                    d2 = str(pd.Timestamp(d) + pd.Timedelta(days=dd))[:10]
                except Exception:
                    continue
                cand = real[(~real.index.isin(used))
                            & (real['symbol'] == p['symbol'])
                            & (real['side'].astype(str).str.upper()
                               == str(p['side']).upper())
                            & (real['_d'] == d2)]
                if not cand.empty:
                    break
        if cand.empty:
            continue
        j = cand.index[0]
        used.add(j)
        r = real.loc[j]
        rp, pp = float(r['price']), float(p['price'])
        rows.append({'date': d, 'symbol': p['symbol'], 'side': p['side'],
                     'paper_px': pp, 'real_px': rp,
                     'diff_bp': round((pp - rp) / rp * 1e4, 2) if rp else None,
                     'paper_slip_bps': p.get('slip_bps'),
                     'assumption': p.get('assumption')})
    return pd.DataFrame(rows)


def calibrate(paper_run_dir: str, real_fills_path: str,
              out_dir: Optional[str] = None) -> Dict[str, Any]:
    """执行对拍并落报告。real_fills 需含 symbol/side/price/volume/ts 列。"""
    tables = load_tables(paper_run_dir)
    paper = tables.get('fills', pd.DataFrame())
    ext = os.path.splitext(real_fills_path)[1].lower()
    real = pd.read_parquet(real_fills_path) if ext == '.parquet' \
        else pd.read_csv(real_fills_path)
    for col in ('symbol', 'side', 'price', 'ts'):
        if col not in real.columns:
            raise ValueError(f'实盘成交缺列 {col}')  # 【fulltest-r2 L-4】assert 在 -O 下失效、traceback 形态
    pairs = _pair(paper, real)
    if pairs.empty:
        return {'ok': False, 'reason': '无可配对成交（时间窗/标的/方向无交集）',
                'n_pairs': 0}
    d = pairs['diff_bp'].dropna()
    import math
    if d.empty or not all(math.isfinite(float(x)) for x in d):
        # 【fulltest 2026-12-20 M-7】价差为空/非有限时此前写出 "mean_bp": NaN（非法 JSON）；
        # 改为明确失败返回（上游成交价非法，需先修数据再对拍）。
        return {'ok': False,
                'reason': '价差为空或含非有限值（paper/实盘成交价非法），无法判定',
                'n_pairs': int(len(pairs)), 'n_valid': int(len(d))}
    stats = {
        'ok': True,
        'n_paper': len(paper), 'n_real': len(real), 'n_pairs': len(pairs),
        'mean_bp': round(float(d.mean()), 2),
        'median_bp': round(float(d.median()), 2),
        'p95_abs_bp': round(float(d.abs().quantile(0.95)), 2),
        'max_abs_bp': round(float(d.abs().max()), 2),
        'verdict': 'ACCEPT' if (abs(float(d.mean())) <= MEAN_TOL_BP
                                and float(d.abs().quantile(0.95)) <= P95_TOL_BP
                                ) else 'REVIEW',
        'thresholds': {'mean_bp': MEAN_TOL_BP, 'p95_abs_bp': P95_TOL_BP},
        'generated_at': datetime.now().isoformat(timespec='seconds'),
    }
    run_id = os.path.basename(os.path.normpath(paper_run_dir))
    out_dir = out_dir or os.path.join(
        os.path.dirname(paper_run_dir), '..', '..', 'reports')
    out_dir = os.path.abspath(out_dir)
    os.makedirs(out_dir, exist_ok=True)
    pairs.to_csv(os.path.join(out_dir, f'paper_calibration_{run_id}.csv'),
                 index=False)
    with open(os.path.join(out_dir, f'paper_calibration_{run_id}.json'), 'w',
              encoding='utf-8') as f:
        json.dump(stats, f, ensure_ascii=False, indent=2)
    with open(os.path.join(out_dir, f'paper_calibration_{run_id}.md'), 'w',
              encoding='utf-8') as f:
        f.write('# Paper 假设价 vs 实盘成交价 对拍报告（M8-3c）\n\n'
                f'- 生成：{stats["generated_at"]} ｜ run：`{run_id}`\n'
                f'- 配对：{stats["n_pairs"]}/{stats["n_paper"]}（paper）'
                f' vs {stats["n_real"]}（实盘）\n'
                f'- 价差：mean {stats["mean_bp"]}bp ｜ median '
                f'{stats["median_bp"]}bp ｜ |p95| {stats["p95_abs_bp"]}bp '
                f'｜ |max| {stats["max_abs_bp"]}bp\n'
                f'- 初判：**{stats["verdict"]}**（阈值 mean≤{MEAN_TOL_BP}bp 且 '
                f'|p95|≤{P95_TOL_BP}bp；REVIEW 需人工归因后修滑点/撮合假设）\n')
    stats['pairs'] = pairs
    return stats
