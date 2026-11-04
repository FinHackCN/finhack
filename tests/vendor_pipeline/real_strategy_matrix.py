#!/usr/bin/env python3
"""real_strategy_matrix.py — 「真正的策略」矩阵（2026-11-04 用户指令）。

6 个因子/klines 驱动真实组合策略（多标的+持续调仓）× native↔bt 对账。
策略由 work/gen_real_strategies.py 生成（池考古 2026-11-04）。
断点续跑/锚点提取与 factor_cross_matrix 同款。
"""
from __future__ import annotations
import argparse, json, os, sys, time, traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cross_matrix import run_native, run_bt, compare  # noqa: E402

# (tag, market, freq, strategy, start, end, cash, kind)
CASES = [
    ('rselpred_cn_stock_1d',   'cn_stock', '1d', 'rsel_pred_topn',    '2024-02-01', '2024-06-30', 1_000_000, 'pred选股'),
    ('rsellowpe_cn_stock_1d',  'cn_stock', '1d', 'rsel_lowpe_topn',   '2024-02-01', '2024-06-30', 1_000_000, '价值选股'),
    ('rselrsi_cn_stock_1d',    'cn_stock', '1d', 'rsel_rsi_reversal', '2024-02-01', '2024-06-30', 1_000_000, '反转组合'),
    ('rseletf_cn_fund_1d',     'cn_fund', '1d', 'rsel_etf_mom',      '2024-01-02', '2024-06-30', 1_000_000, 'ETF轮动'),
    ('rselcrypto_crypto_1d',   'global_cryptospot', '1d', 'rsel_crypto_mom', '2024-01-02', '2024-06-30', 100_000, '币市轮动'),
    ('rselma_cn_future_1d',    'cn_future', '1d', 'rsel_ma_trend',    '2026-02-02', '2026-05-19', 200_000, '双均线趋势'),
]

ANCHOR_TAG = {
    'rselpred_cn_stock_1d': 'RSPRD', 'rsellowpe_cn_stock_1d': 'RSPE',
    'rselrsi_cn_stock_1d': 'RSRSI', 'rseletf_cn_fund_1d': 'RSETF',
    'rselcrypto_crypto_1d': 'RSCRY', 'rselma_cn_future_1d': 'RSMAT',
}


def extract_anchors(keep_dir, tag):
    anchors = []
    if not keep_dir or not os.path.isdir(keep_dir):
        return anchors
    import glob as _g
    import re
    pat = re.compile(rf'\[{tag}\] (.*)')
    for lf in sorted(_g.glob(os.path.join(keep_dir, '**', '*.log'), recursive=True)):
        try:
            with open(lf, errors='replace') as f:
                for line in f:
                    m = pat.search(line)
                    if m:
                        anchors.append(m.group(1).strip()[:160])
        except OSError:
            pass
    return anchors[:30]


def run_case(c, out_dir):
    tag, market, freq, strategy, start, end, cash, kind = c
    keep = os.path.join(out_dir, tag, 'n')
    os.makedirs(keep, exist_ok=True)
    rec = {'tag': tag, 'market': market, 'freq': freq, 'kind': kind,
           'strategy': strategy, 'window': f'{start}~{end}'}
    t0 = time.time()
    nat = run_native(market, strategy, freq, start, end, cash, keep)
    rec['native'] = nat.summary if nat else None
    rec['native_trades'] = int(len(nat.trades_df)) if nat is not None else 0
    rec['anchors'] = extract_anchors(keep, ANCHOR_TAG[tag])
    if not nat:
        rec['verdict'] = 'NATIVE_ERROR'
        rec['elapsed_s'] = round(time.time() - t0, 1)
        return rec
    try:
        bt = run_bt(market, strategy, freq, start, end, cash)
        rec['bt'] = bt.summary if bt else None
        r = compare(nat, bt)
        rec.update({k: r.get(k) for k in ('verdict', 'branch', 'gap_bp', 'reason')})
    except Exception as e:
        rec['verdict'] = 'BT_ERROR'
        rec['reason'] = f'{type(e).__name__}: {e}'
        traceback.print_exc()
    rec['elapsed_s'] = round(time.time() - t0, 1)
    return rec


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out', default='/tmp/real_strategy_matrix')
    ap.add_argument('--only', default=None)
    ap.add_argument('--redo', action='store_true')
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    state_p = os.path.join(a.out, 'state.json')
    state = {}
    if os.path.exists(state_p):
        try:
            state = json.load(open(state_p))
        except Exception:
            state = {}
    todo = CASES
    if a.only:
        want = {x.strip() for x in a.only.split(',') if x.strip()}
        todo = [c for c in CASES if c[0] in want]
    # --redo 先 pop 再算 pending（首版 pop 在「跳过已完成」之后——state 满时
    # todo=空、redo 空转直接汇总旧数据实证——与 factor_cross_matrix 修复同款）
    if a.redo:
        for c in todo:
            state.pop(c[0], None)
    if not a.only:
        todo = [c for c in CASES if c[0] not in state]
    print(f'[real_strategy_matrix] total={len(CASES)} done={len(state)} todo={len(todo)}', flush=True)
    for c in todo:
        tag = c[0]
        print(f'\n===== {tag} ({c[1]}/{c[2]} {c[7]}) =====', flush=True)
        try:
            rec = run_case(c, a.out)
        except Exception as e:
            rec = {'tag': tag, 'verdict': 'ERROR', 'reason': f'{type(e).__name__}: {e}'}
            traceback.print_exc()
        state[tag] = rec
        with open(state_p, 'w') as f:
            json.dump(state, f, ensure_ascii=False, indent=1)
        print(f'[{tag}] → {rec.get("verdict")} branch={rec.get("branch")} '
              f'gap={rec.get("gap_bp")} nat={rec.get("native_trades")}笔 '
              f'{rec.get("elapsed_s")}s', flush=True)
    from collections import Counter
    verdicts = Counter(r.get('verdict') for r in state.values())
    print('\n===== 真实策略矩阵汇总 =====', flush=True)
    for c in CASES:
        r = state.get(c[0])
        print(f'  {c[0]:26s} {r.get("verdict") if r else "PENDING":12s} '
              f'branch={r.get("branch") if r else ""} gap={r.get("gap_bp") if r else ""} '
              f'nat={r.get("native_trades") if r else ""}笔', flush=True)
    print(f'verdicts: {dict(verdicts)}', flush=True)
    fails = [t for t, r in state.items()
             if r.get('verdict') in ('MISMATCH', 'ERROR', 'BT_ERROR', 'NATIVE_ERROR')]
    print(f'fails: {fails if fails else "无"}', flush=True)
    return 0 if not fails else 1


if __name__ == '__main__':
    sys.exit(main())
