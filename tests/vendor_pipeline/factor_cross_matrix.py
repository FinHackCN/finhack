#!/usr/bin/env python3
"""factor_cross_matrix.py — 因子交叉测试完整矩阵（2026-11-04，回测×因子引擎结合续）。

背景：上轮三格对账（factorrsi/factorrt/factoralpha）覆盖面不足——用户要求
「完整交叉测试矩阵」。本矩阵 = 市场×频率(8格) × 因子类型(技术/财务/pred/
alpha101/alpha191/量价/test_001) × 因子路径(本地命中 12 / 实时计算回写 5)
× 引擎(native↔bt 对账) = 17 格（3 已有收编 + 14 新增探针）。

探针策略：demo_project/strategies/{market}/factor_*.py（生成器
work/gen_fcm_strategies.py；阈值依据 2026-11-04 因子盘存分布考古）。
用法：
  python tests/vendor_pipeline/factor_cross_matrix.py [--out DIR] \
      [--only tag1,tag2] [--redo] [--native-only]
断点续跑：state JSON 记录已完成格，默认跳过（--redo 强制重跑）。
"""
from __future__ import annotations
import argparse, json, os, sys, time, traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cross_matrix import run_native, run_bt, compare  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))

# (tag, market, freq, strategy, start, end, cash, factor_type, path)
# factor_type: 技术/财务/pred/alpha101/alpha191/量价/test
# path: local=本地命中 | rt=实时计算回写
CASES = [
    # ---- 已有三格（2026-11-01 上轮收编，复跑确认零漂移）----
    ('factorrsi_cn_stock_1d',    'cn_stock', '1d', 'factor_rsi_probe',  '2024-06-03', '2024-06-14', 1_000_000, '技术', 'local'),
    ('factorrt_cn_future_1d',    'cn_future', '1d', 'factor_rt_future', '2026-03-02', '2026-03-20', 200_000, '技术', 'rt'),
    ('factoralpha_crypto_1m',    'global_cryptospot', '1m', 'factor_alpha_crypto', '2023-01-05', '2023-01-15', 100_000, 'alpha191', 'local'),
    # ---- 本地命中路径 × 因子类型 × 市场扩展（2026-11-04 补覆盖）----
    ('factorpe_cn_stock_1d',     'cn_stock', '1d', 'factor_pe_probe',   '2024-06-03', '2024-06-14', 1_000_000, '财务', 'local'),
    ('factorpred_cn_stock_1d',   'cn_stock', '1d', 'factor_pred_probe', '2024-06-03', '2024-06-14', 1_000_000, 'pred', 'local'),
    ('factorvwap_cn_stock_1d',   'cn_stock', '1d', 'factor_vwap_probe', '2024-06-03', '2024-06-14', 1_000_000, '量价', 'local'),
    ('factora101_cn_fund_1d',    'cn_fund', '1d', 'factor_a101_probe',  '2024-02-01', '2024-04-30', 1_000_000, 'alpha101', 'local'),
    ('factorvwapf_cn_future_1d', 'cn_future', '1d', 'factor_vwapf_probe', '2026-02-02', '2026-03-20', 200_000, '量价', 'local'),
    ('factorpredhk_hk_1d',       'hk_stock', '1d', 'factor_predhk_probe', '2024-02-01', '2024-04-30', 1_000_000, 'pred', 'local'),
    ('factorrsius_us_1d',        'us_stock', '1d', 'factor_rsi_us_probe', '2026-02-02', '2026-04-30', 100_000, '技术', 'local'),
    ('factora191_crypto_1d',     'global_cryptospot', '1d', 'factor_a191_probe', '2024-04-01', '2024-06-30', 100_000, 'alpha191', 'local'),
    ('factortest_cn_stock_1m',   'cn_stock', '1m', 'factor_test1m_probe', '2023-01-03', '2023-01-10', 1_000_000, 'test', 'local'),
    # ---- 实时计算路径 × 市场扩展（缺失→自算→save_factors 回写→复用）----
    ('factorrt_cn_stock_1d',     'cn_stock', '1d', 'factor_rt_stock',  '2024-06-03', '2024-06-14', 1_000_000, '技术', 'rt'),
    ('factorrt_cn_fund_1d',      'cn_fund', '1d', 'factor_rt_fund',   '2024-02-01', '2024-02-29', 1_000_000, '技术', 'rt'),
    ('factorrt_hk_1d',           'hk_stock', '1d', 'factor_rt_hk',     '2024-02-01', '2024-02-29', 1_000_000, '技术', 'rt'),
    ('factorrt_us_1d',           'us_stock', '1d', 'factor_rt_us',     '2026-02-02', '2026-02-28', 100_000, '技术', 'rt'),
    ('factorrt_crypto_1d',       'global_cryptospot', '1d', 'factor_rt_crypto', '2024-04-01', '2024-04-20', 100_000, '技术', 'rt'),
    # ---- 1m 实时计算格（2026-11-04 用户质疑「只有 1d」补强：实时路径不依赖
    #      因子盘存，1m K 线在货市场全可自算）----
    ('factorrt_cn_future_1m',    'cn_future', '1m', 'factor_rt_future1m', '2026-01-05', '2026-01-09', 200_000, '技术', 'rt'),
    ('factorrt_hk_1m',           'hk_stock', '1m', 'factor_rt_hk1m', '2026-09-09', '2026-09-15', 1_000_000, '技术', 'rt'),
    ('factorrt_us_1m',           'us_stock', '1m', 'factor_rt_us1m', '2026-08-10', '2026-08-14', 100_000, '技术', 'rt'),
    ('factorrt_swap_1m',         'global_cryptoswap', '1m', 'factor_rt_swap1m', '2024-04-29', '2024-05-02', 100_000, '技术', 'rt'),
    # ---- 多轮信号格（2026-11-04 用户质疑「成交都是 2 笔」补强：单买卖对因子
    #      逐日变化驱动多轮进出的检验力为零——低买高卖循环多轮进出）----
    ('factormulti_cn_stock_1d',  'cn_stock', '1d', 'factor_multi_rsi', '2024-01-02', '2024-06-30', 1_000_000, '技术', 'multi'),
    ('factormulti_crypto_1m',   'global_cryptospot', '1m', 'factor_multi_a191', '2023-01-05', '2023-01-31', 100_000, 'alpha191', 'multi'),
]

# 用例 tag → 探针日志锚点 tag（提取因子命中断言）
ANCHOR_TAG = {
    'factorrsi_cn_stock_1d': 'FACTORSI', 'factorrt_cn_future_1d': 'FACTRTF',
    'factoralpha_crypto_1m': 'FACTAC', 'factorpe_cn_stock_1d': 'FACTPE',
    'factorpred_cn_stock_1d': 'FACTPR', 'factorvwap_cn_stock_1d': 'FACTVW',
    'factora101_cn_fund_1d': 'FACTA1', 'factorvwapf_cn_future_1d': 'FACTVF',
    'factorpredhk_hk_1d': 'FACTPH', 'factorrsius_us_1d': 'FACTRU',
    'factora191_crypto_1d': 'FACTA9', 'factortest_cn_stock_1m': 'FACTT1',
    'factorrt_cn_stock_1d': 'FACTRTS', 'factorrt_cn_fund_1d': 'FACTRTF',
    'factorrt_hk_1d': 'FACTRTH', 'factorrt_us_1d': 'FACTRTU',
    'factorrt_crypto_1d': 'FACTRTC',
    'factorrt_cn_future_1m': 'FACTRF1', 'factorrt_hk_1m': 'FACTRH1',
    'factorrt_us_1m': 'FACTRU1', 'factorrt_swap_1m': 'FACTRS1',
    'factormulti_cn_stock_1d': 'FACTM1', 'factormulti_crypto_1m': 'FACTM2',
}


def extract_anchors(keep_dir, tag):
    """从 native keep 目录日志提取因子锚点行（[TAG] 前缀）→ 因子路径命中证据。"""
    anchors = []
    if not keep_dir or not os.path.isdir(keep_dir):
        return anchors
    import glob as _g
    import re
    pat = re.compile(rf'\[{tag}\] (.*)')
    for lf in sorted(_g.glob(os.path.join(keep_dir, '**', '*.log'), recursive=True)) + \
               sorted(_g.glob(os.path.join(keep_dir, '*.out'))):
        try:
            with open(lf, errors='replace') as f:
                for line in f:
                    m = pat.search(line)
                    if m:
                        anchors.append(m.group(1).strip()[:200])
        except OSError:
            pass
    return anchors[:20]


def run_case(c, out_dir, native_only=False):
    tag, market, freq, strategy, start, end, cash, ftype, path = c
    keep = os.path.join(out_dir, tag, 'n')
    os.makedirs(keep, exist_ok=True)
    rec = {'tag': tag, 'market': market, 'freq': freq, 'factor_type': ftype,
           'path': path, 'strategy': strategy, 'window': f'{start}~{end}'}
    t0 = time.time()
    nat = run_native(market, strategy, freq, start, end, cash, keep)
    rec['native'] = nat.summary if nat else None
    rec['native_trades'] = int(len(nat.trades_df)) if nat is not None else 0
    rec['anchors'] = extract_anchors(keep, ANCHOR_TAG[tag])
    if native_only or not nat:
        rec['verdict'] = 'NATIVE_ONLY' if nat else 'NATIVE_ERROR'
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
    ap.add_argument('--out', default='/tmp/factor_cross_matrix')
    ap.add_argument('--only', default=None, help='逗号分隔 tag 直选')
    ap.add_argument('--redo', action='store_true', help='忽略 state 强制重跑')
    ap.add_argument('--native-only', action='store_true')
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
    else:
        todo = [c for c in CASES if c[0] not in state]   # 断点续跑
    # --redo 只清「本轮要跑的格」的旧记录（配合 --only 重跑单格时保留其他格
    # ——首版 redo 无条件清空 state，--only 两格重跑丢掉 15 格记录实证）
    if a.redo:
        for c in todo:
            state.pop(c[0], None)
    print(f'[factor_cross_matrix] total={len(CASES)} done={len(state)} todo={len(todo)}', flush=True)

    for c in todo:
        tag = c[0]
        print(f'\n===== {tag} ({c[1]}/{c[2]} {c[7]}×{c[8]}) =====', flush=True)
        try:
            rec = run_case(c, a.out, native_only=a.native_only)
        except Exception as e:
            rec = {'tag': tag, 'verdict': 'ERROR', 'reason': f'{type(e).__name__}: {e}'}
            traceback.print_exc()
        state[tag] = rec
        with open(state_p, 'w') as f:   # 每格落盘（断点续跑粒度）
            json.dump(state, f, ensure_ascii=False, indent=1)
        v = rec.get('verdict')
        print(f'[{tag}] → {v} branch={rec.get("branch")} gap={rec.get("gap_bp")} '
              f'nat_trades={rec.get("native_trades")} {rec.get("elapsed_s")}s', flush=True)

    # ---- 汇总 ----
    from collections import Counter
    verdicts = Counter(r.get('verdict') for r in state.values())
    print('\n===== 因子交叉矩阵汇总 =====', flush=True)
    for c in CASES:
        r = state.get(c[0])
        if not r:
            print(f'  {c[0]:28s} PENDING', flush=True)
            continue
        print(f'  {c[0]:28s} {r.get("verdict","?"):12s} branch={str(r.get("branch")):24s} '
              f'gap={r.get("gap_bp")}bp nat={r.get("native_trades")}笔', flush=True)
    print(f'verdict 分布: {dict(verdicts)}', flush=True)
    fails = [t for t, r in state.items()
             if r.get('verdict') in ('MISMATCH', 'ERROR', 'BT_ERROR', 'NATIVE_ERROR')]
    print(f'fails: {fails if fails else "无"}', flush=True)
    return 0 if not fails else 1


if __name__ == '__main__':
    sys.exit(main())
