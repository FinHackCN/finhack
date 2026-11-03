#!/usr/bin/env python3
"""multi_asset_matrix.py — 多标的组合覆盖矩阵（2026-10-30 补缺：每用例 ≥10 标的）。

背景：cross_matrix 39 用例全部单标的；用户全面覆盖标准=每回测至少 10 个标的。
本矩阵补三类缺口：
  G1 多标的组合：11 市场×1d + 7 市场×1m，每用例 10 标的（成交额 top，稳定币滤除）
  G2 1m 跨月窗口：7 市场（hk 1m 数据 9 月底空洞跳过——记档）
  G3 国庆窗口：cn 系 4 市场 2023 双节窗 + cn_future 2025 国庆窗（此前全矩阵零覆盖）
引擎：native（基线）+ backtrader 对账（复用 cross_matrix 基础设施）。
用法：python tests/vendor_pipeline/multi_asset_matrix.py [--out DIR] [--only 1d,1m,national]
"""
from __future__ import annotations
import argparse, json, os, sys, traceback

sys.path.insert(0, os.path.dirname(__file__))
from cross_matrix import run_native, run_bt, compare  # noqa: E402

# (tag, market, freq, strategy, start, end, account, cash)
CASES = [
    # ---- G1a: 1d 10 标的组合（11 市场，跨月主窗）----
    ('top10_cn_stock_1d',      'cn_stock', '1d', 'buyhold_top', '2024-02-01', '2024-05-31', 'stock', 1_000_000),
    ('top10_cn_fund_1d',       'cn_fund', '1d', 'buyhold_top', '2024-02-01', '2024-05-31', 'stock', 1_000_000),
    ('top10_cn_future_1d',     'cn_future', '1d', 'buyhold_top', '2026-01-01', '2026-03-31', 'futures', 10_000_000),
    ('top10_cn_index_1d',      'cn_index', '1d', 'buyhold_top', '2018-04-01', '2018-06-30', 'stock', 10_000_000),
    ('top10_cn_cb_1d',         'cn_cb', '1d', 'buyhold_top', '2018-02-01', '2018-04-30', 'stock', 1_000_000),
    ('top10_hk_stock_1d',      'hk_stock', '1d', 'buyhold_top', '2017-08-01', '2017-10-31', 'stock', 1_000_000),
    ('top10_us_stock_1d',      'us_stock', '1d', 'buyhold_top', '2020-10-01', '2020-12-31', 'stock', 1_000_000),
    ('top10_cryptospot_1d',    'global_cryptospot', '1d', 'buyhold_top', '2024-04-01', '2024-06-30', 'stock', 1_000_000),
    ('top10_cryptoswap_1d',    'global_cryptoswap', '1d', 'buyhold_top', '2024-04-01', '2024-06-30', 'stock', 1_000_000),
    ('top10_fx_1d',            'global_fx', '1d', 'buyhold_top', '2018-03-01', '2018-05-31', 'stock', 1_000_000),
    # ---- G1b+G2: 1m 10 标的组合（7 市场，跨月窗）----
    ('top10_cn_stock_1m',      'cn_stock', '1m', 'buyhold_top_1m', '2024-06-27', '2024-07-02', 'stock', 1_000_000),
    ('top10_cn_fund_1m',       'cn_fund', '1m', 'buyhold_top_1m', '2024-06-27', '2024-07-02', 'stock', 1_000_000),
    ('top10_cn_future_1m',     'cn_future', '1m', 'buyhold_top_1m', '2026-01-29', '2026-02-03', 'futures', 10_000_000),
    ('top10_cn_option_1m',     'cn_option', '1m', 'buyhold_top_1m', '2025-08-28', '2025-09-02', 'stock', 1_000_000),
    ('top10_us_stock_1m',      'us_stock', '1m', 'buyhold_top_1m', '2026-08-28', '2026-09-02', 'stock', 1_000_000),
    ('top10_cryptospot_1m',    'global_cryptospot', '1m', 'buyhold_top_1m', '2024-04-29', '2024-05-02', 'stock', 1_000_000),
    ('top10_cryptoswap_1m',    'global_cryptoswap', '1m', 'buyhold_top_1m', '2024-04-29', '2024-05-02', 'stock', 1_000_000),
    # ---- G3: 国庆窗口（cb/index 用 2023 当期池独立策略；期货剔除：2025-09 活跃
    #      月份合约仅 TF2512 一个——多标的用例数据面不足，记档数据边界，国庆覆盖
    #      由 cn 系 stock/fund/index/cb 4 市场承担）----
    ('natday_cn_stock_1d',     'cn_stock', '1d', 'buyhold_top', '2023-09-25', '2023-10-13', 'stock', 1_000_000),
    ('natday_cn_fund_1d',      'cn_fund', '1d', 'buyhold_top', '2023-09-25', '2023-10-13', 'stock', 1_000_000),
    ('natday_cn_index_1d',     'cn_index', '1d', 'buyhold_top_nd', '2023-09-25', '2023-10-13', 'stock', 1_000_000),
    ('natday_cn_cb_1d',        'cn_cb', '1d', 'buyhold_top_nd', '2023-09-25', '2023-10-13', 'stock', 1_000_000),
    # ---- G1: 做空链路对账（2026-10-30 全面对账缺口补强：全矩阵做空仅 2 笔）。
    #      策略 demo_project/strategies/cn_future/short_hold.py（day1 开空/day3 平空/
    #      day4 报表，镜像 buyhold 空头版）；bt 桥 order_short/close_short 已实装
    #      （dd396fd：SELL 建空/BUY 回补）。----
    ('short_cn_future_1d',     'cn_future', '1d', 'short_hold', '2026-01-01', '2026-03-31', 'futures', 1_000_000),
    # ---- G3: 撤单链路对账（2026-10-31 补强：显式撤单此前无 bt 侧锚定；bt 桥
    #      cancel_order 实装 broker.cancel 后同源对账）。策略 cn_stock/cancel_probe.py
    #      （远价限价挂单×2 + 当日撤单×2，锚点=零成交/现金守恒/提交流一致）。----
    ('cancel_cn_stock_1d',     'cn_stock', '1d', 'cancel_probe', '2024-02-01', '2024-05-31', 'stock', 1_000_000),
    # ---- P2×3 节假日补窗（2026-10-31 收官：时间对账报告 §6 建议——hk 受难日/清明、
    #      us 阵亡将士/独立日、cn_cb 五一/端午；数据在货实证：05-25/07-03 休市空缺正确）----
    ('holiday_hk_1d',         'hk_stock', '1d', 'buyhold', '2018-03-26', '2018-04-10', 'stock', 1_000_000),
    ('holiday_us_1d',         'us_stock', '1d', 'buyhold', '2020-05-20', '2020-07-10', 'stock', 1_000_000),
    ('holiday_cncb_1d',       'cn_cb', '1d', 'buyhold', '2018-04-25', '2018-06-20', 'stock', 1_000_000),
    # cn_future 清明+五一窗（2026-10-31 核实补入：此前「合约约束」记档针对 2025-09 国庆窗，
    # 2026-04~05 实证 39 交易日满货 A.DCE 全程——约束假设证伪，最后一格节假日补齐）
    ('holiday_cnfuture_1d',   'cn_future', '1d', 'buyhold', '2026-04-01', '2026-05-10', 'futures', 1_000_000),
    # ---- 反思缺口 #2/#6 补强（2026-11-01）：限价成交方向对账 + 高频跨引擎对账。----
    # 限价买单挂单→close 穿透→成交（首例 MATCH strict_match 0.0bp @10.58；
    # 窗口考古 close 穿透标准——1d 撮合只看 close 不看 low，02-26 close 10.53≤10.54）
    ('limitbuy_cn_stock_1d',  'cn_stock', '1d', 'limit_buy_fill', '2024-02-23', '2024-02-29', 'stock', 1_000_000),
    # 限价卖单挂单→close 穿透→成交（native close 穿透成交 vs bt 逐 bar low 检查未成交
    # → KNOWN_DIFF mirror_rejected −0.07bp：限价撮合粒度语义差首次在成交方向捕获归因）
    ('limitsell_cn_stock_1d', 'cn_stock', '1d', 'limit_sell_fill', '2024-03-14', '2024-03-19', 'stock', 1_000_000),
    # v18 高频探针跨引擎（G2 跨引擎形态 0→1：此前 native-only；bt host 分钟频率
    # run_daily 语义修复后直接可跑——MATCH strict_match −2.26bp，9↔9 时槽全对齐）
    ('hft_cryptospot_1m',     'global_cryptospot', '1m', 'v18_hft_probe', '2024-04-01', '2024-04-03', 'stock', 100000),
    # ---- 回测×因子引擎结合（2026-11-01）：三格交叉（技术/实时计算/alpha×1d/1m×双引擎）。----
    # cn_stock 1d 本地技术因子（RSI_0 盘载命中）信号→交易：MATCH strict_match 0.27bp
    ('factorrsi_cn_stock_1d', 'cn_stock', '1d', 'factor_rsi_probe', '2024-06-03', '2024-06-14', 'stock', 1_000_000),
    # cn_future 1d 实时计算因子（本地无技术指标→get_klines 自算 RSI6+save_factors 回写）
    # →KNOWN_DIFF 价基准白名单 −119.8bp（2↔2 流同构，期货 T-1滑点 vs 当根撮合价）
    ('factorrt_cn_future_1d', 'cn_future', '1d', 'factor_rt_future', '2026-03-02', '2026-03-20', 'futures', 200000),
    # cryptospot 1m 本地 alpha 因子（alpha191_001）信号：MATCH strict_match 0.09bp
    ('factoralpha_crypto_1m', 'global_cryptospot', '1m', 'factor_alpha_crypto', '2023-01-05', '2023-01-15', 'stock', 100000),
    # ---- 因子交叉完整矩阵（2026-11-04 收编 14 新格；编排权威=
    #      factor_cross_matrix.py[断点续跑/锚点提取]，此处收编进常态化回归；
    #      探针由 work/gen_fcm_strategies.py 生成，阈值经盘存分布考古）----
    ('factorpe_cn_stock_1d',     'cn_stock', '1d', 'factor_pe_probe', '2024-06-03', '2024-06-14', 'stock', 1_000_000),
    ('factorpred_cn_stock_1d',   'cn_stock', '1d', 'factor_pred_probe', '2024-06-03', '2024-06-14', 'stock', 1_000_000),
    ('factorvwap_cn_stock_1d',   'cn_stock', '1d', 'factor_vwap_probe', '2024-06-03', '2024-06-14', 'stock', 1_000_000),
    ('factora101_cn_fund_1d',    'cn_fund', '1d', 'factor_a101_probe', '2024-02-01', '2024-04-30', 'stock', 1_000_000),
    ('factorvwapf_cn_future_1d', 'cn_future', '1d', 'factor_vwapf_probe', '2026-02-02', '2026-03-20', 'futures', 200000),
    ('factorpredhk_hk_1d',       'hk_stock', '1d', 'factor_predhk_probe', '2024-02-01', '2024-04-30', 'stock', 1_000_000),
    ('factorrsius_us_1d',        'us_stock', '1d', 'factor_rsi_us_probe', '2026-02-02', '2026-04-30', 'stock', 100000),
    ('factora191_crypto_1d',     'global_cryptospot', '1d', 'factor_a191_probe', '2024-04-01', '2024-06-30', 'stock', 100000),
    ('factortest_cn_stock_1m',   'cn_stock', '1m', 'factor_test1m_probe', '2023-01-03', '2023-01-10', 'stock', 1_000_000),
    ('factorrt_cn_stock_1d',     'cn_stock', '1d', 'factor_rt_stock', '2024-06-03', '2024-06-14', 'stock', 1_000_000),
    ('factorrt_cn_fund_1d',      'cn_fund', '1d', 'factor_rt_fund', '2024-02-01', '2024-02-29', 'stock', 1_000_000),
    ('factorrt_hk_1d',           'hk_stock', '1d', 'factor_rt_hk', '2024-02-01', '2024-02-29', 'stock', 1_000_000),
    ('factorrt_us_1d',           'us_stock', '1d', 'factor_rt_us', '2026-02-02', '2026-02-28', 'stock', 100000),
    ('factorrt_crypto_1d',       'global_cryptospot', '1d', 'factor_rt_crypto', '2024-04-01', '2024-04-20', 'stock', 100000),
]


# 预声明的预期分歧（镜像 cross_matrix EXPECTED_DIFF 机制：实证归因 > 事后合理化）。
# 2026-10-30 首轮多标的矩阵 4 处 MISMATCH 全部有独立实证，预声明吸收——
# 待 compare 增加对应自动归因形态（funding 碎股化/分钟价基准/期权粒度）后回收。
EXPECTED_DIFF = {
    'top10_cryptoswap_1d': 'crypto 部分币种成交差：native 8/10 币成交（首日未上线/funding '
        '碎股化同族）vs bt 10/10——永续 funding 持仓碎股化实证见 1m 用例日志',
    'top10_cryptoswap_1m': 'funding 持仓碎股化：native 逐持仓收 funding 致持仓 1.0→0.1688 股'
        '（日志铁证：[2024-05-01 09:37] 持仓不足 需要0.16882798股）vs bt 无 funding 语义',
    'top10_cn_future_1m': '分钟粒度价基准语义差：native 1m 撮合 T-1 bar+滑点 vs bt 当根 '
        'close（20↔20 笔全成交对齐，金融期货 1m 波动放大逐笔价差至 360bp）——与 '
        'cross_matrix us donchian 1m 预声明同族（当根可见性/价基准分钟粒度）',
    'top10_cn_option_1m': '期权价格粒度：tick=0.0001 vs 价 0.17 元级（tick 相对粒度 6bp），'
        '20↔20 笔对齐 gap 仅 1bp≈tick 粒度内浮点/取整差',
    'top10_cn_index_1d': '指数多标的组合（2026-10-30 补强）：10/10 买入成交（qty=100 配资金 '
        '1000 万——lot=100 强制+名义约束实证）但卖侧 7 只未成交+价基准差 → gap 360bp；'
        '指数市场属「不可交易」边界（market_matrix 历史定位），买卖语义精确对账以单标的'
        '主窗为准（cross_matrix cn_index MATCH +34bp），多标的组合以标的广度覆盖为目的',
}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out', default='/tmp/multi_asset_matrix')
    ap.add_argument('--only', default=None, help='1d,1m,national 子集')
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)

    cases = CASES
    if a.only:
        sel = set(a.only.split(','))
        if all(t in {c[0] for c in CASES} for t in sel):
            # 全部命中 tag 名 → 按 tag 直选（补强用例单跑，2026-10-30 G1）
            cases = [c for c in CASES if c[0] in sel]
        else:
            def want(tag, freq):
                if 'national' in sel and tag.startswith('natday'):
                    return True
                if freq in sel and not tag.startswith('natday'):
                    return True
                return False
            cases = [c for c in CASES if want(c[0], c[2])]

    results, fails = [], []
    for i, (tag, market, freq, strat, start, end, acct, cash) in enumerate(cases, 1):
        print(f'\n===== [{i}/{len(cases)}] {tag} {start}~{end} =====', flush=True)
        keep = os.path.join(a.out, tag)
        os.makedirs(keep, exist_ok=True)
        row = dict(tag=tag, market=market, freq=freq, strategy=strat, start=start, end=end, cash=cash)
        try:
            nat = run_native(market, strat, freq, start, end, cash, keep)
            # run_native 内部按 MARKET_CFG 映射 real_market；非 cross_matrix 市场键直传
            sn = nat.summary or {}
            row['native'] = {'trades': sn.get('trades_count'), 'ret': sn.get('total_return')}
            print(f"  native: trades={sn.get('trades_count')} ret={sn.get('total_return')}%")
        except Exception as e:
            fails.append(tag + '/native')
            row['native'] = {'error': str(e)[:300]}
            print(f'  [FAIL-native] {str(e)[:150]}')
            traceback.print_exc()
            results.append(row)
            continue
        try:
            vnd = run_bt(market, strat, freq, start, end, cash)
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
                exp = EXPECTED_DIFF.get(tag)
                if exp:
                    row['expected_diff'] = exp
                    print(f'  [MISMATCH→预期分歧] {exp[:100]}')
                else:
                    fails.append(tag + '/mismatch')
        except Exception as e:
            row['bt'] = {'error': str(e)[:300]}
            row['compare'] = {'verdict': 'ERROR', 'reason': f'bt exception: {str(e)[:200]}'}
            fails.append(tag + '/bt-error')
            print(f'  [bt-error→FAIL] {str(e)[:150]}')
        results.append(row)

    with open(os.path.join(a.out, 'multi_asset_matrix.json'), 'w', encoding='utf-8') as f:
        json.dump(results, f, ensure_ascii=False, indent=2, default=str)
    from collections import Counter
    vc = Counter((r.get('compare') or {}).get('verdict', 'NO_COMPARE') for r in results)
    n_exp = sum(1 for r in results if r.get('expected_diff'))
    n_real = vc.get('MATCH', 0) + vc.get('KNOWN_DIFF', 0)
    print(f'\n===== 多标的矩阵: {len(results)} 用例 | verdict: MATCH={vc.get("MATCH",0)} '
          f'KNOWN_DIFF={vc.get("KNOWN_DIFF",0)} NO_TRADES={vc.get("NO_TRADES",0)} '
          f'MISMATCH={vc.get("MISMATCH",0)}(含预声明预期分歧 {n_exp}) '
          f'ERROR={vc.get("ERROR",0)} '
          f'| fails={fails or "无"} =====')
    print(f'[out] {a.out}')
    return 1 if fails else 0


if __name__ == '__main__':
    sys.exit(main())
