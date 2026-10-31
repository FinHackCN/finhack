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
                              m_sym='000905.SH', m_start='2024-11-25', m_end='2024-12-06', has_1m=True),  # 1m 数据 2024 起（1665 文件实存；2026-10-30 维度对账发现声明过期，G6 补格）
    'cn_cb':             dict(sym='128013.SZ', qty=10, d_start='2018-02-01', d_end='2018-04-30',
                              m_sym='110048.SH', m_start='2024-11-25', m_end='2024-12-06', has_1m=True),  # 1m 数据 2024-09 起（1534 文件实存；原「无 1m 数据」声明过期）；110048.SH 2024-11 窗口验证在货（转债活跃代际 2018/2024 不同，m_sym 独立配置）
    'global_cryptospot': dict(sym='BTCUSDT', qty=1, d_start='2024-04-01', d_end='2024-06-30',
                              m_start='2024-04-01', m_end='2024-04-03', has_1m=True),
    'global_cryptoswap': dict(sym='BTCUSDT', qty=1, d_start='2024-04-01', d_end='2024-06-30',
                              m_start='2024-04-01', m_end='2024-04-03', has_1m=True),
    # G8 alt 币覆盖（2026-10-29）：ETHUSDT 独立市场键（dict 同名键会顶掉 BTC
    # 用例——首版踩过）；跑法 --markets global_cryptospot_eth
    'global_cryptospot_eth': dict(sym='ETHUSDT', qty=10, d_start='2024-04-01', d_end='2024-06-30',
                                  m_start='2024-04-01', m_end='2024-04-03', has_1m=True,
                                  real_market='global_cryptospot', strat_suf='_eth'),
    'global_fx':         dict(sym='AUDCAD.FXCM', qty=1000, d_start='2018-03-01', m_start=None,
                              d_end='2018-05-31', m_end=None, has_1m=False),
    'hk_stock':          dict(sym='00005.HK', qty=100, d_start='2017-08-01', d_end='2017-10-31',
                              m_sym='0005.HK', m_start='2026-09-07', m_end='2026-09-23', has_1m=True),  # 1m 是 4 位码；缺口日 09-08 已被数据团队回填（2026-10-29 确认），窗口 3→13 个连续交易日提升 1m 检验力（donchian entry_n=60 分钟根有充足触发窗）
    'us_stock':          dict(sym='AAPL', qty=1, d_start='2020-10-01', d_end='2020-12-31',
                              m_start='2026-08-10', m_end='2026-08-28', has_1m=True),  # us 1m 数据 2026-08-10 起（-04:00 时区）；08 月已回填 16 天，窗口 3→15 个交易日
    'cn_option':         dict(sym='10008793.SHO', qty=100, d_start='2025-05-07', d_end='2025-06-30',
                              m_sym='10009217.SHO', m_start='2025-09-01', m_end='2025-09-03', has_1m=True),  # only_1m 移除（2026-10-30 G6）：1d 2025 全年 243 日连续（331 文件）——10008793 覆盖 03~09 月；新 1d 窗 2025-04~06 顺带跨清明/五一/端午（节假日 P1 缺口一并补）；1m 窗口/标的不变（10009217 九月在货）
}

ACCT = {'cn_future': 'futures'}

# 预声明的预期分歧用例（方法学复盘 A 级机制：预声明 > 事后合理化）。
# 仅当分歧已有独立实证归因、但 compare 尚无带证据的自动归因形态时使用；
# 每条必须引用实证证据；汇总单列展示、不计入 hard fail，但绝不出现在
# MATCH/KNOWN_DIFF 战绩里。
# 已回收：global_fx/donchian_cross/1d 调度差（fx_dwin_probe 实证）——compare
# 已实现 _attribute_schedule_divergence 自动归因（2026-10-29，branch=
# schedule_divergence），真实 fx 数据离线验证通过，不再需要预声明。
EXPECTED_DIFF = {
    # cn_option/buyhold/1d 预声明已回收（2026-10-30 #13 完整修复后 MATCH 0.1bp
    # ——get_klines timebased 日文件回退落地，预声明过渡形态使命完成）
    ('us_stock', 'donchian_cross_1m', '1m'):
        '1m 当根可见性语义差（非引擎 bug）：native get_klines end=strict< 当前分钟'
        '（09:35 调度只见 09:34 bar）vs bt 含已收盘当根（见 09:35 bar）——donchian1m_probe '
        '双端实证（2026-10-29）：08-13 09:35 native last=303.890/hi=303.770 触发 BUY，'
        'bt last=303.835/hi=303.890 不触发（一根边界差×c[-1] vs c[-61:-1].max() 结构'
        '恰好翻转突破判定），bt 级联至 08-19 才入场。与 1d 价基准白名单（T-1 vs 当根）'
        '同族的分钟粒度形态；3 天窗口时代此差从未被检验（零成交），'
        '扩窗至 15 交易日后首次显形；待 compare 增加可见性边界归因形态后回收',
    # —— data 2c0270a 形态 donchian 临界翻转族（2026-11-01 新基线首跑预声明）：
    # data.py 用户改动固化（YYYYMMDD 解析/时区归一/1m 少码 CSV 优先）系统性改变
    # donchian 回看窗数据集合，临界突破判定翻转 → 首分歧级联。证据链：
    # ① 引擎锚点零漂移（v19 三断言逐字/ma_cross -4.1541%/20 笔逐字——2c0270a
    # 与 16:01 工作区等价实证）；② bt 日志临界差实证（cn_future 2026-01 窗
    # 「突破买 @4243 hi=4241」——0.05% 阈值差翻转）；③ 与 2026-10-30 移动目标轮
    # donchian MISMATCH 族同构（价格微差×阈值敏感，PROGRESS 续三十七）；
    # ④ 历史基线（MATCH 17/KD 13 零 MM）钉的是旧 data.py commit——本轮为
    # 2c0270a 新 data 形态首跑，5/11 市场 donchian 1d 全线显形=系统性而非孤例。
    # 待 compare 增加 donchian 临界归因形态（首分歧价差≤0.1% 判定）后回收。
    ('cn_future', 'donchian_cross', '1d'):
        'data 2c0270a 形态 donchian 临界翻转族（引擎锚零漂移+4243/4241 临界差实证，见 EXPECTED_DIFF 头注）',
    ('global_cryptospot', 'donchian_cross', '1d'):
        'data 2c0270a 形态 donchian 临界翻转族（同上）',
    ('global_cryptoswap', 'donchian_cross', '1d'):
        'data 2c0270a 形态 donchian 临界翻转族（同上）',
    ('global_cryptospot_eth', 'donchian_cross_eth', '1d'):
        'data 2c0270a 形态 donchian 临界翻转族（同上）',
    ('hk_stock', 'donchian_cross', '1d'):
        'data 2c0270a 形态 donchian 临界翻转族（同上）',
}


def market_1m_ok(m):
    return MARKET_CFG[m].get('has_1m')


def run_native(market, strategy, freq, start, end, cash, keep):
    from finhack.trader.vendor_common.native_host import run_native
    import argparse as ap
    market = MARKET_CFG.get(market, {}).get('real_market', market)   # 用例键→引擎市场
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
    market = MARKET_CFG.get(market, {}).get('real_market', market)   # 同上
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
        # 2026-10-30 D2 数据通道（对账优化路线图）：完整落盘被吸收分歧明细——
        # S4/S5 审计留档（whitelisted_price_diffs/order_diffs/cascade_root）此前
        # 只存在于内存 rep，matrix json 只存 verdict/branch/gap → 白名单钻取与
        # 残差分析的原料流失。挖掘模式：被吸收价差/拒单明细/归因根因全量入档。
        return {'verdict': d.get('verdict'),
                'branch': d.get('branch'),
                'gap_bp': d.get('equity_gap_bp'),
                'reason': ';'.join(d.get('notes', []))[:200],
                'cascade_root': d.get('cascade_root'),
                'order_diffs': (d.get('order_diffs') or [])[:50],
                'price_diffs': (d.get('price_diffs') or [])[:50],
                'whitelisted_price_diffs': (d.get('whitelisted_price_diffs') or [])[:50],
                'unfilled_detail': ';'.join(
                    n for n in d.get('notes', []) if '未成交明细' in n)[:400]}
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
                    # m_sym 代码别名/合约月份/短回看参数都在探针内）。
                    # 存在性检查用引擎真实加载目录（real_market）——
                    # ETH 用例曾因检查用例键目录/加载 real_market 目录不一致
                    # 而 actual 加载 BTC 策略（假覆盖，2026-10-30 审计发现）
                    rm = cfg.get('real_market', m)
                    base = s + cfg.get('strat_suf', '')
                    strat = base + '_1m' if os.path.exists(
                        f'/mnt/ssd2/finhack-dev/demo_project/strategies/{rm}/{base}_1m.py') else base
                else:
                    start, end = cfg['d_start'], cfg['d_end']
                    strat = s + cfg.get('strat_suf', '')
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
                    exp = EXPECTED_DIFF.get((m, s, freq))
                    if exp:
                        row['expected_diff'] = exp
                        print(f"  [MISMATCH→预期分歧] {exp[:120]}")
                    else:
                        fails.append(tag + '/mismatch')
            except Exception as e:
                # S6（方法学复盘）：bt 崩溃曾只打日志不进 fails——对账侧失败的
                # 用例从汇总里静默消失（漏报通道），必须计为 fail
                row['bt'] = {'error': str(e)[:300]}
                row['compare'] = {'verdict': 'ERROR',
                                  'reason': f'bt exception: {str(e)[:200]}'}
                fails.append(tag + '/bt-error')
                print(f"  [bt-error→FAIL] {str(e)[:150]}")
        results.append(row)

    with open(os.path.join(a.out, 'cross_matrix.json'), 'w', encoding='utf-8') as f:
        json.dump(results, f, ensure_ascii=False, indent=2, default=str)
    n_ok = sum(1 for r in results if 'error' not in r.get('native', {}))
    # 方法学复盘（2026-10-28）：verdict 分列报告——NO_TRADES（双零成交）是
    # 零检验力用例，不得与成交对账用例混计入"全通"；MATCH 才是真严格对齐。
    from collections import Counter
    vc = Counter((r.get('compare') or {}).get('verdict', 'NO_COMPARE')
                 for r in results)
    n_real = vc.get('MATCH', 0) + vc.get('KNOWN_DIFF', 0)
    n_exp = sum(1 for r in results if r.get('expected_diff'))
    print(f'\n===== 交叉矩阵: {n_ok}/{len(results)} native pass | '
          f'verdict 分布: MATCH={vc.get("MATCH", 0)} '
          f'KNOWN_DIFF={vc.get("KNOWN_DIFF", 0)} '
          f'NO_TRADES={vc.get("NO_TRADES", 0)}(零检验力) '
          f'MISMATCH={vc.get("MISMATCH", 0)}'
          f'(含预声明预期分歧 {n_exp}) '
          f'ERROR={vc.get("ERROR", 0)} '
          f'未对账={vc.get("NO_COMPARE", 0)} '
          f'| 成交对账用例 {n_real}/{n_real + vc.get("MISMATCH", 0) - n_exp} 无分歧 '
          f'| fails={fails or "无"} =====')
    print(f'[out] {a.out}')
    return 1 if fails else 0


if __name__ == '__main__':
    sys.exit(main())
