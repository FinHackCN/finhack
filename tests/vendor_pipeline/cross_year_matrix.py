#!/usr/bin/env python3
"""cross_year_matrix.py — 跨年边界矩阵（coverage P0-1：年文件切换/拼接路径零覆盖）。

背景（artifacts/coverage-summary.md G1/coverage_1d.md G1）：
  1d 数据按年目录组织、DataCenter._load_year_daily_data 以年为粒度加载；
  此前全仓无任何测试窗口跨 12月→1月——年文件切换/双年拼接路径从未被
  测试执行。本矩阵为每市场跑一个跨年窗口（buyhold 语义，native↔bt 对账），
  两侧引擎在跨年数据拼接上行为一致 = 年切换路径被执行且无分歧。

窗口选择（数据年限内，含 12-31→01-01 切换 + 闰日 02-29）：
  cn_stock/cn_fund 2023-11-01→2024-02-29（跨 2024 闰日）
  cn_future 2025-11-01→2026-02-28 ｜ cn_index/cn_cb/fx 2017-11-01→2018-02-28
  hk 2016-11-01→2017-02-28 ｜ us 2020-11-01→2021-02-28
  crypto×2 2022-11-01→2023-02-28
  cn_option 无 1d 连续跨年数据（17 个零星日文件，coverage_1d 已注记）——跳过。

用法：FINHACK_DEV_PY=<dev python> <vendor python> tests/vendor_pipeline/cross_year_matrix.py
退出码：0 全 pass；1 有 fail/MISMATCH。
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from cross_matrix import run_native, run_bt, compare  # noqa: E402

# market: (start, end, strategy)——全部 buyhold（固定 day1买/day3卖 语义）
YEAR_CROSS_CASES = [
    ('cn_stock', '2023-11-01', '2024-02-29', 'buyhold'),      # +闰日
    ('cn_fund', '2023-11-01', '2024-02-29', 'buyhold'),
    ('cn_future', '2025-11-01', '2026-02-28', 'buyhold'),
    ('cn_index', '2017-11-01', '2018-02-28', 'buyhold'),      # bt 无数据→能力边界
    ('cn_cb', '2017-11-01', '2018-02-28', 'buyhold'),
    ('hk_stock', '2016-11-01', '2017-02-28', 'buyhold'),
    ('us_stock', '2020-11-01', '2021-02-28', 'buyhold'),
    ('global_cryptospot', '2022-11-01', '2023-02-28', 'buyhold'),
    ('global_cryptoswap', '2022-11-01', '2023-02-28', 'buyhold'),
    ('global_fx', '2017-11-01', '2018-02-28', 'buyhold'),
]


def main() -> int:
    out = '/tmp/cross_year'
    os.makedirs(out, exist_ok=True)
    fails, no_data = [], []
    for mkt, start, end, strat in YEAR_CROSS_CASES:
        tag = f'{mkt}/{strat}/{start}~{end}'
        print(f'\n===== [跨年] {tag} =====', flush=True)
        keep = os.path.join(out, mkt)
        os.makedirs(keep, exist_ok=True)
        try:
            nat = run_native(mkt, strat, '1d', start, end, 1_000_000, keep)
            sn = nat.summary or {}
            eq = nat.equity_df
            # 跨年数据连续性核验：native 权益曲线日期须横跨年界（12月与1月都有行）
            span_note = ''
            if eq is not None and not eq.empty and 'date' in eq.columns:
                d = eq['date'].astype(str)
                has_dec = any(x[5:7] == '12' for x in d)
                has_jan = any(x[5:7] == '01' for x in d)
                span_note = f'equity跨年={has_dec and has_jan}({len(eq)}行)'
                if not (has_dec and has_jan):
                    fails.append(tag + '/数据未跨年')
            print(f"  native: trades={sn.get('trades_count')} "
                  f"ret={sn.get('total_return')}% {span_note}")
        except Exception as e:
            fails.append(tag + '/native')
            print(f'  [FAIL-native] {str(e)[:150]}')
            continue
        try:
            vnd = run_bt(mkt, strat, '1d', start, end, 1_000_000)
            sv = vnd.summary or {}
            cmp = compare(nat, vnd)
            gap = None
            if sn.get('total_return') is not None and sv.get('total_return') is not None:
                gap = round((sv['total_return'] - sn['total_return']) * 100, 2)
            v = cmp.get('verdict')
            print(f"  bt: trades={sv.get('trades_count')} ret={sv.get('total_return')}% "
                  f"gap={gap}bp verdict={v}")
            if v == 'MISMATCH':
                fails.append(tag + '/mismatch')
            elif v == 'NO_TRADES':
                no_data.append(mkt)
        except Exception as e:
            msg = str(e)
            if '无数据' in msg:
                no_data.append(mkt)
                print(f'  [bt 能力边界] {msg[:100]}')
            else:
                fails.append(tag + '/bt-error')
                print(f'  [bt-error→FAIL] {msg[:150]}')
    print(f'\n===== 跨年矩阵: {len(YEAR_CROSS_CASES) - len(fails)}/{len(YEAR_CROSS_CASES)} '
          f'pass | fails={fails or "无"} | bt无数据能力边界={no_data or "无"} =====')
    return 1 if fails else 0


if __name__ == '__main__':
    sys.exit(main())
