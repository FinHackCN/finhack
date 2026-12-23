#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""按 docs/数据源接入规范.md 的校验器，逐文件验一个项目的 data/market（或 seed 包解压后的 data/market）：
K 线（各市场 codebased/1d 年目录）、品种列表、复权因子、交易日历。0 错误退出码 0，否则退出码 1 并列出前几条。

用法：python script/validate_market_data.py <data/market 目录或包含 data/market 的目录> [--freq 1d]
用途：自己采的 / 拷进来的行情放进项目后先验一遍；CI 的 seed-collect 工作流打包前也跑它。
"""
import glob
import os
import sys

import pandas as pd


def main(argv):
    root = argv[1] if len(argv) > 1 else os.path.join('.', 'data', 'market')
    freq = argv[argv.index('--freq') + 1] if '--freq' in argv else '1d'
    if os.path.isdir(os.path.join(root, 'data', 'market')):
        root = os.path.join(root, 'data', 'market')
    if not os.path.isdir(root):
        print(f'目录不存在：{root}')
        return 2
    from finhack.library import datasource_schema as D
    errors, n_files, n_rows, n_kline = [], 0, 0, 0
    kroot = os.path.join(root, 'kline', 'codebased')
    for market in sorted(os.listdir(kroot)) if os.path.isdir(kroot) else []:
        for path in sorted(glob.glob(os.path.join(kroot, market, freq, '*', '*.csv'))):
            df = D.read_kline_csv(path)
            r = D.validate_kline(df, market=market, freq=freq)
            n_files += 1
            n_kline += 1
            n_rows += len(df)
            if not r.ok:
                errors.append(f'{os.path.relpath(path, root)}: {r.errors[:3]}')
    ref = os.path.join(root, 'reference')
    checks = (('*_list.csv', D.validate_list), ('*_adj.csv', D.validate_adj), ('*_calendar.csv', D.validate_calendar))
    for pattern, fn in checks:
        for path in sorted(glob.glob(os.path.join(ref, '*', pattern))):
            try:
                df = pd.read_csv(path)
            except Exception as e:  # noqa: BLE001
                errors.append(f'{os.path.relpath(path, root)}: 读不出来 {e}')
                continue
            r = fn(df)
            n_files += 1
            if not r.ok:
                errors.append(f'{os.path.relpath(path, root)}: {r.errors[:3]}')
    if n_kline == 0:
        # 【2026-12-24】「0 个文件 0 行，错误 0」曾让 seed-collect 在一只都没采到的情况下判校验通过、继续打包。
        # 一个 K 线文件都没有 = 这个目录不能当行情用，是错误，不是「没错」。
        errors.append(f'没有任何 K 线文件（{os.path.relpath(kroot, root)}/<市场>/{freq}/<年>/*.csv 一个都没找到）——'
                      '先放行情：finhack demo init（演示数据包）或 finhack collector run（自己采）')
    print(f'{root}：K 线 {n_kline} 个文件 {n_rows} 行，参考表 {n_files - n_kline} 个文件，错误 {len(errors)}')
    for e in errors[:20]:
        print('  ' + e)
    return 1 if errors else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
