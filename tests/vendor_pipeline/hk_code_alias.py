#!/usr/bin/env python3
"""hk_stock 1m codebased 代码格式统一：4 位代码 → 5 位标准代码符号链接。

背景：hk 1d 数据用 5 位（00005.HK），1m codebased 用 4 位（0005.HK）——
同市场双格式。本脚本幂等生成 5 位别名（符号链接指向 4 位文件），
使 00005.HK 查询在 1m 生效（与 1d 一致）。
"""
import os

BASE = ('/mnt/ssd2/finhack-dev/demo_project/data/market/kline/'
        'codebased/hk_stock/1m')

total = 0
for year in sorted(os.listdir(BASE)):
    ydir = os.path.join(BASE, year)
    if not os.path.isdir(ydir):
        continue
    for f in os.listdir(ydir):
        if not f.endswith('.csv') or len(f) != len('0000.HK.csv'):
            continue  # 只处理 4 位数字.HK.csv
        stem = f[:-4]  # e.g. 0005.HK
        num, suf = stem.split('.')
        if not num.isdigit() or suf != 'HK':
            continue
        std = f"{int(num):05d}.HK"  # 5 位标准
        if std == stem:
            continue
        src = os.path.join(ydir, f)
        dst = os.path.join(ydir, f'{std}.csv')
        if os.path.exists(dst):
            continue
        try:
            os.link(src, dst)  # 硬链接（挂载点禁 symlink 的替代；同 fs 零拷贝）
            total += 1
        except FileExistsError:
            pass
print(f'created {total} hardlinks')
