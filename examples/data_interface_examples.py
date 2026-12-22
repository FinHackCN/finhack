#!/usr/bin/env python3
"""统一数据接口（finhack.library.data.DataInterface）使用示例——在一个真实项目里读行情 / 列表 / 复权因子 / 交易日历 / 因子 / 缓存统计。

    python examples/data_interface_examples.py                 # 在项目目录下执行（先 finhack demo init 放进演示数据）
    python examples/data_interface_examples.py -p ~/fh_demo    # 或用 -p 指定项目

项目里没有行情时本脚本会提示怎么做（finhack demo init / collector run），不会带着空数据跑完。
接口契约与三条读取路径（codebased CSV / 年份 parquet / timebased merged）见 docs/数据源接入规范.md 与 docs/架构与扩展.md。
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('-p', '--project', default=os.getcwd(), help='项目路径（默认当前目录）')
    a = ap.parse_args()
    proj = os.path.abspath(a.project)
    if not os.path.isfile(os.path.join(proj, '.proj')):
        sys.exit(f'{proj} 不是 finhack 项目：先 finhack project create -p {proj}，再 finhack demo init -p {proj} 放进演示数据')
    os.chdir(proj)
    sys.path.insert(0, proj)
    sys.path.insert(0, os.path.join(proj, 'data', 'cache'))      # runtime 包（项目常量）由 finhack 命令生成
    from finhack.library.data import get_data_interface
    di = get_data_interface(proj)

    codes = di.get_stock_list('cn_stock')
    print(f'[1] 股票列表 {len(codes)} 只（列：{", ".join(codes.columns[:6])}…）')
    if codes.empty:
        sys.exit('项目里没有股票列表 / 行情：先 finhack demo init（仓库自带演示数据包）或 finhack collector run --vendor=akshare limit=50')

    sample = codes['code'].iloc[0]
    k = di.get_klines(sample, market='cn_stock', freq='1d', start_date='2024-01-01', end_date='2024-03-31')
    print(f'[2] {sample} 2024Q1 日线：{len(k)} 行，列：{list(k.columns)[:8]}')
    print(k.tail(3).to_string())

    k2 = di.get_klines(['600036.SH', '000001.SZ'], market='cn_stock', freq='1d', start_date='2025-01-01', end_date='2025-01-31',
                       fields=['open', 'high', 'low', 'close', 'volume'])
    print(f'[3] 多只标的一段日线：{k2.shape}，标的 {sorted(set(k2.index.get_level_values("code"))) if hasattr(k2.index, "levels") and "code" in getattr(k2.index, "names", []) else ""}')

    adj = di.get_adj_factors('cn_stock', codes=['600036.SH'])
    print(f'[4] 复权因子：{len(adj)} 行（列：{list(adj.columns)}）')

    cal = di.get_trading_calendar('cn_stock', start_date='2024-01-01', end_date='2024-01-31')
    print(f'[5] 2024-01 交易日历：{len(cal)} 行')

    stats = di.get_cache_stats()
    print(f'[6] 缓存统计：{stats}')

    # 因子（需要先 finhack factor init / factor run；没有也不报错，只是为空）
    try:
        from finhack.factor.default.factorManager import factorManager
        names = factorManager.list_factors(market='cn_stock', freq='1d')
        print(f'[7] 因子库里 {len(names)} 个因子（如 {names[:3]}）；读一段：finhack factor show --factor={names[0] if names else "alpha101_001"}')
    except Exception as e:  # noqa: BLE001
        print(f'[7] 因子库读取失败（项目还没做 factor init？）：{e}')
    print('\n更多：docs/数据源接入规范.md（文件契约）、docs/架构与扩展.md（取数 API）、docs/命令行参考.md（factor / trader 命令）。')


if __name__ == '__main__':
    main()
