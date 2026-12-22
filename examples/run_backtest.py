#!/usr/bin/env python3
"""用 Python 跑一次回测（函数式 API）——与命令行 `finhack trader run --vendor=backtest …` 同一套参数、同一个退出码与输出。

    python examples/run_backtest.py                          # 在项目目录下：买入持有 2024 上半年
    python examples/run_backtest.py -p ~/fh_demo --strategy ma_cross --start 2024-01-02 --end 2025-12-31
    python examples/run_backtest.py --show                   # 顺带打印最近一次回测的绩效摘要（等价 finhack trader show）

项目里没有行情 / 基础字段时，命令会打印「缺什么、怎么办」并非零退出（见 docs/常见问题.md）。
其它可编程入口：F.compute_factors / F.analyze / F.train / F.run_pipeline（docs/架构与扩展.md §10）。
"""
import argparse
import glob
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('-p', '--project', default=os.getcwd(), help='项目路径（默认当前目录）')
    ap.add_argument('--strategy', default='buyhold', help='策略名（模板自带 buyhold / ma_cross / ml_topn）')
    ap.add_argument('--start', default='2024-01-02', help='开始日期 YYYY-MM-DD')
    ap.add_argument('--end', default='2024-06-28', help='结束日期 YYYY-MM-DD')
    ap.add_argument('--cash', type=float, default=1_000_000)
    ap.add_argument('--vendor', default='backtest', help='backtest（内置）或外部引擎 rqalpha / backtrader / zipline …')
    ap.add_argument('--show', action='store_true', help='跑完后再打印最近一次回测的绩效摘要')
    a = ap.parse_args()
    proj = os.path.abspath(a.project)
    if not os.path.isfile(os.path.join(proj, '.proj')):
        sys.exit(f'{proj} 不是 finhack 项目：先 finhack project create -p {proj}，再 finhack demo init -p {proj} 放进演示数据')
    os.chdir(proj)
    sys.path.insert(0, proj)
    sys.path.insert(0, os.path.join(proj, 'data', 'cache'))
    from finhack.api import functional as F
    print(f'回测 {a.strategy} {a.start} ~ {a.end}（vendor={a.vendor}，项目 {proj}）')
    F.backtest(strategy=a.strategy, market='cn_stock', freq='1d', start_date=a.start, end_date=a.end,
               cash=a.cash, project_path=proj, vendor=a.vendor)
    pkls = sorted(glob.glob(os.path.join(proj, 'data', 'backtest', '*_cn_stock_*.pkl')), key=os.path.getmtime)
    if pkls:
        latest = os.path.basename(pkls[-1])[:-4]
        print(f'最近一次回测结果：data/backtest/{latest}.pkl')
        if a.show:
            from finhack.core.command.finhack import main as cli_main
            old = sys.argv
            sys.argv = ['finhack', 'trader', 'show', f'--id={latest}', f'--project_path={proj}']
            try:
                cli_main()
            except SystemExit:
                pass
            finally:
                sys.argv = old
    else:
        print('没有找到回测结果文件（data/backtest/）：看上面的日志——多半是项目里没有行情或区间不在数据内。')


if __name__ == '__main__':
    main()
