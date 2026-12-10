#!/usr/bin/env python
"""
「自己写适配器 + 直接写库」最小示例（无需任何 token / 网络，可直接运行）

    python examples/write_db_from_free_source.py            # 在临时目录里演示，跑完即清
    python examples/write_db_from_free_source.py -p ~/my_project   # 写进指定项目的库

自己接一个数据源只需要三步：
    1. 写一个继承 BaseCollector 的类，在 run() 里取数；
    2. 把行情整理成 canonical 8 列：time, code, open, high, low, close, volume, amount
       （volume = 最小交易单位的数量，amount = 计价货币金额）；
    3. 交给基类落盘——write_kline 写成 CSV，或 write_db 写进项目库。
交出去之后口径、时区、校验、幂等、原子写都由基类负责；两条路最后都汇到同一套文件，
后续的因子 / 回测流程完全一样。

写库这条路要变成文件再被下游使用，用框架自带的导出器即可（它按 tushare 的表名与列名读）：
    finhack collector save --vendor=tushare
"""
import os
import shutil
import sys
import tempfile

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from finhack.collector.baseCollector import BaseCollector          # noqa: E402


def fetch_my_data(code, start, end):
    """取数：换成你自己的接口（HTTP / 本地文件 / 另一个 SDK……）。这里用合成数据，保证示例能离线跑通。

    返回 DataFrame，需含 canonical 8 列。时间可以是纯日期（日线会被重新刻成该市场的约定时刻）。
    """
    days = pd.date_range(start, end, freq='B')[:5]                  # 工作日，最多 5 根
    price = [10.0 + i for i in range(len(days))]
    return pd.DataFrame({'time': days.strftime('%Y-%m-%d'), 'code': code,
                         'open': price, 'high': [p + 0.2 for p in price], 'low': [p - 0.2 for p in price],
                         'close': price, 'volume': [10000.0] * len(days),         # 股
                         'amount': [10000.0 * p for p in price]})                  # 元


class MySourceCollector(BaseCollector):
    """最小适配器：只负责取数，落盘交给基类。output 决定日线写文件还是写库。"""

    def __init__(self, output='files', **kw):
        super().__init__(source='my_source', **kw)
        self.output = output

    def run(self):
        self.write_list('cn_stock', pd.DataFrame({'code': ['600000.SH'], 'name': ['示例股票']}))
        df = fetch_my_data('600000.SH', '2024-01-02', '2024-01-10')
        if self.output == 'db':
            self.write_db(df)                                        # → 项目库的 astock_price_daily（tushare 口径）
        else:
            self.write_kline('cn_stock', '1d', df)                   # → data/market/kline/codebased/cn_stock/1d/2024/600000.SH.csv
            self.build_cache()
        return self.collect()


def _make_temp_project():
    """示例用：用框架自己的命令新建一个完整的临时项目（与真实用户 `finhack project create` 完全一致）。
    新项目自带 data/config/db.conf（行情库 = 项目内的 DuckDB 单文件）与 ts.conf，不用手写任何配置。"""
    import subprocess
    from finhack.collector.baseCollector import BaseCollector
    proj = tempfile.mkdtemp(prefix='finhack_write_db_demo_') + '/proj'      # create 要求目标目录不存在
    cp = subprocess.run([BaseCollector._finhack_executable(), 'project', 'create', '-p', proj],
                        capture_output=True, text=True, timeout=120)
    if cp.returncode != 0 or not os.path.exists(os.path.join(proj, '.proj')):
        raise RuntimeError(f'新建临时项目失败：\n{cp.stdout[-400:]}\n{cp.stderr[-400:]}')
    return proj


def main(argv):
    proj = argv[argv.index('-p') + 1] if '-p' in argv else _make_temp_project()
    tmp = '-p' not in argv
    os.environ['FINHACK_CONFIG_DIR'] = os.path.join(proj, 'data', 'config') + os.sep   # 让框架读这个项目的配置
    try:
        ok_files = MySourceCollector('files', project_path=proj).run()
        ok_db = MySourceCollector('db', project_path=proj).run()
        csv_path = os.path.join(proj, 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', '2024', '600000.SH.csv')
        print(f'\n文件路径: {"✓" if ok_files and os.path.exists(csv_path) else "✗"}  {csv_path}')
        print('写库路径:  ' + ('✓' if ok_db else '✗') + '  表 astock_price_daily（vol=手、amount=千元）')
        if ok_db:
            from finhack.library.db import DB
            n = DB.select_to_df('SELECT COUNT(*) AS n FROM astock_price_daily', 'tushare')['n'].iloc[0]
            print(f'           库中 {n} 行；导出成文件:  cd {proj} && finhack collector save --vendor=tushare')
        return 0 if ok_files and ok_db else 1
    finally:
        if tmp:
            shutil.rmtree(proj, ignore_errors=True)
            print('(临时项目已清理；指定 -p <项目目录> 可保留结果)')


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
