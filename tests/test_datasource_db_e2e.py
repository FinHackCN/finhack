# -*- coding: utf-8 -*-
"""「直接写库」路径端到端：免费源 → 项目库（DuckDB，tushare 口径表）→ 框架自带导出器 → CSV。

验证三条落地方式在数据上**等价**：同一批行情，走 write_db（库）再由 `collector save --vendor=tushare`
的 TushareSaver 导出，与直接走 write_kline（文件）得到的 codebased CSV 逐值一致——下游不必知道数据从哪来。
网络层用与 akshare 同构的假客户端顶替；数据库、导出器都是真实的。配置经 FINHACK_CONFIG_DIR 指向临时项目。
"""
import os
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

pytest.importorskip('akshare', reason='采集器顶层 import akshare；未装则整文件跳过')
pytest.importorskip('duckdb', reason='这个端到端用例用 DuckDB 当行情库；未装则整文件跳过')

from finhack.library import datasource_schema as ds
from finhack.library.db_adpter.adapter_factory import DbAdapterFactory

DAYS = ['2024-01-02', '2024-01-03', '2024-01-04']
CODES = ['600519', '000001']


class FakeAk:
    """与 akshare 三个接口同构的假客户端：成交量按「手」给、成交额 = 手×100×价。"""

    def __init__(self, days=DAYS):
        self.days, self.hist_calls = list(days), []

    def stock_info_a_code_name(self):
        return pd.DataFrame({'code': CODES, 'name': ['贵州茅台', '平安银行']})

    def tool_trade_date_hist_sina(self):
        return pd.DataFrame({'trade_date': pd.to_datetime(self.days).date})

    def stock_zh_a_hist(self, symbol, period='daily', start_date='', end_date='', adjust=''):
        self.hist_calls.append((symbol, adjust, start_date, end_date))
        if symbol not in CODES:
            return pd.DataFrame()
        j = CODES.index(symbol)
        rows = []
        for i, d in enumerate(self.days):
            if not (str(start_date) <= d.replace('-', '') <= str(end_date)):
                continue
            c = 100.0 + j * 10 + i
            lots = 1000.0 * (i + 1)
            price = c * (2.0 if adjust == 'hfq' else 1.0)
            rows.append((d, round(price * 1.01, 2), round(price, 2), round(price * 1.02, 2),
                         round(price * 0.98, 2), lots, lots * 100 * c))
        return pd.DataFrame(rows, columns=['日期', '开盘', '收盘', '最高', '最低', '成交量', '成交额'])


def _read(path):
    return pd.read_csv(path, header=None, names=ds.KLINE_COLUMNS, dtype={'code': str, 'time': str})


@pytest.fixture
def projects(tmp_path, monkeypatch):
    """两个临时项目共用同一假数据：A 走写库，B 走写文件。A 的 db.conf/ts.conf 指向临时 DuckDB。"""
    a, b = tmp_path / 'via_db', tmp_path / 'via_files'
    for p in (a, b):
        (p / 'data' / 'config').mkdir(parents=True)
    (a / 'data' / 'db').mkdir()
    duck = a / 'data' / 'db' / 'tushare.duckdb'
    (a / 'data' / 'config' / 'db.conf').write_text(
        f'[tushare]\ntype=duckdb\ndb=tushare\npath={duck}\n', encoding='utf-8')
    (a / 'data' / 'config' / 'ts.conf').write_text('[default]\ndb=tushare\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(a / 'data' / 'config') + os.sep)
    yield SimpleNamespace(a=str(a), b=str(b), duck=str(duck))
    for name in ('tushare', 'default'):
        ad = DbAdapterFactory._adapters.pop(name, None)          # 适配器是类级缓存，别漏给后面的测试
        if ad is not None:
            try:
                ad.close()
            except Exception:
                pass


def _run(project, client, **kw):
    from finhack.collector.akshare.akshare_collector import AkshareCollector
    c = AkshareCollector(project_path=project, client=client,
                         args=SimpleNamespace(start_date='20240101', end_date='20240131',
                                              request_interval=0, retry_waits='0', **kw))
    c.build_cache = lambda *a, **k: []
    assert c.run(), [r.errors for r in c.results if not r.ok]
    return c


class TestWriteDbRoundTrip:
    def test_db_holds_tushare_shaped_rows(self, projects):
        import duckdb
        _run(projects.a, FakeAk(), output='db')
        con = duckdb.connect(projects.duck, read_only=True)
        try:
            df = con.execute('SELECT * FROM astock_price_daily ORDER BY ts_code, trade_date').df()
        finally:
            con.close()
        assert list(df.columns) == ['ts_code', 'trade_date', 'open', 'high', 'low', 'close', 'vol', 'amount']
        assert len(df) == 6 and df['ts_code'].tolist() == ['000001.SZ'] * 3 + ['600519.SH'] * 3
        assert df['trade_date'].astype(str).tolist() == ['20240102', '20240103', '20240104'] * 2
        assert df['vol'].tolist() == [1000.0, 2000.0, 3000.0] * 2                   # 手（=假客户端给的量）
        # 千元：手 × 100 股 × 价 = 元，再 ÷1000。行序是 000001(110 元档) 在前、600519(100 元档) 在后
        np.testing.assert_allclose(df['amount'], df['vol'] * df['close'] / 10.0, rtol=1e-5)

    def test_resume_in_db_mode_reads_the_database(self, projects):
        ak = FakeAk()
        _run(projects.a, ak, output='db')
        n = len(ak.hist_calls)
        ak2 = FakeAk()                                               # 接口没有更新的数据
        c = _run(projects.a, ak2, output='db', with_adj=False)
        assert {h[2] for h in ak2.hist_calls if h[1] == ''} == {'20240105'}   # 从库中最大日的次日续抓
        import duckdb
        con = duckdb.connect(projects.duck, read_only=True)
        try:
            n_rows = con.execute('SELECT COUNT(*) FROM astock_price_daily').fetchone()[0]
        finally:
            con.close()
        assert n_rows == 6 and n > 0                                  # 不重复、不丢

    def test_exporter_output_matches_the_file_path(self, projects, monkeypatch):
        """同一个导出器 `collector save --vendor=tushare` 把库变成文件后，与直接写文件的产物逐值一致。"""
        _run(projects.a, FakeAk(), output='db')                       # A：库
        _run(projects.b, FakeAk(), output='files', with_adj=False)    # B：文件
        import finhack.collector.tushare.save as save_mod
        from finhack.collector.tushare.save import TushareSaver
        monkeypatch.setattr(save_mod, 'DATA_DIR', os.path.join(projects.a, 'data'))
        saver = TushareSaver()
        saver.start_year = 2024                                       # 只导出数据所在年份（默认从 1998 起逐年扫）
        assert saver.save_kline_to_csv()

        for code in ('600519.SH', '000001.SZ'):
            via_db = _read(os.path.join(projects.a, 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', '2024', f'{code}.csv'))
            via_files = _read(os.path.join(projects.b, 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', '2024', f'{code}.csv'))
            assert len(via_db) == len(via_files) == 3
            assert via_db['time'].tolist() == via_files['time'].tolist()      # 同为 09:30:00+08:00 刻
            for col in ('open', 'high', 'low', 'close', 'volume', 'amount'):
                np.testing.assert_allclose(via_db[col], via_files[col], rtol=1e-9, atol=1e-6,
                                           err_msg=f'{code}.{col} 两条路径不一致')

    def test_dry_run_touches_no_database(self, projects):
        _run(projects.a, FakeAk(), output='db', dry_run=True)
        import duckdb
        con = duckdb.connect(projects.duck, read_only=True)        # DuckDB 一连接就会建出空库文件
        try:
            tables = [r[0] for r in con.execute('SHOW TABLES').fetchall()]
        finally:
            con.close()
        assert 'astock_price_daily' not in tables                   # 但不该有任何表/行

    def test_bad_output_is_rejected_up_front(self, projects):
        from finhack.collector.akshare.akshare_collector import AkshareCollector
        with pytest.raises(ValueError, match='output 只能是'):
            AkshareCollector(project_path=projects.a, client=FakeAk(),
                             args=SimpleNamespace(output='parquet'))
