# -*- coding: utf-8 -*-
"""走查 B72（2026-12-13）：tushare 导出器把库里的复权因子表 SELECT * 原样导出，同一 (ts_code, trade_date) 的重复行会原样带进 CSV
——生产库 cn_stock 因子表有 11,009 个重复 (code, date)（值都相同，集中在 2026-10-28、2025-09-18 两天）；
另一条写因子表的路径 baseCollector.write_adj 是按 (code, date) 去重的，两条路径不一致。

期望：导出时 (ts_code, trade_date, adj_factor) 完全相同的重复行只留一行；同一天因子取值不一致的（两个口径打架）
原样保留并告警——不替用户决定留哪个。库本身不动（导出器只读库）。"""
import os
from types import SimpleNamespace

import pandas as pd
import pytest

pytest.importorskip('duckdb', reason='临时项目用 DuckDB 当采集库；未装则整文件跳过')

ROWS = [
    ('000001.SZ', '20240102', 1.0),
    ('000001.SZ', '20240103', 1.0), ('000001.SZ', '20240103', 1.0),        # 完全重复
    ('000001.SZ', '20240104', 1.05), ('000001.SZ', '20240104', 1.1),        # 同一天两个取值（冲突）
    ('600519.SH', '20240102', 2.0), ('600519.SH', '20240102', 2.0),
    ('600519.SH', '20240103', 2.1),
]
CSV_REL = os.path.join('data', 'market', 'reference', 'cn_stock', 'cn_stock_adj.csv')


@pytest.fixture
def project(tmp_path, monkeypatch):
    """临时项目：采集库是 DuckDB，配置经 FINHACK_CONFIG_DIR 指过去；DATA_DIR 指到项目的 data/。"""
    a = tmp_path / 'p'
    (a / 'data' / 'config').mkdir(parents=True)
    (a / 'data' / 'db').mkdir()
    duck = a / 'data' / 'db' / 'tushare.duckdb'
    (a / 'data' / 'config' / 'db.conf').write_text(f'[tushare]\ntype=duckdb\ndb=tushare\npath={duck}\n', encoding='utf-8')
    (a / 'data' / 'config' / 'ts.conf').write_text('[default]\ndb=tushare\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(a / 'data' / 'config') + os.sep)
    import finhack.collector.tushare.save as save_mod
    monkeypatch.setattr(save_mod, 'DATA_DIR', os.path.join(str(a), 'data'))
    from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
    yield SimpleNamespace(a=str(a), duck=str(duck))
    for name in ('tushare', 'default'):
        ad = DbAdapterFactory._adapters.pop(name, None)          # 适配器是类级缓存，别漏给后面的测试
        if ad is not None:
            try:
                ad.close()
            except Exception:
                pass


def _export(p, rows):
    import duckdb
    con = duckdb.connect(p.duck)
    con.execute('CREATE OR REPLACE TABLE astock_price_adj_factor(ts_code VARCHAR, trade_date VARCHAR, adj_factor DOUBLE)')
    con.executemany('INSERT INTO astock_price_adj_factor VALUES (?,?,?)', rows)
    n_db = con.execute('SELECT COUNT(*) FROM astock_price_adj_factor').fetchone()[0]
    con.close()
    from finhack.collector.tushare.save import TushareSaver
    saver = TushareSaver()
    saver.adj_tables_map = {'astock_price_adj_factor': {'output_path': 'market/reference/cn_stock/cn_stock_adj.csv'}}   # 只导这一张
    assert saver.save_adj_factors_to_csv()
    df = pd.read_csv(os.path.join(p.a, CSV_REL), dtype={'code': str, 'date': str})
    return df, n_db


class TestAdjExportDedup:
    def test_identical_duplicate_rows_are_collapsed(self, project):
        df, n_db = _export(project, ROWS)
        assert n_db == 8
        assert len(df) == 6, df.to_dict('records')              # 8 → 6：两处完全重复各去一行；冲突的两行都留
        assert not df.duplicated(['code', 'date', 'adj_factor']).any()
        assert sorted(df[(df['code'] == '600519.SH') & (df['date'] == '20240102')]['adj_factor']) == [2.0]

    def test_conflicting_values_are_kept_and_reported(self, project):
        from loguru import logger
        msgs = []
        hid = logger.add(msgs.append, level='WARNING')
        try:
            df, _ = _export(project, ROWS)
        finally:
            logger.remove(hid)
        x = sorted(df[(df['code'] == '000001.SZ') & (df['date'] == '20240104')]['adj_factor'])
        assert x == [1.05, 1.1]                                # 同一天两个取值：不擅自丢
        assert any('astock_price_adj_factor' in str(m) and '取值不一致' in str(m) and '1' in str(m) for m in msgs), msgs

    def test_table_without_duplicates_is_untouched(self, project):
        rows = [('000001.SZ', '20240102', 1.0), ('600519.SH', '20240102', 2.0), ('600519.SH', '20240103', 2.1)]
        df, n_db = _export(project, rows)
        assert n_db == len(df) == 3
        assert sorted(map(tuple, df[['code', 'date', 'adj_factor']].itertuples(index=False, name=None))) == sorted(rows)

    def test_export_does_not_modify_the_table(self, project):
        import duckdb
        _df, _ = _export(project, ROWS)
        con = duckdb.connect(project.duck, read_only=True)
        try:
            n = con.execute('SELECT COUNT(*) FROM astock_price_adj_factor').fetchone()[0]
        finally:
            con.close()
        assert n == 8                                           # 导出器只读库：重复行还在库里
