# -*- coding: utf-8 -*-
"""走查 B87（2026-12-13，净室端到端）：DuckDB 适配器补 get_table_columns，采集器在默认采集库上能建索引。

采集库可以用 DuckDB（12-13 之前新项目的默认；现在是 SQLite）。采集器每建完一张表都调 tsSHelper.setIndex，
它先问适配器「这张表有哪些字段」——MySQL / SQLite 适配器有 get_table_columns，DuckDB 适配器原来没有，
于是退回去执行 MySQL 方言的 `SHOW COLUMNS FROM 表`：DuckDB 报语法错误、字段列表为空，
「无法获取表 … 的字段信息，跳过创建索引」，一张表的索引都没建，还每次都记一条 ERROR（当时默认库就是它）。
这里用临时 DuckDB 文件走真实的适配器与真实的 setIndex；不联网、不碰任何生产库。"""
import os

import pandas as pd
import pytest

pytest.importorskip('duckdb', reason='DuckDB 是可选的采集库后端；未装则整文件跳过')

from finhack.library.db import DB  # noqa: E402
from finhack.library.db_adpter.adapter_factory import DbAdapterFactory  # noqa: E402


@pytest.fixture
def duck(tmp_path, monkeypatch):
    cfg = tmp_path / 'config'
    cfg.mkdir()
    path = tmp_path / 't.duckdb'
    (cfg / 'db.conf').write_text(f'[tushare]\ntype=duckdb\ndb=tushare\npath={path}\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    DbAdapterFactory._adapters.clear()          # 适配器有两处类级缓存，不清会拿到别的用例的库文件
    DB._adapters.clear()
    yield str(path)
    for name in list(DbAdapterFactory._adapters):
        ad = DbAdapterFactory._adapters.pop(name)
        try:
            ad.close()
        except Exception:
            pass
    DB._adapters.clear()


def _write(table, rows):
    df = pd.DataFrame(rows, columns=['close', 'trade_date', 'ts_code', 'remark'])
    assert DB.safe_to_sql(df, table, 'tushare', index=False, if_exists='append', chunksize=100) == len(df)


def _indexes(table):
    return DB.select_to_list(
        f"SELECT index_name FROM duckdb_indexes() WHERE table_name = '{table}'", 'tushare')


class TestGetTableColumns:
    def test_lists_columns_in_table_order(self, duck):
        _write('t_cols', [(10.0, '20241231', '000001.SZ', 'a')])
        adapter = DB.get_adapter('tushare')
        assert type(adapter).__name__ == 'DuckDBAdapter'
        assert list(adapter.get_table_columns('t_cols')) == ['close', 'trade_date', 'ts_code', 'remark']

    def test_missing_table_gives_an_empty_list(self, duck):
        assert DB.get_adapter('tushare').get_table_columns('no_such_table') == []

    def test_same_answer_as_the_other_two_adapters_give(self, duck):
        """三个适配器同名方法给出的都是「列名、按建表顺序」——setIndex 只认这个形状。"""
        _write('t_shape', [(10.0, '20241231', '000001.SZ', 'a')])
        cols = DB.get_adapter('tushare').get_table_columns('t_shape')
        assert cols == ['close', 'trade_date', 'ts_code', 'remark'] and all(isinstance(c, str) for c in cols)


class TestCollectorSetIndex:
    def test_indexes_are_created_on_the_default_duckdb(self, duck):
        """按 README 新建的项目里采完一张表：ts_code / trade_date 两个索引要真的建出来。"""
        from finhack.collector.tushare.helper import tsSHelper
        _write('astock_price_daily', [(10.0, '20241231', '000001.SZ', 'a')])
        tsSHelper.setIndex('astock_price_daily', 'tushare')
        names = sorted(r['index_name'] for r in _indexes('astock_price_daily'))
        assert names == ['idx_astock_price_daily_trade_date', 'idx_astock_price_daily_ts_code']

    def test_rerunning_setIndex_is_harmless(self, duck):
        """采集每天都会跑：第二次起索引已存在，不能抛异常、也不能把已有索引弄坏。"""
        from finhack.collector.tushare.helper import tsSHelper
        _write('astock_price_daily', [(10.0, '20241231', '000001.SZ', 'a')])
        tsSHelper.setIndex('astock_price_daily', 'tushare')
        first = _indexes('astock_price_daily')
        tsSHelper.setIndex('astock_price_daily', 'tushare')      # 不抛异常
        assert _indexes('astock_price_daily') == first

    def test_fields_the_table_does_not_have_are_skipped(self, duck):
        from finhack.collector.tushare.helper import tsSHelper
        _write('astock_basic', [('x', '20240101', '000001.SZ', 'a')])
        tsSHelper.setIndex('astock_basic', 'tushare')
        names = sorted(r['index_name'] for r in _indexes('astock_basic'))
        assert names == ['idx_astock_basic_trade_date', 'idx_astock_basic_ts_code']   # 没有 end_date 这一列，不建
