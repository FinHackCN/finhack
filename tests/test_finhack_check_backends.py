# -*- coding: utf-8 -*-
"""finhack check 的「数据库数据」一节在三种采集库后端上都能用（走查 B105，2026-12-14）。

修之前这一节只认 SQLite 文件：读 db.conf 的 path、os.path.exists、sqlite3.connect、sqlite_master、PRAGMA table_info——
采集库配成 MySQL / DuckDB 时直接报「数据库连接失败」，表清单为空；B105 修好的 select_one 根本走不到。
修之后按 db.conf 的 type 分流：MySQL 用框架的 DB 接口 SELECT 1 探活，DuckDB 的库文件不存在就按「不存在」报；
表清单与列名各走对应后端的 SQL / 适配器方法（新增 DB.get_table_columns）。

三种后端各建同样三张表、跑同一个检查，断言完全相同；MySQL 那份只在 127.0.0.1:3307 有测试容器时跑，否则 skip。
不联网、不碰生产。"""
import os
import re
import socket
import sqlite3
import uuid
from types import SimpleNamespace

import pandas as pd
import pytest

from finhack.library.db import DB  # noqa: E402
from finhack.library.db_adpter.adapter_factory import DbAdapterFactory  # noqa: E402

HOST, PORT, USER, PASSWORD = '127.0.0.1', 3307, 'root', 'finhack'
def _uniq(base: str) -> str:
    """每个进程一个库名（后缀 8 位十六进制）：两个 pytest 进程并发时不再对同一个测试库 DROP DATABASE。

    fulltest-m3 第二轮实测：全量与另一个测试进程同时跑，这里的固定库名被互相清掉，5 个 MySQL 用例假红。
    """
    return f'{base}_{uuid.uuid4().hex[:8]}'


SCHEMA, OTHER = _uniq('finhack_b105_check'), _uniq('finhack_b105_other')


def test_schema_names_are_unique_per_process():
    assert re.fullmatch(r'finhack_b105_check_[0-9a-f]{8}', SCHEMA) and re.fullmatch(r'finhack_b105_other_[0-9a-f]{8}', OTHER)
    assert SCHEMA != OTHER and _uniq('x') != _uniq('x')


def _mysql_reachable():
    try:
        with socket.create_connection((HOST, PORT), timeout=1.0):
            return True
    except OSError:
        return False


def _write_tables():
    DB.safe_to_sql(pd.DataFrame({'ts_code': ['000001.SZ', '000002.SZ', '600036.SH', '600519.SH', '300750.SZ'],
                                 'name': ['a', 'b', 'c', 'd', 'e'], 'list_date': ['19910403', '19910129', '20030409', '20010827', '20180611']}),
                    'astock_basic', 'tushare', index=False)
    cal = ['20240102', '20240103', '20240104', '20240105', '20240108', '20240109', '20240110', '20240111', '20240112', '20240115']
    DB.safe_to_sql(pd.DataFrame({'exchange': ['SSE'] * 10, 'cal_date': cal, 'is_open': [1] * 10}),
                   'astock_trade_cal', 'tushare', index=False)
    days = ['20240102', '20240103', '20240104', '20240105', '20240108', '20240109']
    df = pd.DataFrame([{'ts_code': c, 'trade_date': d, 'open': 10.0, 'high': 10.5, 'low': 9.8, 'close': 10.2, 'volume': 1000}
                       for c in ('000001.SZ', '600036.SH') for d in days])
    DB.safe_to_sql(df, 'astock_daily', 'tushare', index=False)


def _reset_caches():
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()


@pytest.fixture(params=['sqlite', 'duckdb', 'mysql'])
def backend(request, tmp_path, monkeypatch):
    kind = request.param
    cfg = tmp_path / 'config'
    cfg.mkdir()
    if kind == 'sqlite':
        path = tmp_path / 't.sqlite'
        sqlite3.connect(str(path)).close()                        # 库文件要先存在（检查器对不存在的文件报 not_found）
        text = f'[tushare]\ntype=sqlite\ndb=tushare\npath={path}\n'
    elif kind == 'duckdb':
        pytest.importorskip('duckdb', reason='DuckDB 是可选的采集库后端；未装则跳过')
        path = tmp_path / 't.duckdb'
        import duckdb
        duckdb.connect(str(path)).close()
        text = f'[tushare]\ntype=duckdb\ndb=tushare\npath={path}\n'
    else:
        pytest.importorskip('pymysql', reason='MySQL 是可选的采集库后端；未装则跳过')
        if os.environ.get('FINHACK_TEST_MYSQL') == '0' or not _mysql_reachable():
            pytest.skip('本机 127.0.0.1:3307 没有测试 MySQL（在仓库根目录运行 bash script/docker.sh 可建）')
        import pymysql
        root = pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, charset='utf8mb4', autocommit=True)
        with root.cursor() as c:
            for s in (SCHEMA, OTHER):
                c.execute(f'DROP DATABASE IF EXISTS {s}')
                c.execute(f'CREATE DATABASE {s} DEFAULT CHARACTER SET utf8mb4')
        root.close()
        text = (f'[tushare]\ntype=mysql\nhost={HOST}\nport={PORT}\nuser={USER}\npassword={PASSWORD}\n'
                f'db={SCHEMA}\ncharset=utf8mb4\n')
    (cfg / 'db.conf').write_text(text, encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    _reset_caches()
    _write_tables()
    yield kind
    _reset_caches()
    if kind == 'mysql':
        import pymysql
        root = pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, charset='utf8mb4', autocommit=True)
        with root.cursor() as c:
            for s in (SCHEMA, OTHER):
                c.execute(f'DROP DATABASE IF EXISTS {s}')
        root.close()


def _run_check():
    from finhack.check.default.default_check import DefaultCheck
    chk = DefaultCheck(SimpleNamespace())
    chk._check_database()
    return chk


class TestDatabaseSectionOnEveryBackend:
    def test_status_tables_and_counts(self, backend):
        chk = _run_check()
        rep = chk.report['data']
        assert rep['status'] == 'ok', rep
        assert rep['path']
        assert rep['statistics']['total_tables'] == 3, rep['statistics']
        assert rep['statistics']['total_records'] == 5 + 10 + 12
        assert rep['statistics']['tables_with_data'] == 3 and rep['statistics']['empty_tables'] == 0
        assert sorted(t['name'] for t in rep['tables']) == ['astock_basic', 'astock_daily', 'astock_trade_cal']

    def test_table_details_come_from_the_right_backend(self, backend):
        chk = _run_check()
        daily = chk.table_stats['astock_daily']
        assert daily['record_count'] == 12 and daily['columns'] == 7      # ts_code / trade_date / open / high / low / close / volume
        assert daily['date_field'] == 'trade_date' and daily['min_date'] == '20240102' and daily['max_date'] == '20240109'
        assert daily['status'] in ('ok', 'stale')                     # 2024 年的数据，按当天日期可能判「过期」
        cal = chk.table_stats['astock_trade_cal']
        assert cal['record_count'] == 10 and cal['columns'] == 3
        assert cal['date_field'] == 'cal_date' and cal['min_date'] == '20240102' and cal['max_date'] == '20240115'
        assert chk.table_stats['astock_basic']['columns'] == 3

    def test_market_level_dates_are_summed_up(self, backend):
        chk = _run_check()
        ms = chk.market_stats['cn_stock']['database']                 # astock_daily 按 KEY_TABLES 归到 cn_stock
        assert ms['records'] >= 12
        assert str(ms['max_date']) >= '20240109'

    def test_tables_that_were_never_collected_do_not_leave_error_logs(self, backend):
        """数据质量分析会查 astock_price_daily / astock_price_daily_basic 两张关键表的完整性；
        没采这两张表时原来直接发 SQL，每次体检日志里都多两条「no such table」的 ERROR。"""
        import finhack.library.log as Log
        msgs = []
        hid = Log.logger.add(lambda m: msgs.append(m.record['message']), level='ERROR')
        try:
            from finhack.check.default.default_check import DefaultCheck
            chk = DefaultCheck(SimpleNamespace())
            chk.table_stats = _run_check().table_stats
            chk._analyze_data_quality()
        finally:
            Log.logger.remove(hid)
        noise = [m for m in msgs if 'astock_price_daily' in m]
        assert noise == [], noise


class TestMissingDatabase:
    def test_duckdb_file_not_created_by_the_check(self, tmp_path, monkeypatch):
        pytest.importorskip('duckdb', reason='DuckDB 是可选的采集库后端；未装则跳过')
        cfg = tmp_path / 'config'
        cfg.mkdir()
        path = tmp_path / 'nope.duckdb'
        (cfg / 'db.conf').write_text(f'[tushare]\ntype=duckdb\ndb=tushare\npath={path}\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        _reset_caches()
        chk = _run_check()
        assert chk.report['data']['status'] == 'not_found'
        assert not path.exists(), '检查把不存在的 DuckDB 库文件建出来了'


class TestMysqlTableExistsLooksOnlyInTheConfiguredSchema:
    def test_same_name_in_another_schema_does_not_count(self, tmp_path, monkeypatch):
        pytest.importorskip('pymysql', reason='MySQL 是可选的采集库后端；未装则跳过')
        if os.environ.get('FINHACK_TEST_MYSQL') == '0' or not _mysql_reachable():
            pytest.skip('本机 127.0.0.1:3307 没有测试 MySQL（在仓库根目录运行 bash script/docker.sh 可建）')
        import pymysql
        from finhack.library.db_adpter.mysql_adapter import MySQLAdapter
        root = pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, charset='utf8mb4', autocommit=True)
        with root.cursor() as c:
            for s in (SCHEMA, OTHER):
                c.execute(f'DROP DATABASE IF EXISTS {s}')
                c.execute(f'CREATE DATABASE {s}')
            c.execute(f'CREATE TABLE {OTHER}.only_there (id INT)')
            c.execute(f'CREATE TABLE {SCHEMA}.mine (id INT)')
        try:
            cfg = tmp_path / 'config'
            cfg.mkdir()
            (cfg / 'db.conf').write_text(
                f'[tushare]\ntype=mysql\nhost={HOST}\nport={PORT}\nuser={USER}\npassword={PASSWORD}\n'
                f'db={SCHEMA}\ncharset=utf8mb4\n', encoding='utf-8')
            monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
            _reset_caches()
            adapter = DbAdapterFactory.get_adapter('tushare')
            assert isinstance(adapter, MySQLAdapter)
            assert adapter.table_exists('mine') is True
            assert adapter.table_exists('only_there') is False, '别的库里的同名表也算存在（缺 table_schema 条件）'
            assert DB.table_exists('only_there', 'tushare') is False
        finally:
            _reset_caches()
            with root.cursor() as c:
                for s in (SCHEMA, OTHER):
                    c.execute(f'DROP DATABASE IF EXISTS {s}')
            root.close()
