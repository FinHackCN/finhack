# -*- coding: utf-8 -*-
"""MySQL 适配器的 select_one 返回一行字典（B105，2026-12-14）。

修之前：MySQL 适配器的 select_one 返回「一行的 DataFrame」或空 DataFrame，而 SQLite / DuckDB 适配器返回
dict 或 None。调用方都按字典用——finhack check 的 default_check 写的是 result.get('cnt')、
range_result.get('min_date')；db_analyzer 的 DatabaseAnalyzer 写的是 result['count']。把采集库配成 MySQL 时，
记录数 / 日期范围要么静默取不到，要么在 try 里抛异常被咽掉；DatabaseAnalyzer 的表分析直接拿到 Series。

修之后：select_one 返回第一行的字典，没有行返回 None，出错记 ERROR 返回 None（与 SQLite / DuckDB 适配器一致）；
只取第一行、不把整个结果集读进内存；用完关连接。

两层测试：
  - 假连接的单测（不联网，CI 里也跑）：换掉 MySQLAdapter.get_connection，看返回值、取行次数、连接是否关闭；
  - 真 MySQL 的集成（本机 127.0.0.1:3307 有测试容器才跑，否则整段 skip）：建表写入 BIGINT / DOUBLE / VARCHAR /
    DATE / DECIMAL / NULL 各类型，经适配器、DB 门面、DatabaseAnalyzer 三条路核对取回的值。
不碰任何生产库。"""
import os
import socket
from datetime import date
from decimal import Decimal

import pytest

pytest.importorskip('pymysql', reason='MySQL 是可选的采集库后端；未装 pymysql 则整文件跳过')

from finhack.library.db import DB  # noqa: E402
from finhack.library.db_adpter.adapter_factory import DbAdapterFactory  # noqa: E402
from finhack.library.db_adpter.mysql_adapter import MySQLAdapter  # noqa: E402

MYSQL_CFG = ('[tushare]\ntype=mysql\nhost=127.0.0.1\nport=3307\nuser=root\npassword=finhack\n'
             'db=finhack\ncharset=utf8mb4\n')


# ---------------------------------------------------------------------------
# 假连接：只认 select_one 用到的那几个方法
# ---------------------------------------------------------------------------

class _FakeCursor:
    def __init__(self, handler):
        self.handler = handler          # handler(sql) -> [row dict, ...]
        self.executed = []
        self.fetched_all = 0
        self.fetched_one = 0
        self.closed = False

    def execute(self, sql):
        self.executed.append(sql)
        rows = self.handler(sql)
        if isinstance(rows, Exception):
            raise rows
        self._rows = rows

    def fetchone(self):
        self.fetched_one += 1
        return self._rows[0] if self._rows else None

    def fetchall(self):
        self.fetched_all += 1
        return list(self._rows)

    def close(self):
        self.closed = True


class _FakeDb:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True

    def commit(self):
        pass


@pytest.fixture
def fake(monkeypatch, tmp_path):
    """换掉 MySQLAdapter.get_connection：每次调用给同一个假连接与假游标。

    用法：fake.rows = [...] 或 fake.handler = lambda sql: [...]。
    """
    holder = type('Holder', (), {})()
    holder.rows = []
    holder.handler = lambda sql: holder.rows
    holder.db = _FakeDb()
    holder.cursor = _FakeCursor(lambda sql: holder.handler(sql))
    holder.connections = 0

    def _get_connection(self):
        holder.connections += 1
        return holder.db, holder.cursor
    monkeypatch.setattr(MySQLAdapter, 'get_connection', _get_connection)

    cfg = tmp_path / 'config'
    cfg.mkdir()
    (cfg / 'db.conf').write_text(MYSQL_CFG, encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    yield holder
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()


class TestSelectOneWithAFakeConnection:
    def test_returns_the_first_row_as_a_dict(self, fake):
        fake.rows = [{'cnt': 7, 'm': 2.5}]
        result = MySQLAdapter({}).select_one('SELECT COUNT(*) AS cnt, MAX(px) AS m FROM n')
        assert isinstance(result, dict) and result == {'cnt': 7, 'm': 2.5}

    def test_only_the_first_row_is_taken(self, fake):
        fake.rows = [{'id': 1, 'ts_code': 'a'}, {'id': 2, 'ts_code': 'b'}]
        assert MySQLAdapter({}).select_one('SELECT id, ts_code FROM n ORDER BY id') == {'id': 1, 'ts_code': 'a'}

    def test_none_when_there_is_no_row(self, fake):
        fake.rows = []
        assert MySQLAdapter({}).select_one("SELECT id FROM n WHERE id = 99") is None
        assert DB.select_one("SELECT id FROM n WHERE id = 99", 'tushare') is None

    def test_takes_one_row_and_never_the_whole_result(self, fake):
        fake.rows = [{'id': i} for i in range(5000)]
        assert MySQLAdapter({}).select_one('SELECT id FROM big') == {'id': 0}
        assert fake.cursor.fetched_one == 1
        assert fake.cursor.fetched_all == 0, '整表读进内存了（修之前经 select_to_df 全量取回）'

    def test_the_way_the_framework_uses_it(self, fake):
        """finhack check 的 default_check：result.get('cnt') / rng.get('min_date')。"""
        fake.handler = lambda sql: ([{'cnt': 123}] if 'COUNT(*)' in sql.upper() else
                                    [{'min_date': '20100104', 'max_date': '20241231'}])
        assert DB.select_one('SELECT COUNT(*) as cnt FROM astock_basic', 'tushare').get('cnt') == 123
        rng = DB.select_one('SELECT MIN(cal_date) as min_date, MAX(cal_date) as max_date '
                            'FROM astock_trade_cal WHERE is_open=1', 'tushare')
        assert rng and rng.get('min_date') == '20100104' and rng.get('max_date') == '20241231'

    def test_sql_error_gives_none_logs_it_and_closes_the_connection(self, fake):
        import finhack.library.log as Log
        msgs = []
        hid = Log.logger.add(lambda m: msgs.append((m.record['level'].name, m.record['message'])), level='DEBUG')
        try:
            fake.handler = lambda sql: Exception("(1054, \"Unknown column 'nope' in 'field list'\")")
            assert DB.select_one('SELECT nope FROM n', 'tushare') is None
        finally:
            Log.logger.remove(hid)
        assert any(lvl == 'ERROR' and 'nope' in msg for lvl, msg in msgs), msgs
        assert fake.db.closed and fake.cursor.closed

    def test_connection_is_closed_after_a_successful_query(self, fake):
        fake.rows = [{'cnt': 1}]
        MySQLAdapter({}).select_one('SELECT COUNT(*) AS cnt FROM n')
        assert fake.db.closed and fake.cursor.closed

    def test_connection_failure_gives_none_without_a_crash(self, fake, monkeypatch):
        """连不上库：get_connection 外面的 dbMonitor 抛出来，select_one 这一层给 None（与 select_* 一族一致）。"""
        def _boom(self):
            raise Exception("(2003, \"Can't connect to MySQL server on '127.0.0.1'\")")
        monkeypatch.setattr(MySQLAdapter, 'get_connection', _boom)
        monkeypatch.setattr('finhack.library.monitor.time.sleep', lambda s: None)   # 重试之间的等待不在测试里真等
        assert MySQLAdapter({}).select_one('SELECT 1') is None


class TestDatabaseAnalyzerWithMysql:
    """db_analyzer.DatabaseAnalyzer 直接用适配器的 select_one，按字典取值。"""

    def _env(self, fake):
        def handler(sql):
            s = sql.upper()
            if s.startswith('SHOW COLUMNS'):
                return [{'Field': 'id'}, {'Field': 'ts_code'}, {'Field': 'trade_date'}]
            if 'INFORMATION_SCHEMA.TABLES' in s:
                return [{'size': 1048576}]
            if 'COUNT(DISTINCT TS_CODE)' in s:
                return [{'count': 3}]
            if 'COUNT(DISTINCT TRADE_DATE)' in s:
                return [{'count': 4}]
            if 'COUNT(*)' in s:
                return [{'count': 12}]
            raise AssertionError('没想到的 SQL: ' + sql)
        fake.handler = handler

    def test_get_table_info_counts_are_ints(self, fake):
        from finhack.library.db_analyzer import DatabaseAnalyzer
        self._env(fake)
        info = DatabaseAnalyzer('tushare').get_table_info('n')
        assert info['row_count'] == 12 and isinstance(info['row_count'], int)
        assert info['unique_ts_code'] == 3 and info['unique_trade_date'] == 4
        assert info['has_ts_code'] and info['has_trade_date']
        assert info['columns'] == ['id', 'ts_code', 'trade_date']

    def test_table_size_in_bytes(self, fake):
        from finhack.library.db_analyzer import DatabaseAnalyzer
        self._env(fake)
        assert DatabaseAnalyzer('tushare').get_table_size_bytes('n') == 1048576


# ---------------------------------------------------------------------------
# 真 MySQL：本机 127.0.0.1:3307 的测试容器（在仓库根目录运行 bash script/docker.sh），不在就整段跳过
# ---------------------------------------------------------------------------

HOST, PORT, USER, PASSWORD = '127.0.0.1', 3307, 'root', 'finhack'
SCHEMA = 'finhack_b105_test'


def _reachable():
    try:
        with socket.create_connection((HOST, PORT), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.fixture
def mysql_db(tmp_path, monkeypatch):
    if os.environ.get('FINHACK_TEST_MYSQL') == '0' or not _reachable():
        pytest.skip('本机 127.0.0.1:3307 没有测试 MySQL（在仓库根目录运行 bash script/docker.sh 可建）；假连接那部分不依赖它')
    import pymysql
    root = pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, charset='utf8mb4', autocommit=True)
    with root.cursor() as c:
        c.execute(f'DROP DATABASE IF EXISTS {SCHEMA}')
        c.execute(f'CREATE DATABASE {SCHEMA} DEFAULT CHARACTER SET utf8mb4')
    root.close()
    cfg = tmp_path / 'config'
    cfg.mkdir()
    (cfg / 'db.conf').write_text(
        f'[tushare]\ntype=mysql\nhost={HOST}\nport={PORT}\nuser={USER}\npassword={PASSWORD}\n'
        f'db={SCHEMA}\ncharset=utf8mb4\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    adapter = DbAdapterFactory.get_adapter('tushare')
    assert isinstance(adapter, MySQLAdapter)
    adapter.exec_sql(
        'CREATE TABLE n (id BIGINT NOT NULL, ts_code VARCHAR(16), trade_date VARCHAR(8), px DOUBLE, '
        'qty DECIMAL(10,2), d DATE, note TEXT, PRIMARY KEY (id))')
    adapter.exec_sql(
        "INSERT INTO n VALUES "
        "(1,'000001.SZ','20240102',10.5,100,'2024-01-02','a'),"
        "(2,'000001.SZ','20240103',NULL,NULL,NULL,NULL),"
        "(3,'600036.SH','20240102',30.25,300.5,'2024-01-02','c'),"
        "(4,'600036.SH','20240103',31,100,'2024-01-03','d'),"
        "(5,NULL,'20240104',1,1,NULL,'e')")
    yield adapter
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    root = pymysql.connect(host=HOST, port=PORT, user=USER, password=PASSWORD, charset='utf8mb4', autocommit=True)
    with root.cursor() as c:
        c.execute(f'DROP DATABASE IF EXISTS {SCHEMA}')
    root.close()


class TestSelectOneOnRealMysql:
    def test_count_and_date_range(self, mysql_db):
        assert DB.select_one('SELECT COUNT(*) AS cnt FROM n', 'tushare') == {'cnt': 5}
        rng = DB.select_one('SELECT MIN(trade_date) AS min_date, MAX(trade_date) AS max_date, '
                            'COUNT(DISTINCT trade_date) AS days FROM n', 'tushare')
        assert rng == {'min_date': '20240102', 'max_date': '20240104', 'days': 3}

    def test_null_aggregate_and_missing_row(self, mysql_db):
        assert DB.select_one('SELECT MAX(px) AS m FROM n WHERE id > 99', 'tushare') == {'m': None}
        assert DB.select_one('SELECT ts_code FROM n WHERE id = 99', 'tushare') is None

    def test_column_types_come_back_as_python_values(self, mysql_db):
        row = DB.select_one('SELECT px, qty, d, ts_code FROM n WHERE id = 3', 'tushare')
        assert row == {'px': 30.25, 'qty': Decimal('300.50'), 'd': date(2024, 1, 2), 'ts_code': '600036.SH'}
        assert DB.select_one('SELECT px, qty, d, ts_code FROM n WHERE id = 2', 'tushare') == {
            'px': None, 'qty': None, 'd': None, 'ts_code': '000001.SZ'}

    def test_first_row_of_a_big_table(self, mysql_db):
        """两万行的表上取第一行：不必把整张表读进内存（这里只核对取回的值是对的）。"""
        mysql_db.exec_sql('CREATE TABLE big (id BIGINT NOT NULL, PRIMARY KEY (id))')
        digits = ' UNION ALL '.join(f'SELECT {i} AS x' for i in range(28))
        mysql_db.exec_sql(f'INSERT INTO big (id) SELECT a.x + b.x * 28 + c.x * 784 + 1 FROM ({digits}) a, '
                          f'({digits}) b, ({digits}) c')          # 28 × 28 × 28 = 21,952 行，不依赖递归 CTE 的深度上限
        assert DB.select_one('SELECT COUNT(*) AS cnt FROM big', 'tushare') == {'cnt': 21952}
        assert DB.select_one('SELECT id FROM big ORDER BY id', 'tushare') == {'id': 1}

    def test_sql_error_gives_none_on_real_mysql(self, mysql_db):
        assert DB.select_one('SELECT no_such_col FROM n', 'tushare') is None
        assert DB.select_one('SELECT COUNT(*) AS cnt FROM no_such_table', 'tushare') is None

    def test_db_analyzer_on_real_mysql(self, mysql_db):
        from finhack.library.db_analyzer import DatabaseAnalyzer
        an = DatabaseAnalyzer('tushare')
        assert 'n' in an.get_all_tables()
        info = an.get_table_info('n')
        assert info['row_count'] == 5 and info['unique_ts_code'] == 2 and info['unique_trade_date'] == 3
        assert info['has_ts_code'] and info['has_trade_date'] and not info.get('error')
        assert isinstance(info['size_bytes'], int) and info['size_bytes'] >= 0
        assert an.get_table_columns('n') == ['id', 'ts_code', 'trade_date', 'px', 'qty', 'd', 'note']


class TestSelectFamilyOnRealMysql:
    """同一张表上另外三个读方法顺手核对：类型、空值、空结果、出错。"""

    def test_select_to_list_and_select(self, mysql_db):
        rows = DB.select_to_list('SELECT id, ts_code, px FROM n ORDER BY id', 'tushare')
        assert [r['id'] for r in rows] == [1, 2, 3, 4, 5]
        assert rows[1] == {'id': 2, 'ts_code': '000001.SZ', 'px': None}
        assert DB.select('SELECT id FROM n WHERE id > 99', 'tushare') == []

    def test_select_to_df(self, mysql_db):
        import math
        df = DB.select_to_df('SELECT id, px, d FROM n ORDER BY id', 'tushare')
        assert list(df.columns) == ['id', 'px', 'd'] and len(df) == 5
        assert df['px'].tolist()[0] == 10.5 and math.isnan(df['px'].tolist()[1]) and df['px'].tolist()[2] == 30.25
        assert [r['id'] for r in DB.select('SELECT id FROM n ORDER BY id', 'tushare')] == [1, 2, 3, 4, 5]
        assert DB.select('SELECT id FROM n WHERE id > 99', 'tushare') == []
        empty = DB.select_to_df('SELECT id FROM n WHERE id > 99', 'tushare')
        assert empty.empty and list(empty.columns) == ['id']
        assert DB.select_to_df('SELECT no_such_col FROM n', 'tushare').empty       # 出错仍是空表，不抛
