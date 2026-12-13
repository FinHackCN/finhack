# -*- coding: utf-8 -*-
"""DuckDB 适配器的查询：SQL 只执行一次、ISNULL 改写正确、select_one 返回一行字典
（B95 / B98 / B100，2026-12-13 对比实测后修）。

修之前：
- select / select_to_list 在「每一行」的循环里又执行了一遍整句 SQL 来取列名——5,370 行的截面查询
  要 4.95 秒（SQLite 适配器 12 毫秒），框架里 DB.select_to_list 有 28 个调用点；
- 含 ISNULL 的 SQL 用字符串替换改写：ISNULL(x) 变成「x IS NOT NULL」语法合法、答案相反；语句里另有
  右括号（如 IN (…)）时括号不配对，语法错误被吞成空结果；
- select_one 返回一行 DataFrame，而调用方（finhack check 的 default_check）全按字典用 result.get('cnt')，
  在 DuckDB 库上记录数 / 日期范围全部静默拿不到。

修之后：一次 execute，列名从 description 取；ISNULL 按括号配对改写（与 SQLite 适配器同一语义）；
select_one 返回 dict 或 None，与 SQLite 适配器一致。不联网、不碰任何生产库。"""
import os
import time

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
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    DB.safe_to_sql(pd.DataFrame({'ts_code': ['a', 'b', 'c', None], 'close': [1.0, None, 3.0, 2.0],
                                 'remark': ['ISNULL(x)', '', None, 'r']}),
                    'n', 'tushare', index=False, if_exists='append')
    yield str(path)
    for name in list(DbAdapterFactory._adapters):
        ad = DbAdapterFactory._adapters.pop(name)
        try:
            ad.close()
        except Exception:
            pass
    DB._adapters.clear()


class _CountingConn:
    """包一层真实连接，数 execute 被调了几次。"""

    def __init__(self, real):
        self.real = real
        self.executes = 0

    def execute(self, sql, *args, **kwargs):
        self.executes += 1
        return self.real.execute(sql, *args, **kwargs)

    def close(self):
        self.executes += 0
        self.real.close()
        self.real = None

    def __getattr__(self, name):
        return getattr(self.real, name)


@pytest.fixture
def counted(duck, monkeypatch):
    """让适配器每次拿到的都是同一个被计数的连接（查询只读，复用连接无副作用）。"""
    import duckdb as _duckdb
    from finhack.library.db_adpter.duckdb_adapter import DuckDBAdapter

    conns = []

    def _connect(self, read_only=False):
        if not conns or conns[0].real is None:
            conns.append(_CountingConn(_duckdb.connect(duck)))
        return conns[-1]

    monkeypatch.setattr(DuckDBAdapter, '_connect', _connect)
    yield conns


def _count(sql):
    rows = DB.select_to_list(sql, 'tushare')
    assert len(rows) == 1 and list(rows[0]) == ['n'], rows
    return rows[0]['n']


class TestSingleExecution:
    def test_select_to_list_runs_the_sql_once(self, duck, counted):
        rows = DB.select_to_list("SELECT ts_code, close FROM n WHERE close IS NOT NULL ORDER BY close", 'tushare')
        assert rows == [{'ts_code': 'a', 'close': 1.0}, {'ts_code': None, 'close': 2.0},
                        {'ts_code': 'c', 'close': 3.0}]
        assert counted and counted[0].executes == 1          # 修之前 = 行数 + 1

    def test_select_runs_the_sql_once(self, duck, counted):
        assert len(DB.select('SELECT * FROM n', 'tushare')) == 4
        assert counted[0].executes == 1

    def test_a_full_market_day_comes_back_in_under_a_second(self, duck):
        import numpy as np
        rng = np.random.default_rng(3)
        n = 5370
        DB.safe_to_sql(pd.DataFrame({'ts_code': [f'{i:06d}.SZ' for i in range(n)], 'close': rng.uniform(1, 99, n),
                                     'trade_date': ['20241231'] * n}),
                       'big', 'tushare', index=False, if_exists='append')
        t = time.perf_counter()
        rows = DB.select_to_list("SELECT ts_code, close FROM big WHERE trade_date = '20241231'", 'tushare')
        took = time.perf_counter() - t
        assert len(rows) == n and rows[0]['ts_code'] == '000000.SZ'
        assert took < 1, f'取 5,370 行用了 {took:.2f} 秒（修之前约 5 秒）'

    def test_rows_are_dicts_with_the_aliases_as_keys(self, duck):
        rows = DB.select_to_list("SELECT close AS c, ts_code AS code FROM n WHERE close = 1.0", 'tushare')
        assert rows == [{'c': 1.0, 'code': 'a'}]


class TestIsnull:
    @pytest.mark.parametrize('sql, expected', [
        ("SELECT count(*) AS n FROM n WHERE ISNULL(close)", 1),
        ("SELECT count(*) AS n FROM n WHERE isnull(close)", 1),
        ("SELECT count(*) AS n FROM n WHERE ISNULL(ts_code)", 1),
        ("SELECT count(*) AS n FROM n WHERE NOT ISNULL(close)", 3),
        ("SELECT count(*) AS n FROM n WHERE not ISNULL(close)", 3),
        ("SELECT count(*) AS n FROM n WHERE n.close IS NOT NULL AND NOT ISNULL(n.remark)", 2),   # a、b 两行
        ("SELECT count(*) AS n FROM n WHERE ISNULL(close) AND ts_code IN ('b', 'c')", 1),
        ("SELECT count(*) AS n FROM n WHERE ISNULL(close) OR ts_code IN ('b', 'c')", 2),
        ("SELECT count(*) AS n FROM n WHERE ts_code IN ('a', 'b') AND NOT ISNULL(close)", 1),
        ("SELECT count(*) AS n FROM n WHERE NOT ISNULL(COALESCE(close, 0) - 1)", 4),   # COALESCE 之后没有空值
        ("SELECT count(*) AS n FROM n WHERE NOT ISNULL(close + 1)", 3),
        ("SELECT count(*) AS n FROM n WHERE ISNULL(close) IS TRUE", 1),
        ("SELECT count(*) AS n FROM n WHERE remark = 'ISNULL(x)'", 1),        # 字符串里的不改
        ("SELECT count(*) AS n FROM n WHERE remark = 'NOT ISNULL(close)'", 0),
        ("SELECT count(*) AS n FROM n WHERE close IS NULL", 1),                 # 标准写法原样可用
        ("SELECT count(*) AS n FROM n WHERE close ISNULL", 1),                  # 后缀写法 DuckDB 本来就支持，不动它
    ])
    def test_rewrite_keeps_the_meaning(self, duck, sql, expected):
        assert _count(sql) == expected, sql

    def test_select_to_df_and_exec_sql_use_the_same_rewrite(self, duck):
        df = DB.select_to_df("SELECT ts_code FROM n WHERE ISNULL(close)", 'tushare')
        assert df['ts_code'].tolist() == ['b']
        DB.exec("UPDATE n SET close = 0 WHERE ISNULL(close)", 'tushare')
        assert _count("SELECT count(*) AS n FROM n WHERE ISNULL(close)") == 0
        assert _count("SELECT count(*) AS n FROM n WHERE close = 0 AND ts_code = 'b'") == 1

    def test_same_answer_as_the_sqlite_adapter(self, tmp_path, monkeypatch, duck):
        cfg = tmp_path / 'config'
        sq = tmp_path / 't.sqlite'
        text = (cfg / 'db.conf').read_text(encoding='utf-8') + f'\n[sq]\ntype=sqlite\ndb=tushare\npath={sq}\n'
        (cfg / 'db.conf').write_text(text, encoding='utf-8')
        DbAdapterFactory._adapters.pop('sq', None)
        DB.safe_to_sql(pd.DataFrame({'ts_code': ['a', 'b', 'c', None], 'close': [1.0, None, 3.0, 2.0]}),
                      'n', 'sq', index=False, if_exists='append')
        for sql in ["SELECT count(*) AS n FROM n WHERE ISNULL(close)",
                    "SELECT count(*) AS n FROM n WHERE NOT ISNULL(close)",
                    "SELECT count(*) AS n FROM n WHERE ISNULL(close) AND ts_code IN ('b', 'c')",
                    "SELECT count(*) AS n FROM n WHERE NOT ISNULL(COALESCE(close, 0) - 1)"]:
            assert _count(sql) == DB.select_to_list(sql, 'sq')[0]['n'], sql


class TestRewriteItself:
    """直接看改写函数的输出：字符串字面量里的 ISNULL 原样保留，括号按配对处理。"""

    @pytest.mark.parametrize('sql, expected', [
        ("where ISNULL(a)", "where (a) IS NULL"),
        ("WHERE not ISNULL(a) and b = 1", "WHERE (a) IS NOT NULL and b = 1"),
        ("WHERE ISNULL(a) AND c IN ('x', ')')", "WHERE (a) IS NULL AND c IN ('x', ')')"),
        ("WHERE ISNULL(f(a, b))", "WHERE (f(a, b)) IS NULL"),
        ("WHERE remark = 'NOT ISNULL(a)' AND ISNULL(a)", "WHERE remark = 'NOT ISNULL(a)' AND (a) IS NULL"),
        ("WHERE a IS NOT NULL AND b ISNULL", "WHERE a IS NOT NULL AND b ISNULL"),
        ("WHERE a_isnull_flag = 1", "WHERE a_isnull_flag = 1"),            # 列名里含 isnull 不算
        ("WHERE a NOT ISNULL", "WHERE a NOT ISNULL"),                       # 不是函数调用，原样保留
    ])
    def test_output(self, sql, expected):
        from finhack.library.db_adpter.duckdb_adapter import DuckDBAdapter
        assert DuckDBAdapter._adapt_sql_for_duckdb(sql) == expected

    def test_sql_without_isnull_is_returned_untouched(self):
        from finhack.library.db_adpter.duckdb_adapter import DuckDBAdapter
        sql = "SELECT `a`, b FROM t WHERE c = 'x'"
        assert DuckDBAdapter._adapt_sql_for_duckdb(sql) is sql


class TestSelectOne:
    def test_returns_a_dict_like_the_sqlite_adapter(self, duck):
        adapter = DbAdapterFactory.get_adapter('tushare')
        assert adapter.select_one('SELECT count(*) AS n, max(close) AS m FROM n') == {'n': 4, 'm': 3.0}
        assert adapter.select_one('SELECT ts_code FROM n ORDER BY close') == {'ts_code': 'a'}        # NULL 排在最后
        assert adapter.select_one('SELECT ts_code FROM n ORDER BY close DESC') == {'ts_code': 'c'}

    def test_returns_none_when_there_is_no_row(self, duck):
        adapter = DbAdapterFactory.get_adapter('tushare')
        assert adapter.select_one("SELECT ts_code FROM n WHERE close = 99") is None
        assert DB.select_one("SELECT ts_code FROM n WHERE close = 99", 'tushare') is None

    def test_the_way_the_framework_uses_it(self, duck):
        """finhack check 的 default_check：result.get('cnt') / range_result.get('min_date')。"""
        assert DB.select_one('SELECT COUNT(*) AS cnt FROM n', 'tushare').get('cnt') == 4
        rng = DB.select_one('SELECT MIN(ts_code) AS min_date, MAX(ts_code) AS max_date FROM n WHERE close IS NOT NULL',
                            'tushare')
        assert rng and rng.get('min_date') == 'a' and rng.get('max_date') == 'c'

    def test_through_the_db_facade(self, duck):
        assert DB.select_one('SELECT close FROM n WHERE ts_code = %s' % "'c'", 'tushare') == {'close': 3.0}


class TestSelectToDf:
    def test_result_and_empty_result(self, duck):
        df = DB.select_to_df("SELECT ts_code, close FROM n ORDER BY close", 'tushare')
        assert list(df.columns) == ['ts_code', 'close'] and len(df) == 4
        assert str(df['close'].dtype) == 'float64'
        empty = DB.select_to_df("SELECT ts_code, close FROM n WHERE close = 99", 'tushare')
        assert empty.empty and list(empty.columns) == ['ts_code', 'close']
        assert DB.select_to_df('SELECT no_such_col FROM n', 'tushare').empty     # 出错仍是空表，不抛
