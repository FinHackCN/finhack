# -*- coding: utf-8 -*-
"""DuckDB 适配器的写入走原生批量（B88 / B96 / B97 / B100，2026-12-13 对比实测后修）。

修之前 safe_to_sql 把 DataFrame 交给 pandas 的 to_sql，而 pandas 对非 SQLAlchemy 连接走的是
SQLite 兜底路径：用 executemany 逐行写、DuckDB 每行自动提交一次刷盘——全市场一个交易日的日线
5,370 行要 30～46 秒（SQLite 0.8 秒）。顺带的问题：按 SQLite 方言建表，float64 / int64 都成了
4 字节（价格 40.8 读回 40.79999923706055，int64 里出现超过 21.47 亿的值整批报错、前面的行已经落库）；
NaN 写成 0、None 写成空串、还原地改了调用方传入的 DataFrame；表已存在时返回的是 pandas 的 -1 / -2。

修之后：DataFrame 注册成视图后 INSERT … SELECT，列类型由数据决定（float64 → DOUBLE、int64 → BIGINT），
整批一个事务，缺失写 NULL（与 SQLite 适配器一致），不动调用方的 DataFrame，返回写入的行数。
不联网、不碰任何生产库。"""
import datetime
import os
import time

import numpy as np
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
    yield str(path)
    for name in list(DbAdapterFactory._adapters):
        ad = DbAdapterFactory._adapters.pop(name)
        try:
            ad.close()
        except Exception:
            pass
    DB._adapters.clear()


def _connect(path):
    import duckdb
    return duckdb.connect(path, read_only=True)


def _column_types(path, table):
    con = _connect(path)
    try:
        return dict(con.execute(
            "SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = ? ORDER BY column_index",
            [table]).fetchall())
    finally:
        con.close()


def _rows(path, sql):
    con = _connect(path)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def _market_day(n=5370, seed=7):
    """全市场一个交易日的日线形状：5,370 行 × 11 列，数值列里带缺失。"""
    rng = np.random.default_rng(seed)
    close = rng.uniform(2, 400, n).round(2)
    df = pd.DataFrame({
        'ts_code': [f'{600000 + i:06d}.SH' for i in range(n)],
        'trade_date': ['20241231'] * n,
        'open': (close * 1.01).round(2),
        'high': (close * 1.03).round(2),
        'low': (close * 0.98).round(2),
        'close': close,
        'pre_close': (close * 0.99).round(2),
        'change': (close * 0.01).round(4),
        'pct_chg': np.round(rng.normal(0, 2, n), 6),
        'vol': rng.integers(1_000, 500_000_000, n).astype('int64'),
        'amount': rng.uniform(1e4, 5e9, n).round(3),
    })
    df.loc[df.index[:37], 'change'] = np.nan          # 停牌等原因缺失
    return df


class TestSpeed:
    def test_writes_a_full_market_day_in_under_five_seconds(self, duck):
        df = _market_day()
        t = time.perf_counter()
        n = DB.safe_to_sql(df, 'astock_daily', 'tushare', index=False, if_exists='append', chunksize=5000)
        took = time.perf_counter() - t
        assert n == len(df)
        assert _rows(duck, 'SELECT count(*) FROM astock_daily')[0][0] == len(df)
        assert took < 5, f'写一批全市场日线用了 {took:.1f} 秒（修之前 30 秒以上）'

    def test_second_day_costs_the_same_not_more(self, duck):
        first, second = _market_day(2000, 1), _market_day(2000, 2)
        assert DB.safe_to_sql(first, 'd', 'tushare', index=False, if_exists='append') == 2000
        t = time.perf_counter()
        assert DB.safe_to_sql(second, 'd', 'tushare', index=False, if_exists='append') == 2000
        assert time.perf_counter() - t < 5


class TestTypes:
    def _frame(self):
        return pd.DataFrame({
            'price': [11.7, 40.8, np.nan],
            'big': [1, 2 ** 53 + 1, 2 ** 40],                 # int64，超过 4 字节
            'i32': pd.array([1, 2, 3], dtype='int32'),
            'f32': pd.array([0.5, 1.5, 2.5], dtype='float32'),
            'flag': [True, False, True],
            'ts': pd.to_datetime(['2024-01-02 09:30:00', '2024-01-02 09:31:00', '2024-01-02 09:32:00']),
            'day': [datetime.date(2024, 1, 2), datetime.date(2024, 1, 3), None],
            'name': ['平安银行', None, '万 科Ａ'],
            'i_na': pd.array([1, None, 3], dtype='Int64'),
        })

    def test_column_types_follow_the_frame(self, duck):
        DB.safe_to_sql(self._frame(), 't', 'tushare', index=False, if_exists='append')
        assert _column_types(duck, 't') == {
            'price': 'DOUBLE', 'big': 'BIGINT', 'i32': 'INTEGER', 'f32': 'FLOAT', 'flag': 'BOOLEAN',
            'ts': 'TIMESTAMP_NS', 'day': 'DATE', 'name': 'VARCHAR', 'i_na': 'BIGINT'}

    def test_floats_come_back_bitwise_equal(self, duck):
        DB.safe_to_sql(self._frame(), 't', 'tushare', index=False, if_exists='append')
        back = _rows(duck, 'SELECT price, f32 FROM t ORDER BY big')      # 按 big 排：1、2**40、2**53+1
        assert back[0][0] == 11.7 and back[2][0] == 40.8      # 修之前是 11.699999809265137 / 40.79999923706055
        assert back[0][1] == np.float32(0.5) and type(back[0][1]).__name__ == 'float'
        assert back[1][0] is None                               # NaN 存成 NULL

    def test_int64_above_2_pow_31_is_stored_exactly(self, duck):
        DB.safe_to_sql(self._frame(), 't', 'tushare', index=False, if_exists='append')
        big = [r[0] for r in _rows(duck, 'SELECT big FROM t ORDER BY big')]
        assert big == [1, 2 ** 40, 2 ** 53 + 1]

    def test_missing_values_are_null_not_zero_or_blank(self, duck):
        DB.safe_to_sql(self._frame(), 't', 'tushare', index=False, if_exists='append')
        rows = _rows(duck, 'SELECT price, name, day, i_na FROM t ORDER BY big')   # big：1、2**40、2**53+1
        assert rows[0] == (11.7, '平安银行', datetime.date(2024, 1, 2), 1)
        assert rows[1] == (None, '万 科Ａ', None, 3)                               # NaN / None → NULL，不再变成 0 / 空串
        assert rows[2] == (40.8, None, datetime.date(2024, 1, 3), None)            # 可空整数列的 <NA> → NULL

    def test_caller_dataframe_is_left_alone(self, duck):
        df = self._frame()
        before = df.copy(deep=True)
        DB.safe_to_sql(df, 't', 'tushare', index=False, if_exists='append')
        pd.testing.assert_frame_equal(df, before)
        assert str(df['price'].dtype) == 'float64' and str(df['name'].dtype) == 'object'

    def test_types_hold_when_appending_to_an_existing_table(self, duck):
        DB.safe_to_sql(pd.DataFrame({'close': [1.5]}), 'p', 'tushare', index=False, if_exists='append')
        DB.safe_to_sql(pd.DataFrame({'close': [40.8, np.nan]}), 'p', 'tushare', index=False, if_exists='append')
        assert _column_types(duck, 'p') == {'close': 'DOUBLE'}
        assert [r[0] for r in _rows(duck, 'SELECT close FROM p')] == [1.5, 40.8, None]


class TestReturnValue:
    def test_safe_to_sql_returns_the_row_count_for_new_and_existing_tables(self, duck):
        df = pd.DataFrame({'a': [1.0, 2.0]})
        assert DB.safe_to_sql(df, 'r', 'tushare', index=False, if_exists='append') == 2
        assert DB.safe_to_sql(df, 'r', 'tushare', index=False, if_exists='append') == 2   # 修之前 -1 / -2
        assert DB.safe_to_sql(df, 'r', 'tushare', index=False, if_exists='replace') == 2
        assert _rows(duck, 'SELECT count(*) FROM r')[0][0] == 2

    def test_to_sql_returns_the_row_count(self, duck):
        adapter = DbAdapterFactory.get_adapter('tushare')
        df = pd.DataFrame({'a': [1.0, 2.0]})
        assert adapter.to_sql(df, 'via_to_sql', if_exists='append') == 2
        assert adapter.to_sql(df, 'via_to_sql', if_exists='append') == 2
        assert _column_types(duck, 'via_to_sql') == {'a': 'DOUBLE'}   # 不再是清一色 VARCHAR

    def test_empty_frame_writes_nothing_and_returns_zero(self, duck):
        assert DB.safe_to_sql(pd.DataFrame(), 'e', 'tushare', index=False) == 0
        assert not DB.table_exists('e', 'tushare')


class TestIfExists:
    def test_replace_drops_the_old_table(self, duck):
        DB.safe_to_sql(pd.DataFrame({'a': [1], 'b': ['x']}), 'x', 'tushare', index=False, if_exists='append')
        DB.safe_to_sql(pd.DataFrame({'a': [9.5], 'c': ['y']}), 'x', 'tushare', index=False, if_exists='replace')
        assert _column_types(duck, 'x') == {'a': 'DOUBLE', 'c': 'VARCHAR'}
        assert _rows(duck, 'SELECT * FROM x') == [(9.5, 'y')]

    def test_fail_raises_when_the_table_exists(self, duck):
        df = pd.DataFrame({'a': [1]})
        DB.safe_to_sql(df, 'f', 'tushare', index=False, if_exists='fail')
        with pytest.raises(ValueError, match='already exists'):
            DB.get_adapter('tushare').safe_to_sql(df, 'f', index=False, if_exists='fail')
        assert _rows(duck, 'SELECT count(*) FROM f')[0][0] == 1

    def test_unknown_if_exists_is_rejected(self, duck):
        with pytest.raises(ValueError, match='if_exists'):
            DB.get_adapter('tushare').safe_to_sql(pd.DataFrame({'a': [1]}), 'u', index=False, if_exists='upsert')


class TestSchema:
    def test_missing_columns_are_added_on_append(self, duck):
        DB.safe_to_sql(pd.DataFrame({'ts_code': ['a'], 'close': [1.0]}), 's', 'tushare', index=False, if_exists='append')
        DB.safe_to_sql(pd.DataFrame({'ts_code': ['b'], 'close': [2.0], 'vol': [100], 'owner': ['z']}), 's', 'tushare',
                       index=False, if_exists='append')
        assert _column_types(duck, 's') == {'ts_code': 'VARCHAR', 'close': 'DOUBLE', 'vol': 'BIGINT', 'owner': 'VARCHAR'}
        assert _rows(duck, 'SELECT ts_code, vol, owner FROM s ORDER BY ts_code') == [('a', None, None), ('b', 100, 'z')]

    def test_columns_line_up_by_name_not_by_position(self, duck):
        DB.safe_to_sql(pd.DataFrame({'close': [1.0], 'ts_code': ['a']}), 's', 'tushare', index=False, if_exists='append')
        DB.safe_to_sql(pd.DataFrame({'ts_code': ['b'], 'close': [2.0]}), 's', 'tushare', index=False, if_exists='append')
        assert _rows(duck, 'SELECT ts_code, close FROM s ORDER BY ts_code') == [('a', 1.0), ('b', 2.0)]

    def test_names_with_upper_case_and_chinese_survive(self, duck):
        df = pd.DataFrame({'Big列': [1], 'a b': ['x']})
        DB.safe_to_sql(df, 'T_Mixed', 'tushare', index=False, if_exists='append')
        assert list(_column_types(duck, 'T_Mixed')) == ['Big列', 'a b']
        assert DB.select_to_list('SELECT "a b" AS v, "Big列" AS n FROM T_Mixed', 'tushare') == [{'v': 'x', 'n': 1}]

    def test_index_is_not_written_unless_asked(self, duck):
        df = pd.DataFrame({'a': [1, 2]}, index=[7, 8])
        DB.safe_to_sql(df, 'noi', 'tushare', index=False, if_exists='append')
        assert list(_column_types(duck, 'noi')) == ['a']
        DB.safe_to_sql(df, 'yesi', 'tushare', index=True, if_exists='append')
        assert list(_column_types(duck, 'yesi')) == ['index', 'a']
        assert _rows(duck, 'SELECT "index", a FROM yesi ORDER BY a') == [(7, 1), (8, 2)]

    def test_pandas_only_kwargs_are_accepted(self, duck):
        df = pd.DataFrame({'a': [1.0, 2.0]})
        n = DB.safe_to_sql(df, 'k', 'tushare', index=False, if_exists='append', chunksize=1, method='multi')
        assert n == 2 and _rows(duck, 'SELECT count(*) FROM k')[0][0] == 2

    def test_dtype_argument_decides_new_column_types(self, duck):
        df = pd.DataFrame({'a': [1.25], 'b': ['2024-12-31']})
        DB.safe_to_sql(df, 'dt', 'tushare', index=False, if_exists='append', dtype={'a': 'FLOAT', 'b': 'DATE'})
        assert _column_types(duck, 'dt') == {'a': 'FLOAT', 'b': 'DATE'}
        assert _rows(duck, 'SELECT * FROM dt') == [(1.25, datetime.date(2024, 12, 31))]


class TestAtomicity:
    def test_a_failed_insert_leaves_no_partial_rows(self, duck):
        """表里的列是 4 字节 INTEGER，新数据里有一个值放不下：整批都不落库（修之前前面的行已经写进去了）。"""
        DB.exec('CREATE TABLE small (i INTEGER)', 'tushare')
        DB.exec('INSERT INTO small VALUES (1), (2)', 'tushare')
        df = pd.DataFrame({'i': [3, 4, 5, 2 ** 40]})
        with pytest.raises(Exception):
            DB.get_adapter('tushare').safe_to_sql(df, 'small', index=False, if_exists='append')
        assert [r[0] for r in _rows(duck, 'SELECT i FROM small ORDER BY i')] == [1, 2]
        assert not _rows(duck, "SELECT table_name FROM duckdb_tables() WHERE lower(table_name) LIKE '%fh_df_in%'")

    def test_the_temporary_view_is_gone_after_writing(self, duck):
        DB.safe_to_sql(pd.DataFrame({'a': [1]}), 'v', 'tushare', index=False, if_exists='append')
        con = _connect(duck)
        try:
            left = con.execute("SELECT count(*) FROM duckdb_views() WHERE lower(view_name) LIKE '%fh_df_in%'").fetchone()[0]
            assert left == 0
        finally:
            con.close()
