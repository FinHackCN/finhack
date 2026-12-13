# -*- coding: utf-8 -*-
"""数据库适配器的失败语义（B103，2026-12-13 对比实测后修）。

修之前（SQLite 与 DuckDB 适配器都一样）：
- DB.delete 只有「抛了异常」才算失败。而适配器的 exec_sql 外面套着 dbMonitor——SQL 执行出错时它记一条
  ERROR 就返回 None，不抛。于是「DELETE FROM 不存在的表」「DELETE 里列名写错」经 DB.delete 都返回 True：
  调用方（采集器的「先删当天再追加」）以为旧数据删掉了，照常追加，表里就是同一天两份。
- dbMonitor 把错误信息里带 exist / duplicate 字样的异常一律当成「已存在」，不记日志直接返回 False。
  「table does not exist」也含 exist——真正的错误被当成正常情况咽掉了，连日志都没有。
- SQLite 适配器的 select_to_df 先把每行转成字典再建 DataFrame：结果集里有同名列（自连接、SELECT a, a）时丢列。

修之后：适配器的 delete 执行成功才返回 True，DB.delete 据此判断；只有明确的「已存在 / 重复键」才算已存在，
其余错误记 ERROR 后按原语义返回默认值；select_to_df 直接按列建表，同名列都保留。
SQLite 是生产默认库，读路径的改动用「新旧输出逐值相等」兜底。不联网、不碰任何生产库。"""
import os
import sqlite3

import pandas as pd
import pytest

from finhack.library.db import DB
from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
import finhack.library.log as Log


@pytest.fixture(params=['sqlite', 'duckdb'])
def store(request, tmp_path, monkeypatch):
    if request.param == 'duckdb':
        pytest.importorskip('duckdb', reason='DuckDB 是可选的采集库后端；未装则跳过')
    cfg = tmp_path / 'config'
    cfg.mkdir()
    path = tmp_path / f't.{request.param}'
    (cfg / 'db.conf').write_text(f'[tushare]\ntype={request.param}\ndb=tushare\npath={path}\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    DB.safe_to_sql(pd.DataFrame({'ts_code': ['a', 'b'], 'trade_date': ['20250101', '20250102'], 'close': [1.0, 2.0]}),
                   'px', 'tushare', index=False, if_exists='append')
    yield request.param, str(path)
    for name in list(DbAdapterFactory._adapters):
        ad = DbAdapterFactory._adapters.pop(name)
        try:
            ad.close()
        except Exception:
            pass
    DB._adapters.clear()


@pytest.fixture
def logs():
    """收集适配器层打的日志（loguru）：返回 (级别, 文本) 列表。"""
    msgs = []
    hid = Log.logger.add(lambda m: msgs.append((m.record['level'].name, m.record['message'])), level='DEBUG')
    yield msgs
    Log.logger.remove(hid)


def _count(store):
    kind, path = store
    return DB.select_to_list('SELECT count(*) AS n FROM px', 'tushare')[0]['n']


class TestDeleteResult:
    def test_a_real_delete_returns_true_and_removes_the_rows(self, store):
        assert DB.delete("DELETE FROM px WHERE trade_date = '20250101'", 'tushare') is True
        assert _count(store) == 1

    def test_deleting_from_a_missing_table_counts_as_done(self, store, logs):
        """空库第一次采集：表还没建，「先删当天」没有旧数据可删——目的已达到，算成功（否则全量采集从第一天起就卡住）。"""
        assert DB.delete('DELETE FROM no_such_table_xyz', 'tushare') is True
        assert any(lvl == 'INFO' and 'no_such_table_xyz' in m and '不存在' in m for lvl, m in logs)

    def test_only_the_table_named_in_the_delete_counts(self, store):
        """报错里的表名必须就是 DELETE FROM 的那一张，别的一律不算删成功。"""
        DB.exec('CREATE TABLE other_tbl (a INTEGER)', 'tushare')
        with pytest.raises(Exception):
            DB.delete('DELETE FROM other_tbl WHERE no_such_col = 1', 'tushare', raise_on_fail=True)
        assert DB.delete('DELETE FROM other_tbl WHERE no_such_col = 1', 'tushare') is False

    def test_a_typo_in_the_column_is_not_reported_as_done(self, store):
        assert DB.delete("DELETE FROM px WHERE trade_dat = '20250101'", 'tushare') is False
        assert _count(store) == 2

    def test_adapter_delete_says_whether_it_ran(self, store):
        adapter = DbAdapterFactory.get_adapter('tushare')
        assert adapter.delete("DELETE FROM px WHERE close = 99") is True
        assert adapter.delete('DELETE FROM no_such_table_xyz') is False       # 修之前 True
        assert adapter.delete("DELETE FROM px WHERE no_such_col = 1") is False

    def test_raise_on_fail_still_raises(self, store):
        with pytest.raises(RuntimeError, match='没有执行'):
            DB.delete("DELETE FROM px WHERE trade_dat = '20250101'", 'tushare', raise_on_fail=True)
        assert _count(store) == 2


class TestAlreadyExistsMisjudgement:
    def test_does_not_exist_is_an_error_and_gets_logged(self, store, logs):
        adapter = DbAdapterFactory.get_adapter('tushare')
        assert adapter.exec_sql('DROP TABLE no_such_table_xyz') is None     # 修之前 False（被当成已存在）
        # 适配器里记了一条 ERROR 之后 dbMonitor 又记一条（原来 dbMonitor 把它当成已存在，只记 INFO）
        assert sum(1 for lvl, m in logs if lvl == 'ERROR' and 'no_such_table_xyz' in m) == 2
        assert not [m for lvl, m in logs if lvl == 'INFO' and 'no_such_table_xyz' in m]

    def test_a_real_already_exists_keeps_the_old_semantics(self, store, logs):
        """第二次建同名的表：dbMonitor 仍按「已存在」处理——返回 False、自己记 INFO（不重试、不再记 ERROR）。"""
        adapter = DbAdapterFactory.get_adapter('tushare')
        assert adapter.exec_sql('CREATE TABLE dup_name (a INTEGER)') is True
        assert adapter.exec_sql('CREATE TABLE dup_name (a INTEGER)') is False
        assert any(lvl == 'INFO' and 'already exists' in m and 'exec_sql' in m for lvl, m in logs)
        assert sum(1 for lvl, m in logs if lvl == 'ERROR' and '数据库操作失败' in m) == 0

    def test_create_index_twice_keeps_the_old_semantics(self, store, logs):
        adapter = DbAdapterFactory.get_adapter('tushare')
        assert adapter.exec_sql('CREATE INDEX idx_px_code ON px(ts_code)') is True
        assert adapter.exec_sql('CREATE INDEX idx_px_code ON px(ts_code)') is False
        assert any(lvl == 'INFO' and 'already exists' in m for lvl, m in logs)


class TestSqliteSelectToDf:
    @pytest.fixture
    def sq(self, tmp_path, monkeypatch):
        cfg = tmp_path / 'config'
        cfg.mkdir()
        path = tmp_path / 't.sqlite'
        (cfg / 'db.conf').write_text(f'[sq]\ntype=sqlite\ndb=tushare\npath={path}\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()
        con = sqlite3.connect(path)
        con.execute('CREATE TABLE p (ts_code TEXT, trade_date TEXT, close REAL, vol INTEGER, flag INT, day TEXT)')
        con.executemany('INSERT INTO p VALUES (?, ?, ?, ?, ?, ?)', [
            ('a', '20250102', 2.5, 100, 1, '2025-01-02'), ('b', '20250101', None, None, 0, None),
            ('c', '20250103', 4.0, 300, None, '2025-01-03'), ('a', '20250101', 1.0, 200, 1, '2025-01-01')])
        con.commit()
        con.close()
        yield 'sq'
        for name in list(DbAdapterFactory._adapters):
            DbAdapterFactory._adapters.pop(name)
        DB._adapters.clear()

    def test_duplicate_column_names_are_all_kept(self, sq):
        df = DB.select_to_df('SELECT close, close, vol FROM p ORDER BY vol', sq)
        assert list(df.columns) == ['close', 'close', 'vol']          # 修之前 ['close', 'vol']
        assert all(pd.isna(v) for v in df.iloc[0].tolist())                 # NULL → NaN（与原来一样）
        assert [v for v in df['vol'].tolist() if not pd.isna(v)] == [100, 200, 300]
        assert df.shape == (4, 3)

    def test_a_self_join_keeps_both_sides(self, sq):
        df = DB.select_to_df('SELECT x.ts_code, y.ts_code, y.close FROM p x JOIN p y ON x.ts_code = y.ts_code '
                             'WHERE x.vol IS NULL', sq)
        assert list(df.columns) == ['ts_code', 'ts_code', 'close']          # 修之前 ['ts_code', 'close']
        assert df.shape == (1, 3) and df.iloc[0][:2].tolist() == ['b', 'b'] and pd.isna(df.iloc[0].iloc[2])

    def test_ordinary_queries_give_what_the_old_code_gave(self, sq):
        """读路径换了写法，普通查询的列名、顺序、值、类型都要和原来（逐行转字典再建表）逐值相等。"""
        old = pd.DataFrame([{'ts_code': 'a', 'trade_date': '20250102', 'close': 2.5, 'vol': 100, 'flag': 1, 'day': '2025-01-02'}])
        new = DB.select_to_df('SELECT * FROM p WHERE vol IS NOT NULL AND vol <= 100', sq)
        pd.testing.assert_frame_equal(new, old)

        whole = DB.select_to_df('SELECT ts_code, close, vol, flag FROM p ORDER BY ts_code, trade_date', sq)
        assert list(whole.columns) == ['ts_code', 'close', 'vol', 'flag']
        assert [v for v in whole['close'].tolist() if not pd.isna(v)] == [1.0, 2.5, 4.0] and pd.isna(whole['close'].iloc[2])
        assert str(whole['close'].dtype) == 'float64' and whole['vol'].tolist()[:2] == [200, 100] and pd.isna(whole['vol'][2])
        assert whole['vol'].tolist()[3] == 300
        assert str(whole['flag'].dtype) == 'float64'                          # 有 NULL 的整数列仍是 float64（与原来一样）
        agg = DB.select_to_df('SELECT ts_code, count(*) AS n, avg(close) AS m FROM p GROUP BY ts_code ORDER BY ts_code', sq)
        assert agg['n'].tolist() == [2, 1, 1] and agg['m'].tolist()[0] == 1.75
        assert str(agg['n'].dtype).startswith('int')

    def test_no_rows_still_gives_an_empty_frame_without_columns(self, sq):
        df = DB.select_to_df('SELECT * FROM p WHERE vol = 999', sq)
        assert df.empty and list(df.columns) == []

    def test_an_error_still_gives_an_empty_frame(self, sq):
        assert DB.select_to_df('SELECT no_such_col FROM p', sq).empty
