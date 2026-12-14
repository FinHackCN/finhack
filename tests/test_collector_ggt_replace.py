# -*- coding: utf-8 -*-
"""走查 B85（2026-12-14）：ggt_top10（港股通十大成交股）与财务表的「先删再写」必须真的删、写后核对行数。

原来 ggt_top10 的循环只追加（唯一的删除在函数开头、失败也照常往下采）：重跑 / 检查点重置后同一天同一个市场两份；
财务表 delete_max_end_date_records 在 DB.delete 拿不到锁（只记 ERROR 不抛）时照样打印「已删除」返回 True，调用方接着把
这一期重采追加。现在都走 tsSHelper.deleteStrictly（删不掉就不写、不保存检查点），ggt_top10 写后核对行数。
临时 SQLite + 假接口 + 假锁，不碰生产库、不联网；fixture 复用 test_collector_delete_then_write。"""
import os

import pytest

import test_collector_delete_then_write as base
from test_collector_delete_then_write import D0, D1, FakePro, FlakyLock, _counts, _create, _no_sleep, _rows  # noqa: F401

project = base.project                      # noqa: F401 - pytest fixture
TABLE = 'astock_price_ggt_top10'


def _create_ggt(p, table, *days):
    """生产表形状：ts_code / trade_date / close / market_type（旧行的 market_type 为空）。"""
    import sqlite3
    con = sqlite3.connect(p.sq)
    con.execute(f'CREATE TABLE {table}(ts_code VARCHAR, trade_date VARCHAR, close REAL, market_type VARCHAR)')
    con.executemany(f'INSERT INTO {table} VALUES (?,?,?,?)', [(c, d, pr, None) for d in days for c, _, pr in base.ROWS])
    con.commit(); con.close()


def _create_fina(p, *days):
    import sqlite3
    con = sqlite3.connect(p.sq)
    con.execute('CREATE TABLE fina(ts_code VARCHAR, end_date VARCHAR, close REAL)')
    con.executemany('INSERT INTO fina VALUES (?,?,?)', [(c, d, pr) for d in days for c, _, pr in base.ROWS])
    con.commit(); con.close()


def _count(p, table):
    import sqlite3
    con = sqlite3.connect(p.sq)
    try:
        return con.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]
    finally:
        con.close()


def _end_dates(p):
    import sqlite3
    con = sqlite3.connect(p.sq)
    try:
        return con.execute('SELECT DISTINCT end_date FROM fina').fetchall()
    finally:
        con.close()


def _pro(fail_market=None):
    """每个市场类型各返回 3 行（market_type 列由采集器补）。"""
    class P(FakePro):
        def ggt_top10(self, trade_date=None, market_type=None):
            self.calls.append(('ggt_top10', trade_date, market_type))
            if market_type == fail_market:
                raise Exception('boom')
            return FakePro({'x': {trade_date: _rows(trade_date)}}).__getattr__('x')(trade_date=trade_date)
    return P({})


class TestGgtTop10:
    def test_rerun_from_an_older_checkpoint_replaces_instead_of_appending(self, project, monkeypatch):
        """检查点退回到 D1（已处理到深市）：重跑 D0 时先删 D0 旧行再写——修前循环只追加，D0 变成两份。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        _no_sleep(monkeypatch)
        _create_ggt(project, TABLE, D1)                           # 起点日留下 3 行（无 market_type）
        tsAStockPrice.save_checkpoint('ggt_top10', TABLE, D1, '3')
        tsAStockPrice.ggt_top10(_pro(), 'tushare')               # 第一遍：D0 两个市场各 3 行
        assert sorted(_counts_by_market(project, TABLE)) == sorted(
            [f'{c}|{D1}|' for c, _, _ in base.ROWS] + [f'{c}|{D0}|{m}' for c, _, _ in base.ROWS for m in ('1', '3')])
        tsAStockPrice.save_checkpoint('ggt_top10', TABLE, D1, '3')   # 检查点退回：D0 再采一遍
        tsAStockPrice.ggt_top10(_pro(), 'tushare')
        cc = _counts_by_market(project, TABLE)
        assert set(cc.values()) == {1} and len(cc) == 9          # 修前：D0 的 6 行各变 2 份

    def test_old_rows_not_deleted_means_no_write_no_checkpoint(self, project, monkeypatch):
        """锁一直被占：检查点日的旧行删不掉 → 不取数、不写、不保存检查点。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        from finhack.library.db import DB
        _no_sleep(monkeypatch)
        _create_ggt(project, TABLE, D1)
        tsAStockPrice.save_checkpoint('ggt_top10', TABLE, D1, '3')
        monkeypatch.setattr(DB, '_write_lock', FlakyLock(99))
        pro = _pro()
        tsAStockPrice.ggt_top10(pro, 'tushare')
        assert pro.calls == [('ggt_top10', D0, '1')]                        # 取了 D0 沪市那段，删不掉旧行就停
        assert [r[1] for r in base._table(project, TABLE)] == [D1] * 3     # 旧数据原样、D0 没写
        assert tsAStockPrice.load_checkpoint('ggt_top10', TABLE)['last_date'] == D1   # 没被推进

    def test_row_count_mismatch_after_write_keeps_checkpoint(self, project, monkeypatch):
        from finhack.collector.tushare.astockprice import tsAStockPrice
        from finhack.library.db import DB
        _no_sleep(monkeypatch)
        _create_ggt(project, TABLE, D1)
        tsAStockPrice.save_checkpoint('ggt_top10', TABLE, D1, '3')
        monkeypatch.setattr(DB, 'count_rows', staticmethod(lambda sql, conn='default': 999))
        tsAStockPrice.ggt_top10(_pro(), 'tushare')
        assert tsAStockPrice.load_checkpoint('ggt_top10', TABLE)['last_date'] == D1   # 核对不符：检查点不动，下次重做


def _counts_by_market(p, table):
    import sqlite3
    con = sqlite3.connect(p.sq)
    try:
        return dict(con.execute(f"SELECT ts_code || '|' || trade_date || '|' || COALESCE(market_type, ''), COUNT(*) "
                                f"FROM {table} GROUP BY 1").fetchall())
    finally:
        con.close()


class TestFinanceDeleteMaxEndDate:
    @pytest.mark.parametrize('mod, cls', [('astockfinance', 'tsAStockFinance'), ('astockfinance_vip', 'tsAStockFinanceVIP')])
    def test_returns_false_when_delete_not_executed(self, project, monkeypatch, mod, cls):
        """DB.delete 拿不到锁：原来打印「已删除」并返回 True；现在返回 False，调用方不会接着重采追加。"""
        import importlib
        from finhack.library.db import DB
        m = importlib.import_module(f'finhack.collector.tushare.{mod}')
        _no_sleep(monkeypatch)
        _create_fina(project, D1)
        monkeypatch.setattr(DB, '_write_lock', FlakyLock(99))
        assert getattr(m, cls).delete_max_end_date_records('fina', D1, 'tushare') is False
        assert _count(project, 'fina') == 3

    @pytest.mark.parametrize('mod, cls', [('astockfinance', 'tsAStockFinance'), ('astockfinance_vip', 'tsAStockFinanceVIP')])
    def test_deletes_and_returns_true(self, project, mod, cls):
        import importlib
        m = importlib.import_module(f'finhack.collector.tushare.{mod}')
        _create_fina(project, D1, D0)
        assert getattr(m, cls).delete_max_end_date_records('fina', D0, 'tushare') is True
        assert {r[0] for r in _end_dates(project)} == {D1}          # 只删了 D0，D1 原样
