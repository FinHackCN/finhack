# -*- coding: utf-8 -*-
"""走查 B79（2026-12-13，外部审稿「重复入库」）：「先删当天、再追加」的删除必须真的执行。

生产事故：2026-10-30 02:05 A 股日线的 DELETE 等进程内写锁 5 分钟超时，DB.delete 只记一条 ERROR
就返回；采集循环照常打印「已删除」并追加 → 同一天 11,140 行（5,570 × 2）。周线 / 月线则是
另一条路：循环只追加不按日删，检查点丢失后从库里的最后一天重抓就再写一份。
这里全部用临时 SQLite 当采集库、假接口当数据源、假锁模拟「别的线程占着写锁」；
不碰生产库、不联网、不发告警。"""
import datetime
import json
import os
import sqlite3
import threading
from types import SimpleNamespace

import pandas as pd
import pytest

from conftest import TimeProxy


class FlakyLock:
    """前 fail_times 次 acquire 拿不到锁（模拟别的线程连着占着写锁），之后是一把正常的可重入锁。"""

    def __init__(self, fail_times):
        self.fail = fail_times
        self.real = threading.RLock()
        self.calls = 0

    def acquire(self, timeout=-1):
        self.calls += 1
        if self.fail > 0:
            self.fail -= 1
            return False
        return self.real.acquire(timeout)

    def release(self):
        self.real.release()


class FakePro:
    """data = {接口名: {交易日: [(ts_code, trade_date, close), ...]}}；没登记的日期返回空表。"""

    def __init__(self, data):
        self.data = data
        self.calls = []

    def __getattr__(self, api):
        def f(trade_date=None, **kw):
            self.calls.append((api, trade_date))
            rows = self.data.get(api, {}).get(trade_date, [])
            return pd.DataFrame(rows, columns=['ts_code', 'trade_date', 'close'])
        return f


def _ymd(d):
    return d.strftime('%Y%m%d')


TODAY = datetime.date.today()
YDAY = TODAY - datetime.timedelta(days=1)
D1, D0 = _ymd(YDAY), _ymd(TODAY)
ROWS = [('000001.SZ', '{d}', 10.0), ('000002.SZ', '{d}', 20.0), ('600000.SH', '{d}', 30.0)]


def _rows(d):
    return [(c, d, p) for c, _, p in ROWS]


@pytest.fixture
def project(tmp_path, monkeypatch):
    a = tmp_path / 'p'
    (a / 'data' / 'config').mkdir(parents=True)
    (a / 'data' / 'db').mkdir()
    ck = tmp_path / 'ckpt'
    ck.mkdir()
    sq = a / 'data' / 'db' / 'tushare.sqlite'
    (a / 'data' / 'config' / 'db.conf').write_text(f'[tushare]\ntype=sqlite\ndb=tushare\npath={sq}\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(a / 'data' / 'config') + os.sep)
    sqlite3.connect(str(sq)).close()
    from finhack.collector.tushare import astockprice as ap
    from finhack.library.db import DB
    from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
    from finhack.library import alert as alert_mod
    monkeypatch.setattr(ap.tsAStockPrice, 'CHECKPOINT_DIR', str(ck))
    monkeypatch.setattr(ap, 'time', TimeProxy())          # 不等待重试；不动全局 time.sleep（见 conftest.TimeProxy）
    monkeypatch.setattr(alert_mod.alert, 'send', lambda *x, **k: None)
    # 适配器有两处缓存（DbAdapterFactory._adapters / DB._adapters），不清就会拿到上一个用例的库文件
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    yield SimpleNamespace(sq=str(sq), ck=str(ck))
    for name in ('tushare', 'default'):
        ad = DbAdapterFactory._adapters.pop(name, None)
        if ad is not None:
            try:
                ad.close()
            except Exception:
                pass
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()


def _create(p, table, rows, cols='ts_code VARCHAR, trade_date VARCHAR, close REAL'):
    con = sqlite3.connect(p.sq)
    con.execute(f'CREATE TABLE {table}({cols})')
    con.executemany(f'INSERT INTO {table} VALUES (?,?,?)', rows)
    con.commit()
    con.close()


def _table(p, table):
    con = sqlite3.connect(p.sq)
    try:
        return sorted(con.execute(f'SELECT ts_code, trade_date, close FROM {table}').fetchall())
    finally:
        con.close()


def _counts(p, table):
    con = sqlite3.connect(p.sq)
    try:
        return dict(con.execute(f'SELECT ts_code || "|" || trade_date, COUNT(*) FROM {table} GROUP BY 1').fetchall())
    finally:
        con.close()


def _checkpoint(p, api, table):
    with open(os.path.join(p.ck, f'{api}_{table}_checkpoint.json'), encoding='utf-8') as f:
        return json.load(f)['last_date']


def _no_sleep(monkeypatch):
    """重试不等待：采集器 helper 与 DB.delete_strictly（重试等待现在在这里）两处手里的 time 都换成替身。"""
    from finhack.collector.tushare import helper
    import finhack.library.db as db_mod
    for mod in (helper, db_mod):
        monkeypatch.setattr(mod, 'time', TimeProxy())


# ---------------- DB.delete / deleteStrictly ----------------

class TestDeleteResult:
    def test_success_returns_true(self, project):
        from finhack.library.db import DB
        _create(project, 't', [('a', '20250101', 1.0), ('b', '20250102', 2.0)])
        assert DB.delete("DELETE FROM t WHERE trade_date='20250101'", 'tushare') is True
        con = sqlite3.connect(project.sq)
        assert con.execute('SELECT COUNT(*) FROM t').fetchone()[0] == 1
        con.close()

    def test_lock_timeout_is_silent_false_by_default(self, project, monkeypatch):
        """历史行为不变：拿不到锁只记日志、不抛——别的调用方（删模型 / 删因子分析等）靠它「尽力删」。"""
        from finhack.library.db import DB
        lock = FlakyLock(1)
        monkeypatch.setattr(DB, '_write_lock', lock)
        assert DB.delete("DELETE FROM t WHERE trade_date='20250101'", 'tushare') is False
        assert lock.calls == 1

    def test_lock_timeout_raises_when_asked(self, project, monkeypatch):
        from finhack.library.db import DB
        lock = FlakyLock(1)
        monkeypatch.setattr(DB, '_write_lock', lock)
        with pytest.raises(TimeoutError):
            DB.delete("DELETE FROM t WHERE trade_date='20250101'", 'tushare', raise_on_fail=True)
        assert lock.real.acquire(blocking=False)             # 没拿到锁就不会去 release
        lock.real.release()

    def test_adapter_error(self, project, monkeypatch):
        from finhack.library.db import DB
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory

        class Boom:
            def delete(self, sql):
                raise RuntimeError('disk I/O error')

        monkeypatch.setattr(DbAdapterFactory, 'get_adapter', lambda connection='default': Boom())
        assert DB.delete('DELETE FROM t WHERE 1=1', 'tushare') is False
        with pytest.raises(RuntimeError, match='disk I/O'):
            DB.delete('DELETE FROM t WHERE 1=1', 'tushare', raise_on_fail=True)

    def test_delete_strictly_retries_then_succeeds(self, monkeypatch):
        from finhack.collector.tushare import helper
        calls, sleeps = [], []

        def flaky(sql, db='default', raise_on_fail=False):
            calls.append(sql)
            if len(calls) < 3:
                raise TimeoutError('获取数据库写入锁超时(5分钟)')
            return True

        monkeypatch.setattr(helper.DB, 'delete', flaky)
        import finhack.library.db as db_mod
        monkeypatch.setattr(db_mod, 'time', TimeProxy(sleep=sleeps.append))     # 重试等待在 DB.delete_strictly 里
        monkeypatch.setattr(helper, 'time', TimeProxy(sleep=sleeps.append))
        assert helper.tsSHelper.deleteStrictly('DELETE FROM t WHERE 1=1', 'tushare', retries=3, wait_seconds=30) is True
        assert len(calls) == 3 and sleeps == [30, 30]

    def test_delete_strictly_gives_up(self, monkeypatch):
        from finhack.collector.tushare import helper
        calls = []

        def never(sql, db='default', raise_on_fail=False):
            calls.append(sql)
            raise TimeoutError('获取数据库写入锁超时(5分钟)')

        monkeypatch.setattr(helper.DB, 'delete', never)
        _no_sleep(monkeypatch)
        assert helper.tsSHelper.deleteStrictly('DELETE FROM t WHERE 1=1', 'tushare', retries=3) is False
        assert len(calls) == 3


# ---------------- daily()：事故当天的重放 ----------------

class TestDaily:
    TABLE = 'astock_price_daily'

    def _prepare(self, p, monkeypatch):
        from finhack.collector.tushare.astockprice import tsAStockPrice
        monkeypatch.setattr(tsAStockPrice, '_validate_data_completeness', staticmethod(lambda df, d: (True, [])))
        _no_sleep(monkeypatch)
        _create(p, self.TABLE, _rows(D1))
        tsAStockPrice.save_checkpoint('daily', self.TABLE, D1)

    def test_lock_busy_once_still_one_copy(self, project, monkeypatch):
        """2026-10-30 的重放：检查点那天的删除撞上写锁——等一等再删，删掉了才写，库里只有一份。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        from finhack.library.db import DB
        self._prepare(project, monkeypatch)
        lock = FlakyLock(1)
        monkeypatch.setattr(DB, '_write_lock', lock)
        tsAStockPrice.daily(FakePro({'daily': {D1: _rows(D1), D0: _rows(D0)}}), 'tushare')
        counts = _counts(project, self.TABLE)
        assert set(counts.values()) == {1} and len(counts) == 6
        assert _checkpoint(project, 'daily', self.TABLE) == D0     # 假接口今天也有数据，检查点正常前移

    def test_lock_busy_the_whole_time_leaves_the_day_untouched_and_checkpoint_in_place(self, project, monkeypatch):
        """锁一直拿不到：这一天不写（旧数据原样），后面的日子照常写，但检查点不前移——下次运行从这天重做。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        from finhack.library.db import DB
        self._prepare(project, monkeypatch)
        lock = FlakyLock(3)
        monkeypatch.setattr(DB, '_write_lock', lock)
        pro = FakePro({'daily': {D1: _rows(D1), D0: _rows(D0)}})
        tsAStockPrice.daily(pro, 'tushare')
        rows = _table(project, self.TABLE)
        assert sorted(r[:2] for r in rows) == sorted([(c, D1) for c, _, _ in ROWS] + [(c, D0) for c, _, _ in ROWS])
        assert all(r[2] in (10.0, 20.0, 30.0) for r in rows)
        assert _checkpoint(project, 'daily', self.TABLE) == D1     # 没有被今天成功的写入推过去
        assert [c for a, c in pro.calls if a == 'daily'] == [D1, D0]   # 今天的数据写了，只是检查点不动

    def test_duplicates_found_after_write_are_fixed_on_the_spot(self, project, monkeypatch):
        """写完发现行数比数据源多（= 有重复）：删掉这一天从头重做一次，重做后正好一份。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        from finhack.collector.tushare.helper import tsSHelper
        self._prepare(project, monkeypatch)
        real = tsSHelper.deleteStrictly
        state = {'noop_left': 1}

        def sometimes_noop(sql, db='default', **kw):
            if state['noop_left']:
                state['noop_left'] -= 1
                return True                                      # 谎报「删了」
            return real(sql, db, **kw)

        monkeypatch.setattr(tsSHelper, 'deleteStrictly', staticmethod(sometimes_noop), raising=False)
        pro = FakePro({'daily': {D1: _rows(D1), D0: _rows(D0)}})
        tsAStockPrice.daily(pro, 'tushare')
        assert set(_counts(project, self.TABLE).values()) == {1}
        assert [c for a, c in pro.calls if a == 'daily' and c == D1] == [D1, D1]   # 这一天取了两遍
        assert _checkpoint(project, 'daily', self.TABLE) == D0     # 重做成功，检查点照常前移

    def test_single_date_repair_does_not_append_when_delete_fails(self, project, monkeypatch):
        from finhack.collector.tushare.astockprice import tsAStockPrice
        from finhack.library.db import DB
        self._prepare(project, monkeypatch)
        lock = FlakyLock(3)
        monkeypatch.setattr(DB, '_write_lock', lock)
        assert tsAStockPrice.daily(FakePro({'daily': {D1: _rows(D1)}}), 'tushare', target_date=D1) is False
        assert set(_counts(project, self.TABLE).values()) == {1}


# ---------------- getPrice()：每日指标 / 复权因子 / 涨跌停价 / 资金流 ----------------

class TestGetPrice:
    TABLE = 'astock_price_daily_basic'

    def test_each_day_is_replaced_not_appended(self, project, monkeypatch):
        from finhack.collector.tushare.astockprice import tsAStockPrice
        from finhack.library.db import DB
        _no_sleep(monkeypatch)
        _create(project, self.TABLE, _rows(D1))
        tsAStockPrice.save_checkpoint('daily_basic', self.TABLE, D1)
        lock = FlakyLock(1)                                      # 开头删检查点那天时撞锁
        monkeypatch.setattr(DB, '_write_lock', lock)
        tsAStockPrice.getPrice(FakePro({'daily_basic': {D1: _rows(D1), D0: _rows(D0)}}), 'daily_basic', self.TABLE, 'tushare')
        assert set(_counts(project, self.TABLE).values()) == {1} and len(_counts(project, self.TABLE)) == 6
        assert _checkpoint(project, 'daily_basic', self.TABLE) == D0

    def test_no_checkpoint_and_lock_busy_does_not_append(self, project, monkeypatch):
        """检查点丢失 → 从库里的最后一天重抓：开头的删除没执行、循环里第一天的删除也拿不到锁 → 不写这一天。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        from finhack.library.db import DB
        _no_sleep(monkeypatch)
        _create(project, self.TABLE, _rows(D1))
        lock = FlakyLock(5)                                      # getLastDateAndDelete 2 次（【B85】改为等一会再试）+ 开头 3 次重试
        monkeypatch.setattr(DB, '_write_lock', lock)
        tsAStockPrice.getPrice(FakePro({'daily_basic': {D1: _rows(D1), D0: _rows(D0)}}), 'daily_basic', self.TABLE, 'tushare')
        assert set(_counts(project, self.TABLE).values()) == {1}
        assert _table(project, self.TABLE) == sorted(_rows(D1) + _rows(D0))
        assert not os.path.exists(os.path.join(project.ck, f'daily_basic_{self.TABLE}_checkpoint.json'))


# ---------------- weekly() / monthly()：月末那几周被写成 ×2～×4 ----------------

class TestWeeklyMonthly:
    @pytest.mark.parametrize('api, table, fn', [('weekly', 'astock_price_weekly', 'weekly'),
                                                ('monthly', 'astock_price_monthly', 'monthly')])
    def test_refetch_after_checkpoint_loss_replaces_the_day(self, project, monkeypatch, api, table, fn):
        """getLastDateAndDelete 只删 000001.SZ 一只就返回最大日期，循环把全部代码再追加一遍——其余代码 ×2。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        _no_sleep(monkeypatch)
        _create(project, table, _rows(D1))
        getattr(tsAStockPrice, fn)(FakePro({api: {D1: _rows(D1)}}), 'tushare')
        assert set(_counts(project, table).values()) == {1}


# ---------------- index_daily()：同一句「删当天再写」 ----------------

class TestIndexDaily:
    def test_day_is_replaced_not_appended(self, project, monkeypatch):
        from finhack.collector.tushare import astockindex as ai
        from finhack.library.db import DB
        _no_sleep(monkeypatch)
        monkeypatch.setattr(ai, 'time', TimeProxy())
        rows = [('000001.SH', D1, 3000.0), ('000300.SH', D1, 3900.0), ('399001.SZ', D1, 11000.0)]
        _create(project, 'astock_index_daily', rows)
        lock = FlakyLock(2)
        monkeypatch.setattr(DB, '_write_lock', lock)
        ai.tsAStockIndex.index_daily(FakePro({'index_daily': {D1: rows}}), 'tushare')
        assert set(_counts(project, 'astock_index_daily').values()) == {1}


# ---------------- reconcile apply：同一类写法 ----------------

class TestReconcileApply:
    def test_old_rows_are_really_deleted_before_inserting(self, project, monkeypatch):
        from finhack.collector.tushare.helper import tsSHelper
        from finhack.library.db import DB
        _no_sleep(monkeypatch)
        table = 'astock_price_adj_factor'
        con = sqlite3.connect(project.sq)
        con.execute(f'CREATE TABLE {table}(ts_code VARCHAR, trade_date VARCHAR, adj_factor DOUBLE)')
        con.executemany(f'INSERT INTO {table} VALUES (?,?,?)',
                        [('000001.SZ', '20250919', 1.5), ('000001.SZ', '20250920', 1.6)])
        con.commit()
        con.close()
        lock = FlakyLock(1)
        monkeypatch.setattr(DB, '_write_lock', lock)

        class Pro:
            def adj_factor(self, ts_code=None, **kw):
                return pd.DataFrame([('000001.SZ', d, f) for d, f in
                                     [('2025-09-19', 1.5), ('2025-09-20', 1.6), ('2025-09-21', 1.7)]],
                                    columns=['ts_code', 'trade_date', 'adj_factor'])

        r = tsSHelper.reconcileByCode(Pro(), 'adj_factor', table, 'tushare', ['000001.SZ'], sleep=0, apply=True)
        con = sqlite3.connect(project.sq)
        got = sorted(con.execute(f'SELECT ts_code, trade_date, adj_factor FROM {table}').fetchall())
        con.close()
        assert got == [('000001.SZ', '20250919', 1.5), ('000001.SZ', '20250920', 1.6), ('000001.SZ', '20250921', 1.7)]
        assert r['rows_insert'] == 3 and r['after_apply_still_changed'] == []
