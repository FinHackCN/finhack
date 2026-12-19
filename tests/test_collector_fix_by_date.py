# -*- coding: utf-8 -*-
"""M3-11（2026-12-19）：`collector fix` 补「按交易日整批抓」的表必须按日期取，不能把全量增量采集跑一遍。

生产事故：astock_index_daily 缺 7 个交易日（2026-03-04~03-11、09-18）。_fix_single_date_data 原来只认
daily / daily_basic 支持 target_date，index_daily / fund_daily / cb_daily / fut_daily 落到「不带日期调用原方法」
的兜底——这些方法是从全表最大日期往后抓的：getLastDateAndDelete 先删掉最新交易日，要补的那一天却补不到
（7 个缺失日 × 3 次重试 = 最新交易日被删掉重抓 21 遍，库里的洞一个没补）。
这里全部用临时 SQLite 当采集库、假接口当数据源：逐个市场验证缺的那一天按日期取回写入、其它日期一行不动；
再对单日期写入路径做对赌（旧数据删不掉不追加 / 数据源返回别的日期拒写 / 限流重试有界 / 额度用完不重试 /
日期格式非法不动库）。不碰生产库、不联网、不发告警。"""
import datetime
import importlib
import os
import sqlite3
import threading
import time
from types import SimpleNamespace

import pandas as pd
import pytest

D1, D2 = '20260304', '20260305'            # 事故里的两个交易日：D1 缺、D2 是库里最新的一天
ROWS = [('000001.SH', '{d}', 3000.0), ('000300.SH', '{d}', 3900.0), ('399001.SZ', '{d}', 11000.0)]
RATE_LIMIT = '抱歉，您每分钟最多访问该接口800次'
QUOTA = '抱歉，您每天最多访问该接口500次'

# fix() 里按交易日整批抓的表（表 → 方法）；fx_daily 在 fix 里单独处理，不在此列
CASES = [
    ('cn_stock', 'astock_price_daily', 'daily'),
    ('cn_stock', 'astock_price_daily_basic', 'daily_basic'),
    ('cn_fund', 'fund_daily', 'fund_daily'),
    ('cn_index', 'astock_index_daily', 'index_daily'),
    ('cn_cb', 'cb_daily', 'cb_daily'),
    ('cn_future', 'futures_daily', 'fut_daily'),
]
# 本轮新增单日期模式的四个采集方法
BY_DATE = [
    ('astockindex', 'tsAStockIndex', 'index_daily', 'astock_index_daily'),
    ('fund', 'tsFund', 'fund_daily', 'fund_daily'),
    ('cb', 'tsCB', 'cb_daily', 'cb_daily'),
    ('futures', 'tsFuntures', 'fut_daily', 'futures_daily'),
]


def _rows(d, codes=None):
    return [(c, d, p) for c, _, p in ROWS if codes is None or c in codes]


class FlakyLock:
    """前 fail_times 次 acquire 拿不到锁（模拟别的线程连着占着写锁），之后是一把正常的可重入锁。"""

    def __init__(self, fail_times):
        self.fail = fail_times
        self.real = threading.RLock()

    def acquire(self, timeout=-1):
        if self.fail > 0:
            self.fail -= 1
            return False
        return self.real.acquire(timeout)

    def release(self):
        self.real.release()


class FakePro:
    """data = {接口名: {交易日: 行}}；没登记的日期返回空表。
    errors = {接口名: [异常, ...]}：按顺序先抛、抛完恢复正常；值是 Exception 表示每次都抛。"""

    def __init__(self, data=None, errors=None):
        self.data, self.errors, self.calls = data or {}, errors or {}, []

    def __getattr__(self, api):
        def f(trade_date=None, **kw):
            self.calls.append((api, trade_date))
            err = self.errors.get(api)
            if isinstance(err, Exception):
                raise err
            if err:
                raise err.pop(0)
            return pd.DataFrame(self.data.get(api, {}).get(trade_date, []), columns=['ts_code', 'trade_date', 'close'])
        return f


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
    monkeypatch.setattr(time, 'sleep', lambda s: None)                 # astockprice / tushare_collector 直接用 time.sleep
    from finhack.collector.tushare import helper
    monkeypatch.setattr(helper.time, 'sleep', lambda s: None)          # helper.py 里是 import time → 同一个模块对象
    monkeypatch.setattr(alert_mod.alert, 'send', lambda *x, **k: None)
    # 适配器有两处缓存，不清就会拿到上一个用例的库文件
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


def _create_cal(p, table, days):
    con = sqlite3.connect(p.sq)
    con.execute(f'CREATE TABLE {table}(cal_date VARCHAR(8), is_open VARCHAR(1))')
    con.executemany(f"INSERT INTO {table} VALUES (?, '1')", [(d,) for d in days])
    con.commit()
    con.close()


def _counts(p, table):
    con = sqlite3.connect(p.sq)
    try:
        return dict(con.execute(f'SELECT ts_code || "|" || trade_date, COUNT(*) FROM {table} GROUP BY 1').fetchall())
    finally:
        con.close()


def _rows_of(p, table):
    con = sqlite3.connect(p.sq)
    try:
        return sorted(con.execute(f'SELECT ts_code, trade_date, close FROM {table}').fetchall())
    finally:
        con.close()


def _method(mod, cls, fn):
    return getattr(getattr(importlib.import_module(f'finhack.collector.tushare.{mod}'), cls), fn)


def _day(s):
    return datetime.datetime.strptime(s, '%Y%m%d').date()


# ---------------- fix() 的逐市场链路：缺的那天按日期补，别的日子一行不动 ----------------

class TestFixByDate:
    def test_every_table_in_fix_is_repaired_by_date(self, project, monkeypatch):
        """守护：fix() 的表→方法映射里，按日整批抓的方法必须都在支持 target_date 的名单里。
        往 fix() 里新加一张按日抓的表却忘了加单日期支持，这里先红。"""
        from finhack.collector.tushare.tushare_collector import TushareCollector
        for market, cfg in TushareCollector.FIX_DATA_MAPPINGS.items():
            for table, method in cfg['table_method_mappings'].items():
                if method == 'fx_daily':                               # fix() 里单独走 pro.fx_daily(trade_date=…)
                    continue
                assert method in TushareCollector.SINGLE_DATE_METHODS, f'{market}/{table}→{method} 不支持按日期补'

    @pytest.mark.parametrize('market, table, method', CASES)
    def test_missing_day_is_refetched_by_date_and_latest_day_untouched(self, project, monkeypatch, market, table, method):
        """库里缺 D1、最新一天是 D2；数据源只给得出 D1。修前（index_daily 等 4 个方法）：不带日期调用原方法 →
        先把 D2 删掉、从 D2 往后逐日重抓（数据源给不出 → D2 丢了），D1 仍然没有，重试 3 遍。"""
        from finhack.collector.tushare import astockprice as ap
        from finhack.collector.tushare.tushare_collector import TushareCollector
        monkeypatch.setattr(ap.tsAStockPrice, '_validate_data_completeness', staticmethod(lambda df, d: (True, [])))
        cfg = TushareCollector.FIX_DATA_MAPPINGS[market]
        assert cfg['table_method_mappings'][table] == method
        _create_cal(project, cfg['calendar'] or 'astock_trade_cal', [D1, D2])
        _create(project, table, _rows(D2))
        pro = FakePro({method: {D1: _rows(D1)}})
        c = TushareCollector(SimpleNamespace(auto='false'))
        c.db, c.pro = 'tushare', pro
        c._token_problem = lambda: ''
        c._fix_fail_streak = 0                                             # fix() 开头会初始化；这里直接调 _fix_market_data
        res = c._fix_market_data(market, cfg, _day(D1), _day(D2))
        assert res['missing_days'] == [D1]
        assert res['fixed_days'] == [D1] and res['failed_days'] == []
        counts = _counts(project, table)
        assert set(counts.values()) == {1} and len(counts) == 6          # D1 补回 3 行；D2 的 3 行一行没动
        assert [(a, d) for a, d in pro.calls if a == method] == [(method, D1)]   # 只按日期取了 D1 这一天


# ---------------- 四个采集方法的单日期模式：写入路径对赌 ----------------

class TestSingleDateMode:
    @pytest.mark.parametrize('mod, cls, fn, table', BY_DATE)
    def test_writes_only_that_day(self, project, mod, cls, fn, table):
        _create(project, table, _rows(D2))
        pro = FakePro({fn: {D1: _rows(D1), D2: [('STALE.SH', D2, 1.0)]}})      # D2 即使数据源有别的行也不能被碰
        assert _method(mod, cls, fn)(pro, 'tushare', target_date=D1) is True
        assert _rows_of(project, table) == sorted(_rows(D2) + _rows(D1))
        assert pro.calls == [(fn, D1)]

    @pytest.mark.parametrize('mod, cls, fn, table', BY_DATE)
    def test_refuses_rows_of_other_dates(self, project, mod, cls, fn, table):
        """数据源无视 trade_date 返回了别的日子：拒写。写进去就是「按 D1 取数、落库却是 D2」，同一天两份。"""
        _create(project, table, _rows(D2))
        pro = FakePro({fn: {D1: _rows(D2)}})
        assert _method(mod, cls, fn)(pro, 'tushare', target_date=D1) is False
        assert _rows_of(project, table) == sorted(_rows(D2))

    @pytest.mark.parametrize('mod, cls, fn, table', BY_DATE)
    def test_false_when_source_has_nothing_for_that_day(self, project, mod, cls, fn, table):
        _create(project, table, _rows(D2))
        pro = FakePro({fn: {D2: _rows(D2)}})
        assert _method(mod, cls, fn)(pro, 'tushare', target_date=D1) is False
        assert pro.calls == [(fn, D1)]
        assert _rows_of(project, table) == sorted(_rows(D2))

    @pytest.mark.parametrize('mod, cls, fn, table', BY_DATE)
    def test_source_duplicates_are_written_once(self, project, mod, cls, fn, table):
        _create(project, table, _rows(D2))
        pro = FakePro({fn: {D1: _rows(D1) + _rows(D1)}})
        assert _method(mod, cls, fn)(pro, 'tushare', target_date=D1) is True
        assert set(_counts(project, table).values()) == {1} and len(_counts(project, table)) == 6

    @pytest.mark.parametrize('mod, cls, fn, table', BY_DATE)
    def test_does_not_append_when_old_rows_cannot_be_deleted(self, project, monkeypatch, mod, cls, fn, table):
        """这一天原有 1 行旧数据；删除连续拿不到写锁 → 不写（否则旧数据还在、又追加一份）。"""
        from finhack.library.db import DB
        _create(project, table, [('OLD.SH', D1, 1.0)])
        monkeypatch.setattr(DB, '_write_lock', FlakyLock(3))
        pro = FakePro({fn: {D1: _rows(D1)}})
        assert _method(mod, cls, fn)(pro, 'tushare', target_date=D1) is False
        assert _rows_of(project, table) == [('OLD.SH', D1, 1.0)]

    @pytest.mark.parametrize('mod, cls, fn, table', BY_DATE)
    def test_rate_limit_is_retried_a_bounded_number_of_times(self, project, monkeypatch, mod, cls, fn, table):
        from finhack.collector.tushare import helper
        sleeps = []
        monkeypatch.setattr(helper.time, 'sleep', sleeps.append)
        _create(project, table, _rows(D2))
        pro = FakePro({fn: {D1: _rows(D1)}}, errors={fn: [Exception(RATE_LIMIT), Exception(RATE_LIMIT)]})
        assert _method(mod, cls, fn)(pro, 'tushare', target_date=D1) is True
        assert pro.calls == [(fn, D1)] * 3 and len(sleeps) == 2

    @pytest.mark.parametrize('mod, cls, fn, table', BY_DATE)
    def test_persistent_rate_limit_gives_up_instead_of_looping_forever(self, project, mod, cls, fn, table):
        _create(project, table, _rows(D2))
        pro = FakePro({fn: {D1: _rows(D1)}}, errors={fn: Exception(RATE_LIMIT)})
        assert _method(mod, cls, fn)(pro, 'tushare', target_date=D1) is False
        assert len(pro.calls) == 4                                      # 1 次 + 3 次重试，有界
        assert _rows_of(project, table) == sorted(_rows(D2))

    @pytest.mark.parametrize('mod, cls, fn, table', BY_DATE)
    def test_daily_quota_exhausted_is_not_retried(self, project, mod, cls, fn, table):
        """当天额度用完：重试多少次都一样（原来 tsMonitor 会当未知异常再重试 10 次）。"""
        _create(project, table, _rows(D2))
        pro = FakePro({fn: {D1: _rows(D1)}}, errors={fn: Exception(QUOTA)})
        assert _method(mod, cls, fn)(pro, 'tushare', target_date=D1) is False
        assert pro.calls == [(fn, D1)]

    @pytest.mark.parametrize('bad', ['2026-03-04', '20261399', '20260304\' OR \'1\'=\'1', '2026030', '', '20260304 '])
    @pytest.mark.parametrize('mod, cls, fn, table', BY_DATE)
    def test_bad_date_touches_nothing(self, project, mod, cls, fn, table, bad):
        """日期会被拼进 SQL：不是合法的 YYYYMMDD 就什么都不做（None 是正常增量模式，不在此测）。"""
        _create(project, table, _rows(D2))
        pro = FakePro({fn: {D1: _rows(D1)}})
        assert _method(mod, cls, fn)(pro, 'tushare', target_date=bad) is False
        assert pro.calls == [] and _rows_of(project, table) == sorted(_rows(D2))
