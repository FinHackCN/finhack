# -*- coding: utf-8 -*-
"""v19（2026-12-16 全面复核）坐实的「算法正确性 / 数据安全 / 采集自愈」缺陷——修前红、修后绿。

  R5  get_quotes 慢路径的未来函数：DataInterface.get_quotes 的日线窗口含未来 7 天、分钟慢路径按「绝对时间最近」
      在 ±5 分钟里找；回测引擎 DataCenter.get_quotes 的缓存路径为空时落到这里，返回值 index=code 又绕过引擎尾部的
      「双重保险」——回测停在 T 日，长停牌 / 尚未上市的标的拿到 T+4 的收盘价（实证）。现在只返回不晚于查询时刻的
      bar，引擎侧再按收盘守卫 / 分钟可见性把查询时刻收一次。
  R1  getPrice（复权因子 / 每日指标 / 涨跌停价 / 资金流等 8 个按日接口）取数失败日被存成检查点、循环继续，后面成功
      的日子把检查点推过去——失败日永久缺口（B84 只改了 daily / weekly / monthly）。
  R2  ggt_top10 额度用尽 / 出错的那一个「日 × 市场」被记成已处理，下次运行跳过它——永久缺口。
  R3  daily 写后核对留 5% 容差：1000 行只落了 960 行也算「部分成功」并前移检查点。
  R4  getLastDateAndDelete 把「查询出错」当成「空表」退回 20000104（全量重抓）——适配器吞掉了异常，bug 3 的保护是死代码。
  S5/S6 SQLite「损坏自愈」：锁冲突 / IO 错误会删 -wal / -shm 再删库文件（丢掉尚未 checkpoint 的事务、整库清空），
      重建那行 import 的还是不存在的 AdapterFactory。现在只有确证损坏才把整组文件挪走备查。
  N1  collector fix / run 不验证 token：空库无 token 时按「近 10 年 × 每个自然日」逐日重试，几个小时不停；
      表还不存在也当成「每天都缺」去逐日修。
  S1/S2 88 个采集线程一次全部启动（并发上限按 is_alive() 数，而线程那时还没 start）；线程「最大运行时间」只立一个
      没人读的标志，卡死时主线程永远 join。
全部用临时目录 / 临时 SQLite / 假数据源，不碰生产、不联网。"""
import glob
import os
import sqlite3
import threading
import time
from datetime import datetime
from types import SimpleNamespace

import pandas as pd
import pytest

from conftest import FakeDataInterface, make_daily_bars, TimeProxy, patch_tushare_collector_no_sleep

A, B = '000001.SZ', '600036.SH'
TOKEN_ERR = '您的token不对，请确认。'
_REAL_TIME_SLEEP = time.sleep      # 模块导入时的真函数：下面有对赌用例盯着它不被夹具换掉


# ===========================================================================
# R5：get_quotes 的未来 bar
# ===========================================================================
def make_bars(series, at=None):
    """{code: [('YYYY-MM-DD HH:MM:SS', close), ...]} → MultiIndex(time, code) 行情表。"""
    rows = []
    for code, pts in series.items():
        for ts, close in pts:
            t = pd.Timestamp(ts if at is None else f"{ts} {at}")
            rows.append((t, code, close, close, close, close, 100.0, close * 100.0))
    return pd.DataFrame(rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']) \
        .set_index(['time', 'code']).sort_index()


class _NoCache:
    def get(self, key):
        return None

    def put(self, key, value):
        pass


class RealQuotesDI(FakeDataInterface):
    """get_klines 用内存假数据（不裁剪未来，等同磁盘上有什么给什么）；get_quotes 用真实的
    DataInterface.get_quotes（慢路径逻辑原样），这样测的就是库代码而不是假实现。"""
    def __init__(self, bars):
        super().__init__(bars)
        from finhack.library.data import DataInterface
        self._generate_cache_key = DataInterface._generate_cache_key.__get__(self)
        self.kline_cache = _NoCache()

    def get_klines(self, codes, market='cn_stock', freq='1d', start_date=None,
                   end_date=None, fields=None, adj_type='none', use_cache=True):
        if isinstance(codes, str):
            codes = [codes]
        df = self.bars
        df = df[df.index.get_level_values('code').isin(list(codes))]
        if start_date is not None:
            df = df[df.index.get_level_values('time') >= pd.to_datetime(start_date)]
        if end_date is not None:
            df = df[df.index.get_level_values('time') <= pd.to_datetime(end_date)]
        df = df.copy()
        if fields:
            df = df[[f for f in fields if f in df.columns]]
        return df

    from finhack.library.data import DataInterface as _DI
    get_quotes = _DI.get_quotes
    del _DI


def _real_get_quotes(di, codes, freq, at, **kw):
    return RealQuotesDI.get_quotes(di, codes, market='cn_stock', freq=freq, time=at, **kw)


class TestR5DataInterfaceQuotes:
    def test_daily_suspended_on_t_returns_last_past_bar(self):
        di = RealQuotesDI(make_bars({A: [('2024-01-08', 8.0), ('2024-01-09', 9.0),
                                         ('2024-01-11', 99.0), ('2024-01-12', 100.0)]}, at='15:00'))
        q = _real_get_quotes(di, A, '1d', datetime(2024, 1, 10, 15, 0))
        assert not q.empty
        assert float(q.loc[A, 'close']) == pytest.approx(9.0)      # 修前 100.0（01-12，未来）

    def test_daily_no_past_bar_in_window_is_empty(self):
        di = RealQuotesDI(make_bars({A: [('2023-11-01', 8.0), ('2024-01-11', 99.0), ('2024-01-12', 100.0)]}, at='15:00'))
        q = _real_get_quotes(di, A, '1d', datetime(2024, 1, 10, 15, 0))
        assert q is None or q.empty                                 # 修前 100.0

    def test_daily_mixed_codes_only_backfills_before_target(self):
        di = RealQuotesDI(make_bars({A: [('2024-01-09', 1.0), ('2024-01-10', 1.1)],
                                     B: [('2024-01-08', 2.0), ('2024-01-12', 99.0)]}, at='15:00'))
        q = _real_get_quotes(di, [A, B], '1d', datetime(2024, 1, 10, 15, 0))
        assert float(q.loc[A, 'close']) == pytest.approx(1.1)
        assert float(q.loc[B, 'close']) == pytest.approx(2.0)       # 停牌：取目标日之前最近的

    def test_minute_before_first_bar_is_empty(self):
        di = RealQuotesDI(make_bars({A: [(f'2024-01-10 {h}:00', 55.0) for h in ('09:34', '09:35', '09:36')]}))
        q = _real_get_quotes(di, A, '1m', datetime(2024, 1, 10, 9, 30))
        assert q is None or q.empty                                 # 修前返回 09:34 的 bar

    def test_minute_slow_path_takes_nearest_earlier(self):
        di = RealQuotesDI(make_bars({A: [('2024-01-10 10:10:00', 50.0), ('2024-01-10 10:13:00', 53.0)]}))
        # 主路径（当日 ≤ 10:13）本就直接命中 10:13；这里断言慢路径语义：只给不晚于查询时刻的
        q = _real_get_quotes(di, A, '1m', datetime(2024, 1, 10, 10, 12, 30))
        assert not q.empty and float(q.loc[A, 'close']) == pytest.approx(50.0)


@pytest.fixture
def dc_real(monkeypatch):
    import finhack.trader.backtest.core.data_center as dc_mod
    created = []

    def _make(di, current_dt, freq='1d'):
        monkeypatch.setattr(dc_mod, 'get_data_interface', lambda p: di)
        dc = dc_mod.DataCenter('/tmp/dummy-project', 'cn_stock', freq)
        created.append(dc)
        dc.set_context({'settings': {'market': 'cn_stock', 'freq': 'freq'}, 'current_dt': current_dt})
        return dc

    yield _make
    for dc in created:
        dc.close()


class TestR5DataCenter:
    def test_slow_path_does_not_hand_future_bar_to_strategy(self, dc_real):
        """回测停在 01-10：30 天内没有可见 bar、01-12 复牌——缓存路径为空落到 DataInterface，不得给出 01-12 的价格。"""
        di = RealQuotesDI(make_bars({A: [('2023-11-01', 8.0), ('2024-01-11', 99.0), ('2024-01-12', 100.0)]}, at='15:00'))
        dc = dc_real(di, datetime(2024, 1, 10, 15, 0))
        q = dc.get_quotes(A, freq='1d', time=datetime(2024, 1, 10, 15, 0))
        assert q is None or q.empty

    def test_visible_query_time_follows_daily_close_guard(self, dc_real):
        dc = dc_real(RealQuotesDI(make_bars({})), datetime(2024, 1, 10, 9, 0))
        dc._daily_close_time_cache = '15:00:00'
        f = dc._visible_query_time
        assert f(datetime(2024, 1, 10, 9, 0), '1d') == datetime(2024, 1, 9, 23, 59, 59)
        assert f(datetime(2024, 1, 10, 14, 30, 0), '1d') == datetime(2024, 1, 9, 23, 59, 59)
        assert f(datetime(2024, 1, 10, 14, 59, 30), '1d') == datetime(2024, 1, 10, 14, 59, 30)   # 收盘窗口 60 秒容差
        assert f(datetime(2024, 1, 10, 15, 0), '1d') == datetime(2024, 1, 10, 15, 0)
        assert f(datetime(2024, 1, 10, 10, 13), '1m') == datetime(2024, 1, 10, 10, 12)
        assert f(datetime(2024, 1, 10, 10, 13), '5m') == datetime(2024, 1, 10, 10, 13)

    def test_datacenter_passes_guarded_time_to_interface(self, dc_real, monkeypatch):
        """盘中（09:30）查询：交给 DataInterface 的查询时刻应是前一自然日最后一秒（当日 bar 收盘前不可见）。"""
        seen = {}
        di = RealQuotesDI(make_bars({A: [('2024-01-10', 9.5)]}, at='15:00'))     # 只有当日这根（还不可见）→ 缓存路径为空

        def spy(codes, market='cn_stock', freq=None, time=None, fields=None, adj_type='none', use_cache=True):
            seen['time'] = time
            return pd.DataFrame()
        di.get_quotes = spy
        dc = dc_real(di, datetime(2024, 1, 10, 9, 30))
        dc.get_quotes(A, freq='1d', time=datetime(2024, 1, 10, 9, 30))
        assert seen['time'] == datetime(2024, 1, 9, 23, 59, 59)


class TestR6GetKlinesFirstBarFallback:
    """get_klines 的「过滤后为空就返回窗口首根」回退：日线在周一 / 节后早盘把当日收盘价交给策略。"""

    def test_monday_premarket_daily_get_klines_has_no_same_day_bar(self, dc_real):
        bars = make_bars({A: [('2024-01-04', 10.0), ('2024-01-05', 11.0), ('2024-01-08', 99.0)]}, at='15:00')
        dc = dc_real(RealQuotesDI(bars), datetime(2024, 1, 8, 9, 0))          # 周一 09:00，前两天是周末
        k = dc.get_klines([A], freq='1d', start_time=None, end_time='2024-01-08')
        assert str(k.index.get_level_values('time').max())[:10] == '2024-01-05'   # 修前：2024-01-08（当日收盘 99）

    def test_minute_query_before_first_bar_is_empty(self, dc_real):
        bars = make_bars({A: [('2024-01-10 09:30:00', 50.0)]})
        dc = dc_real(RealQuotesDI(bars), datetime(2024, 1, 10, 9, 20), freq='1m')
        k = dc.get_klines([A], freq='1m', start_time=None, end_time='2024-01-10')
        assert k.empty                                                           # 不拿 09:30 首根顶替


# ===========================================================================
# SQLite 损坏自愈（S5 / S6）与 getLastDateAndDelete（R4）
# ===========================================================================
def _sqlite_env(tmp_path, monkeypatch):
    from finhack.library.db import DB
    from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
    cfg = tmp_path / 'config'
    cfg.mkdir()
    dbp = tmp_path / 'data' / 't.sqlite'
    dbp.parent.mkdir()
    (cfg / 'db.conf').write_text(f'[tushare]\ntype=sqlite\ndb=tushare\npath={dbp}\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    return DB, DbAdapterFactory, dbp


def _touch(path, content=b'x'):
    with open(path, 'wb') as f:
        f.write(content)


class TestSqliteRecovery:
    def test_io_error_leaves_every_file_untouched(self, tmp_path, monkeypatch):
        DB, Factory, dbp = _sqlite_env(tmp_path, monkeypatch)
        for suffix, body in (('', b'MAIN'), ('-wal', b'WAL'), ('-shm', b'SHM')):
            _touch(str(dbp) + suffix, body)

        def boom(db):
            raise sqlite3.OperationalError('disk I/O error')
        monkeypatch.setattr(Factory, 'get_adapter', staticmethod(boom))
        assert DB.get_adapter('tushare') is None
        for suffix, body in (('', b'MAIN'), ('-wal', b'WAL'), ('-shm', b'SHM')):
            assert open(str(dbp) + suffix, 'rb').read() == body          # 修前：-wal / -shm / 库文件都被删了
        assert glob.glob(str(tmp_path / 'data' / '*corrupt*')) == []

    def test_malformed_moves_whole_set_aside_and_rebuilds(self, tmp_path, monkeypatch):
        DB, Factory, dbp = _sqlite_env(tmp_path, monkeypatch)
        for suffix, body in (('', b'MAIN'), ('-wal', b'WAL'), ('-shm', b'SHM')):
            _touch(str(dbp) + suffix, body)
        calls = {'n': 0}
        fresh = object()

        def flaky(db):
            calls['n'] += 1
            if calls['n'] == 1:
                raise sqlite3.OperationalError('database disk image is malformed')
            return fresh
        monkeypatch.setattr(Factory, 'get_adapter', staticmethod(flaky))
        assert DB.get_adapter('tushare') is fresh                        # 修前：None（AdapterFactory 死 import）
        assert not dbp.exists()
        moved = {os.path.basename(p): open(p, 'rb').read()
                 for p in glob.glob(str(tmp_path / 'data' / '*corrupt*'))}
        assert sorted(moved.values()) == [b'MAIN', b'SHM', b'WAL']       # 整组挪走，内容原样
        assert DB._adapters['tushare'] is fresh

    def test_last_date_query_error_does_not_fall_back_to_2000(self, tmp_path, monkeypatch):
        DB, Factory, dbp = _sqlite_env(tmp_path, monkeypatch)
        con = sqlite3.connect(str(dbp))
        con.execute('CREATE TABLE t (ts_code TEXT, trade_date TEXT, close REAL)')
        con.executemany('INSERT INTO t VALUES (?,?,?)', [('000001.SZ', '20240102', 1.0), ('000001.SZ', '20240103', 1.1)])
        con.commit()
        con.close()
        from finhack.collector.tushare.helper import tsSHelper
        assert tsSHelper.getLastDateAndDelete('t', 'trade_date', '', 'tushare') == '20240103'
        # 日期列名写错（SQL 出错，被适配器咽掉）：按「查询出错」兜底回退近 7 天，不能退回 2000-01-04 全量重抓
        got = tsSHelper.getLastDateAndDelete('t', 'end_date', '', 'tushare')
        assert got != '20000104' and got[:4] == datetime.now().strftime('%Y')
        from finhack.library.monitor import last_db_error, clear_db_error, note_swallowed_error
        clear_db_error()
        assert last_db_error() is None
        note_swallowed_error(ValueError('x'))
        assert isinstance(last_db_error(), ValueError)


# ===========================================================================
# 采集器：R1 / R2 / R3
# ===========================================================================
@pytest.fixture
def collector_db(tmp_path, monkeypatch):
    from finhack.library.db import DB
    from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
    import finhack.collector.tushare.astockprice as ap
    cfg = tmp_path / 'config'
    cfg.mkdir()
    dbp = tmp_path / 't.sqlite'
    (cfg / 'db.conf').write_text(f'[tushare]\ntype=sqlite\ndb=tushare\npath={dbp}\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    monkeypatch.setattr(ap.tsAStockPrice, 'CHECKPOINT_DIR', str(tmp_path / 'ckpt'))
    os.makedirs(str(tmp_path / 'ckpt'), exist_ok=True)
    monkeypatch.setattr(ap, 'time', TimeProxy())       # 不等待重试；不动全局 time.sleep（见 test_collector_db_fixture_keeps_global_time_sleep）
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    return DB, ap


def test_collector_db_fixture_keeps_global_time_sleep(collector_db):
    """夹具只能让采集器「不等待」，不能动全局 time.sleep。

    【全面测试第三轮 2026-12-21】原写法 monkeypatch.setattr(ap.time, 'sleep', …) 改的是 time 模块本身：打桩期间
    同进程里所有靠 time.sleep 计时的后台线程（DataInterface 每个实例一条缓存清理线程，整份全量跑到这里已有 80 多条）
    集体变成死循环，本用例所在的 TestCollectorGaps 慢到像卡死。现在只替换采集器模块手里的 time 引用。
    """
    assert time.sleep is _REAL_TIME_SLEEP


def _d(days):
    return (datetime.now().date() + pd.Timedelta(days=days)).strftime('%Y%m%d')


class TestCollectorGaps:
    def test_r1_getprice_failed_day_is_retried_not_skipped(self, collector_db):
        DB, ap = collector_db
        table = 'astock_price_adj_factor'
        days = [_d(-3), _d(-2), _d(-1), _d(0)]
        bad = days[1]

        def rows(day):
            return pd.DataFrame({'ts_code': ['000001.SZ', '000002.SZ'], 'trade_date': [day] * 2, 'adj_factor': [1.0, 1.1]})

        class Pro:
            def __init__(self, fail=None):
                self.fail, self.calls = fail, []

            def adj_factor(self, trade_date=None, **kw):
                self.calls.append(trade_date)
                if trade_date == self.fail:
                    raise ConnectionError('Remote end closed connection')
                return rows(trade_date)

        DB.safe_to_sql(rows(_d(-4)), table, 'tushare', index=False, if_exists='append')
        ap.tsAStockPrice.save_checkpoint('adj_factor', table, days[0])
        p1 = Pro(fail=bad)
        ap.tsAStockPrice.getPrice(p1, 'adj_factor', table, 'tushare')
        assert ap.tsAStockPrice.load_checkpoint('adj_factor', table)['last_date'] == days[0]   # 没越过失败日
        p2 = Pro()
        ap.tsAStockPrice.getPrice(p2, 'adj_factor', table, 'tushare')
        assert bad in p2.calls                                                        # 修前：不再请求这一天
        assert DB.select_one(f"SELECT COUNT(*) AS n FROM {table} WHERE trade_date='{bad}'", 'tushare')['n'] == 2

    def test_r2_ggt_top10_failed_market_is_redone(self, collector_db):
        DB, ap = collector_db
        table = 'astock_price_ggt_top10'
        day0, day1 = _d(-1), _d(0)

        class Pro:
            def __init__(self, quota_on=()):
                self.calls, self.quota_on = [], quota_on

            def ggt_top10(self, market_type=None, trade_date=None, **kw):
                self.calls.append((trade_date, market_type))
                if (trade_date, market_type) in self.quota_on:
                    raise Exception('抱歉，您每天最多访问该接口100次')
                return pd.DataFrame({'ts_code': ['00700.HK'], 'trade_date': [trade_date], 'name': ['腾讯'],
                                     'close': [400.0], 'amount': [1.0], 'market_type': [market_type]})

        DB.safe_to_sql(Pro().ggt_top10('1', _d(-2)), table, 'tushare', index=False, if_exists='append')
        ap.tsAStockPrice.save_checkpoint('ggt_top10', table, day0, '')
        p1 = Pro(quota_on={(day0, '1')})
        ap.tsAStockPrice.ggt_top10(p1, 'tushare')
        p2 = Pro()
        ap.tsAStockPrice.ggt_top10(p2, 'tushare')
        assert (day0, '1') in p2.calls                                                 # 修前：被记成已处理、直接跳过
        n = DB.select_one(f"SELECT COUNT(*) AS n FROM {table} WHERE trade_date='{day0}' AND CAST(market_type AS VARCHAR)='1'",
                          'tushare')['n']
        assert n == 1

    def test_r3_daily_truncated_write_is_redone(self, collector_db):
        DB, ap = collector_db
        table = 'astock_price_daily'
        day1, N = _d(-1), 1000

        def rows(day):
            return pd.DataFrame({'ts_code': [f'{i:06d}.SZ' for i in range(N)], 'trade_date': [day] * N,
                                 'open': [10.0] * N, 'high': [10.0] * N, 'low': [10.0] * N, 'close': [10.0] * N,
                                 'pre_close': [10.0] * N, 'change': [0.0] * N, 'pct_chg': [0.0] * N,
                                 'vol': [1.0] * N, 'amount': [1.0] * N})

        class Pro:
            def __init__(self):
                self.calls = []

            def daily(self, trade_date=None, **kw):
                self.calls.append(trade_date)
                return rows(trade_date)

        DB.safe_to_sql(rows(_d(-2)).iloc[:1], table, 'tushare', index=False, if_exists='append')
        ap.tsAStockPrice.save_checkpoint('daily', table, day1)
        orig = DB.safe_to_sql
        state = {'first': True}

        def flaky(df, table_name, connection='default', **kw):
            if state['first'] and 'trade_date' in df.columns and str(df['trade_date'].iloc[0]) == day1:
                state['first'] = False
                return orig(df.iloc[:int(len(df) * 0.96)], table_name, connection, **kw)   # 写到一半
            return orig(df, table_name, connection, **kw)
        monkey = pytest.MonkeyPatch()
        monkey.setattr(DB, 'safe_to_sql', staticmethod(flaky))
        try:
            ap.tsAStockPrice.daily(Pro(), 'tushare')
        finally:
            monkey.undo()
        n = DB.select_one(f"SELECT COUNT(*) AS n FROM {table} WHERE trade_date='{day1}'", 'tushare')['n']
        assert n == N                                                                  # 修前 960（4% 容差放行）


# ===========================================================================
# N1：collector fix / run 的 token 预检、缺表不逐日修、鉴权失效即停
# ===========================================================================
class FakePro:
    def __init__(self, cal_fail_after=None, daily_error=None):
        self.calls, self.cal_fail_after, self.daily_error = [], cal_fail_after, daily_error

    def trade_cal(self, **kw):
        self.calls.append(('trade_cal', dict(kw)))
        n = sum(1 for c in self.calls if c[0] == 'trade_cal')
        if self.cal_fail_after is not None and n > self.cal_fail_after:
            raise Exception(TOKEN_ERR)
        return pd.DataFrame({'cal_date': ['20240102', '20240103', '20240104'], 'is_open': ['1', '1', '1']})

    def daily(self, **kw):
        self.calls.append(('daily', dict(kw)))
        raise Exception(TOKEN_ERR)


@pytest.fixture
def tushare_env(tmp_path, monkeypatch):
    import finhack.collector.tushare.tushare_collector as tc
    cfg = tmp_path / 'config'
    cfg.mkdir()
    dbp = tmp_path / 't.sqlite'
    (cfg / 'db.conf').write_text(f'[tushare]\ntype=sqlite\ndb=tushare\npath={dbp}\n', encoding='utf-8')
    (cfg / 'alert.conf').write_text('[default]\nkey=test\nenable=False\ndingtalk_webhook=\nfeishu_webhook=\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    patch_tushare_collector_no_sleep(monkeypatch)      # 不等待重试；不动全局 time.sleep：只换采集器各模块手里的 time
    from finhack.library.db import DB
    from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    return tc, cfg, dbp


def _collector(tc, pro, token='tok', cfg=None):
    (cfg / 'ts.conf').write_text(f'[default]\ntoken={token}\ndb=tushare\n', encoding='utf-8')
    tc.ts.set_token = lambda t: None
    tc.ts.pro_api = lambda: pro
    args = SimpleNamespace(start_date='20240101', end_date='20240105', auto='false')
    return tc.TushareCollector(args)


class TestCollectorFixPreflight:
    def test_no_token_stops_before_any_request(self, tushare_env, capsys):
        tc, cfg, dbp = tushare_env
        pro = FakePro()
        c = _collector(tc, pro, token='', cfg=cfg)
        assert c.fix() is False
        assert pro.calls == []
        assert 'token' in c.abort_reason
        assert 'collector fix 没有开始' in capsys.readouterr().err

    def test_invalid_token_stops_after_one_probe(self, tushare_env):
        tc, cfg, dbp = tushare_env
        pro = FakePro(cal_fail_after=0)
        c = _collector(tc, pro, cfg=cfg)
        assert c.fix() is False
        assert len(pro.calls) == 1 and pro.calls[0][0] == 'trade_cal'
        assert 'token' in c.abort_reason

    def test_missing_tables_are_reported_not_repaired_day_by_day(self, tushare_env, capsys):
        tc, cfg, dbp = tushare_env
        con = sqlite3.connect(str(dbp))
        con.execute("CREATE TABLE astock_trade_cal (cal_date VARCHAR(8), is_open VARCHAR(1))")
        con.executemany("INSERT INTO astock_trade_cal VALUES (?, '1')", [('20240102',), ('20240103',), ('20240104',)])
        con.commit()
        con.close()
        pro = FakePro()
        c = _collector(tc, pro, cfg=cfg)
        assert c.fix() is True
        assert [k for k, _w in pro.calls] == ['trade_cal']                 # 只有预检那一次；修前：逐日 pro.daily
        out = capsys.readouterr().out
        assert 'astock_price_daily' in out and '还不存在' in out

    def test_token_revoked_mid_run_stops_remaining_dates(self, tushare_env):
        tc, cfg, dbp = tushare_env
        con = sqlite3.connect(str(dbp))
        con.execute("CREATE TABLE astock_trade_cal (cal_date VARCHAR(8), is_open VARCHAR(1))")
        con.executemany("INSERT INTO astock_trade_cal VALUES (?, '1')", [('20240102',), ('20240103',), ('20240104',)])
        con.execute("CREATE TABLE astock_price_daily (ts_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL, "
                    "pre_close REAL, change REAL, pct_chg REAL, vol REAL, amount REAL)")
        con.execute("INSERT INTO astock_price_daily VALUES ('000001.SZ','20240102',1,1,1,1,1,0,0,1,1)")
        con.commit()
        con.close()
        import finhack.collector.tushare.astockprice as ap
        ap.tsAStockPrice.CHECKPOINT_DIR = str(dbp.parent / 'ckpt')
        os.makedirs(ap.tsAStockPrice.CHECKPOINT_DIR, exist_ok=True)
        pro = FakePro(cal_fail_after=1)                                   # 预检那一次成功，之后的探测都失败
        c = _collector(tc, pro, cfg=cfg)
        assert c.fix() is False
        dates = sorted({kw.get('trade_date') for k, kw in pro.calls if k == 'daily'})
        assert dates == ['20240103']                                      # 0104 不再尝试（修前逐日各重试 3 次）
        assert 'token' in c.abort_reason

    def test_run_without_token_is_aborted_not_retried(self, tushare_env, capsys):
        tc, cfg, dbp = tushare_env
        pro = FakePro()
        c = _collector(tc, pro, token='', cfg=cfg)
        monkey = pytest.MonkeyPatch()
        monkey.setattr(c, 'getAStockBasic', lambda: pytest.fail('没有 token 不该走到采集步骤'))
        try:
            assert c.run() is False
        finally:
            monkey.undo()
        assert c.aborted is True and pro.calls == []
        assert '采集没有开始' in capsys.readouterr().err


class TestLoaderFixExitCode:
    def test_fix_failure_prints_reason_and_returns_3(self, capsys):
        from finhack.core.loader.collector_loader import CollectorLoader
        loader = CollectorLoader.__new__(CollectorLoader)

        class K:
            abort_reason = 'data/config/ts.conf 里没有填 token'

            def fix(self):
                return False
        loader.klass = K()
        with pytest.raises(SystemExit) as ei:
            loader.fix()
        assert ei.value.code == 3                                   # 修前：rc 0 + 「出现错误」四个字
        assert '没有填 token' in capsys.readouterr().err


# ===========================================================================
# S1 / S2：采集线程的并发上限与等待时限
# ===========================================================================
class TestCollectorThreads:
    def _collector(self, cap, runtime, grace):
        import finhack.collector.tushare.tushare_collector as tc
        c = tc.TushareCollector(SimpleNamespace())
        c.max_concurrent_threads, c.max_thread_runtime, c._join_grace = cap, runtime, grace
        return c

    def test_at_most_cap_threads_alive(self):
        lock = threading.Lock()
        state = {'alive': 0, 'peak': 0}

        class T(threading.Thread):
            def __init__(self):
                super().__init__(daemon=True)
                self.functionName = 'f'

            def run(self):
                with lock:
                    state['alive'] += 1
                    state['peak'] = max(state['peak'], state['alive'])
                time.sleep(0.05)
                with lock:
                    state['alive'] -= 1
        c = self._collector(cap=3, runtime=3600, grace=0)
        c.thread_list = [T() for _ in range(12)]
        assert c._run_threads() == []
        assert state['peak'] <= 3                                      # 修前：12 个一次全起

    def test_stuck_thread_is_not_waited_forever(self):
        class Stuck(threading.Thread):
            def __init__(self):
                super().__init__(daemon=True)
                self.functionName = 'stuck'

            def run(self):
                time.sleep(3)

        class Ok(threading.Thread):
            def __init__(self):
                super().__init__(daemon=True)
                self.functionName = 'ok'

            def run(self):
                pass
        c = self._collector(cap=20, runtime=0, grace=0)
        c.thread_list = [Ok(), Stuck()]
        t0 = time.time()
        failed = c._run_threads()
        assert time.time() - t0 < 2
        assert [name for name, _e in failed] == ['stuck']
