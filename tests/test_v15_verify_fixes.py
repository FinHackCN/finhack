# -*- coding: utf-8 -*-
"""v15 独立复核（2026-12-15）发现的三处回归 / 缺口的修复——修前红、修后绿。

  B26  DataCenter 缓存自愈：「已核实」原来在触发时就记下，重载本身失败（数据源瞬断抛异常）也算已核实 →
       (tmax, query_end) 不变就永远不再自愈。现在要等缓存对象真的被重载替换过才标记；重载没完成 → 下个回测日照常重试。
  B94  akshare 防覆盖护栏：只数文件数时，行情只以年分片 {年}.parquet 存放（十几个文件 = 全市场十几年）的项目被当成
       没有行情而放行。现在年分片按 parquet 元数据行数计（读不了按 1000）。
  B85  BaseCollector.write_db：删除 / 核对用 CAST(trade_date AS VARCHAR) IN (…) 让 trade_date 索引失效
       （生产 1,773 万行表上每次全表扫描约 1 秒）。trade_date 是文本时改写 trade_date IN (…)；不是文本才退回 CAST。
全部用临时目录 / 临时 SQLite / 假数据源，不碰生产、不联网。"""
import datetime
import logging
import sqlite3
from datetime import datetime as dt
from types import SimpleNamespace

import pandas as pd
import pytest
from loguru import logger

import test_collector_delete_then_write as base
from conftest import FakeDataInterface, make_daily_bars

A, B = '000001.SZ', '600036.SH'
TABLE = 'astock_price_daily'
project = base.project                      # noqa: F401 - pytest fixture


# ---------------------------------------------------------------- B26
class _FlakyOnceDI(FakeDataInterface):
    def __init__(self, bars, raise_on):
        super().__init__(bars)
        self.raise_on = raise_on

    def get_klines(self, codes, market='cn_stock', freq='1d', start_date=None, end_date=None, fields=None,
                   adj_type='none', use_cache=True):
        if len(self.calls) + 1 == self.raise_on:
            self.calls.append({'boom': True})
            raise ConnectionError('数据源瞬断')
        return super().get_klines(codes, market, freq, start_date, end_date, fields, adj_type, use_cache)


class TestB26ReloadFailure:
    def test_failed_reload_does_not_count_as_verified(self, monkeypatch, caplog):
        """第 3 个回测日自愈触发、重载时数据源瞬断；第 4 日数据源恢复且多了 12-30 的 bar → 必须再次自愈并读到 12-30。
        tmax 变了（12-29 → 12-30）按设计允许再核实一次（第 5 日 1 次），之后 (tmax, query_end) 不变 → 不再重载。"""
        import finhack.trader.backtest.core.data_center as dc_mod
        bars = make_daily_bars({A: [('2023-12-27', 1.0), ('2023-12-28', 1.0), ('2023-12-29', 1.0)],
                                B: [('2023-12-27', 2.0), ('2023-12-28', 2.0), ('2023-12-29', 2.0)]})
        fake = _FlakyOnceDI(bars, raise_on=2)
        monkeypatch.setattr(dc_mod, 'get_data_interface', lambda project_path: fake)
        dc = dc_mod.DataCenter('/tmp/dummy-project', 'cn_stock', '1d')
        dc.set_context({'settings': {'market': 'cn_stock', 'freq': '1d'}, 'current_dt': dt(2024, 1, 2, 9, 0)})
        caplog.set_level(logging.INFO, logger='finhack.trader.backtest.core.data_center')
        n_heal = lambda: len([r for r in caplog.records if '[缓存自愈]' in r.message])
        try:
            dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')      # 建缓存
            dc.context['current_dt'] = dt(2024, 1, 3, 9, 0)
            with pytest.raises(ConnectionError):
                dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')  # 自愈 1：重载失败
            assert n_heal() == 1
            fake.bars = pd.concat([fake.bars, make_daily_bars({A: [('2023-12-30', 1.1)], B: [('2023-12-30', 2.1)]})]).sort_index()
            dc.context['current_dt'] = dt(2024, 1, 4, 9, 0)
            out = dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')  # 自愈 2：重载成功
            assert n_heal() == 2
            assert str(out.index.get_level_values('time').max())[:10] == '2023-12-30'
            dc.context['current_dt'] = dt(2024, 1, 5, 9, 0)
            dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')      # tmax 变了：再核实 1 次
            assert n_heal() == 3
            for day in (8, 9, 10):                                                               # 之后不再重载
                dc.context['current_dt'] = dt(2024, 1, day, 9, 0)
                dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')
            assert n_heal() == 3
        finally:
            dc.close()

    def test_same_day_after_failed_reload_still_debounced(self, monkeypatch, caplog):
        """同一天内重载失败后不立刻重试（保持「每回测日最多一次」）；下个回测日再重试。"""
        import finhack.trader.backtest.core.data_center as dc_mod
        bars = make_daily_bars({A: [('2023-12-27', 1.0), ('2023-12-28', 1.0), ('2023-12-29', 1.0)]})
        fake = _FlakyOnceDI(bars, raise_on=2)
        monkeypatch.setattr(dc_mod, 'get_data_interface', lambda project_path: fake)
        dc = dc_mod.DataCenter('/tmp/dummy-project', 'cn_stock', '1d')
        dc.set_context({'settings': {'market': 'cn_stock', 'freq': '1d'}, 'current_dt': dt(2024, 1, 3, 9, 0)})
        caplog.set_level(logging.INFO, logger='finhack.trader.backtest.core.data_center')
        n_heal = lambda: len([r for r in caplog.records if '[缓存自愈]' in r.message])
        try:
            dc.get_klines([A], freq='1d', start_time='2023-12-01', end_time='2023-12-31')      # 建缓存
            with pytest.raises(ConnectionError):
                dc.get_klines([A], freq='1d', start_time='2023-12-01', end_time='2023-12-31')  # 自愈：重载失败
            dc.get_klines([A], freq='1d', start_time='2023-12-01', end_time='2023-12-31')      # 同日：去抖
            assert n_heal() == 1
            dc.context['current_dt'] = dt(2024, 1, 4, 9, 0)
            dc.get_klines([A], freq='1d', start_time='2023-12-01', end_time='2023-12-31')      # 次日：重试成功
            assert n_heal() == 2
        finally:
            dc.close()


# ---------------------------------------------------------------- B94
class _OneDayClient:
    def stock_info_a_code_name(self):
        return pd.DataFrame({'code': ['600000.SH'], 'name': ['x']})

    def tool_trade_date_hist_sina(self):
        return pd.DataFrame({'trade_date': [datetime.date(2024, 1, 2)]})

    def stock_zh_a_hist(self, symbol, period='daily', start_date='', end_date='', adjust=''):
        return pd.DataFrame({'日期': ['2024-01-02'], '开盘': [10.0], '收盘': [10.0], '最高': [10.1], '最低': [9.9],
                             '成交量': [1000.0], '成交额': [1000000.0]})


def _collector(root):
    pytest.importorskip('akshare')
    from finhack.collector.akshare import akshare_collector as ac
    return ac.AkshareCollector(project_path=str(root), client=_OneDayClient(),
                               args=SimpleNamespace(start_date='20240101', end_date='20240131',
                                                    request_interval=0, retry_waits='0'))


def _seed_list(root, n=5000):
    p = root / 'data' / 'market' / 'reference' / 'cn_stock' / 'cn_stock_list.csv'
    p.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({'code': [f'{600000 + i}.SH' for i in range(n)], 'name': 'x'}).to_csv(p, index=False)


def _guard(root):
    try:
        _collector(root)._guard_existing_data()
        return 'pass'
    except SystemExit as e:
        return f'block:{e}'


def _year_shard(path, rows):
    pd.DataFrame({'code': [f'{600000 + i % 5000}.SH' for i in range(rows)], 'time': ['2024-01-02'] * rows,
                  'close': [1.0] * rows}).to_parquet(path, index=False)


class TestB94YearShards:
    def test_year_sharded_full_market_layout_blocks(self, tmp_path):
        """行情只有年分片 {年}.parquet（每个 = 全市场一年）：护栏要拦（修前：17 个文件 < 1000 → 放行）。"""
        _seed_list(tmp_path)
        d = tmp_path / 'data/market/kline/codebased/cn_stock/1d'
        d.mkdir(parents=True)
        for y in range(2010, 2027):
            _year_shard(d / f'{y}.parquet', 5000)
        res = _guard(tmp_path)
        assert res.startswith('block:') and 'overwrite=true' in res

    def test_small_year_shards_pass(self, tmp_path):
        """年分片只有几百行（两三只标的的试跑项目）→ 不算存量，放行。"""
        _seed_list(tmp_path)
        d = tmp_path / 'data/market/kline/codebased/cn_stock/1d'
        d.mkdir(parents=True)
        for y in (2023, 2024):
            _year_shard(d / f'{y}.parquet', 400)
        assert _guard(tmp_path) == 'pass'

    def test_unreadable_year_shard_counts_as_established(self, tmp_path):
        """年分片读不出元数据（损坏 / 正在写）→ 按 1000 计，宁可多拦。"""
        _seed_list(tmp_path)
        d = tmp_path / 'data/market/kline/codebased/cn_stock/1d'
        d.mkdir(parents=True)
        (d / '2024.parquet').write_bytes(b'not a parquet')
        assert _guard(tmp_path).startswith('block:')

    def test_per_code_parquet_in_year_dirs_count_one_each(self, tmp_path):
        """年目录下的每标的 parquet 仍按 1 只计（不是年分片）。"""
        _seed_list(tmp_path)
        d = tmp_path / 'data/market/kline/codebased/cn_stock/1d/2024'
        d.mkdir(parents=True)
        for i in range(1200):
            _year_shard(d / f'{600000 + i}.SH.parquet', 3)
        assert _guard(tmp_path).startswith('block:')
        (d / f'{600000}.SH.parquet').unlink()
        for i in range(1, 1200):                                   # 清到 999 个
            if i < 201:
                (d / f'{600000 + i}.SH.parquet').unlink()
        assert _guard(tmp_path) == 'pass'


# ---------------------------------------------------------------- B85
class TestB85IndexedPredicate:
    def _bc(self):
        from finhack.collector.baseCollector import BaseCollector
        return BaseCollector.__new__(BaseCollector)

    def _rows_df(self, day, codes=(A, B)):
        return pd.DataFrame([(c, day, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0) for c in codes],
                            columns=['ts_code', 'trade_date', 'open', 'high', 'low', 'close', 'vol', 'amount'])

    def test_text_dates_use_index_friendly_predicate(self, project, monkeypatch):
        from finhack.collector.baseCollector import BaseCollector
        from finhack.library.db import DB
        assert BaseCollector._trade_date_is_text('no_such_table_xyz', 'tushare') is True    # 查不了 → 按文本
        DB.safe_to_sql(self._rows_df('20240102'), TABLE, 'tushare', index=False)
        assert BaseCollector._trade_date_is_text(TABLE, 'tushare') is True
        seen = []
        real = DB.delete_strictly
        monkeypatch.setattr(DB, 'delete_strictly', staticmethod(lambda sql, *a, **k: seen.append(sql) or real(sql, *a, **k)))
        n = self._bc().write_db(self._rows_df('20240103'), TABLE, 'tushare')
        assert n == 2 and len(base._table(project, TABLE)) == 4
        assert seen and all('trade_date IN (' in s and 'CAST(' not in s for s in seen), seen
        # 走索引：临时表上建 trade_date 索引后，查询计划应是 SEARCH 而不是 SCAN
        con = sqlite3.connect(project.sq)
        con.execute(f'CREATE INDEX IF NOT EXISTS ix_td ON {TABLE}(trade_date)')
        plan = ' '.join(r[-1] for r in con.execute(
            f"EXPLAIN QUERY PLAN SELECT COUNT(*) FROM {TABLE} WHERE ts_code = 'x' AND trade_date IN ('20240103')"))
        con.close()
        assert 'SEARCH' in plan and 'SCAN' not in plan, plan

    def test_non_text_dates_fall_back_to_cast(self, project, monkeypatch):
        """trade_date 列里是数字（非文本）→ 仍用 CAST 写法，口径不变。"""
        from finhack.collector.baseCollector import BaseCollector
        from finhack.library.db import DB
        con = sqlite3.connect(project.sq)
        con.execute(f'CREATE TABLE {TABLE}(ts_code TEXT, trade_date INTEGER, open REAL, high REAL, low REAL, close REAL, vol REAL, amount REAL)')
        con.executemany(f'INSERT INTO {TABLE} VALUES (?,?,?,?,?,?,?,?)', [(A, 20240102, 1, 2, 3, 4, 5, 6), (B, 20240102, 1, 2, 3, 4, 5, 6)])
        con.commit()
        con.close()
        assert BaseCollector._trade_date_is_text(TABLE, 'tushare') is False
        seen = []
        real = DB.delete_strictly
        monkeypatch.setattr(DB, 'delete_strictly', staticmethod(lambda sql, *a, **k: seen.append(sql) or real(sql, *a, **k)))
        self._bc().write_db(self._rows_df('20240103'), TABLE, 'tushare')
        assert seen and all('CAST(trade_date AS VARCHAR) IN (' in s for s in seen), seen
