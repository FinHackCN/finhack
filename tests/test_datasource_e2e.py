# -*- coding: utf-8 -*-
"""数据源接入端到端：BaseCollector 落盘 → kline cache 生成 parquet → DataInterface 读回。

这是「数据源接入规范」的闭环验证：只要按 BaseCollector 写入，下游一行代码不用改就能消费。
覆盖 DataInterface 的全部读取策略与 reference 三件套：
  - parquet 策略（单年份、>100 码）/ codebased 策略（少量码）/ timebased 策略（1m、>50 码）
  - 前后复权（读 {market}_adj.csv）、交易日历（读 {market}_calendar.csv，剔除休市日）、股票列表
  - 增量：追加新交易日 → 旧 parquet 失效 → 重建后读回无重复
全部合成数据写入 tmp_path；kline cache 走进程内 DefaultKline（与 tests/test_fresh_env.py 同款做法）。
"""
import os
import types

import numpy as np
import pandas as pd
import pytest

from finhack.collector.baseCollector import BaseCollector
from finhack.library import datasource_schema as ds
from finhack.library.data import DataInterface

K = ds.KLINE_COLUMNS
# 2023 年末 + 2024 年初各 3 个交易日（跨年，验证按年份拆分）
DAYS = ['2023-12-27', '2023-12-28', '2023-12-29', '2024-01-02', '2024-01-03', '2024-01-04']
CAL = ['2023-12-25', '2023-12-26', '2023-12-27', '2023-12-28', '2023-12-29',
       '2023-12-30', '2024-01-01', '2024-01-02', '2024-01-03', '2024-01-04']   # 含 4 个休市日


def _codes(n):
    return [f'{600000 + i}.SH' for i in range(n)]


def _daily(codes, days, base=10.0, shares=10000.0):
    """canonical 口径日线：价格随 (code, day) 可辨，便于逐格对账。"""
    rows = []
    for j, code in enumerate(codes):
        for i, d in enumerate(days):
            c = base + j + i * 0.1
            rows.append((d, code, c, c + 0.2, c - 0.2, c, shares * (i + 1), shares * (i + 1) * c))
    return pd.DataFrame(rows, columns=K)


def _adj(codes, days):
    """复权因子随日期线性上升 1.0 → 1.5，便于验证复权方向。"""
    return pd.DataFrame([(code, d.replace('-', ''), round(1.0 + 0.1 * i, 4))
                         for code in codes for i, d in enumerate(days)],
                        columns=ds.ADJ_COLUMNS)


def _calendar(days):
    """开市日恰好等于 DAYS（其余为休市）——否则「剔除休市日」的断言没有唯一答案。"""
    closed = set(days) - set(DAYS)
    return pd.DataFrame({'exchange': 'SSE', 'cal_date': list(days),
                         'is_open': [0 if d in closed else 1 for d in days], 'pretrade_date': ''})


def _minute(codes, minutes):
    rows = []
    for j, code in enumerate(codes):
        for i, t in enumerate(minutes):
            c = 20.0 + j + i * 0.01
            rows.append((t, code, c, c + 0.01, c - 0.01, c, 100.0 * (i + 1), 100.0 * (i + 1) * c))
    return pd.DataFrame(rows, columns=K)


def _mins(day, n):
    t0 = pd.Timestamp(f'{day} 09:30:00')
    return [(t0 + pd.Timedelta(minutes=i)).strftime('%Y-%m-%d %H:%M:%S') for i in range(n)]


@pytest.fixture
def di(tmp_path):
    interface = DataInterface(project_path=str(tmp_path))
    yield interface
    interface.thread_pool.shutdown(wait=False)


def _cache(monkeypatch, project, **kw):
    """进程内跑 kline cache（对指定项目），等价于 `finhack kline cache ... --project_path=project`。"""
    import finhack.kline.default.default_kline as dk
    monkeypatch.setattr(dk, 'DATA_DIR', os.path.join(project, 'data'))
    monkeypatch.setattr(dk.DefaultKline, '_setup_signal_handlers', lambda self: None)   # 不动本进程的信号处理器
    args = types.SimpleNamespace(**{'market': 'cn_stock', 'freq': '1d', 'year': None, 'force': False, 'append': False, **kw})
    dk.DefaultKline(args).cache()


def _pq(project, freq, year):
    return os.path.join(project, 'data', 'market', 'kline', 'codebased', 'cn_stock', freq, f'{year}.parquet')


# ---------------------------------------------------------------------------
# 日线：parquet 策略 + reference 三件套
# ---------------------------------------------------------------------------
class TestDailyE2E:
    @pytest.fixture
    def project(self, tmp_path, monkeypatch):
        codes = _codes(120)                       # >100 码 → DataInterface 走 parquet 策略
        c = BaseCollector(project_path=str(tmp_path))
        assert c.write_list('cn_stock', pd.DataFrame({'code': codes, 'name': [f'票{i}' for i in range(120)]})).ok
        assert c.write_adj('cn_stock', _adj(codes, DAYS)).ok
        assert c.write_calendar('cn_stock', _calendar(CAL)).ok
        assert c.write_kline('cn_stock', '1d', _daily(codes, DAYS)).ok
        assert not os.path.exists(_pq(str(tmp_path), '1d', 2023))       # 写入即失效旧缓存
        _cache(monkeypatch, str(tmp_path), market='cn_stock', freq='1d')
        return str(tmp_path)

    def test_parquet_built_for_each_year(self, project):
        assert os.path.getsize(_pq(project, '1d', 2023)) > 0
        assert os.path.getsize(_pq(project, '1d', 2024)) > 0

    def test_readback_matches_what_was_written(self, project, di):
        df = di.get_klines(_codes(120), 'cn_stock', '1d', '2023-12-27', '2024-01-04', use_cache=False).reset_index()
        assert len(df) == 120 * 6
        # 逐格对账：canonical(股/元) → 文件(手/千元) 原样读回。
        # 容差用 rtol：下游 kline cache 把价格存成 float32（DefaultKline dtypes，既有行为），读回有 ~1e-7 的相对误差。
        want = _daily(_codes(120), DAYS)
        got = df.sort_values(['code', 'time']).reset_index(drop=True)
        np.testing.assert_allclose(got['close'], want['close'], rtol=1e-5)
        np.testing.assert_allclose(got['volume'], want['volume'] / 100.0, rtol=1e-6)          # 1 万股起 → 100 手
        np.testing.assert_allclose(got['amount'], want['amount'] / 1000.0, rtol=1e-5)         # 元 → 千元
        assert str(got['time'].iloc[0]) == '2023-12-27 09:30:00'                               # 市场本地钟面、09:30 刻

    def test_few_codes_take_codebased_path_and_agree(self, project, di):
        few = _codes(5)
        via_csv = di.get_klines(few, 'cn_stock', '1d', '2023-12-27', '2024-01-04', use_cache=False).reset_index()
        assert len(via_csv) == 5 * 6
        key = ['code', 'time']
        np.testing.assert_allclose(via_csv.sort_values(key)['close'],
                                   _daily(few, DAYS).sort_values(key)['close'], rtol=1e-5)

    def test_back_adjust_scales_by_factor_over_first(self, project, di):
        # 用 10 码（<100，走 codebased 全精度）避免 float32 噪声干扰比值
        codes, rng = _codes(10), ('2023-12-27', '2024-01-04')
        raw = di.get_klines(codes, 'cn_stock', '1d', *rng, use_cache=False).reset_index()
        hfq = di.get_klines(codes, 'cn_stock', '1d', *rng, adj_type='back', use_cache=False).reset_index()
        key = ['code', 'time']
        m = raw.merge(hfq, on=key, suffixes=('_raw', '_adj')).sort_values(key).reset_index(drop=True)
        np.testing.assert_allclose(m['close_adj'] / m['close_raw'], [1.0, 1.1, 1.2, 1.3, 1.4, 1.5] * 10, rtol=1e-6)

    def test_front_adjust_scales_by_last_over_factor(self, project, di):
        codes, rng = _codes(10), ('2023-12-27', '2024-01-04')
        raw = di.get_klines(codes, 'cn_stock', '1d', *rng, use_cache=False).reset_index()
        qfq = di.get_klines(codes, 'cn_stock', '1d', *rng, adj_type='front', use_cache=False).reset_index()
        key = ['code', 'time']
        m = raw.merge(qfq, on=key, suffixes=('_raw', '_adj')).sort_values(key).reset_index(drop=True)
        # 前复权：以最新交易日为基准，历史价格按 adj/last_adj 缩小（末日比值 = 1）
        np.testing.assert_allclose(m['close_adj'] / m['close_raw'],
                                   [f / 1.5 for f in (1.0, 1.1, 1.2, 1.3, 1.4, 1.5)] * 10, rtol=1e-6)

    def test_calendar_drops_closed_days(self, project, di):
        cal = di.get_trading_calendar('cn_stock', '2023-12-25', '2024-01-04', use_cache=False)
        assert [d.isoformat() for d in cal] == DAYS

    def test_stock_list_read_back(self, project, di):
        lst = di.get_stock_list('cn_stock', use_cache=False)
        assert len(lst) == 120 and set(lst['code']) == set(_codes(120))


# ---------------------------------------------------------------------------
# 分钟线：timebased 策略 + codebased 策略一致
# ---------------------------------------------------------------------------
class TestMinuteE2E:
    @pytest.fixture
    def project(self, tmp_path, monkeypatch):
        c = BaseCollector(project_path=str(tmp_path), source='demo')
        assert c.write_kline('cn_stock', '1m', _minute(_codes(60), _mins('2024-01-02', 240))).ok
        tb = os.path.join(str(tmp_path), 'data', 'market', 'kline', 'timebased', 'cn_stock', '1m', '2024', '01', '02')
        # 目录内容按名字比：listdir 的顺序是文件系统的 readdir 顺序，GitHub runner 上与本地不同
        assert sorted(os.listdir(tb)) == ['cn_stock_kline_demo.csv', 'cn_stock_kline_merged.csv', 'cn_stock_kline_merged.meta']
        assert open(os.path.join(tb, 'cn_stock_kline_merged.meta')).read() == 'sources=demo\ntag=single(demo)\n'
        _cache(monkeypatch, str(tmp_path), freq='1m')
        return str(tmp_path)

    def test_parquet_built(self, project):
        assert os.path.getsize(_pq(project, '1m', 2024)) > 0

    def test_timebased_path_many_codes(self, project, di):
        df = di.get_klines(_codes(60), 'cn_stock', '1m', '2024-01-02', '2024-01-02', use_cache=False).reset_index()
        assert len(df) == 60 * 240
        assert str(df['time'].min()) == '2024-01-02 09:30:00' and str(df['time'].max()) == '2024-01-02 13:29:00'
        # 值与写入一致（merged 为 %.3f，本样本两位小数无损）
        want = _minute(_codes(60), _mins('2024-01-02', 240))
        got = df.sort_values(['code', 'time']).reset_index(drop=True)
        np.testing.assert_allclose(got['close'], want.sort_values(['code', 'time'])['close'])

    def test_codebased_path_few_codes_agrees_with_timebased(self, project, di):
        """少量码走 codebased（全精度）、多码走 timebased（merged %.3f）：同一批数据两条路径必须一致。"""
        few = _codes(10)
        via_csv = di.get_klines(few, 'cn_stock', '1m', '2024-01-02', '2024-01-02', use_cache=False).reset_index()
        via_tb = di.get_klines(_codes(60), 'cn_stock', '1m', '2024-01-02', '2024-01-02', use_cache=False).reset_index()
        via_tb = via_tb[via_tb['code'].isin(few)]
        assert len(via_csv) == len(via_tb) == 10 * 240
        a = via_csv.sort_values(['code', 'time']).reset_index(drop=True)
        b = via_tb.sort_values(['code', 'time']).reset_index(drop=True)
        np.testing.assert_allclose(a['close'], b['close'])
        np.testing.assert_allclose(a['volume'], b['volume'])          # 1m 股/元：不换算


# ---------------------------------------------------------------------------
# 增量：追加交易日 → 缓存失效 → 重建无重复
# ---------------------------------------------------------------------------
class TestIncrementalE2E:
    def test_append_days_rebuild_no_duplicates(self, tmp_path, monkeypatch):
        codes, proj = _codes(3), str(tmp_path)
        c = BaseCollector(project_path=proj)
        c.write_kline('cn_stock', '1d', _daily(codes, DAYS[:3]))
        first = _daily(codes, DAYS[:3])
        _cache(monkeypatch, proj)
        assert os.path.exists(_pq(proj, '1d', 2023))

        c.write_kline('cn_stock', '1d', _daily(codes, DAYS[2:]))                 # 重叠 1 天 + 新增 3 天
        second = _daily(codes, DAYS[2:])                                         # 重叠日价格按新一批重算 → 新值生效
        assert not os.path.exists(_pq(proj, '1d', 2023))                          # 旧缓存失效
        _cache(monkeypatch, proj)

        di = DataInterface(project_path=proj)
        try:
            # 不给范围时 DataInterface 只扫近年（2023 不在默认窗口）——显式给区间
            df = di.get_klines(codes, 'cn_stock', '1d', '2023-12-27', '2024-01-04', use_cache=False).reset_index()
        finally:
            di.thread_pool.shutdown(wait=False)
        assert len(df) == 3 * 6 and not df.duplicated(subset=['code', 'time']).any()
        # 期望 = 先写的前两天 + 后写的四天（重叠的 12-29 取后写值）
        want = (pd.concat([first, second]).assign(_d=lambda x: x['time'].astype(str).str.slice(0, 10))
                .drop_duplicates(subset=['code', '_d'], keep='last')
                .sort_values(['code', '_d']).reset_index(drop=True))
        got = df.assign(_d=df['time'].astype(str).str.slice(0, 10)).sort_values(['code', '_d']).reset_index(drop=True)
        assert got['_d'].tolist() == want['_d'].tolist()
        np.testing.assert_allclose(got['close'], want['close'], rtol=1e-5)
