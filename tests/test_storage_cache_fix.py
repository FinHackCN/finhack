# -*- coding: utf-8 -*-
"""存储与缓存模块缺陷修复红测（S1/S2/S3/S4/S5/S6/S7/S9）。

对应审计报告 `artifacts/storage-cache-audit.md`（工作区
20261022_0204-9ad2/tasks/05-11月04日-18-38）。每个用例在修复前运行必须失败（红），
修复后必须通过（绿）；标注 [guard] 的用例是防护性断言（修复前后都应通过）。

- S1 Parquet 中断恢复静默丢数据（default_kline.py）
- S2 1m get_quotes/get_minute_prices 快速路径返回未来 bar（data_center.py）
- S3 1m 快速路径忽略 adj_type（data_center.py）
- S4 get_klines 不按请求时间过滤（data.py timebased/CSV 两路径）
- S5 Parquet 精度：crypto volume 取整 / 价格 float32（default_kline.py 写入端）
- S6 后复权基准因子按文件行序取（data.py _apply_adjustment）
- S7 get_trading_calendar 无日期参数返回非交易日（data.py）
- S9 缓存命中返回同一可变对象（data.py get_klines）
- S8 顺带：_apply_adjustment 每标的重复全表调用复权因子
"""
import importlib
import os
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from conftest import FakeDataInterface


# ---------------------------------------------------------------------------
# 基建
# ---------------------------------------------------------------------------

def make_minute_bars(series):
    """series: {code: [(ts, close), ...]} → MultiIndex(time,code) 1m bar 表。"""
    rows = []
    for code, pts in series.items():
        for ts, close in pts:
            t = pd.Timestamp(ts)
            rows.append((t, code, close, close, close, close, 100.0, close * 100.0))
    df = pd.DataFrame(
        rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount'])
    return df.set_index(['time', 'code']).sort_index()


def _bars_1m():
    """000001.SZ 2024-01-16 09:30~10:30 每分钟一根，close = 10.00 + i*0.01。"""
    pts = []
    t = pd.Timestamp('2024-01-16 09:30:00')
    for i in range(61):
        pts.append((t.strftime('%Y-%m-%d %H:%M:%S'), 10.0 + i * 0.01))
        t += pd.Timedelta(minutes=1)
    return make_minute_bars({'000001.SZ': pts})


class MinuteFakeDataInterface(FakeDataInterface):
    """父类只支持 1d；这里放宽到 1m（复权缩放/窗口切片逻辑与父类一致）。"""

    def get_klines(self, codes, market='cn_stock', freq='1d', start_date=None,
                   end_date=None, fields=None, adj_type='none', use_cache=True):
        if isinstance(codes, str):
            codes = [codes]
        codes = list(codes)
        self.calls.append({'codes': codes, 'market': market, 'freq': freq,
                           'adj_type': adj_type or 'none',
                           'start': str(start_date), 'end': str(end_date)})
        df = self.bars
        if df.empty or freq not in ('1d', '1m'):
            return df.iloc[0:0].copy()
        df = df[df.index.get_level_values('code').isin(codes)]
        if start_date is not None:
            df = df[df.index.get_level_values('time') >= pd.to_datetime(start_date)]
        if end_date is not None:
            df = df[df.index.get_level_values('time') <= pd.to_datetime(end_date)]
        df = df.copy()
        if adj_type in ('front', 'back') and market in self.adjustable_markets:
            k = self.ADJ_SCALE if adj_type == 'back' else 1.0 / self.ADJ_SCALE
            for col in ('open', 'high', 'low', 'close'):
                if col in df.columns:
                    df[col] = df[col] * k
        if fields:
            df = df[[f for f in fields if f in df.columns]]
        return df


@pytest.fixture
def dc_1m_factory(monkeypatch):
    """构造 1m 回测 DataCenter（假数据接口），teardown 时 close。"""
    import finhack.trader.backtest.core.data_center as dc_mod
    created = []

    def _make(bars, market='cn_stock', current_dt=None):
        fake = MinuteFakeDataInterface(bars)
        monkeypatch.setattr(dc_mod, 'get_data_interface', lambda p: fake)
        dc = dc_mod.DataCenter('/tmp/dummy-project', market, '1m')
        created.append(dc)
        dc.set_context({'settings': {'market': market, 'freq': '1m'},
                        'current_dt': current_dt})
        return dc, fake

    yield _make
    for dc in created:
        dc.close()


def _bare_di(tmp_path):
    """绕过 __init__ 构造最小 DataInterface（零磁盘预加载、零后台线程）。"""
    from finhack.library.data import DataInterface, LRUCache
    di = object.__new__(DataInterface)
    di.project_path = str(tmp_path)
    di.data_dir = os.path.join(str(tmp_path), 'data')
    di.market_data_dir = os.path.join(di.data_dir, 'market')
    di.reference_data_dir = os.path.join(di.market_data_dir, 'reference')
    di.kline_cache = LRUCache(100, 3600)
    di.reference_cache = LRUCache(100, 3600)
    di.calendar_cache = LRUCache(100, 3600)
    di.adj_factors_cache = {}
    di.thread_pool = ThreadPoolExecutor(max_workers=2)
    di._tb_file_df_cache = OrderedDict()
    di._tb_file_df_cache_max = 4
    di._tb_index_dir = None
    di._cb_daterange_cache = {}
    return di


def _dk(tmp_path, monkeypatch, market):
    """构造 DefaultKline，DATA_DIR 指向沙盒、不注册信号处理器。"""
    dk_mod = importlib.import_module('finhack.kline.default.default_kline')
    monkeypatch.setattr(dk_mod, 'DATA_DIR', str(tmp_path))
    monkeypatch.setattr(dk_mod.DefaultKline, '_setup_signal_handlers', lambda self: None)
    args = SimpleNamespace(market=market, freq='1m', year=2024, force=False, append=False)
    return dk_mod, dk_mod.DefaultKline(args)


def _write_csv(source_dir, code, rows):
    os.makedirs(source_dir, exist_ok=True)
    with open(os.path.join(source_dir, f"{code}.csv"), 'w') as f:
        f.write('\n'.join(rows))


def _parquet_of(tmp_path, market, freq, year):
    return os.path.join(str(tmp_path), 'market', 'kline', 'codebased', market, freq,
                        f"{year}.parquet")


def _parquet_codes(target):
    return set(pq.read_table(target, columns=['code']).column('code').to_pylist())


# ---------------------------------------------------------------------------
# S1：Parquet 缓存中断恢复静默丢数据
# ---------------------------------------------------------------------------

def _s1_env(tmp_path):
    """60 个 code 的 cn_fund 日线 CSV（每 code 2 行）。"""
    sd = os.path.join(str(tmp_path), 'market', 'kline', 'codebased', 'cn_fund', '1d', '2024')
    codes = [f"16{i:04d}.SZ" for i in range(60)]
    for code in codes:
        _write_csv(sd, code, [
            f"2024-01-02 09:30:00+08:00,{code},1.0,1.0,1.0,1.0,100,100.0",
            f"2024-01-03 09:30:00+08:00,{code},1.0,1.0,1.0,1.1,100,110.0",
        ])
    return sd, codes


def test_s1_interrupt_then_rerun_keeps_all_codes(tmp_path, monkeypatch):
    """写完第一批 50 个文件后被中断；二次运行（不带 force）不得丢 code。"""
    dk_mod, k = _dk(tmp_path, monkeypatch, 'cn_fund')
    sd, codes = _s1_env(tmp_path)

    orig_read_csv = dk_mod.pd.read_csv
    state = {'n': 0}

    def fake_read_csv(*a, **kw):
        state['n'] += 1
        if state['n'] > 50:
            raise KeyboardInterrupt
        return orig_read_csv(*a, **kw)

    monkeypatch.setattr(dk_mod.pd, 'read_csv', fake_read_csv)
    k._process_year('cn_fund', '1d', 2024)   # 内部捕获 KeyboardInterrupt
    dk_mod.pd.read_csv = orig_read_csv       # 手动还原（monkeypatch teardown 亦兜底）

    target = _parquet_of(tmp_path, 'cn_fund', '1d', 2024)
    assert state['n'] == 51, '前置条件：中断发生在第 51 个文件'
    assert not os.path.exists(target), '中断后不应存在看似完整的目标 parquet'

    # 二次运行（不带 force）
    k2 = dk_mod.DefaultKline(SimpleNamespace(
        market='cn_fund', freq='1d', year=2024, force=False, append=False))
    k2._process_year('cn_fund', '1d', 2024)

    assert os.path.exists(target)
    got = _parquet_codes(target)
    assert len(got) == 60, f'中断后重跑丢了 {60 - len(got)} 个 code（S1）'


def test_s1_stale_recovery_file_forces_full_rebuild(tmp_path, monkeypatch):
    """旧版本遗留的 .recovery（声称已处理 50 个）必须触发全量重建，不得只写剩余。"""
    dk_mod, _ = _dk(tmp_path, monkeypatch, 'cn_fund')
    sd, codes = _s1_env(tmp_path)
    target = _parquet_of(tmp_path, 'cn_fund', '1d', 2024)

    with open(target + '.recovery', 'w') as f:
        f.write('\n'.join(f"{c}.csv" for c in codes[:50]))

    k = dk_mod.DefaultKline(SimpleNamespace(
        market='cn_fund', freq='1d', year=2024, force=False, append=False))
    assert k._process_year('cn_fund', '1d', 2024) is True

    got = _parquet_codes(target)
    assert len(got) == 60, f'.recovery 恢复只写了 {len(got)} 个 code（S1）'
    assert not os.path.exists(target + '.recovery')


# ---------------------------------------------------------------------------
# S2：1m 快速路径返回未来 bar
# ---------------------------------------------------------------------------

def test_s2_quotes_no_future_bar_before_first_minute(dc_1m_factory):
    """盘前 09:20 查询：当日 09:30 首根 bar 尚未收盘，不得返回其价格。"""
    dc, _ = dc_1m_factory(_bars_1m(), current_dt=datetime(2024, 1, 16, 9, 20))
    q = dc.get_quotes(['000001.SZ'], freq='1m', time=datetime(2024, 1, 16, 9, 20))
    assert q.empty, f'盘前拿到未来 bar: {q.to_dict()}'


def test_s2_quotes_sees_only_closed_bar(dc_1m_factory):
    """10:13:00 查询只能看到 10:12 bar（引擎不变量：分钟 M 只可见 ≤M-1）。"""
    dc, _ = dc_1m_factory(_bars_1m(), current_dt=datetime(2024, 1, 16, 10, 13))
    t = datetime(2024, 1, 16, 10, 13)
    q1 = dc.get_quotes(['000001.SZ'], freq='1m', time=t)          # 首查：日级缓存路径
    assert float(q1.loc['000001.SZ', 'close']) == pytest.approx(10.42)
    q2 = dc.get_quotes(['000001.SZ'], freq='1m', time=t)          # 再查：价格字典路径
    assert float(q2.loc['000001.SZ', 'close']) == pytest.approx(10.42)


def test_s2_minute_prices_no_future_bar(dc_1m_factory):
    """撮合取价同样不得返回未来 bar；盘前无已收盘 bar 时应返回空。"""
    dc, _ = dc_1m_factory(_bars_1m(), current_dt=datetime(2024, 1, 16, 9, 20))
    p = dc.get_minute_prices(['000001.SZ'], 'cn_stock', '1m', datetime(2024, 1, 16, 9, 20))
    assert p == {}, f'撮合盘前拿到未来 bar: {p}'

    p2 = dc.get_minute_prices(['000001.SZ'], 'cn_stock', '1m', datetime(2024, 1, 16, 10, 13))
    assert p2['000001.SZ']['close'] == pytest.approx(10.42)


def test_s2_month_cache_quotes_sees_only_closed_bar(dc_1m_factory):
    """月缓存路径（预加载）同样不得返回当根 bar。"""
    dc, _ = dc_1m_factory(_bars_1m(), current_dt=datetime(2024, 1, 16, 10, 13))
    t = datetime(2024, 1, 16, 10, 13)
    # 直接把全天数据塞进月缓存（模拟预加载），绕过日级缓存路径
    dc.kline_cache['cn_stock_1m_2024-01'] = _bars_1m()
    q = dc.get_quotes(['000001.SZ'], freq='1m', time=t)
    assert float(q.loc['000001.SZ', 'close']) == pytest.approx(10.42)


# ---------------------------------------------------------------------------
# S3：1m 快速路径忽略 adj_type
# ---------------------------------------------------------------------------

def test_s3_quotes_respects_adj_type(dc_1m_factory):
    """请求后复权（back ×10）不得返回原始价。"""
    dc, _ = dc_1m_factory(_bars_1m(), current_dt=datetime(2024, 1, 16, 10, 13))
    q = dc.get_quotes(['000001.SZ'], freq='1m',
                      time=datetime(2024, 1, 16, 10, 13), adj_type='back')
    got = float(q.loc['000001.SZ', 'close'])
    assert got == pytest.approx(10.42 * 10.0), f'adj_type=back 返回了未复权价 {got}（S3）'


def test_s3_adj_klines_same_day_wider_query_not_truncated(dc_1m_factory):
    """【S4 配套回归】同日窄窗口首查不得把月缓存截断在首查时刻。

    S3 守卫让 1m 复权请求跳过日级缓存走 DataInterface，S4 又按请求窗口精确裁剪；
    二者叠加时回写的月缓存在回测当日只到首查时刻，而月缓存自愈按日期粒度判定
    （同日不触发）→ 同日更晚的宽窗口查询命中月缓存丢中间 bar（实测 11:00 再查只到 10:13）。
    """
    for adj in ('back', 'none'):
        dc, _ = dc_1m_factory(_bars_1m(), current_dt=datetime(2024, 1, 16, 10, 13))
        k1 = dc.get_klines(['000001.SZ'], freq='1m', start_time='2024-01-16 09:00:00',
                           end_time='2024-01-16 10:13:00', adj_type=adj)
        assert k1.index.get_level_values('time').max() == pd.Timestamp('2024-01-16 10:12:00')
        dc.context['current_dt'] = datetime(2024, 1, 16, 11, 0)
        k2 = dc.get_klines(['000001.SZ'], freq='1m', start_time='2024-01-16 09:00:00',
                           end_time='2024-01-16 11:00:00', adj_type=adj)
        # 返回给策略的数据不得越过回测时间（防未来），且不得丢首查时刻之后的 bar
        assert k2.index.get_level_values('time').max() == pd.Timestamp('2024-01-16 10:30:00'), \
            f'adj={adj}: 同日宽窗口查询被月缓存快照截断（max={k2.index.get_level_values("time").max()}）'
        assert len(k2) == 61, f'adj={adj}: 应拿到当日全部 61 根已收盘 bar，实得 {len(k2)}'
        if adj == 'back':
            assert float(k2['close'].iloc[-1]) == pytest.approx(10.60 * 10.0)


# ---------------------------------------------------------------------------
# S4：get_klines 不按请求时间过滤
# ---------------------------------------------------------------------------

def test_s4_timebased_respects_time_window(tmp_path, monkeypatch):
    """timebased 路径：请求 10:00~10:05 不得返回整天（含 14:00）数据。"""
    monkeypatch.setenv('DISABLE_TIMEBASED_EARLY_EXIT', '1')
    di = _bare_di(tmp_path)
    monkeypatch.setattr(di, '_get_tb_byte_index', lambda p: None)

    day_dir = os.path.join(di.market_data_dir, 'kline', 'timebased',
                           'cn_fund', '1m', '2024', '06', '03')
    os.makedirs(day_dir)
    codes = [f"15{i:04d}.SZ" for i in range(60)]  # >50 触发 timebased 路径
    lines = []
    for code in codes:
        for hm in ('10:00:00', '10:01:00', '10:02:00', '10:03:00', '10:04:00',
                   '10:05:00', '14:00:00', '14:01:00'):
            lines.append(f"2024-06-03 {hm},{code},1.0,1.0,1.0,1.0,100,100.0")
    with open(os.path.join(day_dir, 'cn_fund_kline_1m.csv'), 'w') as f:
        f.write('\n'.join(lines))

    df = di.get_klines(codes=codes, market='cn_fund', freq='1m',
                       start_date='2024-06-03 10:00:00',
                       end_date='2024-06-03 10:05:00', adj_type='none')
    assert not df.empty
    assert len(df) <= 360, f'timebased 返回 {len(df)} 行（应 ≤360，整天为 480 行）（S4）'
    assert df.index.get_level_values('time').max() <= pd.Timestamp('2024-06-03 10:05:59')


def test_s4_codebased_csv_respects_time_window(tmp_path, monkeypatch):
    """codebased CSV 路径：normalize() 到整天属于放宽，必须按原始起止过滤。"""
    monkeypatch.setenv('DISABLE_TIMEBASED_EARLY_EXIT', '1')
    di = _bare_di(tmp_path)
    monkeypatch.setattr(di, '_get_tb_byte_index', lambda p: None)

    year_dir = os.path.join(di.market_data_dir, 'kline', 'codebased', 'cn_fund', '1m', '2024')
    os.makedirs(year_dir)
    codes = ['000001.SZ', '000002.SZ', '000003.SZ']
    for code in codes:
        _write_csv(year_dir, code, [
            f"2024-06-03 10:00:00,{code},1.0,1.0,1.0,1.0,100,100.0",
            f"2024-06-03 10:05:00,{code},1.0,1.0,1.0,1.0,100,100.0",
            f"2024-06-03 14:00:00,{code},1.0,1.0,1.0,1.0,100,100.0",
        ])

    df = di.get_klines(codes=codes, market='cn_fund', freq='1m',
                       start_date='2024-06-03 10:00:00',
                       end_date='2024-06-03 10:05:00', adj_type='none')
    assert not df.empty
    assert len(df) == 6, f'CSV 路径返回 {len(df)} 行（应 6 行，整天为 9 行）（S4）'


# ---------------------------------------------------------------------------
# S5：Parquet 写入端精度（crypto volume 取整 / 价格 float32）
# ---------------------------------------------------------------------------

def test_s5_crypto_volume_and_price_precision(tmp_path, monkeypatch):
    """crypto volume 必须保留小数；价格列必须 float64。"""
    market = 'global_cryptospot'
    dk_mod, k = _dk(tmp_path, monkeypatch, market)
    sd = os.path.join(str(tmp_path), 'market', 'kline', 'codebased', market, '1m', '2024')
    _write_csv(sd, 'BTCUSDT', [
        '2024-01-02 08:00:00+08:00,BTCUSDT,50000.5,50100.5,49900.5,50050.5,0.28,14014.14',
        '2024-01-02 08:01:00+08:00,BTCUSDT,50050.5,50150.5,50000.5,50100.123,0.31,15531.03',
        '2024-01-02 08:02:00+08:00,BTCUSDT,50100.123,50200.0,50100.0,50150.9,0.49,24574.0',
    ])
    assert k._process_year(market, '1m', 2024) is True

    target = _parquet_of(tmp_path, market, '1m', 2024)
    schema = pq.read_schema(target)
    for col in ('open', 'high', 'low', 'close'):
        assert schema.field(col).type == pa.float64(), \
            f'{col} 为 {schema.field(col).type}（S5: float32 精度损失）'
    assert schema.field('volume').type == pa.float64(), \
        f'volume 为 {schema.field("volume").type}（S5: crypto volume 被取整）'
    vols = pq.read_table(target, columns=['volume']).column('volume').to_pylist()
    assert vols[0] == pytest.approx(0.28), f'volume 0.28 被写成 {vols[0]}（S5）'


def test_s5_cn_volume_still_integer(tmp_path, monkeypatch):
    """[guard] A 股/基金等整数股数市场的 volume 取整行为保留（Int64）。"""
    market = 'cn_fund'
    dk_mod, k = _dk(tmp_path, monkeypatch, market)
    sd = os.path.join(str(tmp_path), 'market', 'kline', 'codebased', market, '1m', '2024')
    _write_csv(sd, '159218.SZ', [
        '2024-01-02 09:30:00+08:00,159218.SZ,1.5,1.6,1.4,1.55,9431800.0,14619.29',
    ])
    assert k._process_year(market, '1m', 2024) is True

    target = _parquet_of(tmp_path, market, '1m', 2024)
    schema = pq.read_schema(target)
    assert pa.types.is_integer(schema.field('volume').type)
    assert schema.field('close').type == pa.float64()


# ---------------------------------------------------------------------------
# S6：后复权基准因子按文件行序取 + S8 重复全表调用
# ---------------------------------------------------------------------------

def _adj_env(tmp_path, di):
    """复权因子文件：文件行序与日期序故意不一致（旧文件后补历史的典型形态）。"""
    ref = os.path.join(di.reference_data_dir, 'cn_stock')
    os.makedirs(ref, exist_ok=True)
    with open(os.path.join(ref, 'cn_stock_adj.csv'), 'w') as f:
        # 行序 2025 → 2026 → 2020；最早日期是 20200101（因子 1.0），最新 20260101（12.0）
        f.write("code,date,adj_factor\n"
                "000001.SZ,20250601,10.0\n"
                "000001.SZ,20260101,12.0\n"
                "000001.SZ,20200101,1.0\n")


def _one_bar():
    rows = [(pd.Timestamp('2023-06-01 09:30:00'), '000001.SZ',
             100.0, 100.0, 100.0, 100.0, 1000.0, 100000.0)]
    return pd.DataFrame(rows, columns=['time', 'code', 'open', 'high', 'low',
                                       'close', 'volume', 'amount']).set_index(['time', 'code'])


def test_s6_back_adj_baseline_from_earliest_date(tmp_path):
    """后复权基准必须取「最早日期」的因子，而非文件首行。"""
    di = _bare_di(tmp_path)
    _adj_env(tmp_path, di)
    calls = {'n': 0}
    orig = di.get_adj_factors

    def counting(*a, **kw):
        calls['n'] += 1
        return orig(*a, **kw)

    di.get_adj_factors = counting  # S8: 统计全表调用次数
    out = di._apply_adjustment(_one_bar(), 'cn_stock', 'back')
    got = float(out.xs('000001.SZ', level='code')['close'].iloc[0])
    assert got == pytest.approx(100.0), f'后复权基准取错（got {got}，期望 100.0）（S6）'
    assert calls['n'] == 1, f'_apply_adjustment 调用 get_adj_factors {calls["n"]} 次（S8）'


def test_s6_front_adj_latest_from_latest_date(tmp_path):
    """前复权最新因子必须取「最新日期」的因子，而非文件尾行。"""
    di = _bare_di(tmp_path)
    _adj_env(tmp_path, di)
    out = di._apply_adjustment(_one_bar(), 'cn_stock', 'front')
    got = float(out.xs('000001.SZ', level='code')['close'].iloc[0])
    assert got == pytest.approx(100.0 / 12.0), f'前复权最新因子取错（got {got}）（S6）'


# ---------------------------------------------------------------------------
# S7：get_trading_calendar 无日期参数返回非交易日
# ---------------------------------------------------------------------------

def test_s7_calendar_filters_non_trading_days_without_dates(tmp_path):
    di = _bare_di(tmp_path)
    ref = os.path.join(di.reference_data_dir, 'cn_stock')
    os.makedirs(ref, exist_ok=True)
    with open(os.path.join(ref, 'cn_stock_calendar.csv'), 'w') as f:
        f.write("cal_date,is_open\n"
                "20240105,1\n"   # 周五
                "20240106,0\n"   # 周六
                "20240107,0\n"   # 周日
                "20240108,1\n")  # 周一
    days = di.get_trading_calendar('cn_stock')
    assert len(days) == 2, f'无日期参数返回 {len(days)} 天（含周末）（S7）'
    assert all(d.weekday() < 5 for d in days)


def test_s7_calendar_with_dates_keeps_open_filter(tmp_path):
    """[guard] 带日期参数的行为不变（is_open==1）。"""
    di = _bare_di(tmp_path)
    ref = os.path.join(di.reference_data_dir, 'cn_stock')
    os.makedirs(ref, exist_ok=True)
    with open(os.path.join(ref, 'cn_stock_calendar.csv'), 'w') as f:
        f.write("cal_date,is_open\n20240105,1\n20240106,0\n20240107,0\n20240108,1\n")
    days = di.get_trading_calendar('cn_stock', start_date='2024-01-05', end_date='2024-01-08')
    assert len(days) == 2


# ---------------------------------------------------------------------------
# S9：缓存命中返回同一可变对象
# ---------------------------------------------------------------------------

def test_s9_cache_hit_returns_copy(tmp_path, monkeypatch):
    """调用方就地修改返回结果不得污染缓存。"""
    di = _bare_di(tmp_path)
    base = _one_bar()
    monkeypatch.setattr(di, '_load_codebased_klines', lambda *a, **k: base.copy())

    kw = dict(codes=['000001.SZ'], market='cn_stock', freq='1d',
              start_date='2023-06-01 00:00:00', end_date='2023-06-01 23:59:59',
              adj_type='none')
    df1 = di.get_klines(**kw)
    df1['close'] = -1.0  # 就地修改第一次的返回值
    df2 = di.get_klines(**kw)
    got = float(df2['close'].iloc[0])
    assert got == pytest.approx(100.0), f'缓存被调用方污染（got {got}）（S9）'
