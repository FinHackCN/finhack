# -*- coding: utf-8 -*-
"""DataCenter #13 timebased 日文件回退的「无数据代码」退化修复 + 策略级信号复权口径。

S2（2026-12-11 策略模块审查）：data_interface 返回空时触发 #13 回退，对窗口内每个
timebased 日文件整表 pd.read_csv（cn_stock 1m 实测 95MB/128 万行/0.51s）；回退仍为空时
不记任何负缓存——无数据代码（北交所 920 换码段、未上市新股）每次查询都重新解析。
无数据代码的委托永不成交 → 撮合每分钟查询 → 4 天 1m 回测第 2 天即卡死（RSS 35GB）。

S1 机制：策略绑定的取数入口 get_klines_for_strategy 在不带 adj_type 时继承
set_signal_adj_type 设定的口径（默认 'none'，零行为变化）；引擎内部（撮合/涨跌停/
盯市）仍直接调 get_klines，永远是原始价，不受策略口径影响。
"""
from datetime import datetime

import os

import pandas as pd
import pytest

from conftest import make_daily_bars

TB_COLS = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']
DEAD = [f'9200{i:02d}.BJ' for i in range(20)]       # 无任何数据的代码
TB_ONLY = '888888.SZ'                               # 只存在于 timebased 日文件
A = '000001.SZ'                                     # data_interface 正常返回


def _write_tb_day(project, day, rows):
    """在临时项目下造一个 timebased 日文件（无表头，与 tushare 源同构）。"""
    d = os.path.join(str(project), 'data', 'market', 'kline', 'timebased',
                     'cn_stock', '1d', day[:4], day[5:7], day[8:10])
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, 'cn_stock_kline_merged.csv'), 'w') as f:
        for code, px in rows:
            f.write(f"{day} 09:30:00,{code},{px},{px},{px},{px},1000,{px * 1000}\n")


@pytest.fixture
def tb_dc(dc_factory, tmp_path):
    """data_interface 只有 A；日文件 01-02/01-03 两天，各含 A 与 TB_ONLY。"""
    bars = make_daily_bars({A: [('2024-01-02', 10.0), ('2024-01-03', 10.1)]})
    # 回测时刻设到月末：否则 end_time 会被截到 backtest_time，窗口不再覆盖整月
    dc, fake = dc_factory(bars, current_dt=datetime(2024, 1, 31, 23, 59))
    dc.project_path = str(tmp_path)
    _write_tb_day(tmp_path, '2024-01-02', [(A, 10.0), (TB_ONLY, 5.0)])
    _write_tb_day(tmp_path, '2024-01-03', [(A, 10.1), (TB_ONLY, 5.1)])
    return dc, fake, tmp_path


class _CountReads:
    """统计 pd.read_csv 调用次数（透传原实现）。"""

    def __init__(self, monkeypatch):
        import finhack.trader.backtest.core.data_center as dc_mod
        self.n = 0
        self.real = pd.read_csv
        me = self

        def counted(*a, **k):
            me.n += 1
            return me.real(*a, **k)

        monkeypatch.setattr(dc_mod.pd, 'read_csv', counted)


def test_dead_codes_parse_each_day_file_once(tb_dc, monkeypatch):
    """20 个无数据代码逐个查询：日文件各解析一次后不再重复解析。"""
    dc, fake, _ = tb_dc
    cnt = _CountReads(monkeypatch)
    for c in DEAD:
        dc.get_klines([c], freq='1d', start_time='2024-01-02', end_time='2024-01-03')
    assert cnt.n <= 2, f'两个日文件应各解析一次，实际 read_csv {cnt.n} 次'
    assert all(r['adj_type'] == 'none' for r in fake.calls)


def test_second_query_skips_fallback(tb_dc, monkeypatch):
    """同码第二次查询不再进入 #13 整表解析（码集预检 O(1) 挡下）。"""
    dc, fake, tmp = tb_dc
    calls = []
    real = dc._klines_from_timebased_files

    def spy(*a, **k):
        calls.append(a[0])
        return real(*a, **k)

    monkeypatch.setattr(dc, '_klines_from_timebased_files', spy)
    dc.get_klines([DEAD[0]], freq='1d', start_time='2024-01-02', end_time='2024-01-03')
    dc._tb_day_codes_cache.clear()      # 清备忘，模拟次日后新进程：仍不应走整表解析
    dc.get_klines([DEAD[0]], freq='1d', start_time='2024-01-02', end_time='2024-01-03')
    dc.get_klines([DEAD[1]], freq='1d', start_time='2024-01-02', end_time='2024-01-03')
    assert calls == [], f'无数据代码不应触发 #13 整表解析，实际 {calls}'


def test_timebased_only_code_still_readable(tb_dc):
    """#13 原用例形态（只存在于日文件的代码）仍能读到数据，同行查询的死码不串入。"""
    dc, fake, _ = tb_dc
    df = dc.get_klines([TB_ONLY, DEAD[0]], freq='1d', start_time='2024-01-02', end_time='2024-01-03')
    assert not df.empty and TB_ONLY in df.index.get_level_values('code')
    assert DEAD[0] not in df.index.get_level_values('code')
    assert len(df.xs(TB_ONLY, level='code')) == 2


def test_full_month_window_records_negative_cache(tb_dc):
    """窗口完整覆盖整月且回退后仍无数据 → 记入月负缓存（与回写路径同语义）。"""
    dc, fake, _ = tb_dc
    dc.get_klines([DEAD[0]], freq='1d', start_time='2024-01-01', end_time='2024-01-31')
    assert DEAD[0] in dc._cache_missing_codes.get('cn_stock_1d_2024-01', set())
    # 单日窗口不登记月负缓存（单日查不到 ≠ 整月无数据）
    dc.get_klines([DEAD[1]], freq='1d', start_time='2024-01-02', end_time='2024-01-02')
    assert DEAD[1] not in dc._cache_missing_codes.get('cn_stock_1d_2024-01', set())


# ---------------- S1 机制：策略级信号复权口径（默认关闭） ----------------

def test_signal_adj_default_is_none(dc_factory):
    """不设置时策略入口缺省仍等价 'none'（零行为变化）。"""
    bars = make_daily_bars({A: [('2024-01-02', 10.0), ('2024-01-03', 10.1)]})
    dc, fake = dc_factory(bars, current_dt=datetime(2024, 1, 3, 15, 0))
    implicit = dc.get_klines_for_strategy([A], freq='1d', start_time='2024-01-01', end_time='2024-01-03')
    explicit = dc.get_klines([A], freq='1d', start_time='2024-01-01', end_time='2024-01-03',
                             adj_type='none')
    pd.testing.assert_frame_equal(implicit, explicit)


def test_signal_adj_front_matches_explicit_front(dc_factory):
    """set_signal_adj_type('front') 后：策略入口缺省查询 = 显式 front；
    引擎内部入口 get_klines 与显式 none 不受影响（仍为原始价）。"""
    bars = make_daily_bars({A: [('2024-01-02', 10.0), ('2024-01-03', 10.1)]})
    dc, fake = dc_factory(bars, current_dt=datetime(2024, 1, 3, 15, 0))
    dc.set_signal_adj_type('front')
    implicit = dc.get_klines_for_strategy([A], freq='1d', start_time='2024-01-01', end_time='2024-01-03')
    explicit = dc.get_klines([A], freq='1d', start_time='2024-01-01', end_time='2024-01-03',
                             adj_type='front')
    pd.testing.assert_frame_equal(implicit, explicit)
    # 引擎内部入口：撮合/涨跌停/盯市走这条，必须仍是原始价
    internal = dc.get_klines([A], freq='1d', start_time='2024-01-01', end_time='2024-01-03')
    assert float(internal.xs(A, level='code')['close'].iloc[-1]) == pytest.approx(10.1)
    # 策略显式传 none 也仍是原始价
    raw = dc.get_klines_for_strategy([A], freq='1d', start_time='2024-01-01',
                                     end_time='2024-01-03', adj_type='none')
    assert float(raw.xs(A, level='code')['close'].iloc[-1]) == pytest.approx(10.1)


def test_signal_adj_noop_for_non_adjustable_market(dc_factory):
    """非复权市场（hk_stock）：设 front 后策略入口取数仍为原始价（框架内 no-op，不报错）。"""
    H = '00005.HK'
    bars = make_daily_bars({H: [('2024-01-02', 20.0), ('2024-01-03', 20.2)]})
    # hk 收盘 16:00：时刻须在收盘后，否则当日 bar 被收盘守卫正确屏蔽（拿到的是前一日）
    dc, fake = dc_factory(bars, market='hk_stock', current_dt=datetime(2024, 1, 3, 16, 30))
    dc.set_signal_adj_type('front')
    df = dc.get_klines_for_strategy([H], freq='1d', start_time='2024-01-01', end_time='2024-01-03')
    assert float(df.xs(H, level='code')['close'].iloc[-1]) == pytest.approx(20.2)


def test_signal_adj_rejects_unknown(dc_factory):
    bars = make_daily_bars({A: [('2024-01-02', 10.0)]})
    dc, fake = dc_factory(bars, current_dt=datetime(2024, 1, 2, 15, 0))
    with pytest.raises(ValueError):
        dc.set_signal_adj_type('qfq')
