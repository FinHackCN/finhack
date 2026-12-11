# -*- coding: utf-8 -*-
"""get_quotes 第四路径（_quotes_from_preloaded 终级回退）的可见性（F1 回归，2026-12-12）。

背景：S2 修复把 get_quotes 的价格字典 / 日级缓存 / 月缓存三条路径统一为「严格 < 回测
时间」（1m）+ 日线收盘守卫（1d），但漏了第四路径——engine-gaps #13 的终级回退
`DataCenter._quotes_from_preloaded`：它直接从月缓存（未过滤的原始快照）取 `tlv <= time`，
返回值 index=code 又绕过了 get_quotes 尾部的「双重保险」过滤。前三路径 miss 的边缘标的
（timebased-only，如 cn_option）在「当根 bar 是窗口内首根」时拿到未收盘 bar 的 close
（1m 未来函数）；日线 bar 标签为 00:00 的形态下盘中也能拿到当日 close。

本文件锁（修前均红，见 work/fixv2_mutation_f1.py 的突变检验）：
  1. 1m 月缓存直取：只见 ≤M-1 的 bar；窗口内只有当根 bar 时返回空；
  2. 1d 月缓存直取：盘中（收盘前）不返回当日 bar，收盘时刻可见（日线收盘守卫同口径）；
  3. get_klines 终级：按请求时刻裁剪，与 get_klines 自身可见性一致；
  4. 端到端 get_quotes：前三路径全 miss 时第四路径不再给出当根 bar。

数据均为内存构造（conftest 同款假数据接口），不落盘、不触碰 demo_project。
"""
from datetime import datetime

import pandas as pd
import pytest

from conftest import FakeDataInterface, dc_factory, make_daily_bars

CODE = '000001.SZ'
D = datetime(2024, 1, 16)


def make_minute_bars(series):
    """series: {code: [(ts, close), ...]} → MultiIndex(time, code) 1m bar 表。"""
    rows = []
    for code, pts in series.items():
        for ts, close in pts:
            t = pd.Timestamp(ts)
            rows.append((t, code, close, close, close, close, 100.0, close * 100.0))
    df = pd.DataFrame(
        rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount'])
    return df.set_index(['time', 'code']).sort_index()


@pytest.fixture
def dc_1m_factory(monkeypatch):
    """1m 回测 DataCenter（假数据接口恒空——只靠直接注入的月缓存供数）。"""
    import finhack.trader.backtest.core.data_center as dc_mod
    created = []

    def _make(current_dt):
        fake = FakeDataInterface(make_minute_bars({}))   # 数据接口无货 → 前三路径全 miss
        monkeypatch.setattr(dc_mod, 'get_data_interface', lambda p: fake)
        dc = dc_mod.DataCenter('/tmp/dummy-project', 'cn_stock', '1m')
        created.append(dc)
        dc.set_context({'settings': {'market': 'cn_stock', 'freq': '1m'},
                        'current_dt': current_dt})
        return dc

    yield _make
    for dc in created:
        dc.close()


# ---------------------------------------------------------------------------
# 1. 1m 月缓存直取
# ---------------------------------------------------------------------------

def test_month_cache_path_sees_only_closed_bars(dc_1m_factory):
    """09:33 查询：取 09:32 bar（close 10.0），不得取当根 09:33 bar（close 10.5）。"""
    dc = dc_1m_factory(D.replace(hour=9, minute=33))
    dc.kline_cache['cn_stock_1m_2024-01'] = make_minute_bars({
        CODE: [('2024-01-16 09:32:00', 10.0), ('2024-01-16 09:33:00', 10.5)]})
    out = dc._quotes_from_preloaded([CODE], '1m', D.replace(hour=9, minute=33), ['close', 'volume'])
    assert out is not None and not out.empty
    assert float(out.loc[CODE, 'close']) == pytest.approx(10.0)


def test_month_cache_path_empty_when_only_current_bar_exists(dc_1m_factory):
    """窗口内只有当根 bar（timebased-only 边缘标的的典型形态）：返回空，而非当根 close。"""
    t = D.replace(hour=9, minute=33)
    dc = dc_1m_factory(t)
    dc.kline_cache['cn_stock_1m_2024-01'] = make_minute_bars({CODE: [('2024-01-16 09:33:00', 10.5)]})
    assert dc._quotes_from_preloaded([CODE], '1m', t, ['close']) is None


def test_month_cache_path_accepts_code_time_level_order(dc_1m_factory):
    """(code, time) 层次次序的缓存帧同样受可见性约束（先重排再过滤，不静默放行）。"""
    t = D.replace(hour=9, minute=33)
    dc = dc_1m_factory(t)
    df = make_minute_bars({CODE: [('2024-01-16 09:32:00', 10.0), ('2024-01-16 09:33:00', 10.5)]})
    dc.kline_cache['cn_stock_1m_2024-01'] = df.swaplevel().sort_index()
    out = dc._quotes_from_preloaded([CODE], '1m', t, ['close'])
    assert out is not None and float(out.loc[CODE, 'close']) == pytest.approx(10.0)


# ---------------------------------------------------------------------------
# 2. 1d 月缓存直取：日线收盘守卫
# ---------------------------------------------------------------------------

def test_daily_month_cache_hides_today_bar_before_close(dc_factory):
    """bar 标签 00:00（timebased 日线形态）：09:35 只见前一日；15:00 收盘后见当日。"""
    t_am = D.replace(hour=9, minute=35)
    bars = make_daily_bars({CODE: [('2024-01-15', 10.0), ('2024-01-16', 10.5)]}, at='00:00')
    dc, _ = dc_factory(bars, current_dt=t_am)
    dc.kline_cache['cn_stock_1d_2024-01'] = bars

    q = dc._quotes_from_preloaded([CODE], '1d', t_am, ['close', 'volume'])
    assert q is not None and float(q.loc[CODE, 'close']) == pytest.approx(10.0), '盘中拿到当日 close（未来函数）'

    t_close = D.replace(hour=15, minute=0)
    dc.context['current_dt'] = t_close
    q2 = dc._quotes_from_preloaded([CODE], '1d', t_close, ['close', 'volume'])
    assert q2 is not None and float(q2.loc[CODE, 'close']) == pytest.approx(10.5)


# ---------------------------------------------------------------------------
# 3. get_klines 终级
# ---------------------------------------------------------------------------

def test_klines_terminal_respects_requested_time(dc_factory):
    """月缓存无键 → 落 get_klines 终级：请求 15:00 时不得带标签恰为 15:00 的 bar
    （与 get_klines 自身「严格 <」可见性一致），取前一日。"""
    t_after = D.replace(hour=15, minute=30)
    bars = make_daily_bars({CODE: [('2024-01-15', 10.0), ('2024-01-16', 10.5)]}, at='15:00')
    dc, _ = dc_factory(bars, current_dt=t_after)
    assert not any(k.startswith('cn_stock_1d_') for k in dc.kline_cache)   # 确保走终级

    out = dc._quotes_from_preloaded([CODE], '1d', D.replace(hour=15, minute=0), ['close'])
    assert out is not None and float(out.loc[CODE, 'close']) == pytest.approx(10.0)


# ---------------------------------------------------------------------------
# 4. 端到端 get_quotes
# ---------------------------------------------------------------------------

def test_get_quotes_fallback_no_current_minute_bar(dc_1m_factory):
    """前三路径全 miss（数据接口无货、仅月缓存有当根 bar）：get_quotes 不得返回当根 bar。"""
    t = D.replace(hour=9, minute=33)
    dc = dc_1m_factory(t)
    dc.kline_cache['cn_stock_1m_2024-01'] = make_minute_bars({CODE: [('2024-01-16 09:33:00', 10.5)]})
    q = dc.get_quotes([CODE], freq='1m', time=t, fields=['close', 'volume'])
    assert q is None or q.empty or CODE not in q.index
