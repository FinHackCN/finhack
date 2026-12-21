# -*- coding: utf-8 -*-
"""DataCenter 日线快照的逐标的新鲜度（B01b 回归）。

B01b：月缓存的新鲜度按「整月最大时间」判断——盘前重载只覆盖持仓/挂单标的，这些行
一更新整月就被判为新鲜，其余标的的行仍停在旧日期；15:00 收盘撮合取快照时这些标的
拿不到当日 bar，回退成前一日收盘价（实测 287 笔市价单中 55 笔）。

复现时序（缺一不可，否则基线代码会被别的机制救回）：
  1. 前一交易日收盘后全池入缓存（12 月、1 月两个月键都要有——get_quotes 的 30 天
     窗口跨月，任一月键缺失都会走直连路径拿到新鲜数据）；
  2. 回测日 09:00 引擎盘前只为持仓股重载：消费掉 12 月的整月自愈名额，并让 1 月的
     tmax 变成当日（此后整月被判新鲜）；
  3. 15:00 取快照：非持仓标的的行还停在前一日。
"""
from datetime import datetime

import pandas as pd
import pytest

from conftest import make_daily_bars

A, B, S = '000001.SZ', '600036.SH', '000002.SZ'
ALL = [A, B, S]
# S 在 01-16 没有 bar（停牌/数据缺口）
BARS = make_daily_bars({
    A: [('2023-12-28', 10.0), ('2023-12-29', 10.0), ('2024-01-12', 10.0), ('2024-01-15', 10.1), ('2024-01-16', 10.2)],
    B: [('2023-12-28', 20.0), ('2023-12-29', 20.0), ('2024-01-12', 20.0), ('2024-01-15', 20.1), ('2024-01-16', 20.2)],
    S: [('2023-12-28', 30.0), ('2023-12-29', 30.0), ('2024-01-12', 30.0), ('2024-01-15', 30.1)],
})


def _at(dc, dt):
    dc.context['current_dt'] = dt


def _warm(dc, adj='none'):
    """按上面的时序预热缓存，结束时：A 的行到 01-16，B/S 的行停在 01-15。"""
    _at(dc, datetime(2023, 12, 29, 15, 0))
    dc.get_klines(ALL, freq='1d', start_time='2023-12-01', end_time='2023-12-29', adj_type=adj)
    _at(dc, datetime(2024, 1, 15, 15, 0))
    dc.get_klines(ALL, freq='1d', start_time='2024-01-02', end_time='2024-01-15', adj_type=adj)
    _at(dc, datetime(2024, 1, 16, 9, 0))
    dc.get_klines([A], freq='1d', start_time='2023-12-17', end_time='2024-01-16', adj_type=adj)


def _reloads(fake, code):
    """data_interface 上「为 code 补 01-16 这一天」的调用次数。
    【2026-12-22 B5】补齐可能来自两条路径：撮合快照的单日窗口自愈（B01b，start=01-16），或 get_klines 窗口取数
    时的逐标的补齐（B5，整月窗口）——两者都算，且都只应发生一次。"""
    return [c for c in fake.calls if c['codes'] == [code]
            and str(c['start']) <= '2024-01-16' and str(c['end']) >= '2024-01-16']


def _quotes(dc, codes, adj='none'):
    _at(dc, datetime(2024, 1, 16, 15, 0))
    return dc.get_quotes(codes, freq='1d', time=datetime(2024, 1, 16, 15, 0),
                         fields=['close', 'volume'], adj_type=adj)


@pytest.mark.parametrize('adj,k', [('none', 1.0), ('back', 10.0)])
def test_stale_code_gets_today_bar_at_close(dc_factory, adj, k):
    """一只已刷新（A 持仓）一只陈旧（B 非持仓）：收盘快照两者都必须是当日价。"""
    dc, fake = dc_factory(BARS)
    _warm(dc, adj)
    # 预热结果自检：B 在月缓存里的行确实停在 01-15（否则下面的断言测不到 B01b）
    key = f"cn_stock_1d{'@back' if adj == 'back' else ''}_2024-01"
    jan = dc.kline_cache[key]
    assert jan.xs(A, level='code').index.max() == datetime(2024, 1, 16, 9, 30)
    assert jan.xs(B, level='code').index.max() == datetime(2024, 1, 15, 9, 30)

    q = _quotes(dc, [A, B], adj)
    assert float(q.loc[A, 'close']) == pytest.approx(10.2 * k)
    assert float(q.loc[B, 'close']) == pytest.approx(20.2 * k), '撮合快照拿到了前一日收盘价（B01b）'
    assert float(q.loc[B, 'volume']) == pytest.approx(1000.0)
    assert len(_reloads(fake, B)) == 1

    # 自愈结果已并入月缓存：同一标的当天不再重载，后续查询直接命中
    assert dc.kline_cache[key].xs(B, level='code').index.max() == datetime(2024, 1, 16, 9, 30)
    for _ in range(3):
        q2 = _quotes(dc, [A, B], adj)
        assert float(q2.loc[B, 'close']) == pytest.approx(20.2 * k)
    assert len(_reloads(fake, B)) == 1
    assert q.index.is_unique and q2.index.is_unique


def test_adjusted_heal_writes_adjusted_key_only(dc_factory):
    """按 back 取快照时，自愈只写复权键，不碰原始价键。"""
    dc, _ = dc_factory(BARS)
    _warm(dc, 'back')
    _quotes(dc, [A, B], 'back')
    assert 'cn_stock_1d_2024-01' not in dc.kline_cache
    assert 'cn_stock_1d_2023-12' not in dc.kline_cache
    assert sorted(dc.kline_cache['cn_stock_1d@back_2024-01'].xs(B, level='code')['close']) == pytest.approx(
        [200.0, 201.0, 202.0])


def test_single_stale_code_healed_without_fresh_witness(dc_factory):
    """请求里没有任何标的拿到当日 bar（如 _get_last_price 单标的查询）→ 按收盘守卫判断可见性。"""
    dc, fake = dc_factory(BARS)
    _warm(dc)
    q = _quotes(dc, [B])
    assert float(q.loc[B, 'close']) == pytest.approx(20.2)
    assert len(_reloads(fake, B)) == 1


def test_no_reload_before_close(dc_factory):
    """盘前/盘中当日 bar 不可见：缺当日 bar 是正常的，不重载，仍返回前一日 bar。"""
    dc, fake = dc_factory(BARS)
    _warm(dc)
    _at(dc, datetime(2024, 1, 16, 9, 5))
    q = dc.get_quotes([A, B], freq='1d', time=datetime(2024, 1, 16, 9, 5))
    assert float(q.loc[A, 'close']) == pytest.approx(10.1)
    assert float(q.loc[B, 'close']) == pytest.approx(20.1)
    assert _reloads(fake, B) == []
    # 14:50 同理（收盘守卫生效）
    _at(dc, datetime(2024, 1, 16, 14, 50))
    q = dc.get_quotes([A, B], freq='1d', time=datetime(2024, 1, 16, 14, 50))
    assert float(q.loc[B, 'close']) == pytest.approx(20.1)
    assert _reloads(fake, B) == []
    # 14:59:30 收盘事件窗口内：当日 bar 可见 → 自愈生效
    _at(dc, datetime(2024, 1, 16, 14, 59, 30))
    q = dc.get_quotes([A, B], freq='1d', time=datetime(2024, 1, 16, 14, 59, 30))
    assert float(q.loc[B, 'close']) == pytest.approx(20.2)


def test_suspended_code_keeps_fallback_and_is_debounced(dc_factory):
    """当日确实没有 bar 的标的（停牌）：保持「最近一根历史 bar」语义，且每天最多重载一次、不记负缓存。"""
    dc, fake = dc_factory(BARS)
    _warm(dc)
    for _ in range(4):
        q = _quotes(dc, [A, S])
        assert float(q.loc[S, 'close']) == pytest.approx(30.1)   # 停牌过滤由引擎 _filter_market_data_today 负责
        assert float(q.loc[A, 'close']) == pytest.approx(10.2)
    assert len(_reloads(fake, S)) == 1
    assert S not in dc._cache_missing_codes.get('cn_stock_1d_2024-01', set())


def test_single_day_reload_never_creates_month_cache(dc_factory):
    """单日窗口的重载结果不得新建月缓存（否则后续宽查询拿到被截断的历史）。"""
    dc, _ = dc_factory(BARS)
    day = BARS[BARS.index.get_level_values('time') == pd.Timestamp('2024-01-16 09:30:00')]
    assert list(day.index.names) == ['time', 'code']
    dc._write_back_to_cache(day, 'cn_stock', '1d', create_if_missing=False)
    assert dc.kline_cache == {}
    dc._write_back_to_cache(day, 'cn_stock', '1d')
    assert sorted(dc.kline_cache) == ['cn_stock_1d_2024-01']
    assert len(dc.kline_cache['cn_stock_1d_2024-01']) == 2
