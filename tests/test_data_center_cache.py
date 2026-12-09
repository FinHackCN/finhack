# -*- coding: utf-8 -*-
"""DataCenter 月度行情缓存的口径隔离（B02 回归）。

B02：月缓存键 {market}_{freq}_{年-月} 不含复权类型，按 adj_type 处理过的查询结果
写回同一个键——策略按后复权取信号并触发重载后，撮合/估值按 none 查询命中后复权价
（实测 002590.SZ 成交 52.98，真实价 11.27）。

复现序列按真实时序构造（见 artifacts/finhack-e2e-test-report.md 第十一节）：
  a. 月初盘前，引擎为持仓股做窄查询 → 建起只含持仓股的原始价月缓存；
  b. 策略宽窗口按 back 取信号 → 覆盖校验判 miss → 重载并写回；
  c. 15:00 撮合按 none 取快照。
修复前 b 会把后复权数据写进原始价键，c 拿到放大 5 倍的价格。
"""
from datetime import datetime

import pandas as pd
import pytest

from conftest import make_daily_bars

A, B = '000001.SZ', '600036.SH'
# 原始收盘价：B02 修复后复权价 = 原始价 × 10（FakeDataInterface.ADJ_SCALE）
BARS = make_daily_bars({
    A: [('2024-01-30', 1.0), ('2024-01-31', 1.1), ('2024-02-01', 1.2)],
    B: [('2024-01-30', 30.0), ('2024-01-31', 31.0), ('2024-02-01', 32.0)],
})
RAW_CLOSES = {1.0, 1.1, 1.2, 30.0, 31.0, 32.0}
BACK_CLOSES = {c * 10 for c in RAW_CLOSES}
KEY_RAW_FEB = 'cn_stock_1d_2024-02'
KEY_BACK_FEB = 'cn_stock_1d@back_2024-02'


def _at(dc, dt):
    dc.context['current_dt'] = dt


def _run_b02_sequence(dc):
    """a 盘前窄查询 → b 策略 back 宽查询；返回 b 的结果（截至前一交易日可见）。"""
    _at(dc, datetime(2024, 2, 1, 9, 0))
    narrow = dc.get_klines([A], freq='1d', start_time='2024-01-02', end_time='2024-02-01')
    assert not narrow.empty
    _at(dc, datetime(2024, 2, 1, 9, 5))
    wide_back = dc.get_klines([A, B], freq='1d', start_time='2024-01-02',
                              end_time='2024-02-01', adj_type='back')
    return wide_back


@pytest.mark.parametrize('adj,expected', [
    ('none', 'cn_stock_1d_2024-01'),
    (None, 'cn_stock_1d_2024-01'),
    ('', 'cn_stock_1d_2024-01'),
    ('back', 'cn_stock_1d@back_2024-01'),
    ('hfq', 'cn_stock_1d@back_2024-01'),
    ('front', 'cn_stock_1d@front_2024-01'),
    ('qfq', 'cn_stock_1d@front_2024-01'),
])
def test_cache_key_isolates_adjustment(adj, expected):
    from finhack.trader.backtest.core.data_center import DataCenter
    assert DataCenter._kline_cache_key('cn_stock', '1d', adj, '2024-01') == expected


def test_cache_key_raw_prefix_consumers_cannot_misread_adjusted_key():
    """带 @ 的键不被 startswith('{market}_{freq}_') 的原始价兜底方误读。"""
    from finhack.trader.backtest.core.data_center import DataCenter
    key = DataCenter._kline_cache_key('cn_stock', '1d', 'back', '2024-01')
    assert not key.startswith('cn_stock_1d_')
    assert DataCenter._kline_cache_key('cn_stock', '1d', 'none', '2024-01').startswith('cn_stock_1d_')


def test_back_reload_does_not_pollute_matching_quotes(dc_factory):
    """核心回归：b 之后撮合按 none 取到的仍是原始价，原始价键里没有任何复权值。"""
    dc, _ = dc_factory(BARS)
    _run_b02_sequence(dc)

    # 原始价月缓存只含原始价
    for key, df in dc.kline_cache.items():
        closes = set(df['close'].tolist())
        if '@' in key:
            assert closes <= BACK_CLOSES, (key, closes)
        else:
            assert closes <= RAW_CLOSES, (key, closes)
    assert KEY_BACK_FEB in dc.kline_cache

    # c. 15:00 撮合快照（引擎口径 adj_type=none）
    _at(dc, datetime(2024, 2, 1, 15, 0))
    q = dc.get_quotes([A, B], freq='1d', time=datetime(2024, 2, 1, 15, 0), fields=['close'])
    assert float(q.loc[A, 'close']) == pytest.approx(1.2)
    assert float(q.loc[B, 'close']) < 100.0, '撮合快照拿到了后复权价（B02）'


def test_adjusted_query_after_raw_cache_returns_adjusted_prices(dc_factory):
    """镜像场景：原始价已在缓存里，策略按 back 取信号必须拿到复权价（而非缓存原始价）。"""
    dc, _ = dc_factory(BARS)
    _at(dc, datetime(2024, 2, 1, 9, 0))
    dc.get_klines([A, B], freq='1d', start_time='2024-01-02', end_time='2024-02-01')  # 全池原始价入缓存

    _at(dc, datetime(2024, 2, 1, 9, 5))
    back = dc.get_klines([A, B], freq='1d', start_time='2024-01-02',
                         end_time='2024-02-01', adj_type='back')
    assert float(back.loc[(pd.Timestamp('2024-01-31 09:30:00'), A), 'close']) == pytest.approx(11.0)
    assert float(back.loc[(pd.Timestamp('2024-01-31 09:30:00'), B), 'close']) == pytest.approx(310.0)
    assert set(dc.kline_cache[KEY_RAW_FEB]['close'].tolist()) <= RAW_CLOSES


def test_front_and_back_use_separate_keys(dc_factory):
    dc, _ = dc_factory(BARS)
    _at(dc, datetime(2024, 2, 1, 9, 5))
    for adj in ('back', 'front'):
        dc.get_klines([A, B], freq='1d', start_time='2024-01-30', end_time='2024-02-01', adj_type=adj)
    assert sorted(dc.kline_cache) == [
        'cn_stock_1d@back_2024-01', 'cn_stock_1d@back_2024-02',
        'cn_stock_1d@front_2024-01', 'cn_stock_1d@front_2024-02',
    ]
    assert sorted(dc.kline_cache['cn_stock_1d@front_2024-02']['close'].tolist()) == pytest.approx([0.12, 3.2])
    assert sorted(dc.kline_cache['cn_stock_1d@back_2024-02']['close'].tolist()) == pytest.approx([12.0, 320.0])


def test_non_adjustable_market_reuses_raw_key(dc_factory):
    """crypto 等不做复权的市场：adj=back 返回的就是原始价，不另占一份缓存。"""
    bars = make_daily_bars({'BTCUSDT': [('2024-02-01', 100.0)]})
    dc, _ = dc_factory(bars, market='global_cryptospot')
    _at(dc, datetime(2024, 2, 1, 23, 59, 59))
    df = dc.get_klines(['BTCUSDT'], freq='1d', start_time='2024-02-01', end_time='2024-02-01',
                       adj_type='back')
    assert float(df['close'].iloc[0]) == pytest.approx(100.0)
    assert sorted(dc.kline_cache) == ['global_cryptospot_1d_2024-02']


def test_cleanup_old_months_handles_adjusted_keys(dc_factory):
    """按前缀清理时：保留月份的复权键留下，旧月份的原始/复权键都回收，别的市场不动。"""
    dc, _ = dc_factory(BARS, freq='1m')
    small = BARS.iloc[:1].copy()
    keys = [
        'cn_stock_1m_2024-02', 'cn_stock_1d_2024-02',
        'cn_stock_1m@front_2024-02', 'cn_stock_1m@back_2024-02',
        'cn_stock_1d@front_2024-02', 'cn_stock_1d@back_2024-02',
        'cn_stock_1m_2024-01', 'cn_stock_1d_2024-01',
        'cn_stock_1m@back_2024-01', 'cn_stock_1d@front_2024-01', 'cn_stock_1d@back_2024-01',
        'global_cryptospot_1m_2024-01',
    ]
    dc.kline_cache = {k: small for k in keys}
    dc._cleanup_old_months('cn_stock', [(2024, 2)], '1m')
    assert sorted(dc.kline_cache) == sorted([
        'cn_stock_1m_2024-02', 'cn_stock_1d_2024-02',
        'cn_stock_1m@front_2024-02', 'cn_stock_1m@back_2024-02',
        'cn_stock_1d@front_2024-02', 'cn_stock_1d@back_2024-02',
        'global_cryptospot_1m_2024-01',
    ])
