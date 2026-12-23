# -*- coding: utf-8 -*-
"""zipline bundle 的数据指纹要随行情内容变（B194，2026-12-24）。

修之前：指纹 = 股票代码集合 + 行数（v28 B193 引入）。同一窗口内行情被原地改写——价格变、代码集合与行数不变
（复权口径修正、采集端重写历史 bar、修数据）——指纹不变、bundle 名不变，zipline 按「名字 + ingest 时间」找缓存，
回测直接复用旧 bundle 里的旧行情。常规流程不触发（重新采集通常会变行数或窗口），但一旦触发是「结果悄悄用了旧数据」。

修之后：指纹再混入 (time, code) 索引与 open / high / low / close / volume 的值（逐行哈希求和：行序无关）。
同数据 → 同指纹（与修前一样可复用缓存）；值变 / 日期变 → 指纹变 → 重新摄入。
不需要 zipline 包（只测 bundle_io 里的纯函数）。"""
import pandas as pd

from finhack.trader.zipline import bundle_io as bio


def _mk(codes, start='2024-01-02', n=3, px0=10.0):
    days = pd.bdate_range(start, periods=n)
    rows = []
    for j, code in enumerate(codes):
        for i, d in enumerate(days):
            px = px0 * (j + 1) + 0.5 * i
            rows.append((d + pd.Timedelta(hours=9, minutes=30), code, px, px + 0.2, px - 0.2, px, 1000.0 + i))
    return pd.DataFrame(rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume']) \
        .set_index(['time', 'code']).sort_index()


def test_same_data_same_fingerprint_regardless_of_row_order():
    a = _mk(['000001.SZ', '600000.SH'])
    b = a.iloc[::-1].copy()
    assert bio.data_fingerprint(a) == bio.data_fingerprint(b)
    assert len(bio.data_fingerprint(a)) == 8


def test_changed_prices_change_the_fingerprint():
    a = _mk(['000001.SZ', '600000.SH'])
    b = a.copy()
    b.loc[b.index.get_level_values('code') == '600000.SH', 'close'] *= 1.01     # 原地改写一只票的收盘价
    b2 = a.copy()
    b2.iloc[0, b2.columns.get_loc('open')] += 0.01                               # 只改一个开盘价
    b3 = a.copy()
    b3.iloc[-1, b3.columns.get_loc('volume')] = 0.0                              # 只改一个成交量
    fa = bio.data_fingerprint(a)
    assert fa != bio.data_fingerprint(b)
    assert fa != bio.data_fingerprint(b2)
    assert fa != bio.data_fingerprint(b3)


def test_shifted_dates_change_the_fingerprint():
    a = _mk(['000001.SZ'], start='2024-01-02', n=3)
    b = _mk(['000001.SZ'], start='2024-01-03', n=3)          # 同样的值、整体晚一天
    assert bio.data_fingerprint(a) != bio.data_fingerprint(b)


def test_frame_without_numeric_columns_still_fingerprints_codes_and_rows():
    # 没有 OHLCV 列（或者算不出来）时退回「代码集合 + 行数」的老口径，不能抛异常
    df = _mk(['000001.SZ'])
    bare = df[[]]
    f = bio.data_fingerprint(bare)
    assert len(f) == 8 and f == bio.data_fingerprint(bare.iloc[::-1].copy())
    assert f != bio.data_fingerprint(_mk(['000001.SZ'], n=4)[[]])


def test_bundle_name_follows_the_data():
    a = _mk(['000001.SZ'])
    b = a.copy()
    b['close'] = b['close'] * 2
    na = bio.bundle_name('cn_stock', '1d', '2024-01-02', '2024-06-28', bio.data_fingerprint(a))
    nb = bio.bundle_name('cn_stock', '1d', '2024-01-02', '2024-06-28', bio.data_fingerprint(b))
    assert na != nb and na.startswith('finhack_cn_stock_1d_20240102-20240628_')
