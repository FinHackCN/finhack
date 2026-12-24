# -*- coding: utf-8 -*-
"""读取层兜底：开/高/低/收任一为空或 ≤ 0 的行不交给调用方（M3-15，2026-12-24）。

背景：写入端有三处清洗（collector save / build_codebased_parquet / kline cache），但盘上还有
① 存量层——1m 整年 parquet 303 万行、按代码 1m CSV 2,297 万行（cn_index 395002.SZ 整只 480/480 行读到 0 价）；
② 每晚由别的进程重建的层（finhack-dc time2code 19:40 / parquet_1m 21:30）；
③ 第三方 / 自备的 CSV、parquet。用户裁决：写入时过滤 + 读取层兜底，两处都做。

覆盖四条读取路径：按代码 CSV、整年 parquet 缓存、timebased 日文件、回测预加载（data_center 直接读文件的那几处）。
全部用临时目录里的文件，不碰生产行情。"""
import threading
import time
from datetime import datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from finhack.library.data import DataInterface, drop_bad_price_rows
from finhack.trader.backtest.core.data_center import DataCenter

FIELDS = ['open', 'high', 'low', 'close', 'volume', 'amount']
GOOD = ('2024-01-02 09:30:00+08:00', 'A', 10.0, 11.0, 9.5, 10.5, 100, 1000.5)
GOOD2 = ('2024-01-03 09:30:00+08:00', 'A', 10.6, 11.0, 10.0, 10.9, 90, 950.25)
ZERO = ('2024-01-02 09:31:00+08:00', 'A', 0, 0, 0, 0, 0, 0)             # 无成交 bar：上游给 0
ZERO_OHL = ('2024-01-02 09:32:00+08:00', 'A', 0, 0, 0, 10.5, 0, 0)       # 开高低 0、收盘昨收
LOW_ZERO = ('2024-01-02 09:33:00+08:00', 'A', 10.0, 11.0, 0, 10.5, 5, 50.0)
EMPTY_OPEN = ('2024-01-02 09:34:00+08:00', 'A', '', 11.0, 10.0, 10.5, 5, 50.0)
NAN_HIGH = ('2024-01-02 09:35:00+08:00', 'A', 10.0, 'nan', 10.0, 10.5, 5, 50.0)
NEG = ('2024-01-02 09:36:00+08:00', 'A', 0.1, 0.1, -0.1, -0.1, 2, 0.2)
TINY = ('2024-01-02 09:37:00+08:00', 'A', 0.00001501, 0.000016, 0.0000149, 0.0000155, 162669642, 2441.066)   # 价格小但为正：是好行
BAD = [ZERO, ZERO_OHL, LOW_ZERO, EMPTY_OPEN, NAN_HIGH, NEG]


def _csv_line(r):
    return ','.join(str(x) for x in r)


def _frame(rows):
    return pd.DataFrame(rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount'])


def _assert_only_good(out):
    """只剩 3 根好 bar，取值逐个不变。"""
    assert sorted(out.index.get_level_values('time')) == sorted(
        pd.to_datetime(['2024-01-02 09:30:00', '2024-01-02 09:37:00', '2024-01-03 09:30:00']))
    ohlc = out[['open', 'high', 'low', 'close']]
    assert not ohlc.isna().any().any() and bool((ohlc > 0).all().all()), '仍有坏行读出来了'
    assert abs(float(out.xs(pd.Timestamp('2024-01-02 09:37:00'), level='time')['close'].iloc[0]) - 0.0000155) < 1e-12


# ---------------------------------------------------------------- 纯函数

class TestHelper:
    def test_drops_bad_rows_keeps_good_untouched(self):
        df = _frame([GOOD, ZERO, TINY, GOOD2, ZERO_OHL, LOW_ZERO, EMPTY_OPEN, NAN_HIGH, NEG])
        out = drop_bad_price_rows(df)
        assert list(out['close'].astype(float)) == [10.5, 0.0000155, 10.9]
        assert list(out['volume']) == [100, 162669642, 90] and list(out['amount']) == [1000.5, 2441.066, 950.25]

    def test_identity_when_nothing_bad(self):
        df = _frame([GOOD, GOOD2])
        assert drop_bad_price_rows(df) is df, '没有坏行时原对象原样返回'
        assert drop_bad_price_rows(None) is None
        assert drop_bad_price_rows(df.iloc[0:0]) is not None

    def test_not_judged_when_price_columns_missing(self):
        df = _frame([GOOD, ZERO])[['time', 'code', 'volume', 'amount']]
        assert len(drop_bad_price_rows(df)) == 2, '调用方只要 volume：无从判定，不丢'


# ---------------------------------------------------------------- 1) 按代码 CSV

def _write_code_csv(tmp_path, rows):
    d = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1m' / '2024'
    d.mkdir(parents=True, exist_ok=True)
    (d / 'A.csv').write_text('\n'.join(_csv_line(r) for r in rows) + '\n', encoding='utf-8')


class TestPerCodeCsv:
    def test_single_code_loader_filters_bad_rows(self, tmp_path):
        _write_code_csv(tmp_path, [GOOD] + BAD + [TINY, GOOD2])
        di = DataInterface(project_path=str(tmp_path))
        out = di._load_single_codebased_kline('cn_stock', 'A', '1m', '2024-01-01', '2024-01-04', FIELDS)
        assert len(out) == 3, f'应为 3 根好 bar，实际 {len(out)}'
        assert sorted(out['close'].astype(float).round(6)) == [0.000016, 10.5, 10.9]   # 0.0000155 在 float32 舍入内

    def test_get_klines_public_api_never_returns_zero_price(self, tmp_path):
        _write_code_csv(tmp_path, [GOOD] + BAD + [TINY, GOOD2])
        di = DataInterface(project_path=str(tmp_path))
        out = di.get_klines(['A'], market='cn_stock', freq='1m', start_date='2024-01-01', end_date='2024-01-04',
                            fields=FIELDS, use_cache=False)
        assert len(out) == 3
        _assert_only_good(out)

    def test_file_with_only_bad_rows_is_empty_not_garbage(self, tmp_path):
        _write_code_csv(tmp_path, BAD)
        di = DataInterface(project_path=str(tmp_path))
        assert di._load_single_codebased_kline('cn_stock', 'A', '1m', '2024-01-01', '2024-01-04', FIELDS).empty


# ---------------------------------------------------------------- 2) 整年 parquet 缓存

def _write_parquet(tmp_path, rows):
    p = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1m' / '2024.parquet'
    p.parent.mkdir(parents=True, exist_ok=True)
    df = _frame(rows)
    df['time'] = pd.to_datetime(df['time'], utc=True).dt.tz_convert('Asia/Shanghai')
    for c in FIELDS:
        df[c] = pd.to_numeric(df[c], errors='coerce').astype('float64')      # 空串 / 'nan' 文本 → NaN（parquet 里的空值）
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), p)


class TestParquetCache:
    def test_parquet_cache_filters_bad_rows(self, tmp_path):
        _write_parquet(tmp_path, [GOOD] + BAD + [TINY, GOOD2])
        di = DataInterface(project_path=str(tmp_path))
        out = di._try_load_parquet_cache('cn_stock', '1m', pd.Timestamp('2024-01-01'), pd.Timestamp('2024-01-31 23:59:59'),
                                         ['A'], FIELDS)
        assert out is not None and len(out) == 3, f'应为 3 行，实际 {None if out is None else len(out)}'
        _assert_only_good(out)


# ---------------------------------------------------------------- 3) timebased 日文件

class TestTimebased:
    def test_month_loader_filters_bad_rows(self, tmp_path):
        d = tmp_path / 'data' / 'market' / 'kline' / 'timebased' / 'cn_stock' / '1m' / '2024' / '01' / '02'
        d.mkdir(parents=True)
        (d / 'cn_stock_kline_merged.csv').write_text(
            '\n'.join(_csv_line(r) for r in [GOOD] + BAD + [TINY, GOOD2]) + '\n', encoding='utf-8')
        di = DataInterface(project_path=str(tmp_path))
        out = di._load_month_timebased(2024, 1, [datetime(2024, 1, 2)], 'cn_stock', '1m', FIELDS)
        assert len(out) == 3
        assert bool((out[['open', 'high', 'low', 'close']] > 0).all().all())


# ---------------------------------------------------------------- 4) 回测预加载（data_center 直接读文件）

class TestPreload:
    def _dc(self, tmp_path):
        dc = DataCenter.__new__(DataCenter)
        dc.data_interface = DataInterface(project_path=str(tmp_path))
        dc.kline_cache = {}
        dc._kline_cache_lock = threading.RLock()
        return dc

    def test_daily_csv_preload_skips_bad_rows(self, tmp_path):
        d = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024'
        d.mkdir(parents=True)
        rows = [('2024-01-02', 'A', 10.0, 11.0, 9.5, 10.5, 100, 1000.0),
                ('2024-01-03', 'A', 0, 0, 0, 0, 0, 0),
                ('2024-01-04', 'A', 10.6, 11.0, 10.0, 10.9, 90, 950.0)]
        (d / 'A.csv').write_text('\n'.join(_csv_line(r) for r in rows) + '\n', encoding='utf-8')
        dc = self._dc(tmp_path)
        dc._load_year_daily_from_csv('cn_stock', 2024, ['A'], time.time())
        cached = dc.kline_cache['cn_stock_1d_2024-01']
        assert len(cached) == 2, f'预加载应只装 2 根好 bar，实际 {len(cached)}'
        assert bool((cached[['open', 'high', 'low', 'close']] > 0).all().all())
