# -*- coding: utf-8 -*-
"""K 线 parquet 过滤条件下推的构造模块（finhack/library/parquet_filter.py）。

背景：`DataInterface._try_load_parquet_cache` 与 `DataCenter` 的预加载都把整年 parquet 全量读进内存后才在
pandas 侧按时间/代码过滤。行组横跨全年、code 的 min/max 覆盖几乎整个代码空间，按统计裁不掉行组；
把「时间窗口 + 代码集合」交给读取器后，扫描时只物化命中的行。

这里锁定两件事：
1. 过滤条件的形状（DNF：一个合取项，时间下界 / 时间上界 / code in 三类子句）；
2. 时间标量按「文件 time 列的时区」解释 naive 边界——直接 `pa.scalar(naive, type=带时区的 timestamp)`
   会把 naive 当 UTC，窗口整体偏一个时区差（+08:00 的文件偏 8 小时：00:30 的 bar 被排到窗口外、
   次月首日 00:30 的 bar 被包进来）。A 股 bar 都在 09:30~15:00、月窗口边界在午夜，对这种错位不敏感，
   所以用 00:30 / 23:30 的 bar 做对赌。
"""
import datetime as dt

import pandas as pd
import pytest

pa = pytest.importorskip('pyarrow')
pq = pytest.importorskip('pyarrow.parquet')

from finhack.library.parquet_filter import KlinePushdownError, build_kline_filter, time_scalar  # noqa: E402

CODES = ['B', 'A']
BARS = ['2024-05-31 23:30', '2024-06-01 00:30', '2024-06-01 09:31', '2024-06-30 23:30', '2024-07-01 00:30', '2024-07-01 09:31']
MONTH = (dt.datetime(2024, 6, 1), dt.datetime(2024, 7, 1))
IN_MONTH = ['2024-06-01 00:30', '2024-06-01 09:31', '2024-06-30 23:30']


def _write(root, name, tz):
    df = pd.DataFrame([(pd.Timestamp(t), c, float(i)) for i, t in enumerate(BARS) for c in CODES],
                      columns=['time', 'code', 'close'])
    df['time'] = pd.to_datetime(df['time']).dt.tz_localize(tz) if tz else pd.to_datetime(df['time'])
    path = root / name
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), str(path))
    return str(path)


@pytest.fixture
def files(tmp_path):
    return {tz: _write(tmp_path, f'{(tz or "naive").replace("/", "_")}.parquet', tz)
            for tz in ('+08:00', 'Asia/Shanghai', None)}


# ---------------------------------------------------------------------------
# time_scalar：naive 边界 = 文件时区的墙上时间，类型与文件 time 列一致
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('tz', ['+08:00', 'Asia/Shanghai', None])
def test_time_scalar_keeps_wall_time_and_file_type(files, tz):
    ttype = pq.read_schema(files[tz]).field('time').type
    s = time_scalar(ttype, dt.datetime(2024, 6, 1, 0, 30))
    assert s.type == ttype
    got = s.as_py()
    assert (got.year, got.month, got.day, got.hour, got.minute) == (2024, 6, 1, 0, 30)   # 墙上时间不被平移
    if tz:
        assert got.utcoffset() == dt.timedelta(hours=8)
    else:
        assert got.tzinfo is None


def test_time_scalar_rejects_non_timestamp_type():
    with pytest.raises(KlinePushdownError):
        time_scalar(pa.string(), dt.datetime(2024, 6, 1))


def test_time_scalar_dst_gap_is_an_error(tmp_path):
    """边界落在夏令时缺口（本地不存在的时间）：抛 KlinePushdownError，由调用方回退整读。"""
    path = _write(tmp_path, 'ny.parquet', 'America/New_York')
    ttype = pq.read_schema(path).field('time').type
    with pytest.raises(KlinePushdownError):
        time_scalar(ttype, dt.datetime(2024, 3, 10, 2, 30))


# ---------------------------------------------------------------------------
# build_kline_filter：形状
# ---------------------------------------------------------------------------

def test_build_filter_shape_with_codes(files):
    ttype = pq.read_schema(files['+08:00']).field('time').type
    got = build_kline_filter(files['+08:00'], MONTH[0], MONTH[1], CODES, inclusive_end=False)
    assert len(got) == 1
    assert got[0] == [('time', '>=', time_scalar(ttype, MONTH[0])),
                      ('time', '<', time_scalar(ttype, MONTH[1])),
                      ('code', 'in', ['A', 'B'])]                 # 去重、排序、转字符串


def test_build_filter_inclusive_end_uses_le(files):
    ttype = pq.read_schema(files['+08:00']).field('time').type
    got = build_kline_filter(files['+08:00'], MONTH[0], dt.datetime(2024, 6, 30, 23, 59, 59), ['A'])
    assert got[0][1] == ('time', '<=', time_scalar(ttype, dt.datetime(2024, 6, 30, 23, 59, 59)))


@pytest.mark.parametrize('codes', [None, []])
def test_build_filter_without_codes_has_no_code_clause(files, codes):
    got = build_kline_filter(files['+08:00'], MONTH[0], MONTH[1], codes)
    assert [c[0] for c in got[0]] == ['time', 'time']


def test_build_filter_none_when_nothing_to_filter(files):
    assert build_kline_filter(files['+08:00']) is None


def test_build_filter_missing_file_is_error(tmp_path):
    with pytest.raises(KlinePushdownError):
        build_kline_filter(str(tmp_path / 'nope.parquet'), MONTH[0], MONTH[1], ['A'])


# ---------------------------------------------------------------------------
# 端到端：交给 pq.read_table 后读到的行，对四种时区写法都正确（00:30 / 23:30 的 bar 是对赌点）
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('tz', ['+08:00', 'Asia/Shanghai', None])
@pytest.mark.parametrize('codes', [['A'], None])
def test_filter_reads_exactly_the_window(files, tz, codes):
    flt = build_kline_filter(files[tz], MONTH[0], MONTH[1], codes, inclusive_end=False)
    t = pq.read_table(files[tz], filters=flt, columns=['time', 'code'])
    got = sorted({str(x)[:16] for x in t.column('time').to_pylist()})
    assert got == IN_MONTH, f'窗口行不对（时区错位会让 07-01 00:30 进来、06-01 00:30 出去）: {got}'
    assert t.num_rows == len(IN_MONTH) * len(codes or CODES)
    if codes:
        assert set(t.column('code').to_pylist()) == set(codes)


def test_filter_closed_last_day_until_235959(files):
    flt = build_kline_filter(files['+08:00'], MONTH[0], dt.datetime(2024, 6, 30, 23, 59, 59), ['A'])
    t = pq.read_table(files['+08:00'], filters=flt, columns=['time'])
    assert sorted({str(x)[:16] for x in t.column('time').to_pylist()}) == IN_MONTH


def test_naive_scalar_typed_to_tz_column_is_wrong_and_rejected_by_this_module(files):
    """把坑写进测试：naive 直接按带时区的类型造标量 = 当成 UTC（偏 8 小时）。本模块不走这条路。"""
    ttype = pq.read_schema(files['+08:00']).field('time').type
    naive = pa.scalar(dt.datetime(2024, 6, 1), type=ttype)
    assert naive.as_py().hour == 8                                   # pyarrow 的行为：墙上时间被平移
    assert time_scalar(ttype, dt.datetime(2024, 6, 1)).as_py().hour == 0
