# -*- coding: utf-8 -*-
"""K 线 parquet 读取的过滤条件下推（`DataInterface._try_load_parquet_cache` 与 `DataCenter` 预加载共用）。

codebased parquet 的行组横跨全年、code 的 min/max 统计覆盖几乎整个代码空间——按统计裁不掉行组。
把「时间窗口 + 代码集合」交给读取器（`pq.read_table(filters=...)`），扫描时只物化命中的行：
整年全市场 3.1 亿行（cn_stock 1m 2024，4.5 GB）→ 窗口内的几百万行。

时间标量必须按「文件 time 列的时区」解释 naive 边界（调用方给的都是市场本地墙上时间的 naive 值）：
- 直接传 naive 时间：`ArrowNotImplementedError`（没有匹配的比较内核）；
- `pa.scalar(naive, type=带时区的 timestamp)`：不报错，但把 naive 当 UTC——窗口整体偏一个时区差
  （+08:00 的文件偏 8 小时：00:30 的 bar 被排到窗口外、次月首日 00:30 的 bar 被包进来）；
- 正确做法：先按文件时区 localize，再转同类型标量（`time_scalar`）。

调用方约定：本模块抛 `KlinePushdownError` 表示「过滤条件造不出来」（文件读不到 schema、时区认不出、
边界落在夏令时缺口等），调用方回退不带过滤的整读——宁慢勿漏；带过滤的读取本身失败同理。
"""
from typing import List, Optional, Sequence

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


class KlinePushdownError(ValueError):
    """过滤条件构造失败；调用方据此退回不带过滤的整读。"""


def time_scalar(time_type: pa.DataType, value) -> pa.Scalar:
    """把 naive（市场本地墙上时间）的边界值转成与文件 time 列同类型的标量。

    墙上时间原样保留：有时区的列先按文件自己的时区 localize（不把 naive 当 UTC），
    再交给 pyarrow；naive 列直接转。边界落在夏令时缺口或有歧义的时间上时抛 KlinePushdownError。
    """
    if not pa.types.is_timestamp(time_type):
        raise KlinePushdownError(f"time 列不是时间戳类型，无法构造过滤条件: {time_type}")
    if isinstance(value, (bool, int, float, np.integer, np.floating)):
        # pandas 把数字当纳秒纪元：1678752000 → 1970-01-01 00:00:01.678、20230101 → 1970 年——不报错，
        # 静默读空窗口 / 读全量。边界只认字符串与 datetime。
        raise KlinePushdownError(f"时间边界不要用数字（{value!r} 会被当成纳秒纪元、解释到 1970 年）："
                                 "用 'YYYYMMDD' / 'YYYY-MM-DD' 字符串或 datetime")
    try:
        ts = pd.Timestamp(value)
        if time_type.tz:
            ts = ts.tz_localize(time_type.tz)          # AmbiguousTimeError / NonExistentTimeError / UnknownTimeZoneError
        return pa.scalar(ts.to_pydatetime(), type=time_type)
    except KlinePushdownError:
        raise
    except Exception as e:
        raise KlinePushdownError(f"时间边界 {value!r} 无法按文件时区 {time_type.tz!r} 解释: {e!r}") from e


def build_kline_filter(parquet_file: str, start=None, end=None, codes: Optional[Sequence] = None,
                       inclusive_end: bool = True) -> Optional[List[list]]:
    """构造 `pq.read_table(filters=...)` 可用的 DNF：一个合取项，最多三类子句。

    Args:
        parquet_file: 年份文件路径（只读它的 schema，取 time 列类型）
        start / end: 时间窗口的 naive 边界（市场本地墙上时间）；None 表示该侧不设界
        codes: 需要的代码；None / 空表示不按代码过滤（如期货按 base code 匹配、精确串会误裁）
        inclusive_end: 上界是否包含（True → `<=`，False → `<`）

    Returns:
        DNF 列表（如 `[[('time', '>=', s), ('time', '<', e), ('code', 'in', [...])]]`）；
        三个条件都没有时返回 None（调用方整读）。

    Raises:
        KlinePushdownError: 文件读不到 schema，或时间边界无法按文件时区解释。
    """
    clauses = []
    if start is not None or end is not None:
        try:
            time_type = pq.read_schema(parquet_file).field('time').type
        except Exception as e:
            raise KlinePushdownError(f"读不到 parquet 的 schema: {parquet_file}: {e!r}") from e
        if start is not None:
            clauses.append(('time', '>=', time_scalar(time_type, start)))
        if end is not None:
            clauses.append(('time', '<=' if inclusive_end else '<', time_scalar(time_type, end)))
    # 【全面测试 2026-12-20】代码集合先归一。此前 `if codes:` 对 numpy 数组 / pandas Index / Series 直接抛
    # ValueError（真值歧义），调用点只接 KlinePushdownError，于是被当成「这一年读不出来」（默认策略报错、
    # 宽松策略静默返回空）；裸字符串被拆成一组单字符；不可迭代的东西抛 TypeError。12-20 下推之前 pandas 侧
    # 的 isin 对这些容器都正常——等于下推引入的回归。
    if codes is not None:
        if isinstance(codes, str) or not hasattr(codes, '__iter__'):
            codes = [codes]                         # 裸字符串 / 标量 = 「一个代码」
        codes = list(codes)
    code_set = sorted({str(c) for c in codes}) if codes else []
    if code_set:
        clauses.append(('code', 'in', code_set))    # 去重排序，便于比对与复用
    return [clauses] if clauses else None
