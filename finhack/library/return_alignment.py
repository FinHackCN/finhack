# -*- coding: utf-8 -*-
"""策略日收益与基准日收益的逐日对齐——跟踪误差 / 信息比率 / 相关系数的输入。

背景（2026-12-13，外部审稿指出「TE/IR 错位一天」）：回测引擎的策略日收益有 N 个
（首日是「首日总资产 / 初始资金 - 1」），基准日收益只有 N-1 个（首日没有前收盘，
pct_change().dropna() 把首日丢掉）。原实现按长度从头截断：
strategy[:N-1] - bench[:N-1]，等于拿策略第 t 天对基准第 t+1 天——个股与指数的
日收益相关系数从 0.7 掉到 0 附近，跟踪误差被高估约 60%，信息比率被低估。

这里统一成「按交易日历对齐」：
  * 策略第 i 个交易日的收益 = returns[i]，日期 = strategy_dates[i]；
  * 基准在交易日 d 的日收益 = close[d] / close[d 的上一个交易日] - 1，
    当且仅当 d 与它的上一个交易日都有真实收盘价——不用前值填充去造收益，
    配不上的那一天不参与（宁可少一天，不错一天）；
  * 回测首日没有基准收益可配，不参与。
只有拿不到日期时才退回「按位置、末一天对齐」（调用方打警告）。

本模块只依赖 numpy / pandas，回测引擎与 dashboard 共用同一份口径。
"""
import datetime
import re

import numpy as np

__all__ = ['to_date_key', 'align_daily_returns', 'align_positional']

_DATE_SEP = re.compile(r'^(\d{4})\D(\d{1,2})\D(\d{1,2})')


def to_date_key(v):
    """把日期统一成 'YYYYMMDD' 字符串。

    认这些写法：datetime / date / pandas.Timestamp、'2023-01-03'、'20230103'、
    '2023/1/3'、'2023-01-03 09:30:00'（日线时间戳常带时刻）、整数 20230103。
    认不出返回 None。
    """
    if v is None:
        return None
    if isinstance(v, (datetime.datetime, datetime.date)):
        if v != v:                      # pd.NaT 是 datetime 子类，且 NaT != NaT → 认不出（取 .year 会 ValueError）
            return None
        return '%04d%02d%02d' % (v.year, v.month, v.day)
    if isinstance(v, (int, np.integer)) and not isinstance(v, bool):
        s = str(int(v))
        return s if len(s) == 8 and _valid(s) else None
    if isinstance(v, (float, np.floating)):
        if not np.isfinite(v) or v != int(v):     # nan / ±inf 都认不出（int(inf) 会 OverflowError）
            return None
        s = str(int(v))
        return s if len(s) == 8 and _valid(s) else None
    s = str(v).strip()
    m = _DATE_SEP.match(s)
    if m:
        s = '%04d%02d%02d' % (int(m.group(1)), int(m.group(2)), int(m.group(3)))
        return s if _valid(s) else None
    if re.match(r'^\d{8}$', s):
        return s if _valid(s) else None
    return None


def _valid(s):
    try:
        datetime.date(int(s[:4]), int(s[4:6]), int(s[6:]))
    except ValueError:
        return False
    return True


def align_daily_returns(strategy_dates, strategy_returns, bench_dates, bench_values):
    """按交易日历配对策略日收益与基准日收益。

    Args:
        strategy_dates: 策略每个交易日一条的日期（与 strategy_returns 等长、升序）
        strategy_returns: 策略日收益（第 i 个是第 i 个交易日的收益）
        bench_dates: 基准收盘价的日期（与 bench_values 等长；同一天出现多次取最后一个）
        bench_values: 基准收盘价

    Returns:
        [(策略收益的下标 i, 基准在 strategy_dates[i] 这天的日收益), ...]，i 升序、从 1 起
        （第 0 天没有「上一个交易日」）；日期认不出或数量不齐时返回 None——表示
        「没法按日期对齐」，由调用方决定是否退回按位置对齐。
    """
    n = len(strategy_returns)
    if strategy_dates is None or len(strategy_dates) != n or n < 2:
        return None
    if bench_dates is None or len(bench_dates) != len(bench_values):
        return None
    s_keys = [to_date_key(d) for d in strategy_dates]
    if any(k is None for k in s_keys):
        return None
    closes = {}
    for d, v in zip(bench_dates, bench_values):
        k = to_date_key(d)
        if k is None:
            return None
        try:
            fv = float(v)
        except (TypeError, ValueError):
            continue
        if np.isfinite(fv):
            closes[k] = fv
    pairs = []
    for i in range(1, n):
        prev_k, cur_k = s_keys[i - 1], s_keys[i]
        if not prev_k < cur_k:
            continue
        p0, p1 = closes.get(prev_k), closes.get(cur_k)
        if p0 is None or p1 is None or p0 == 0:
            continue
        pairs.append((i, p1 / p0 - 1.0))
    return pairs


def align_positional(strategy_returns, bench_returns):
    """按位置对齐：两条序列的末一天视为同一天（策略首日的收益不在基准里有对应，被丢掉）。

    只在拿不到日期时使用。返回 (策略收益, 基准收益) 两个等长 ndarray。
    """
    s = np.asarray(strategy_returns, dtype=float)
    b = np.asarray(bench_returns, dtype=float)
    k = min(len(s), len(b))
    return s[-k:], b[-k:]
