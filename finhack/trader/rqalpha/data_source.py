# -*- coding: utf-8 -*-
"""
FinhackRqDataSource：把 finhack klines（parquet/DataCenter 同源）注入 rqalpha。

rqalpha 数据面 = BaseDataSource（静态 bundle 文件 + 动态 register_* 存储）。
本模块：
1. `ensure_skeleton_bundle()` 生成最小骨架 bundle（除 YieldCurveStore/FutureInfoStore
   为饿加载外全部惰性打开，空文件即可成立）；
2. `FinhackRqDataSource(klines_df)` 继承 BaseDataSource，注册内存存储：
   - DayBarStore：code → 结构化数组（datetime=YYYYMMDD*1e6，CS 带 limit_up/down，
     涨跌停镜像 native 规则 round(prev_close*1.1/0.9, 2)）
   - CalendarStore：窗口全交易日（含暖机历史）
   - Instruments：CS 合约（.SH→.XSHG / .SZ→.XSHE）

注入方式（v1）：monkeypatch `rqalpha.main.BaseDataSource` 为返回本实例的工厂
（main.run 中 `if not hasattr(env, 'data_source')` 之前的替换点）。
"""
from __future__ import annotations

import json
import os
import pickle
import tempfile
from types import SimpleNamespace
from typing import Dict, List, Optional

import numpy as np
import pandas as pd

_SKELETON_LOCK = None


def to_rq_symbol(code: str) -> str:
    """finhack 代码 → rqalpha order_book_id（600519.SH → 600519.XSHG）。"""
    c = str(code)
    if '.' not in c:
        return c
    sym, suf = c.rsplit('.', 1)
    suf = suf.upper()
    if suf in ('SH', 'XSHG'):
        return f"{sym}.XSHG"
    if suf in ('SZ', 'XSHE'):
        return f"{sym}.XSHE"
    return c


def from_rq_symbol(obi: str) -> str:
    """rqalpha order_book_id → finhack 代码（600519.XSHG → 600519.SH）。"""
    if '.' not in str(obi):
        return str(obi)
    sym, suf = str(obi).rsplit('.', 1)
    return f"{sym}.{'SH' if suf.upper() in ('SH', 'XSHG') else 'SZ'}"


def ensure_skeleton_bundle(base_dir: Optional[str] = None) -> str:
    """生成/复用最小骨架 bundle（幂等）。"""
    import h5py

    d = base_dir or os.path.join(tempfile.gettempdir(), 'finhack_rqalpha_skeleton')
    os.makedirs(d, exist_ok=True)

    # 饿加载：YieldCurveStore 需要 data 组（一行哑数据即可，股票回测不消费）
    yc = os.path.join(d, 'yield_curve.h5')
    if not os.path.exists(yc):
        dt = np.dtype([('date', '<i8'), ('0S', '<f8'), ('1Y', '<f8'), ('3Y', '<f8')])
        with h5py.File(yc, 'w') as h:
            h.create_dataset('data', data=np.array([(20240101, .01, .01, .01)], dtype=dt))
    # 饿加载：FutureInfoStore 迭代非空 dict（项须含 commission_type/margin_rate 等）
    fi = os.path.join(d, 'future_info.json')
    if not os.path.exists(fi):
        with open(fi, 'w', encoding='utf-8') as f:
            json.dump([{'order_book_id': 'DUMMY', 'underlying_symbol': 'DM',
                        'commission_type': 'by_money',
                        'open_commission_ratio': 0.0001, 'close_commission_ratio': 0.0001,
                        'close_commission_today_ratio': 0.0,
                        'long_margin_ratio': 0.1, 'short_margin_ratio': 0.1,
                        'margin_rate': 0.1}], f)
    # 惰性但要求文件存在
    for name in ('share_transformation.json',):
        p = os.path.join(d, name)
        if not os.path.exists(p):
            with open(p, 'w', encoding='utf-8') as f:
                json.dump({}, f)
    for name in ('stocks.h5', 'indexes.h5', 'futures.h5', 'funds.h5',
                 'dividends.h5', 'split_factor.h5', 'ex_cum_factor.h5',
                 'suspended_days.h5', 'st_stock_days.h5'):
        p = os.path.join(d, name)
        if not os.path.exists(p):
            h5py.File(p, 'w').close()
    ip = os.path.join(d, 'instruments.pk')
    if not os.path.exists(ip):
        with open(ip, 'wb') as f:
            pickle.dump([], f)
    np.save(os.path.join(d, 'trading_dates.npy'),
            np.array([20240101], dtype=np.int64))
    return d


class _MemDayBarStore:
    """code → bars 结构化数组（dtype 同 rqalpha SecuritiesDayBarStore）。"""

    DTYPE = np.dtype([
        ('datetime', np.int64),
        ('open', np.float64), ('close', np.float64),
        ('high', np.float64), ('low', np.float64),
        ('volume', np.float64), ('total_turnover', np.float64),
        ('limit_up', np.float64), ('limit_down', np.float64),
    ])

    def __init__(self, bars_map: Dict[str, np.ndarray]):
        self._bars = bars_map

    def get_bars(self, order_book_id: str) -> np.ndarray:
        return self._bars.get(order_book_id, np.empty(0, dtype=self.DTYPE))

    def get_date_range(self, order_book_id):
        b = self._bars.get(order_book_id)
        if b is None or not len(b):
            return 20050104, 20050104
        return int(b[0]['datetime']), int(b[-1]['datetime'])


class _MemCalendarStore:
    def __init__(self, dates: pd.DatetimeIndex):
        self._dates = dates

    def get_trading_calendar(self) -> pd.DatetimeIndex:
        return self._dates


def build_bars_from_df(sym_df: pd.DataFrame) -> np.ndarray:
    """单标的天线 df（time 索引或列，OHLCV）→ rqalpha 日 bar 结构化数组。

    datetime 约定：YYYY*1e10+MM*1e8+DD*1e6（rqalpha convert_date_to_int，时间归零）。
    limit_up/down：round(prev_close × 1.1 / 0.9, 2)——镜像 native 涨跌停规则
    （首个 bar 无 prev_close 用自身 close）。
    """
    if 'time' in (getattr(sym_df.index, 'names', None) or []):
        tidx = sym_df.index.get_level_values('time')
    elif sym_df.index.name == 'time':
        tidx = sym_df.index
    elif 'time' in sym_df.columns:
        tidx = pd.to_datetime(sym_df['time'])
    else:
        raise ValueError('klines 缺 time 索引/列')
    # 位置化访问（过滤后的 df 标签索引可能不连续）
    tidx = list(tidx)
    n = len(sym_df)
    out = np.empty(n, dtype=_MemDayBarStore.DTYPE)
    closes = sym_df['close'].astype(float).values
    for i in range(n):
        d = pd.Timestamp(tidx[i])
        out[i]['datetime'] = int(d.year) * 10_000_000_000 + int(d.month) * 100_000_000 + int(d.day) * 1_000_000
        out[i]['open'] = float(sym_df['open'].iloc[i])
        out[i]['close'] = closes[i]
        out[i]['high'] = float(sym_df['high'].iloc[i])
        out[i]['low'] = float(sym_df['low'].iloc[i])
        out[i]['volume'] = float(sym_df.get('volume', pd.Series(np.zeros(n))).iloc[i] or 0)
        turnover = sym_df['amount'] if 'amount' in sym_df.columns else None
        out[i]['total_turnover'] = float(turnover.iloc[i]) if turnover is not None else float(
            closes[i] * out[i]['volume'])
        prev = closes[i - 1] if i > 0 else closes[i]
        out[i]['limit_up'] = round(prev * 1.1, 2)
        out[i]['limit_down'] = round(prev * 0.9, 2)
    return out


def build_data_source(klines_df: pd.DataFrame, skeleton_dir: str,
                      index_df: Optional[pd.DataFrame] = None):
    """构造注入了 finhack 数据的 BaseDataSource 子类实例。

    index_df：指数天线（cn_index，含 000001.SH——rqalpha available_data_range
    硬编码查 INDX store 的 '000001.XSHG'，缺它会被判定无数据）。
    """
    from rqalpha.const import INSTRUMENT_TYPE, MARKET, TRADING_CALENDAR_TYPE
    from rqalpha.data.base_data_source.data_source import BaseDataSource
    from rqalpha.model.instrument import Instrument

    names = getattr(klines_df.index, 'names', None) or []
    if 'code' in names:
        codes = klines_df.index.get_level_values('code').unique().tolist()
    elif 'code' in klines_df.columns:
        codes = klines_df['code'].unique().tolist()
    else:
        raise ValueError('klines 缺 code 维度')
    if 'time' in names:
        dates = pd.DatetimeIndex(sorted(set(klines_df.index.get_level_values('time'))))
    else:
        dates = pd.DatetimeIndex(sorted(set(pd.to_datetime(klines_df['time']))))
    # rqalpha 日历约定午夜时间戳（bundle trading_dates.npy 同）——parquet 的
    # 09:30 时间戳会让 searchsorted(当日 00:00) 把当日排除，每个边界掉一天
    dates = dates.normalize()

    bars_map: Dict[str, np.ndarray] = {}
    for code in codes:
        sym_df = klines_df.xs(code, level='code') if 'code' in names \
            else klines_df[klines_df['code'] == code]
        bars_map[to_rq_symbol(code)] = build_bars_from_df(sym_df)

    base_config = SimpleNamespace(data_bundle_path=skeleton_dir, future_info={})

    class _FinhackDataSource(BaseDataSource):
        """注册 finhack 内存存储的 rqalpha 数据源（其余走空骨架）。"""

        def __init__(self, cfg, market=MARKET.CN):
            super().__init__(cfg, market=market)
            self._fh_debug = os.environ.get('FH_DS_DEBUG')
            self._fh_dates = dates
            self.register_day_bar_store(INSTRUMENT_TYPE.CS, _MemDayBarStore(bars_map))
            self.register_calendar_store(
                TRADING_CALENDAR_TYPE.CN_STOCK, _MemCalendarStore(dates))
            instruments = []
            for code in codes:
                obi = to_rq_symbol(code)
                listed = dates[0].strftime('%Y-%m-%d') if len(dates) else '1990-01-01'
                instruments.append(Instrument({
                    'order_book_id': obi, 'symbol': obi.split('.')[0],
                    'abbrev_symbol': obi.split('.')[0], 'round_lot': 100,
                    'tick_size': 0.01, 'type': 'CS', 'listed_date': listed,
                    'de_listed_date': '2999-12-31',
                    'exchange': obi.split('.')[1],
                    'board_type': '主板',   # KSH/BJS 才特殊；主板 10% 涨跌停
                    'market_tplus': 1,      # A股 T+1（默认 0 会放行当日卖——T+1 探针实证）
                    'dominant_commission_ratio': 0, 'commission_type': 'BY_MONEY',
                }, market=market))
            # 指数（available_data_range 硬编码查 '000001.XSHG'）
            if index_df is not None and not index_df.empty:
                idx_bars: Dict[str, np.ndarray] = {}
                idx_codes = index_df['code'].unique() if 'code' in index_df.columns else []
                idx_listed: Dict[str, str] = {}
                cal_dates = set(d.date() for d in dates)
                for code in idx_codes:
                    sym_df = index_df[index_df['code'] == code]
                    # 裁剪到股票日历（analyzer 要求 benchmark bar 数与交易日数严格相等，
                    # 指数文件比股票日历多一根会触发 count 不齐判定）
                    sym_df = sym_df[pd.to_datetime(sym_df['time']).dt.date.isin(cal_dates)]
                    if sym_df.empty:
                        continue
                    arr = build_bars_from_df(sym_df)
                    idx_bars[to_rq_symbol(code)] = arr
                    # listed_date 必须等于自身首根 bar 日期（早于首日会被
                    # analyzer history_bars 判"数据缺失"）
                    idx_listed[str(code)] = pd.Timestamp(list(sym_df['time'])[0]).strftime('%Y-%m-%d')
                self.register_day_bar_store(INSTRUMENT_TYPE.INDX,
                                            _MemDayBarStore(idx_bars))
                for code in idx_codes:
                    obi = to_rq_symbol(code)
                    instruments.append(Instrument({
                        'order_book_id': obi, 'symbol': obi.split('.')[0],
                        'abbrev_symbol': obi.split('.')[0], 'round_lot': 100,
                        'tick_size': 0.01, 'type': 'INDX',
                        'listed_date': idx_listed[str(code)],
                        'de_listed_date': '2999-12-31',
                        'exchange': obi.split('.')[1],
                    }, market=market))
            self.register_instruments(instruments)

        def history_bars(self, *a, **kw):
            out = super().history_bars(*a, **kw)
            if self._fh_debug:
                try:
                    with open(self._fh_debug, 'a', encoding='utf-8') as f:
                        f.write(f"history_bars ins={getattr(a[0], 'order_book_id', a[0])} "
                                f"count={a[1] if len(a) > 1 else kw.get('bar_count')} "
                                f"dt={a[4] if len(a) > 4 else kw.get('dt')} "
                                f"-> {0 if out is None else len(out)}\n")
                except Exception:
                    pass
            return out

        def available_data_range(self, frequency):
            # 覆写：数据范围直接取股票日历两端（父类实现在 INDX store
            # '000001.XSHG' 上推导，经裁剪/钳位后与日历端点出现竞态，
            # 导致回测 end 被莫名前移）。日历与 bar 同源 → 计数天然对齐。
            out = (self._fh_dates[0].date(), self._fh_dates[-1].date()) \
                if frequency in ('1d', 'tick', '1m') and len(self._fh_dates) \
                else super().available_data_range(frequency)
            if self._fh_debug:
                try:
                    with open(self._fh_debug, 'a', encoding='utf-8') as f:
                        f.write(f"available_data_range freq={frequency} -> {out}\n")
                except Exception:
                    pass
            return out

        def get_trading_calendars(self):
            out = super().get_trading_calendars()
            if self._fh_debug:
                try:
                    with open(self._fh_debug, 'a', encoding='utf-8') as f:
                        for t, c in out.items():
                            f.write(f"calendar {t}: n={len(c)} {c[0]} ~ {c[-1]}\n")
                except Exception:
                    pass
            return out

    return _FinhackDataSource(base_config)
