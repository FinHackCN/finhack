# -*- coding: utf-8 -*-
"""
finhack parquet → zipline 自定义 bundle（ingest 一次持久化，run_algorithm 复用）。

bundle 名 'finhack_<market>_<freq>'，XSHG 日历；资产元数据 symbol=去后缀代码
（600519），exchange=XSHG/XSHE；日线 bcolz（day/open/high/low/close/volume）。
"""
from __future__ import annotations

import os
from typing import Optional

import pandas as pd

BUNDLE_PREFIX = 'finhack'


def bundle_name(market: str, freq: str, start=None, end=None) -> str:
    """bundle 名带窗口后缀（YYYYmmdd-YYYYmmdd）——不同窗口天然隔离，
    杜绝缓存跨窗口复用陷阱（e2e 多窗口编排时旧缓存 bundle 的数据范围
    ≠当前窗口，run_algorithm 日历校验 DateOutOfBounds 越界炸，2026-10-29
    e2e_matrix 实证）。无窗口参数时退田田名（兼容旧调用）。"""
    base = f"{BUNDLE_PREFIX}_{market}_{freq}"
    if start is None or end is None:
        return base
    s = pd.Timestamp(start).strftime('%Y%m%d')
    e = pd.Timestamp(end).strftime('%Y%m%d')
    return f"{base}_{s}-{e}"


def make_ingest(klines_df: pd.DataFrame, market: str):
    """构造 ingest 函数（闭包捕获数据；注册后 ingest 一次）。"""

    def ingest(environ,
               asset_db_writer,
               minute_bar_writer,
               daily_bar_writer,
               adjustment_writer,
               calendar,
               start_session,
               end_session,
               cache,
               show_progress,
               output_dir,
               *args, **kwargs):
        import numpy as np

        names = getattr(klines_df.index, 'names', None) or []
        if 'code' in names:
            codes = sorted(set(str(c) for c in klines_df.index.get_level_values('code')))
        else:
            codes = sorted(set(str(c) for c in klines_df['code']))

        # 资产元数据（us_stock 裸 ticker → XNAS；A股代码→XSHG/XSHE）
        eq_rows = []
        exch_rows = []
        sessions = calendar.sessions_in_range(start_session, end_session)
        tz_by_market = {'us_stock': 'America/New_York', 'hk_stock': 'Asia/Hong_Kong'}
        default_tz = 'Asia/Shanghai'
        for sid, code in enumerate(codes):
            sym, suf = code.rsplit('.', 1) if '.' in code else (code, '')
            if market == 'us_stock' or not suf:
                exch = 'XNAS'
            else:
                exch = 'XSHG' if suf.upper() in ('SH', 'XSHG') else 'XSHE'
            eq_rows.append({
                'sid': sid, 'symbol': sym, 'asset_name': sym, 'asset_type': 'equity',
                'exchange': exch, 'start_date': sessions[0], 'end_date': sessions[-1],
                'auto_close_date': sessions[-1] + pd.Timedelta(days=1),
                'tick_size': 0.01, 'multiplier': 1,
            })
            tz = tz_by_market.get(market, default_tz)
            if (exch, tz) not in [(r['exchange'], r['timezone']) for r in exch_rows]:
                exch_rows.append({'exchange': exch, 'timezone': tz})
        asset_db_writer.write(
            equities=pd.DataFrame(eq_rows).set_index('sid'),
            exchanges=pd.DataFrame(exch_rows).set_index('exchange'),
        )

        # 日线
        def bar_iter():
            for sid, code in enumerate(codes):
                if 'code' in names:
                    sym_df = klines_df.xs(code, level='code')
                else:
                    sym_df = klines_df[klines_df['code'] == code]
                df = pd.DataFrame({
                    'open': sym_df['open'].astype(float),
                    'high': sym_df['high'].astype(float),
                    'low': sym_df['low'].astype(float),
                    'close': sym_df['close'].astype(float),
                    'volume': sym_df['volume'].astype(float),
                })
                idx = pd.DatetimeIndex(pd.to_datetime(sym_df.index)).normalize() \
                    if 'time' in names else pd.DatetimeIndex(
                        pd.to_datetime(sym_df['time'])).normalize()
                df.index = idx
                df = df[~df.index.duplicated(keep='last')].sort_index()
                # 对齐日历会话（缺日剔除——zipline 要求 bar day ∈ sessions）
                df = df[df.index.isin(sessions)]
                if df.empty:
                    df = pd.DataFrame({'open': [1.0], 'high': [1.0], 'low': [1.0],
                                       'close': [1.0], 'volume': [0.0]},
                                      index=[sessions[0]])
                yield sid, df

        daily_bar_writer.write(bar_iter(), show_progress=False)
        adjustment_writer.write(splits=None, dividends=None)

    return ingest


def ensure_bundle(klines_df: pd.DataFrame, market: str, freq: str,
                  zipline_root: Optional[str] = None,
                  start=None, end=None) -> str:
    """注册 + ingest（若未缓存）→ 返回 bundle 名（带窗口后缀，窗口隔离）。"""
    from zipline.data.bundles import register, ingest, ingestions_for_bundle
    name = bundle_name(market, freq, start, end)
    if zipline_root:
        os.environ['ZIPLINE_ROOT'] = zipline_root
    else:
        os.environ.setdefault('ZIPLINE_ROOT', os.path.expanduser('~/.zipline'))
    try:
        cached = bool(list(ingestions_for_bundle(name, environ=os.environ)))
    except Exception:
        cached = False
    # register 只在当前进程生效（bundles.load 需进程内注册表）——必须每次注册
    # 日历按市场：美股 XNYS（含节假日），其余默认 XSHG
    cal = 'XNYS' if market == 'us_stock' else 'XSHG'
    register(name, make_ingest(klines_df, market), calendar_name=cal)
    if cached:
        return name   # 已 ingest 过（复用缓存；窗口变更时 clean 后重 ingest）
    ingest(name, environ=os.environ)
    return name
