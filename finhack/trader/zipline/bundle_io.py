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


def bundle_name(market: str, freq: str, start=None, end=None, fingerprint: str = '') -> str:
    """bundle 名 = 市场_频率_窗口（YYYYmmdd-YYYYmmdd）_数据指纹——不同窗口天然隔离，
    杜绝缓存跨窗口复用陷阱（e2e 多窗口编排时旧缓存 bundle 的数据范围
    ≠当前窗口，run_algorithm 日历校验 DateOutOfBounds 越界炸，2026-10-29
    e2e_matrix 实证）。无窗口参数时退基础名（兼容旧调用）。

    【v28 B193】数据指纹（v28 起）：同窗口、不同 universe 的两次回测原来共用同一个 bundle 名——
    zipline 按「名字 + ingest 时间」找缓存，第二次直接复用第一次摄入的数据（实测：先跑 10 只、
    再跑默认 30 只，第二次跑的还是 10 只的 bundle）。指纹 = 股票代码 + 行数的 sha1 前 8 位：
    数据变 → 名字变 → 不再命中旧缓存。"""
    base = f"{BUNDLE_PREFIX}_{market}_{freq}"
    if start is None or end is None:
        return base
    s = pd.Timestamp(start).strftime('%Y%m%d')
    e = pd.Timestamp(end).strftime('%Y%m%d')
    name = f"{base}_{s}-{e}"
    if fingerprint:
        name += f"_{fingerprint}"
    return name


_VALUE_COLS = ('open', 'high', 'low', 'close', 'volume')


def _content_hash(klines_df: pd.DataFrame) -> tuple:
    """行情内容的两段哈希：(索引的逐行哈希之和, OHLCV 值的逐行哈希之和)；算不出来的段不出现在结果里。"""
    parts = []
    try:
        parts.append(str(int(pd.util.hash_pandas_object(klines_df.index).sum())))
    except Exception:
        pass
    cols = [c for c in _VALUE_COLS if c in klines_df.columns]
    if cols:
        try:
            parts.append(str(int(pd.util.hash_pandas_object(klines_df[cols], index=False).values.sum())))
        except Exception:
            pass
    return tuple(parts)


def data_fingerprint(klines_df: pd.DataFrame) -> str:
    """行情数据指纹 → sha1 前 8 位（用于 bundle 名，见 bundle_name）。

    指纹混入三样：股票代码集合、(time, code) 索引、open / high / low / close / volume 的值。
    【B194 2026-12-24】原来只有「代码集合 + 行数」：同一窗口内行情被原地改写（复权口径修正、采集端重写
    历史 bar、修数据）而代码集合与行数不变时，指纹不变 → bundle 名不变 → zipline 复用旧 bundle 里的旧行情。
    值与索引按「逐行哈希求和」混入（行序无关：同一份数据换个排序仍是同一个 bundle）；
    没有 OHLCV 列或算不出来时退回老口径，不抛异常。"""
    import hashlib
    if klines_df is None or len(klines_df) == 0:
        return ''
    if 'code' in (getattr(klines_df.index, 'names', None) or []):
        codes = sorted(set(str(c) for c in klines_df.index.get_level_values('code')))
    elif 'code' in getattr(klines_df, 'columns', []):
        codes = sorted(set(str(c) for c in klines_df['code']))
    else:
        return ''
    h = hashlib.sha1()
    h.update(('|'.join(codes) + f'|{len(klines_df)}').encode('utf-8'))
    for part in _content_hash(klines_df):
        h.update(f'|{part}'.encode('utf-8'))
    return h.hexdigest()[:8]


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
        filled: dict = {}          # code → 被补齐的会话（只用于日志 / 核对）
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
        # 【v28 B189】按文档新建的项目里，个别股票在窗口内会缺几个交易日（真实的停牌：2024-03-20～03-26 的 600584.SH）。
        # zipline 的 daily_bar_writer 要求每只股票在「自己的首日～末日」之间覆盖全部会话，缺一天就在摄入时
        # AssertionError（修前：Got 112 rows … expected 117，回测根本起不来）。这里按停牌语义补齐：
        # 开高低收各自沿用上一根（停牌日价格不变）、成交量 0——不凭空造价格。
        # 首日之前不补（股票还没上市 / 还没数据）。
        def bar_iter():
            import numpy as np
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
                # 对齐日历会话（不在会话里的 bar 剔除——zipline 要求 bar day ∈ sessions）
                df = df[df.index.isin(sessions)]
                if df.empty:
                    # 整个窗口都没有行情：一根占位 bar（价格 1.0、量 0），与修前一致
                    df = pd.DataFrame({'open': [1.0], 'high': [1.0], 'low': [1.0],
                                       'close': [1.0], 'volume': [0.0]},
                                      index=[sessions[0]])
                else:
                    # 首日～末日之间缺的会话：停牌语义补齐（见上）
                    own = sessions[(sessions >= df.index[0]) & (sessions <= df.index[-1])]
                    missing = own.difference(df.index)
                    if len(missing):
                        fill = pd.DataFrame({
                            'open': np.nan, 'high': np.nan, 'low': np.nan, 'close': np.nan, 'volume': 0.0,
                        }, index=missing)
                        df = pd.concat([df, fill]).sort_index()
                        df[['open', 'high', 'low', 'close']] = df[['open', 'high', 'low', 'close']].ffill()
                        df['volume'] = df['volume'].fillna(0.0)
                        filled[code] = [d.strftime('%Y-%m-%d') for d in missing]
                yield sid, df

        daily_bar_writer.write(bar_iter(), show_progress=False)
        adjustment_writer.write(splits=None, dividends=None)
        if filled:
            print(f"[zp-bundle] 窗口内缺行情的会话按停牌补齐（价格沿用上一根、量 0）：{filled}", flush=True)

    return ingest


def ensure_bundle(klines_df: pd.DataFrame, market: str, freq: str,
                  zipline_root: Optional[str] = None,
                  start=None, end=None) -> str:
    """注册 + ingest（若未缓存）→ 返回 bundle 名（窗口 + 数据指纹隔离，见 bundle_name）。"""
    from zipline.data.bundles import register, ingest, ingestions_for_bundle
    name = bundle_name(market, freq, start, end, data_fingerprint(klines_df))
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
        return name   # 同名 = 同窗口 + 同数据（指纹），可以复用
    ingest(name, environ=os.environ)
    return name
