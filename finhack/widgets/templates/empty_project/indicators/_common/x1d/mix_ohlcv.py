"""基础字段组：open / high / low / close / volume / amount / adj_factor（清单里写作 close_0 / high_0 / …）。

【2026-12-12 走查 B57】口径收敛：这个组写出来的 close_0.pkl 等，与 `finhack factor init` 写的 close.pkl 是同一口径——
有复权因子的市场按前复权（factor init 另存 *_hfq 后复权列），没有复权因子的市场是原始价。加载字段 close 时
「有 close.pkl 读它、没有就读 close_0.pkl」，原来两处写的却是不同口径（factor init 前复权、这里是原始价），
同一个字段在「做过 factor init」和「只跑过 factor run」的项目里不一样；这里还只认 cn_stock（写死 cn_stock 的
日线与 cn_stock_adj.csv），别的市场一律报错。现在行情与复权都走数据接口（市场 / 频率由引擎传入 p[2] / p[3]），
口径与 factor init 共用同一份实现（finhack.factor.default.baseFields.embellish）。

引擎解析这个模块时是按源码文本找「哪个函数给 df['字段'] 赋值」，所以本文件的注释与文档串里不能出现
函数定义 / 返回语句的关键字写法。
"""
import numpy as np
import pandas as pd

from finhack.factor.default.nodeRegistry import factor_node
from runtime.constant import *

PRICE_COLS = ('open', 'high', 'low', 'close', 'volume', 'amount')
BASE_COLS = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount', 'adj_factor']


def _naive_day(s):
    """时间列统一成不带时区的「日期」（用于和复权因子的交易日对齐）。"""
    t = pd.to_datetime(pd.Series(s))
    if getattr(t.dt, 'tz', None) is not None:
        t = t.dt.tz_localize(None)
    return t.dt.normalize()


def _as_indexed(kl):
    """行情接口返回的表统一成 (time, code) 索引。"""
    if isinstance(kl.index, pd.MultiIndex) and 'code' in kl.index.names:
        out = kl
    else:
        out = kl.reset_index() if not isinstance(kl.index, pd.RangeIndex) else kl.copy()
        tcol = next((c for c in ('time', 'datetime', 'date', 'trade_time', 'index') if c in out.columns), None)
        if tcol is None:
            out = out.reset_index(names='time')
            tcol = 'time'
        out = out.rename(columns={tcol: 'time'})
        out['time'] = pd.to_datetime(out['time'])
        out = out.set_index(['time', 'code'])
    out = out[~out.index.duplicated(keep='last')]
    out.index = out.index.set_names(['time', 'code'])
    return out


def _codes_of(src):
    """引擎传进来的行情帧里有哪些标的（只借用标的清单，不用它的价格——那可能是已经复过权的）。"""
    if not isinstance(src, pd.DataFrame) or not len(src):
        return []
    if isinstance(src.index, pd.MultiIndex) and 'code' in src.index.names:
        vals = src.index.get_level_values('code')
    elif 'code' in src.columns:
        vals = src['code']
    else:
        return []
    return [str(c).strip() for c in pd.unique(pd.Series(vals)) if isinstance(c, str) and str(c).strip()]


def _load_base_frame(src, p):
    """[区间起, 区间止] 内、src 里的标的（没有就取标的清单）的原始行情 → embellish（vwap / 复权 / *_hfq / returns）→ 加 adj_factor 列。"""
    range_start, range_end = p[0], p[1]
    market = p[2] if len(p) > 2 and p[2] else 'cn_stock'
    freq = p[3] if len(p) > 3 and p[3] else '1d'
    from finhack.library.data import get_data_interface
    from finhack.factor.default.baseFields import embellish
    di = get_data_interface()
    codes = _codes_of(src)
    if not codes:
        lst = di.get_stock_list(market=market, use_cache=False)
        codes = [str(c).strip() for c in (lst['code'].tolist() if lst is not None and not lst.empty else [])
                 if isinstance(c, str) and str(c).strip()]
    frames = []
    for i in range(0, len(codes), 200):
        kl = di.get_klines(codes=codes[i:i + 200], market=market, freq=freq,
                           start_date=range_start, end_date=range_end, use_cache=False)
        if kl is None or len(kl) == 0:
            continue
        kl = _as_indexed(kl)
        frames.append(kl[[c for c in PRICE_COLS if c in kl.columns]].astype(float))
    if not frames:
        return pd.DataFrame(columns=BASE_COLS)
    raw = pd.concat(frames).sort_index()
    out = embellish(di, raw, market, freq).reset_index()
    adj = di.get_adj_factors(market=market, codes=codes, start_date=None, end_date=None, use_cache=True)
    if adj is None or adj.empty or 'adj_factor' not in adj.columns:
        out['adj_factor'] = np.nan
    else:
        a = pd.DataFrame({'code': adj['code'].astype(str),
                          'trade_date': pd.to_datetime(adj['date'].astype(str).str.replace('-', '', regex=False),
                                                        format='%Y%m%d', errors='coerce'),
                          'adj_factor': pd.to_numeric(adj['adj_factor'], errors='coerce')}).dropna(subset=['trade_date'])
        a = a.drop_duplicates(['code', 'trade_date'])
        out['code'] = out['code'].astype(str)
        out['trade_date'] = _naive_day(out['time'])
        out = out.merge(a, on=['code', 'trade_date'], how='left').drop(columns=['trade_date'])
    return out[BASE_COLS]


@factor_node(family='ohlcv', kind='mix',
             inputs=lambda p: [], outputs=lambda p: BASE_COLS, lookback=None,
             note='基础字段组：行情与复权走数据接口，口径与 finhack factor init 一致（2026-12-12 走查 B57）')
def ohlcv(df, p):
    """引擎调用：df 是这一组的输入行情帧（只借用其中的标的清单），p = [区间起, 区间止, 市场, 频率]。"""
    out = _load_base_frame(df, p)
    df = pd.DataFrame()
    df['time'] = out['time'].values
    df['code'] = out['code'].values
    df['open'] = out['open'].values
    df['high'] = out['high'].values
    df['low'] = out['low'].values
    df['close'] = out['close'].values
    df['volume'] = out['volume'].values
    df['amount'] = out['amount'].values
    df['adj_factor'] = out['adj_factor'].values

    return df
