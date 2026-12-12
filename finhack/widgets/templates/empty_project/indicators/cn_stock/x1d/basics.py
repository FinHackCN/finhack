# -*- coding: utf-8 -*-
"""
基础衍生字段指标层（market-aware）。

提供 alpha191/101 公式大量依赖的 $vwap / $returns 等衍生字段。
按 indicatorEngine 的 ts 类型约定：func(df, p)，df 为单 code 的时序 OHLCV。

后续可在此扩展 banchmarkindexclose/open（按 MarketContext 注入基准指数）、
dtm/dbm（alpha191#69）等少数公式依赖的字段。
"""
import numpy as np

from finhack.factor.default.nodeRegistry import factor_node


@factor_node(family='vwap', kind='ts',
             inputs=lambda p: ['volume', 'amount'], outputs=lambda p: ['vwap'],
             lookback=lambda p: 1)
def vwap(df, p):
    """成交量加权均价 = amount / volume（volume=0 时置 NaN）"""
    vol = df['volume'].replace(0, np.nan)
    df['vwap'] = df['amount'] / vol
    df = df.replace([np.inf, -np.inf], np.nan)
    return df



@factor_node(family='returns', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['returns'],
             lookback=lambda p: 2)
def returns(df, p):
    """日收益率 = close 的 pct_change"""
    df['returns'] = df['close'].pct_change()
    df = df.replace([np.inf, -np.inf], np.nan)
    return df
