import numpy as np

from finhack.factor.default.nodeRegistry import factor_node
import pandas as pd
import os
from finhack.library.kline import loadKline, inspectKline
from finhack.factor.default.factorManager import factorManager
from runtime.constant import *

@factor_node(family='ohlcv', kind='mix',
             inputs=lambda p: [], outputs=lambda p: ['adj_factor', 'amount', 'close', 'code', 'high', 'low', 'open', 'time', 'volume'],
             lookback=None, note='DB 外部源（AStock/tushare 对齐），列依赖在 DB 侧')
def ohlcv(df, p):
    range_start=p[0]
    range_end=p[1]
    
    # 加载K线数据
    kline = loadKline(market='cn_stock', freq='1d', start_date=range_start, end_date=range_end)
    
    # 读取复权因子CSV文件
    adj_factor_path = f"{DATA_DIR}/market/reference/cn_stock/cn_stock_adj.csv"
    adj_df = pd.read_csv(adj_factor_path)
    
    # 将日期转换为与kline相同的格式
    adj_df['time'] = pd.to_datetime(adj_df['date'].astype(str)).dt.strftime('%Y-%m-%d 09:30:00+08:00')
    
    # 过滤出需要合并的时间区间
    min_date = kline['time'].min()
    max_date = kline['time'].max()
    adj_df = adj_df[(adj_df['time'] >= min_date) & (adj_df['time'] <= max_date)]
    
    # 重命名列以便合并
    adj_df = adj_df.rename(columns={'code': 'code', 'time': 'time'})
    
    # 按照time和code进行合并
    result = pd.merge(kline, adj_df[['code', 'time', 'adj_factor']], 
                     on=['code', 'time'], how='left')

    
    # 将结果返回到df中
    df=pd.DataFrame()
    df['time'] = result['time'].values
    df['code'] = result['code'].values
    df['open'] = result['open'].values
    df['high'] = result['high'].values
    df['low'] = result['low'].values
    df['close'] = result['close'].values
    df['volume'] = result['volume'].values
    df['amount'] = result['amount'].values
    df['adj_factor'] = result['adj_factor'].values

    return df