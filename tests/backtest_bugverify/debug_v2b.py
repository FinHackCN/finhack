#!/usr/bin/env python3
"""V2 根因调试2：完整复现 adapter.validate_order 在回测中的行为"""
import sys
sys.path.insert(0, '/mnt/ssd2/finhack-dev/demo_project/data/cache')
sys.path.insert(0, '/mnt/ssd2/finhack-dev/demo_project')
sys.path.insert(0, '/mnt/ssd2/finhack-dev/finhack')
from datetime import date, datetime
import pandas as pd
from finhack.library.market_context import get_market_config
from finhack.trader.backtest.markets.cn_stock.cn_stock_adapter import CnStockMarketAdapter

# Mock data_center：提供 adapter 需要的接口
class MockDC:
    def __init__(self):
        # 002830.SZ 2024-02-02 close=10.93（真实）
        idx = pd.MultiIndex.from_tuples(
            [(pd.Timestamp('2024-02-01 09:30:00'), '002830.SZ'),
             (pd.Timestamp('2024-02-02 09:30:00'), '002830.SZ')],
            names=['time', 'code'])
        self.kl = pd.DataFrame({'close': [11.4, 10.93]}, index=idx)
    def get_klines(self, codes, freq='1d', **kw):
        return self.kl[self.kl.index.get_level_values('code').isin(codes)]

cfg = get_market_config('cn_stock')
adapter = CnStockMarketAdapter(cfg)
adapter.set_data_center(MockDC())
adapter.set_current_date(date(2024, 2, 5))

print('=== 市价单路径 (price=9.84 当日跌停价) ===')
ok, msg = adapter.validate_order('002830.SZ', 100, 9.84, 'sell')
print(f'sell@9.84 -> valid={ok} msg={msg!r}')

ok, msg = adapter.validate_order('002830.SZ', 100, 12.02, 'buy')
print(f'buy@12.02(涨停价) -> valid={ok} msg={msg!r}')

print('=== prev_close 检查 ===')
print('adapter._get_prev_close =', adapter._get_prev_close('002830.SZ'))
print('_data_center set? ', adapter._data_center is not None)
print('_current_date =', adapter._current_date)
