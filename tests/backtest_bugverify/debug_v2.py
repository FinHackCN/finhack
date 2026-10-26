#!/usr/bin/env python3
# V2 根因调试：跌停日卖出为何未被 adapter 校验拦截
import sys
sys.path.insert(0, '/mnt/ssd2/finhack-dev/demo_project/data/cache')
sys.path.insert(0, '/mnt/ssd2/finhack-dev/demo_project')
sys.path.insert(0, '/mnt/ssd2/finhack-dev/finhack')
from datetime import date
from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import StockPriceCalculator

prev_close = 10.93   # 002830.SZ 2024-02-02 收盘（真实不复权价）
cur = 9.84           # 2024-02-05 跌停价（市价单 validation_price 应为此值）
d = date(2024, 2, 5)

# 1) calculator 涨跌停价
limits = StockPriceCalculator.calculate_limit_prices('002830.SZ', prev_close, d)
print('limits =', limits)

# 2) validate_order_price（side='sell'）
res = StockPriceCalculator.validate_order_price('002830.SZ', cur, 'sell', prev_close, d)
print('validate sell @9.84 ->', res)

# 3) 封板判断复算（adapter L94-100 的逻辑）
lower = res.get('limit_lower')
eps = 1e-9
print(f'lower={lower}, abs(cur-lower)={abs(cur-lower) if lower else None}, <eps? {lower and abs(cur-lower)<eps}')

# 4) 侧面验证：如果 price 用的是前收(10.93)会怎样
res2 = StockPriceCalculator.validate_order_price('002830.SZ', prev_close, 'sell', prev_close, d)
print('validate sell @10.93(前收) ->', res2)
