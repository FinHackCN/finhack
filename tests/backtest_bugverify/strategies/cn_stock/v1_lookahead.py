# -*- coding: utf-8 -*-
"""V1: 1d 未来函数验证 — day1 09:35 买入，看成交价=当日收盘(未来函数)还是前收(正确)"""
class V1LookaheadStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '000001.SZ'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:
            kl = self.get_klines(codes=[self.sym], freq='1d',
                                 start_time='2024-06-01', end_time='2024-06-30')
            try:
                last = kl.xs(self.sym, level='code').sort_index().tail(2)
                for t, row in last.iterrows():
                    print(f"[VERIFY-V1] {dt} 09:35 可见bar: time={t} close={row['close']}")
            except Exception as e:
                print(f"[VERIFY-V1] klines err {e}")
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-V1] day1 buy order={oid}")
        elif self.day == 2:
            pos = self.get_positions(context)
            for p in pos:
                print(f"[VERIFY-V1] day2 持仓: {p.symbol} vol={p.volume} cost={p.cost_price:.4f}")
            oid = self.order_sell(context, self.sym, 100)
            print(f"[VERIFY-V1] day2 sell order={oid}")
        elif self.day == 3:
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V1] trade: {t.symbol} side={t.side} vol={t.volume} price={t.price:.4f} commission={t.commission:.4f}")
            print(f"[VERIFY-V1] final cash={self.get_cash(context)}")

__strategy__ = V1LookaheadStrategy
