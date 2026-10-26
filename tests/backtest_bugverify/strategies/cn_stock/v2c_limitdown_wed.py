# -*- coding: utf-8 -*-
"""V2c: 周三跌停日(02-07, 8.91→8.02=-10%)卖出 — 区分校验'全线失效'vs'仅周一失效'"""
class V2cLimitDownWedStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '002830.SZ'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        # day1=02-05买, day2=02-06观察, day3=02-07(周三跌停)卖, day4=02-08验尸
        if self.day == 1:
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-V2c] {dt} buy order={oid}")
        elif self.day == 3:
            oid = self.order_sell(context, self.sym, 100)
            print(f"[VERIFY-V2c] {dt} 周三跌停日卖出 order={oid} (None=被拒)")
        elif self.day == 4:
            pos = self.get_positions(context)
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V2c] trade: {t.side} vol={t.volume} price={t.price:.4f} time={t.trade_time}")
            if pos:
                print(f"[VERIFY-V2c] 仍持仓 → 周三跌停拒卖生效（校验仅周一失效）")
            else:
                print(f"[VERIFY-V2c] 持仓已清 → 周三跌停卖出也成交（校验全线失效）")

__strategy__ = V2cLimitDownWedStrategy
