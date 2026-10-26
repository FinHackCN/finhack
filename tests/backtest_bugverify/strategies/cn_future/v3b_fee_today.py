# -*- coding: utf-8 -*-
"""V3b: 期货同一交易日内开平（真·平今）— run_daily 同日两次触发"""
class V3bFeeTodayStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = 'ZN2611.SHF'
        self.done = False

    def initialize(self, context):
        self.run_daily(self.am, time="09:35")
        self.run_daily(self.pm, time="14:50")

    def am(self, context):
        self.day += 1
        if self.day == 1 and not self.done:
            oid = self.order_buy(context, self.sym, 2)
            print(f"[VERIFY-V3b] 开多2手 order={oid}")

    def pm(self, context):
        if self.day == 1 and not self.done:
            oid = self.close_long(context, self.sym, 2)
            print(f"[VERIFY-V3b] 同日平多2手 order={oid}")
            self.done = True
        elif self.day == 2:
            trades = self.get_trades(context)
            for t in trades:
                ratio = t.commission / t.amount if t.amount else 0
                print(f"[VERIFY-V3b] trade: {t.side} vol={t.volume} price={t.price:.1f} "
                      f"commission={t.commission:.4f} 费率={ratio*10000:.2f}bp")

__strategy__ = V3bFeeTodayStrategy
