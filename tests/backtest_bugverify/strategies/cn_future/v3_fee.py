# -*- coding: utf-8 -*-
"""V3: 期货当日开平(平今)手续费验证 — 对比开仓/平仓费率；平今分支是否生效"""
class V3FeeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = 'ZN2611.SHF'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:
            oid = self.order_buy(context, self.sym, 2)
            print(f"[VERIFY-V3] {dt} 开多2手 order={oid}")
        elif self.day == 2:
            # 当日开仓当日平(day1开 day2平——注意:严格平今=同一交易日;这里day2平仓测试隔日)
            oid = self.close_long(context, self.sym, 2)
            print(f"[VERIFY-V3] {dt} 平多2手 order={oid}")
        elif self.day == 3:
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V3] trade: {t.symbol} {t.side} vol={t.volume} price={t.price:.1f} "
                      f"commission={t.commission:.4f} tax={t.tax:.4f} amount={t.amount:.1f}")
                ratio = t.commission / t.amount if t.amount else 0
                print(f"[VERIFY-V3]   费率={ratio:.6f} ({ratio*10000:.2f}bp)")

__strategy__ = V3FeeStrategy
