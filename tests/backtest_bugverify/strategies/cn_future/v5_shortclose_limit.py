# -*- coding: utf-8 -*-
"""V5: 平空限价单方向验证 — 开空后挂远低于现价的平空限价单，正确语义=不成交"""
class V5ShortCloseStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = 'ZN2611.SHF'
        self.limit_price = None

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:
            oid = self.order_short(context, self.sym, 2)
            print(f"[VERIFY-V5] {dt} 市价开空2手 order={oid}")
        elif self.day == 2:
            px = self.get_current_price(context, self.sym)
            self.limit_price = round(px * 0.9 / 5) * 5  # 现价*0.9 取整到tick=5
            oid = self.close_short(context, self.sym, 2, price=self.limit_price)
            print(f"[VERIFY-V5] {dt} 现价={px:.1f} 挂平空限价单 price={self.limit_price} order={oid}")
            print(f"[VERIFY-V5] 正确语义: 限价(买回上限)远低于现价 → 不应成交")
        elif self.day == 3:
            pos = self.get_positions(context)
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V5] trade: {t.side} vol={t.volume} price={t.price:.1f} time={t.trade_time}")
            shorts = [p for p in pos if 'SHORT' in str(getattr(p, 'position_side', ''))]
            allp = [(p.symbol, p.volume, str(getattr(p, 'position_side', ''))) for p in pos]
            print(f"[VERIFY-V5] day3 持仓={allp}")
            if allp:
                print(f"[VERIFY-V5] 结论: 空头持仓仍在 → 限价单未成交（正确）")
            else:
                print(f"[VERIFY-V5] 结论: 空头持仓消失 → 远价限价平空单成交了（BUG实锤）")

__strategy__ = V5ShortCloseStrategy
