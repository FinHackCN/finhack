# -*- coding: utf-8 -*-
"""V10: T+1 探针 — day1 买入后当日立即卖出，验证 T+1 前端约束。
native/rqalpha（CS 默认 T+1）应拒卖；backtrader/veighna/zipline 无 T+1 会成交。"""
class V10T1Strategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['000001.SZ']
        self.day = 0
        self.sym = '000001.SZ'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-V10] {dt} day1 买入 order={type(oid).__name__ if oid is not None else None}")
            oid2 = self.order_sell(context, self.sym, 100)
            print(f"[VERIFY-V10] {dt} day1 当日卖出 order={oid2}（None=T+1 拒卖，有值=当日可卖）")
        elif self.day == 2:
            pos = self.get_positions(context)
            print(f"[VERIFY-V10] {dt} day2 持仓={[ (p.symbol, p.volume) for p in pos]}")

__strategy__ = V10T1Strategy
