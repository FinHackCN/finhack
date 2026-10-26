# -*- coding: utf-8 -*-
"""V2: 跌停日卖出验证 — 2024-02-05 002830.SZ 跌停(-9.97%)，09:35市价卖出应被拒"""
class V2LimitDownStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['002830.SZ']   # vendor 宿主 data feed 注册用
        self.day = 0
        self.sym = '002830.SZ'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:  # 2024-02-01 买入
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-V2] {dt} buy order={oid}")
        elif self.day == 2:  # 2024-02-02 (周五) 打印持仓
            pos = self.get_positions(context)
            for p in pos:
                print(f"[VERIFY-V2] {dt} 持仓 {p.symbol} vol={p.volume} cost={p.cost_price:.4f}")
        elif self.day == 3:  # 2024-02-05 跌停日卖出
            oid = self.order_sell(context, self.sym, 100)
            print(f"[VERIFY-V2] {dt} 跌停日卖出 order={oid} (None=被拒, 有id=进入撮合)")
        elif self.day == 4:  # 2024-02-06 检查结果
            pos = self.get_positions(context)
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V2] trade: {t.symbol} {t.side} vol={t.volume} price={t.price:.4f} time={t.trade_time}")
            if pos:
                print(f"[VERIFY-V2] 仍持仓: {[(p.symbol,p.volume) for p in pos]} → 跌停拒卖生效")
            else:
                print(f"[VERIFY-V2] 持仓已清 → 跌停日卖出成交了")

__strategy__ = V2LimitDownStrategy
