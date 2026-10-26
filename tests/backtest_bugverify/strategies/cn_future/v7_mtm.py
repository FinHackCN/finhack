# -*- coding: utf-8 -*-
"""V7: 期货逐日盯市验证 — 开多持有5日，每日打印总资产 vs 理论权益
理论权益 = C0 - fees + (P_t - P_open) * vol * contract_size
若引擎多算 margin_ratio×浮盈 → 盯市缺失实锤"""
class V7MtmStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = 'ZN2611.SHF'
        self.open_price = None
        self.C0 = 200000.0
        self.vol = 2
        self.mult = 5  # ZN 合约乘数 5吨/手

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")
        self.run_daily(self.eod, time="15:00")

    def trade(self, context):
        self.day += 1
        if self.day == 1:
            oid = self.order_buy(context, self.sym, self.vol)
            print(f"[VERIFY-V7] day1 开多{self.vol}手 order={oid}")

    def eod(self, context):
        dt = context.get('current_dt')
        acct = self.get_account(context)
        ta = acct.get('total_assets') if isinstance(acct, dict) else getattr(acct, 'total_assets', None)
        px = self.get_current_price(context, self.sym)
        if self.day == 1 and px:
            self.open_price = px
            print(f"[VERIFY-V7] 开仓价(成交bar close)={px}")
        if self.open_price and px and ta is not None:
            theory = self.C0 + (px - self.open_price) * self.vol * self.mult
            diff = ta - theory
            print(f"[VERIFY-V7] {dt} day={self.day} close={px:.0f} 引擎总资产={ta:.2f} "
                  f"理论权益(不含费用)={theory:.2f} 差额={diff:+.2f}")

__strategy__ = V7MtmStrategy
