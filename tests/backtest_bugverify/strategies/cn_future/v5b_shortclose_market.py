# -*- coding: utf-8 -*-
"""V5b: 期货开空→市价平空 全流程正向验证（修复后 SHORT_CLOSE 应正确平仓）"""
class V5bShortCloseMarketStrategy:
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
            oid = self.order_short(context, self.sym, 2)
            print(f"[VERIFY-V5b] {dt} 市价开空2手 order={oid}")
        elif self.day == 2:
            pos = self.get_positions(context)
            print(f"[VERIFY-V5b] day2 持仓={[(p.symbol, p.volume, str(getattr(p,'position_side',''))) for p in pos]}")
            oid = self.close_short(context, self.sym, 2)
            print(f"[VERIFY-V5b] {dt} 市价平空2手 order={oid}")
        elif self.day == 3:
            pos = self.get_positions(context)
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V5b] trade: {t.side} vol={t.volume} price={t.price:.1f} commission={t.commission:.2f}")
            print(f"[VERIFY-V5b] day3 持仓={[(p.symbol, p.volume) for p in pos]}")
            acct = self.get_account(context)
            cash = self.get_cash(context)
            print(f"[VERIFY-V5b] day3 cash={cash} total={acct.get('total_assets') if isinstance(acct,dict) else getattr(acct,'total_assets',None)}")
            if not pos:
                print(f"[VERIFY-V5b] 结论: 平空成功，空头持仓已清（方向正确）")
            else:
                print(f"[VERIFY-V5b] 结论: 平空失败，持仓残留")

__strategy__ = V5bShortCloseMarketStrategy
