# -*- coding: utf-8 -*-
"""V4: A股现货做空验证 — order_short 应被拒绝（无融券）；若成功则查账户账务"""
class V4ShortStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '000001.SZ'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def dump(self, context, tag):
        acct = self.get_account(context)
        pos = self.get_positions(context)
        print(f"[VERIFY-V4] {tag} cash={self.get_cash(context)} "
              f"total_assets={acct.get('total_assets') if isinstance(acct, dict) else getattr(acct,'total_assets',None)} "
              f"positions={[(p.symbol, p.volume, p.position_side.value if hasattr(p.position_side,'value') else p.position_side, p.cost_price) for p in pos]}")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:
            oid = self.order_short(context, self.sym, 100)
            print(f"[VERIFY-V4] {dt} order_short 返回={oid} (None=被拒)")
            self.dump(context, 'day1-after-short')
        elif self.day == 2:
            self.dump(context, 'day2-holding')
        elif self.day == 3:
            oid = self.close_short(context, self.sym, 100)
            print(f"[VERIFY-V4] {dt} close_short 返回={oid}")
            self.dump(context, 'day3-after-close')
        elif self.day == 4:
            self.dump(context, 'day4-final')
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V4] trade: {t.symbol} {t.side} vol={t.volume} price={t.price:.4f}")

__strategy__ = V4ShortStrategy
