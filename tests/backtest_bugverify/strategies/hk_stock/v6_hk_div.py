# -*- coding: utf-8 -*-
"""V6: 港股除净日验证 — 2024-05-08 买 00005.HK，05-09(除净2.42HKD)看市值/现金，05-13 卖"""
class V6HKDivStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '00005.HK'

    def initialize(self, context):
        self.run_daily(self.trade, time="10:30")

    def dump(self, context, tag):
        acct = self.get_account(context)
        pos = self.get_positions(context)
        cash = self.get_cash(context)
        ta = acct.get('total_assets') if isinstance(acct, dict) else getattr(acct, 'total_assets', None)
        mv = acct.get('market_value') if isinstance(acct, dict) else getattr(acct, 'market_value', None)
        print(f"[VERIFY-V6] {tag} cash={cash} market_value={mv} total_assets={ta} "
              f"positions={[(p.symbol, p.volume, p.cost_price) for p in pos]}")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:  # 2024-05-07 or 05-08 买入
            oid = self.order_buy(context, self.sym, 1000)
            print(f"[VERIFY-V6] {dt} 买入1000股 order={oid}")
            self.dump(context, 'day1')
        elif self.day == 2:
            self.dump(context, 'day2')
        elif self.day == 3:  # 05-09 除净日
            self.dump(context, 'day3-除净日')
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V6] trade: {t.side} vol={t.volume} price={t.price:.2f} time={t.trade_time}")
        elif self.day == 4:
            self.dump(context, 'day4')
        elif self.day == 5:
            oid = self.order_sell(context, self.sym, 1000)
            print(f"[VERIFY-V6] {dt} 卖出 order={oid}")
        elif self.day == 6:
            self.dump(context, 'day6-final')
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V6] trade: {t.side} vol={t.volume} price={t.price:.2f}")

__strategy__ = V6HKDivStrategy
