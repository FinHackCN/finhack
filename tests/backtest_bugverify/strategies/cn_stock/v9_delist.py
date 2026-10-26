# -*- coding: utf-8 -*-
"""V9: 退市事件 DelistingEvent 链路验证 — 摘牌日强制清算持仓。

样本：603603.SH 退博天，delist_date=2024-04-25，最后行情 2024-04-18（退市整理期结束）。
预期：
  day1 买入成交 → 04-25 摘牌日 DelistingEvent 触发 → 持仓被强制清算归零，
  现金按清算价（摘牌前最后收盘价）入账，trading_status=delisted。
  用于事件树 B→A 迁移（DelistingEvent 迁 event_types）前后行为对照。
"""
class V9DelistStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '603603.SH'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def dump(self, context, tag):
        acct = self.get_account(context)
        pos = self.get_positions(context)
        print(f"[VERIFY-V9] {tag} cash={self.get_cash(context)} "
              f"total_assets={acct.get('total_assets') if isinstance(acct, dict) else getattr(acct,'total_assets',None)} "
              f"positions={[(p.symbol, p.volume, p.cost_price, getattr(p,'last_price',None)) for p in pos]}")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-V9] {dt} day1 buy {self.sym} -> {oid}")
            self.dump(context, 'day1-after-buy')
        else:
            self.dump(context, f'day{self.day}')

__strategy__ = V9DelistStrategy
