# -*- coding: utf-8 -*-
"""V8: order_value/order_volume 下单路径验证 — 双轨收敛后应与主 API 同一验证链。

预期（修复后）：
  A) A股 order_value(side='short_open') → None（做空准入拒绝，async 旧链会放行）
  B) order_value 正常买入 → 成交，持仓/费用与 order_buy 同口径
  C) order_volume T+1 后卖出 → 成交
"""
from finhack.trader.backtest.models.enums import Side, OrderType

class V8OrderValueStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '000001.SZ'
        self.order_value = None
        self.order_volume = None

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def set_order_functions(self, order_value, order_volume):
        self.order_value = order_value
        self.order_volume = order_volume

    def dump(self, context, tag):
        acct = self.get_account(context)
        pos = self.get_positions(context)
        print(f"[VERIFY-V8] {tag} cash={self.get_cash(context)} "
              f"total_assets={acct.get('total_assets') if isinstance(acct, dict) else getattr(acct,'total_assets',None)} "
              f"positions={[(p.symbol, p.volume, p.cost_price) for p in pos]}")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:
            # A) order_value 做空（A股应被 validate_order_sync 做空准入拒绝）
            oid_a = self.order_value(self.sym, 10000, 'short_open') if self.order_value else 'NO_FN'
            print(f"[VERIFY-V8] {dt} A)order_value short_open -> {oid_a} (期望 None=被拒)")
            # B) order_value 正常买入 1 万元
            oid_b = self.order_value(self.sym, 10000, 'buy') if self.order_value else 'NO_FN'
            print(f"[VERIFY-V8] {dt} B)order_value buy 10000 -> {oid_b} (期望非 None)")
            self.dump(context, 'day1')
        elif self.day == 2:
            self.dump(context, 'day2-holding')
            # C) order_volume 卖出 100 股（T+1 后应可卖）
            oid_c = self.order_volume(self.sym, 100, 'sell') if self.order_volume else 'NO_FN'
            print(f"[VERIFY-V8] {dt} C)order_volume sell 100 -> {oid_c} (期望非 None)")
        elif self.day == 3:
            self.dump(context, 'day3')
        elif self.day == 4:
            self.dump(context, 'day4-final')
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V8] trade: {t.symbol} {t.side} vol={t.volume} price={t.price:.4f} commission={t.commission:.2f} tax={getattr(t,'tax',0):.2f}")

__strategy__ = V8OrderValueStrategy
