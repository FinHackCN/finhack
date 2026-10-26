# -*- coding: utf-8 -*-
"""V4b: A股做空路径精查 — 枚举 side vs 字符串 side 的下单行为对照"""
from finhack.trader.backtest.models.enums import Side, OrderType

class V4bShortProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '000001.SZ'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:
            # A) 字符串 side（策略直接调 place_order）
            oid_a = self.place_order(context, self.sym, 'short_open', 'market', 100)
            print(f"[VERIFY-V4b] {dt} A)place_order(str 'short_open') -> {oid_a}")
            # B) 枚举 side
            oid_b = self.place_order(context, self.sym, Side.SHORT_OPEN, OrderType.MARKET, 100)
            print(f"[VERIFY-V4b] {dt} B)place_order(enum SHORT_OPEN) -> {oid_b}")
            # C) 标准入口 order_short
            oid_c = self.order_short(context, self.sym, 100)
            print(f"[VERIFY-V4b] {dt} C)order_short() -> {oid_c}")
        elif self.day == 2:
            pos = self.get_positions(context)
            print(f"[VERIFY-V4b] day2 持仓: {[(p.symbol, p.volume, str(getattr(p,'position_side','')), p.cost_price) for p in pos]}")
            acct = self.get_account(context)
            cash = self.get_cash(context)
            ta = acct.get('total_assets') if isinstance(acct, dict) else getattr(acct, 'total_assets', None)
            print(f"[VERIFY-V4b] day2 cash={cash} total_assets={ta}")
        elif self.day == 3:
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V4b] trade: {t.symbol} {t.side} vol={t.volume} price={t.price:.4f}")
            pos = self.get_positions(context)
            if pos:
                # 尝试平空
                oid = self.close_short(context, self.sym, sum(p.volume for p in pos if 'SHORT' in str(getattr(p,'position_side',''))))
                print(f"[VERIFY-V4b] day3 close_short -> {oid}")
        elif self.day == 4:
            acct = self.get_account(context)
            cash = self.get_cash(context)
            ta = acct.get('total_assets') if isinstance(acct, dict) else getattr(acct, 'total_assets', None)
            print(f"[VERIFY-V4b] day4-final cash={cash} total_assets={ta}")
            pos = self.get_positions(context)
            print(f"[VERIFY-V4b] day4 持仓: {[(p.symbol, p.volume, str(getattr(p,'position_side',''))) for p in pos]}")
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V4b] trade: {t.symbol} {t.side} vol={t.volume} price={t.price:.4f} commission={t.commission:.2f}")

__strategy__ = V4bShortProbeStrategy
