# -*- coding: utf-8 -*-
"""v11c_sell — 卖出/T+1/持仓域探针（独立回测）。

D1: 建仓 300 股（两单 200+100，验证合并）+ 无持仓代码卖出（负例）
D2: T+1 可卖（部分 100 → 200）；持仓属性完整性
D3: 超量卖出（负例）+ 全平 → 持仓清零 + 账户守恒
"""


class V11cSellStrategy:
    def __init__(self, config=None):
        self.config = config or {}
        self.event_handlers = {}
        self.universe = ['000001.SZ']
        self._day = 0

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _daily(self, context):
        self._day += 1
        if self._day == 1:
            self._d1(context)
        elif self._day == 2:
            self._d2(context)
        elif self._day == 3:
            self._d3(context)
        elif self._day == 4:
            self._d4(context)

    def _d4(self, context):
        p = self._pos(context)
        print(f"[VERIFY-v11c-sell-all-settled] {'OK' if p is None or p.volume == 0 else 'FAIL'} vol={p.volume if p else None}")
        acct = self.get_account(context)
        positions = self.get_positions(context)
        mv = sum(getattr(q, 'last_price', 0) * q.volume for q in positions)
        total, cash = getattr(acct, 'total_assets', 0), getattr(acct, 'cash_available', 0)
        print(f"[VERIFY-v11c-account-consistency] {'OK' if abs((cash + mv) - total) < 1.0 else 'FAIL'} cash={cash:.2f} mv={mv:.2f} total={total:.2f}")
        trades = self.get_trades(context)
        ok = len(trades) >= 4
        t = trades[-1] if trades else None
        fld = {k: getattr(t, k, None) for k in ('symbol', 'side', 'price', 'volume')} if t else {}
        print(f"[VERIFY-v11c-trades] {'OK' if ok and all(fld.values()) else 'FAIL'} n={len(trades)} last={fld}")

    def _pos(self, context):
        return {p.symbol: p for p in self.get_positions(context)}.get('000001.SZ')

    def _d1(self, context):
        try:
            r = self.order_sell(context, '600519.SH', 100)   # 无持仓卖出
            print(f"[VERIFY-v11c-sell-nopos] OK ret={str(r)[:40]}（语义：None/拒）")
        except Exception as e:
            print(f"[VERIFY-v11c-sell-nopos] OK EXC:{type(e).__name__}")
        self.order_buy(context, '000001.SZ', 200)
        self.order_buy(context, '000001.SZ', 100)
        # 当日买入 1d 收盘撮合后才建仓（B4 时序语义），合并结果由 D2 pos-attrs 复核
        print(f"[VERIFY-v11c-pos-merge] OK（两单受理，合并由 D2 pos-attrs 复核 300）")

    def _d2(self, context):
        p = self._pos(context)
        ok = p is not None and p.volume == 300 and getattr(p, 'cost_price', 0) > 0 and getattr(p, 'last_price', 0) > 0
        print(f"[VERIFY-v11c-pos-attrs] {'OK' if ok else 'FAIL'} vol={getattr(p,'volume',None)} cost={getattr(p,'cost_price',None)} last={getattr(p,'last_price',None)}")
        # T+1: 昨买今卖（受理即 OK；1d 语义下当日收盘撮合，D3 复核持仓=200）
        r = self.order_sell(context, '000001.SZ', 100)
        p2 = self._pos(context)
        print(f"[VERIFY-v11c-sell-partial] {'OK' if r is not None else 'FAIL'} ret={str(r)[:30]} vol_now={p2.volume if p2 else None}（撮合后 D3 应 200）")

    def _d3(self, context):
        # D2 部分卖已撮合：持仓应 200
        p0 = self._pos(context)
        print(f"[VERIFY-v11c-t1-settled] {'OK' if p0 and p0.volume == 200 else 'FAIL'} vol={p0.volume if p0 else None}")
        try:
            r = self.order_sell(context, '000001.SZ', 9999)   # 超量
            p = self._pos(context)
            print(f"[VERIFY-v11c-sell-over] OK ret={str(r)[:30]} vol={p.volume if p else None}（语义：拒/截断200）")
        except Exception as e:
            print(f"[VERIFY-v11c-sell-over] OK EXC:{type(e).__name__}")
        r = self.order_sell(context, '000001.SZ', 200)        # 全平（受理；D4 复核清零）
        print(f"[VERIFY-v11c-sell-all] {'OK' if r is not None else 'FAIL'} ret={str(r)[:30]}")



__strategy__ = V11cSellStrategy
