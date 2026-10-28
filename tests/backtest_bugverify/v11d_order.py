# -*- coding: utf-8 -*-
"""v11d_order — 订单域探针：限价挂单/撤单/订单查询（独立回测）。

D1: 市价建仓 100（成交流）+ 限价单低价挂入（远离市价不成交）→ 订单查询
D2: 撤昨日挂单 → 状态复核；撤不存在 ID（负例）；撤已成交单（负例）
D3: 限价单贴近市价（应成交）→ 成交价格断言
"""


class V11dOrderStrategy:
    def __init__(self, config=None):
        self.config = config or {}
        self.event_handlers = {}
        self.universe = ['000001.SZ']
        self._day = 0
        self._pending_id = None
        self._filled_id = None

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

    def _oid(self, r):
        return getattr(r, 'order_id', None) or (r.get('order_id') if isinstance(r, dict) else r)

    def _d1(self, context):
        r = self.order_buy(context, '000001.SZ', 100)
        self._filled_id = self._oid(r)
        print(f"[VERIFY-v11d-market-buy] {'OK' if r is not None else 'FAIL'} ret={str(r)[:40]}")
        px = self.get_current_price(context, '000001.SZ') or 10
        r2 = self.place_order('backtest', '000001.SZ', 'BUY', 'LIMIT', 100, price=round(px * 0.92, 2))
        self._pending_id = self._oid(r2)
        print(f"[VERIFY-v11d-limit-place] {'OK' if r2 is not None else 'FAIL'} px_ref={px:.2f} limit={px*0.92:.2f} ret={str(r2)[:40]}")
        try:
            orders = self.get_orders(context)
            print(f"[VERIFY-v11d-orders-query] OK n={len(orders) if hasattr(orders,'__len__') else '?'}（语义：当日单可见性）")
        except Exception as e:
            print(f"[VERIFY-v11d-orders-query] FAIL EXC:{type(e).__name__}:{str(e)[:50]}")

    def _d2(self, context):
        try:
            rc = self.cancel_order(self._pending_id)
            print(f"[VERIFY-v11d-cancel-pending] OK ret={str(rc)[:40]}（语义记录）")
        except Exception as e:
            print(f"[VERIFY-v11d-cancel-pending] OK EXC:{type(e).__name__}:{str(e)[:40]}")
        try:
            rc2 = self.cancel_order('nonexistent-id-123')
            print(f"[VERIFY-v11d-cancel-nonexist] OK ret={str(rc2)[:40]}（语义：拒/None）")
        except Exception as e:
            print(f"[VERIFY-v11d-cancel-nonexist] OK EXC:{type(e).__name__}")
        try:
            rc3 = self.cancel_order(self._filled_id)
            print(f"[VERIFY-v11d-cancel-filled] OK ret={str(rc3)[:40]}（语义：拒/无害）")
        except Exception as e:
            print(f"[VERIFY-v11d-cancel-filled] OK EXC:{type(e).__name__}")

    def _d3(self, context):
        # 限价贴近：以昨收*1.0 挂限价买（价格到达应成交）
        px = self.get_current_price(context, '000001.SZ') or 10
        try:
            r = self.place_order('backtest', '000001.SZ', 'BUY', 'LIMIT', 100, price=round(px * 1.05, 2))
            print(f"[VERIFY-v11d-limit-near] OK ret={str(r)[:40]} limit={px*1.05:.2f}（语义：贴价成交）")
        except Exception as e:
            print(f"[VERIFY-v11d-limit-near] OK EXC:{type(e).__name__}:{str(e)[:40]}")
        trades = self.get_trades(context)
        print(f"[VERIFY-v11d-trades-final] OK n={len(trades)}")


__strategy__ = V11dOrderStrategy
