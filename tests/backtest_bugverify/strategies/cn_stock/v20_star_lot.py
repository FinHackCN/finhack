# -*- coding: utf-8 -*-
"""v20_star_lot — 科创板 200 股起买规则探针（comprehensive 语义定案实现验证）。

规则（2026-11-01 实现）：688 开头买入 <200 股拒单；lot=1 股递增（250 股
合法勿截整）；卖出不受起买量约束。
  D1 买 100 → 应 None（拒）
  D2 买 200 → 应受理；买 250 → 应受理（非整百量合法）
  D3 复核：持仓 450、trades 2 笔、无截整
锚点：[VERIFY-v20-*]
"""
class V20StarLotStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['688001.SH']
        self.sym = '688001.SH'
        self._day = 0

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _daily(self, context):
        self._day += 1
        dt = context.get('current_dt')
        if self._day == 1:
            r = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-v20-reject100] {'OK' if r is None else 'FAIL'} ret={r}（100 股应拒）", flush=True)
        elif self._day == 2:
            r1 = self.order_buy(context, self.sym, 200)
            r2 = self.order_buy(context, self.sym, 250)
            print(f"[VERIFY-v20-buy200] {'OK' if r1 is not None else 'FAIL'} ret={str(r1)[:30]}", flush=True)
            print(f"[VERIFY-v20-buy250] {'OK' if r2 is not None else 'FAIL'} ret={str(r2)[:30]}（250 合法）", flush=True)
        elif self._day == 3:
            pos = [p for p in (self.get_positions(context) or []) if p.symbol == self.sym]
            vol = sum(p.volume for p in pos)
            trades = [t for t in (self.get_trades(context) or []) if t.symbol == self.sym]
            fills = [t for t in trades if str(getattr(t, 'side', '')).upper() == 'BUY' and float(t.volume) >= 200]
            ok = abs(vol - 450) < 1e-6 and len(fills) >= 2
            print(f"[VERIFY-v20-final] {'OK' if ok else 'FAIL'} pos_vol={vol}（应 450=200+250 无截整） "
                  f"fills={[(float(t.volume), float(t.price)) for t in fills]}", flush=True)

__strategy__ = V20StarLotStrategy
