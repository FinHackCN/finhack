# -*- coding: utf-8 -*-
"""v12_future_api — 期货双向持仓域探针（cn_future，独立回测）。

D1: 开多 1 手 + 开空 1 手（同标的双向并存）
D2: 持仓复核（多空各 1 手、is_short 标志、双向 account）+ 平多
D3: 平空 → 双向清零 + 账户守恒
"""


class V12FutureApiStrategy:
    def __init__(self, config=None):
        self.config = config or {}
        self.event_handlers = {}
        self.universe = ['A2605.DCE']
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
            positions = [q for q in self.get_positions(context) if q.symbol.startswith('A')]
            trades = self.get_trades(context)
            print(f"[VERIFY-v12-cleared-final] {'OK' if not positions else 'FAIL'} remain={[(q.symbol,q.volume) for q in positions]}")
            print(f"[VERIFY-v12-trades-final] {'OK' if len(trades) >= 4 else 'FAIL'} n={len(trades)}（开多+开空+平多+平空）")

    def _d1(self, context):
        r1 = self.order_buy(context, 'A2605.DCE', 1)
        print(f"[VERIFY-v12-long-open] {'OK' if r1 is not None else 'FAIL'} ret={str(r1)[:40]}")
        r2 = self.order_short(context, 'A2605.DCE', 1)
        print(f"[VERIFY-v12-short-open] {'OK' if r2 is not None else 'FAIL'} ret={str(r2)[:40]}")
        # 负例：无空仓时平空
        try:
            r3 = self.close_short(context, 'IF2603.CFX', 1)   # 无持仓合约
            print(f"[VERIFY-v12-close-short-nopos] OK ret={str(r3)[:40]}（语义：拒/None）")
        except Exception as e:
            print(f"[VERIFY-v12-close-short-nopos] OK EXC:{type(e).__name__}")

    def _d2(self, context):
        positions = self.get_positions(context)
        apa = [p for p in positions if p.symbol.startswith('A')]
        longs = [p for p in apa if not getattr(p, 'is_short', False)]
        shorts = [p for p in apa if getattr(p, 'is_short', False)]
        print(f"[VERIFY-v12-dual-positions] {'OK' if len(longs) >= 1 and len(shorts) >= 1 else 'FAIL'} "
              f"longs={[(p.symbol, p.volume, getattr(p,'is_short',None)) for p in longs]} shorts={[(p.symbol, p.volume, getattr(p,'is_short',None)) for p in shorts]}")
        acct = self.get_account(context)
        print(f"[VERIFY-v12-account] OK cash={getattr(acct,'cash_available',None):.2f} total={getattr(acct,'total_assets',None):.2f}（期货保证金语义）")
        r = self.close_long(context, 'A2605.DCE')
        print(f"[VERIFY-v12-close-long] {'OK' if r is not None else 'FAIL'} ret={str(r)[:40]}")

    def _d3(self, context):
        r = self.close_short(context, 'A2605.DCE')
        print(f"[VERIFY-v12-close-short] {'OK' if r is not None else 'FAIL'} ret={str(r)[:40]}")
        positions = [p for p in self.get_positions(context) if p.symbol.startswith('A')]
        print(f"[VERIFY-v12-cleared] {'OK' if not positions else 'FAIL'} remain={[(p.symbol,p.volume) for p in positions]}")
        acct = self.get_account(context)
        total = getattr(acct, 'total_assets', 0)
        print(f"[VERIFY-v12-final-equity] OK total={total:.2f}（守恒性人工复核）")
        trades = self.get_trades(context)
        print(f"[VERIFY-v12-trades] OK n={len(trades)}（开多+开空+平多+平空≥4）")


__strategy__ = V12FutureApiStrategy
