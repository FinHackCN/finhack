# -*- coding: utf-8 -*-
"""v11a_query — 账户/订单/持仓查询域探针（空账户，纯查询零交易）。

单一焦点：空账户下四件套查询的返回契约。不发生任何交易 → 无状态污染。
"""


class V11aQueryStrategy:
    def __init__(self, config=None):
        self.config = config or {}
        self.event_handlers = {}
        self.universe = ['000001.SZ']

    def initialize(self, context):
        self.run_daily(self._probe, time="09:35")

    def _probe(self, context):
        orders = self.get_orders(context)
        trades = self.get_trades(context)
        positions = self.get_positions(context)
        acct = self.get_account(context)
        cash = self.get_cash(context)

        print(f"[VERIFY-v11a-orders-empty] {'OK' if not orders else 'FAIL'} type={type(orders).__name__} len={len(orders) if hasattr(orders, '__len__') else 'n/a'}")
        print(f"[VERIFY-v11a-trades-empty] {'OK' if not trades else 'FAIL'} type={type(trades).__name__} len={len(trades) if hasattr(trades, '__len__') else 'n/a'}")
        print(f"[VERIFY-v11a-positions-empty] {'OK' if not positions else 'FAIL'} type={type(positions).__name__} len={len(positions) if hasattr(positions, '__len__') else 'n/a'}")

        c, t = getattr(acct, 'cash_available', None), getattr(acct, 'total_assets', None)
        mv = getattr(acct, 'market_value', None)
        print(f"[VERIFY-v11a-account-init] {'OK' if (c is not None and abs(c - 100000) < 0.01 and abs(t - 100000) < 0.01 and (mv or 0) == 0) else 'FAIL'} cash={c} total={t} mv={mv}")
        print(f"[VERIFY-v11a-cash-init] {'OK' if abs(cash - 100000) < 0.01 else 'FAIL'} get_cash={cash}")

        # get_current_price 在空持仓时也应可用
        px = self.get_current_price(context, '000001.SZ')
        print(f"[VERIFY-v11a-price] {'OK' if px and px > 0 else 'FAIL'} px={px}")
        # 未知代码价格
        px2 = self.get_current_price(context, '999999.SZ')
        print(f"[VERIFY-v11a-price-unknown] {'OK' if not px2 else 'FAIL'}（语义：空/None/0）px={px2}")


__strategy__ = V11aQueryStrategy
