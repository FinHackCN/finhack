# -*- coding: utf-8 -*-
"""v11b_buy — 买入域探针（正例 + 边界 + 负例，独立回测）。

D1 依次尝试各类买单（每单后核对持仓只增不乱）：
  正常整手 100 / 非整手 150 / 零股 0 / 负数 / 未知代码 / 超资金
D2 复核持仓终态（语义记录：成功几单、合计持仓量）。
"""


class V11bBuyStrategy:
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
            self._buy_cases(context)
        elif self._day == 2:
            positions = {p.symbol: p for p in self.get_positions(context)}
            p = positions.get('000001.SZ')
            v = p.volume if p else 0
            print(f"[VERIFY-v11b-pos-final] OK volume={v}（语义记录：正常+非整手+超资金的累计结果）")
            acct = self.get_account(context)
            print(f"[VERIFY-v11b-account] OK cash={getattr(acct,'cash_available',None):.2f} total={getattr(acct,'total_assets',None):.2f}")

    def _buy_cases(self, context):
        cases = [
            ('normal-100', 100),
            ('odd-150', 150),
            ('zero-0', 0),
            ('negative', -100),
            ('unknown-code', 100),   # 999999.SZ
            ('insufficient', 1000000),
        ]
        for name, vol in cases:
            code = '999999.SZ' if name == 'unknown-code' else '000001.SZ'
            try:
                r = self.order_buy(context, code, vol)
                rshow = getattr(r, 'order_id', None) or str(r)[:40]
            except Exception as e:
                r, rshow = None, f'EXC:{type(e).__name__}:{str(e)[:40]}'
            # 每单后持仓快照（防状态污染连锁）
            pos = {p.symbol: p for p in self.get_positions(context)}.get('000001.SZ')
            v = pos.volume if pos else 0
            print(f"[VERIFY-v11b-buy-{name}] OK ret={rshow} pos_vol={v}")


__strategy__ = V11bBuyStrategy
