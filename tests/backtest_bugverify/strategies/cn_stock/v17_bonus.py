# -*- coding: utf-8 -*-
"""V17: cn_stock 送股+派现混合除权端到端探针（coverage 缺口：送股账务零测试）。

样本：002984.SZ 沃尔德 2023 年度分配——ex_date=2024-04-19，
stk_div=0.4 + cash_div=0.41（**每股**口径——tushare 量纲定案 2026-10-30：10转4派4.1）。
链路：event_center（dividend_ratio+split_ratio → action_type=dividend_bonus）→
trade_center _handle_dividend/_handle_bonus。

断言：
  ① 送股入账：volume 100 → 140（每股转 0.4 → 100 股转 40 股；零股语义同验）
  ② 税后现金：delta == 100 × 0.41 × 0.9 == 36.9
  ③ 成本调整：打印观察（混合除权成本公式未实证，首跑不定死断言）
"""
class V17BonusStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '002984.SZ'
        self.pre_cash = None
        self.pre_cost = None
        self.pre_vol = None
        self.universe = ['002984.SZ']

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        d = dt.strftime('%Y-%m-%d')

        if d == '2024-04-01':
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-v17] {d} buy 100 -> {oid}", flush=True)
        elif d == '2024-04-18':
            # 除权前一日（04-19 为除权日）：记录基线
            self.pre_cash = float(self.get_cash(context))
            pos = [p for p in self.get_positions(context) if p.symbol == self.sym]
            if pos:
                self.pre_cost = float(pos[0].cost_price)
                self.pre_vol = float(pos[0].volume)
            print(f"[VERIFY-v17] {d} pre_ex cash={self.pre_cash:.2f} "
                  f"vol={self.pre_vol} cost={self.pre_cost}", flush=True)
        elif d == '2024-04-22':
            # 除权后：送股+派现已入账（04-19 08:30 事件处理）
            post_cash = float(self.get_cash(context))
            pos = [p for p in self.get_positions(context) if p.symbol == self.sym]
            post_cost = float(pos[0].cost_price) if pos else None
            post_vol = float(pos[0].volume) if pos else 0
            delta = post_cash - self.pre_cash
            expect_cash = 100 * 0.41 * 0.9     # 36.9（每股口径）
            ok_cash = abs(delta - expect_cash) < 0.02
            print(f"[VERIFY-v17-dividend-cash] {'OK' if ok_cash else 'FAIL'} "
                  f"delta={delta:.3f} expected={expect_cash:.3f} (100股×0.41×0.9)",
                  flush=True)
            ok_bonus = abs(post_vol - 140) < 1e-9
            print(f"[VERIFY-v17-bonus-shares] {'OK' if ok_bonus else 'FAIL'} "
                  f"vol {self.pre_vol}→{post_vol} expected=140 "
                  f"(每股转0.4×100股)", flush=True)
            if post_cost is not None and self.pre_cost is not None:
                # 理论参考：混合除权成本 = (cost - cash_per_share) / (1 + bonus_ratio)
                theo = (self.pre_cost - 0.41) / 1.4
                print(f"[VERIFY-v17-cost-observe] cost {self.pre_cost:.4f}→"
                      f"{post_cost:.4f} 理论参考(派现+摊薄)={theo:.4f} "
                      f"(观察项，无断言)", flush=True)
        elif d == '2024-04-25':
            pos = [p for p in self.get_positions(context) if p.symbol == self.sym]
            v = float(pos[0].volume) if pos else 0
            if v:
                oid = self.order_sell(context, self.sym, v)
                print(f"[VERIFY-v17] {d} sell {v} -> {oid}", flush=True)

__strategy__ = V17BonusStrategy
