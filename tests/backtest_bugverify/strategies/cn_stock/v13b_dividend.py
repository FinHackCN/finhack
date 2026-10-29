# -*- coding: utf-8 -*-
"""V13b: cn_stock 分红端到端探针（coverage P0-4：分红账务链零测试）。

样本：600036.SH 招商银行 2023 年度分红——ex_date=2024-07-11，cash_div=1.972（每股——2026-10-30 量纲定案：tushare 字段为每股口径，原按每10股理解系引擎 /10 bug 锚定）。
链路：event_center _generate_corporate_action_events（08:30 开盘前）→
trade_center _handle_dividend：税后现金入账（volume × per_share × 0.9）+
持仓成本价调减 per_share。

断言（无交易间隔的现金增量 == 税后分红；成本调减 == 每股分红）：
  dividend_cash == 100 × (1.972/10) × 0.9 == 17.748
  cost_after == cost_before - 1.972
"""
class V13bDividendStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '600036.SH'
        self.pre_cash = None
        self.pre_cost = None
        self.universe = ['600036.SH']

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        d = dt.strftime('%Y-%m-%d')

        if d == '2024-07-01':
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-v13b] {d} buy 100 -> {oid}")
        elif d == '2024-07-10':
            # 除息前一日（07-11 为除息日）：记录基线
            self.pre_cash = float(self.get_cash(context))
            pos = [p for p in self.get_positions(context) if p.symbol == self.sym]
            self.pre_cost = float(pos[0].cost_price) if pos else None
            print(f"[VERIFY-v13b] {d} pre_ex cash={self.pre_cash:.2f} "
                  f"cost={self.pre_cost}")
        elif d == '2024-07-12':
            # 除息日后一日：分红已入账（07-11 08:30 事件处理）
            post_cash = float(self.get_cash(context))
            pos = [p for p in self.get_positions(context) if p.symbol == self.sym]
            post_cost = float(pos[0].cost_price) if pos else None
            delta = post_cash - self.pre_cash
            expect = 100 * 1.972 * 0.9     # 177.48（量纲修复后）
            ok_cash = abs(delta - expect) < 0.02
            print(f"[VERIFY-v13b-dividend-cash] {'OK' if ok_cash else 'FAIL'} "
                  f"delta={delta:.3f} expected={expect:.3f} "
                  f"(100股×1.972×0.9)")
            if post_cost is not None and self.pre_cost is not None:
                dcost = self.pre_cost - post_cost
                ok_cost = abs(dcost - 1.972) < 0.001
                print(f"[VERIFY-v13b-cost-adjust] {'OK' if ok_cost else 'FAIL'} "
                      f"cost {self.pre_cost:.4f}→{post_cost:.4f} "
                      f"delta={dcost:.4f} expected=1.972")
            else:
                print(f"[VERIFY-v13b-cost-adjust] FAIL 持仓缺失 pre={self.pre_cost} post={post_cost}")
        elif d == '2024-07-15':
            oid = self.order_sell(context, self.sym, 100)
            print(f"[VERIFY-v13b] {d} sell -> {oid}")

__strategy__ = V13bDividendStrategy
