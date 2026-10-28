# -*- coding: utf-8 -*-
"""V14: 1d 当日可见性语义基线探针（原「停牌契约探针」重定性）。

重定性说明（2026-10-28）：初版假设 600584.SH 2024-01-22 起停牌（timebased
断档扫描误报——复核证实 600584 每个交易日全有 bar，成交额 60 万）。探针
实际验证的语义（保留为基线）：
  - 1d 频率下 09:35 盘中 get_klines 查询只见 T-1（01-19）——当日 bar 收盘
    前不可见（无未来函数）✓
  - 盘中市价卖单以 T-1 收盘+滑点成交（25.4989 = 01-19 close×1.0011）——
    native 1d 官方撮合语义 ✓
  - 复牌/次日交易正常恢复
真停牌样本（两层都无 bar）另找后再启用停牌断言；suspended 状态无生产者
（coverage_events P0）仍为待办契约决策。
"""
class V14SuspendStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '600584.SH'
        self.universe = ['600584.SH']

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        d = dt.strftime('%Y-%m-%d')

        if d == '2024-01-10':
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-v14] {d} buy 100 -> {oid}")
        elif d == '2024-01-22':
            # 断档第 3 个交易日（01-19 后无 bar）：实证停牌中行为
            kl = self.get_klines(codes=[self.sym], freq='1d',
                                 start_time='2024-01-01')
            n = 0 if kl is None or kl.empty else len(kl)
            last = 'NA'
            if n:
                try:
                    sub = kl.xs(self.sym, level='code').sort_index()
                    last = str(sub.index.max())
                except Exception:
                    pass
            print(f"[VERIFY-v14-suspended-kline] n={n} last={last} "
                  f"(停牌中查询：预期 last=2024-01-19)")
            oid = self.order_sell(context, self.sym, 100)
            print(f"[VERIFY-v14-suspended-sell] {d} sell -> {oid} "
                  f"(None/被拒=停牌路径；有 id=受理)")
        elif d == '2024-01-29':
            # 复牌后：恢复卖出
            pos = [p for p in self.get_positions(context) if p.symbol == self.sym]
            print(f"[VERIFY-v14] {d} positions={[(p.symbol, p.volume, p.cost_price) for p in pos]}")
            oid = self.order_sell(context, self.sym, 100)
            print(f"[VERIFY-v14-resumed-sell] {d} sell -> {oid}")
        elif d == '2024-02-01':
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-v14] trade: {t.symbol} {getattr(t,'side','?')} "
                      f"vol={t.volume} px={t.price}")
            print(f"[VERIFY-v14] final cash={self.get_cash(context)}")

__strategy__ = V14SuspendStrategy
