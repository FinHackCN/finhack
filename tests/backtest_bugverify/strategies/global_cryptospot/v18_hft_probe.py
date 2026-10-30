# -*- coding: utf-8 -*-
"""v18_hft_probe: cryptospot 1m 高频强度探针（G2——矩阵日均 0.62 笔不足）。

BTCUSDT T+0 当日高频交替（无 T+1 约束、crypto 1m 预载秒级）：交易日 1 在
9 个时槽（09:35~17:35 每 60 分钟）交替买/卖 0.01 BTC，单日 9 笔成交
（≈矩阵日均的 15 倍）；次日 14:05 复核现金守恒。
调度注：run_interval 是死信 API（全仓无消费者，2026-10-31 实证）——多时槽
用 run_daily×N 注册（cn_fund_test 995 笔同款模式）。
锚点：[VERIFY-v18-final] pos=0/现金回到初始±费损（高频冻结轮转自证）。
"""
class HftProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.sym = 'BTCUSDT'
        self.qty = 0.01
        self.universe = ['BTCUSDT']
        self.i = 0
        self._d0 = None

    def initialize(self, context):
        for t in ('09:35', '10:35', '11:35', '12:35', '13:35',
                  '14:35', '15:35', '16:35', '17:35'):
            self.run_daily(self.tick, time=t)
        self.run_daily(self.review, time="14:05")

    def _first_day(self, dt):
        day = str(dt)[:10]
        if self._d0 is None:
            self._d0 = day
        return day == self._d0

    def tick(self, context):
        dt = context.get('current_dt')
        if not self._first_day(dt):
            return
        cash0 = self.get_cash(context)
        side = 'BUY' if self.i % 2 == 0 else 'SELL'
        oid = (self.order_buy if side == 'BUY' else self.order_sell)(
            context, self.sym, self.qty)
        cash1 = self.get_cash(context)
        print(f"[HFT] {str(dt)[:16]} {side} #{self.i} order={oid} "
              f"cash {cash0:.2f}->{cash1:.2f}", flush=True)
        self.i += 1

    def review(self, context):
        dt = context.get('current_dt')
        if self._first_day(dt):
            return
        pos = self.get_positions(context)
        vol = sum(p.volume for p in pos)
        trades = self.get_trades(context)
        print(f"[VERIFY-v18-final] pos_vol={vol} trades={len(trades)} "
              f"cash={self.get_cash(context):.2f}", flush=True)

__strategy__ = HftProbeStrategy
