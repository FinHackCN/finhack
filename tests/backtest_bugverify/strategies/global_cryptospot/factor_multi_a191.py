# -*- coding: utf-8 -*-
"""factor_multi_a191 — cryptospot 1m alpha191_001 多轮信号（<-0.2 买/>0.2 卖，≤4 轮）——1m×多轮×本地因子；首版 ±0.3 阔值 10 天窗仅 1 笔买入实证→拉长 1 月窗+收窄 ±0.2。"""
class FactorMultiA191Strategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['BTCUSDT']
        self.sym = 'BTCUSDT'
        self._day = 0
        self._hold = 0
        self._pos = False
        self._rounds = 0

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _daily(self, context):
        self._day += 1
        if self._rounds >= 4:
            return
        v = None
        try:
            df = self.get_factors(factor_names=['alpha191_001'], codes=[self.sym],
                                  freq='1m', start_date='2023-01-05',
                                  end_date='2023-01-31')
            if df is not None and not df.empty:
                sub = df.xs(self.sym, level='code').sort_index()
                import math
                vals = sub['alpha191_001'].apply(lambda x: x if x is not None and math.isfinite(x) else float('nan')).dropna()
                if len(vals):
                    v = float(vals.iloc[-1])
        except Exception as e:
            print(f"[FACTM2] 因子读取异常 {type(e).__name__}: {e}", flush=True)
        if v is None:
            return
        if not self._pos:
            if v < -0.2:
                oid = self.order_buy(context, self.sym, 0.01)
                self._pos = True
                self._hold = 0
                print(f"[FACTM2] D{self._day} v={v:.4f}<-0.2 → BUY（第{self._rounds+1}轮）order={oid}", flush=True)
        else:
            self._hold += 1
            if v > 0.2 and self._hold >= 1:
                oid = self.order_sell(context, self.sym, 0.01)
                self._rounds += 1
                self._pos = False
                print(f"[FACTM2] D{self._day} v={v:.4f}>0.2 → SELL（第{self._rounds}轮完）order={oid}", flush=True)
                print(f"[VERIFY-factor-multi-a191] rounds={self._rounds}", flush=True)

__strategy__ = FactorMultiA191Strategy
