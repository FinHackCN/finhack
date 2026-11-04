# -*- coding: utf-8 -*-
"""factor_multi_rsi — cn_stock RSI_0 多轮信号（<52 买/>55.5 卖，≤3 轮，min_hold=3 防 T+1 差异放大）——检验因子时序变化驱动多轮进出；首版 2024-02~05 带宽 51/56 仅 1 轮实证→拉长半年窗。"""
class FactorMultiRsiStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['600036.SH']
        self.sym = '600036.SH'
        self._day = 0
        self._hold = 0
        self._pos = False
        self._rounds = 0

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _daily(self, context):
        self._day += 1
        if self._rounds >= 3:
            return
        v = None
        try:
            df = self.get_factors(factor_names=['RSI_0'], codes=[self.sym],
                                  freq='1d', start_date='2024-01-02',
                                  end_date='2024-06-30')
            if df is not None and not df.empty:
                sub = df.xs(self.sym, level='code').sort_index()
                import math
                vals = sub['RSI_0'].apply(lambda x: x if x is not None and math.isfinite(x) else float('nan')).dropna()
                if len(vals):
                    v = float(vals.iloc[-1])
        except Exception as e:
            print(f"[FACTM1] 因子读取异常 {type(e).__name__}: {e}", flush=True)
        if v is None:
            return
        if not self._pos:
            if v < 52.0:
                oid = self.order_buy(context, self.sym, 100)
                self._pos = True
                self._hold = 0
                print(f"[FACTM1] D{self._day} v={v:.4f}<52.0 → BUY（第{self._rounds+1}轮）order={oid}", flush=True)
        else:
            self._hold += 1
            if v > 55.5 and self._hold >= 3:
                oid = self.order_sell(context, self.sym, 100)
                self._rounds += 1
                self._pos = False
                print(f"[FACTM1] D{self._day} v={v:.4f}>55.5 → SELL（第{self._rounds}轮完）order={oid}", flush=True)
                print(f"[VERIFY-factor-multi-rsi] rounds={self._rounds}", flush=True)

__strategy__ = FactorMultiRsiStrategy
