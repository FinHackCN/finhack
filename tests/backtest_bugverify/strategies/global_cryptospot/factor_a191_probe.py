# -*- coding: utf-8 -*-
"""factor_a191_probe — cryptospot 1d alpha191 因子（本地命中）信号探针（矩阵格：alpha191×本地×crypto/1d）。"""
class FactorA191ProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['BTCUSDT']
        self.sym = 'BTCUSDT'
        self._day = 0
        self._hold = 0
        self._bought = False

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _daily(self, context):
        self._day += 1
        dt = context.get('current_dt')
        v = None
        try:
            df = self.get_factors(factor_names=['alpha191_001'], codes=[self.sym],
                                  freq='1d', start_date='2024-04-01',
                                  end_date='2024-06-30')
            if df is not None and not df.empty:
                sub = df.xs(self.sym, level='code').sort_index()
                import math
                vals = sub['alpha191_001'].apply(lambda x: x if x is not None and math.isfinite(x) else float('nan')).dropna()
                if len(vals):
                    v = float(vals.iloc[-1])
                    if self._day == 1:
                        print(f"[FACTA9] D1 alpha191_001 rows={len(vals)} last={v:.6f}", flush=True)
        except Exception as e:
            print(f"[FACTA9] 因子读取异常 {type(e).__name__}: {e}", flush=True)

        if not self._bought:
            if v is not None and v < 0.0:
                oid = self.order_buy(context, self.sym, 0.01)
                self._bought = True
                print(f"[FACTA9] D{self._day} alpha191_001={v:.6f}<0.0 → BUY order={oid}", flush=True)
        else:
            self._hold += 1
            if self._hold >= 4:
                oid = self.order_sell(context, self.sym, 0.01)
                self._hold = -999   # 止卖：防 T+1 能力差异放大（上轮教训）
                print(f"[FACTA9] D{self._day} → SELL order={oid}", flush=True)
                print(f"[VERIFY-factor-a191] OK v={v}", flush=True)

__strategy__ = FactorA191ProbeStrategy
