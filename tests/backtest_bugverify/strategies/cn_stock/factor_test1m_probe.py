# -*- coding: utf-8 -*-
"""factor_test1m_probe — cn_stock 1m 因子（test_001 本地命中）信号探针（矩阵格：量价衍生×本地×cn_stock/1m）。"""
class FactorTest1mProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['000001.SZ']
        self.sym = '000001.SZ'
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
            df = self.get_factors(factor_names=['test_001'], codes=[self.sym],
                                  freq='1m', start_date='2023-01-01',
                                  end_date='2023-01-10')
            if df is not None and not df.empty:
                sub = df.xs(self.sym, level='code').sort_index()
                import math
                vals = sub['test_001'].apply(lambda x: x if x is not None and math.isfinite(x) else float('nan')).dropna()
                if len(vals):
                    v = float(vals.iloc[-1])
                    if self._day == 1:
                        print(f"[FACTT1] D1 test_001 rows={len(vals)} last={v:.6f}", flush=True)
        except Exception as e:
            print(f"[FACTT1] 因子读取异常 {type(e).__name__}: {e}", flush=True)

        if not self._bought:
            if v is not None and v < 0.0:
                oid = self.order_buy(context, self.sym, 100)
                self._bought = True
                print(f"[FACTT1] D{self._day} test_001={v:.6f}<0.0 → BUY order={oid}", flush=True)
        else:
            self._hold += 1
            if self._hold >= 2:
                oid = self.order_sell(context, self.sym, 100)
                self._hold = -999   # 止卖：防 T+1 能力差异放大（上轮教训）
                print(f"[FACTT1] D{self._day} → SELL order={oid}", flush=True)
                print(f"[VERIFY-factor-test1m] OK v={v}", flush=True)

__strategy__ = FactorTest1mProbeStrategy
