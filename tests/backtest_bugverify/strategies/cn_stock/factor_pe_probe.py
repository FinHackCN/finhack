# -*- coding: utf-8 -*-
"""factor_pe_probe — cn_stock 财务因子（pe_0 本地命中）信号探针（矩阵格：财务×本地×cn_stock/1d）。"""
class FactorPeProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['600036.SH']
        self.sym = '600036.SH'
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
            df = self.get_factors(factor_names=['pe_0'], codes=[self.sym],
                                  freq='1d', start_date='2024-05-01',
                                  end_date='2024-06-14')
            if df is not None and not df.empty:
                sub = df.xs(self.sym, level='code').sort_index()
                import math
                vals = sub['pe_0'].apply(lambda x: x if x is not None and math.isfinite(x) else float('nan')).dropna()
                if len(vals):
                    v = float(vals.iloc[-1])
                    if self._day == 1:
                        print(f"[FACTPE] D1 pe_0 rows={len(vals)} last={v:.6f}", flush=True)
        except Exception as e:
            print(f"[FACTPE] 因子读取异常 {type(e).__name__}: {e}", flush=True)

        if not self._bought:
            if v is not None and v < 6.5:
                oid = self.order_buy(context, self.sym, 100)
                self._bought = True
                print(f"[FACTPE] D{self._day} pe_0={v:.6f}<6.5 → BUY order={oid}", flush=True)
        else:
            self._hold += 1
            if self._hold >= 4:
                oid = self.order_sell(context, self.sym, 100)
                self._hold = -999   # 止卖：防 T+1 能力差异放大（上轮教训）
                print(f"[FACTPE] D{self._day} → SELL order={oid}", flush=True)
                print(f"[VERIFY-factor-pe] OK v={v}", flush=True)

__strategy__ = FactorPeProbeStrategy
