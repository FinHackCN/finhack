# -*- coding: utf-8 -*-
"""factor_vwapf_probe — cn_future 量价因子（vwap 本地命中；pred 辅助）信号探针（矩阵格：量价×本地×cn_future/1d）。"""
class FactorVwapfProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['A2605.DCE']
        self.sym = 'A2605.DCE'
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
            df = self.get_factors(factor_names=['vwap'], codes=[self.sym],
                                  freq='1d', start_date='2026-01-05',
                                  end_date='2026-03-20')
            if df is not None and not df.empty:
                sub = df.xs(self.sym, level='code').sort_index()
                import math
                vals = sub['vwap'].apply(lambda x: x if x is not None and math.isfinite(x) else float('nan')).dropna()
                if len(vals):
                    v = float(vals.iloc[-1])
                    if self._day == 1:
                        print(f"[FACTVF] D1 vwap rows={len(vals)} last={v:.6f}", flush=True)
        except Exception as e:
            print(f"[FACTVF] 因子读取异常 {type(e).__name__}: {e}", flush=True)

        if not self._bought:
            if v is not None and v < 4.85:
                oid = self.order_buy(context, self.sym, 2)
                self._bought = True
                print(f"[FACTVF] D{self._day} vwap={v:.6f}<4.85 → BUY order={oid}", flush=True)
        else:
            self._hold += 1
            if self._hold >= 4:
                oid = self.order_sell(context, self.sym, 2)
                self._hold = -999   # 止卖：防 T+1 能力差异放大（上轮教训）
                print(f"[FACTVF] D{self._day} → SELL order={oid}", flush=True)
                print(f"[VERIFY-factor-vwapf] OK v={v}", flush=True)

__strategy__ = FactorVwapfProbeStrategy
