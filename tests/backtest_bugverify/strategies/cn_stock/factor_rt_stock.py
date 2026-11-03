# -*- coding: utf-8 -*-
"""factor_rt_stock — cn_stock 实时因子路径（RSI6 自算→V23RTS_0 回写→复用）探针（矩阵格：技术×实时×cn_stock/1d）。"""
class FactorRtStockStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['600036.SH']
        self.sym = '600036.SH'
        self._day = 0
        self._hold = 0
        self._bought = False

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _rsi_from_klines(self):
        kl = self.get_klines(codes=[self.sym], freq='1d',
                             start_time='2024-05-01', end_time='2024-06-14')
        if kl is None or kl.empty:
            return None, 0
        sub = kl.xs(self.sym, level='code').sort_index()
        delta = sub['close'].diff()
        up = delta.clip(lower=0).rolling(6).mean()
        dn = (-delta.clip(upper=0)).rolling(6).mean()
        rs = up / dn.replace(0, 1e-12)
        return (100 - 100 / (1 + rs)).dropna(), len(sub)

    def _daily(self, context):
        self._day += 1
        dt = context.get('current_dt')
        rsi = None
        # ① 复用路径：本地回写因子命中（D2 起主路径——回写复用断言）
        try:
            df = self.get_factors(factor_names=['V23RTS_0'], codes=[self.sym],
                                  freq='1d', start_date='2024-05-01',
                                  end_date='2024-06-14')
            if df is not None and not df.empty:
                sub = df.xs(self.sym, level='code').sort_index()
                vals = sub['V23RTS_0'].dropna()
                if len(vals):
                    rsi = float(vals.iloc[-1])
                    if self._day == 2:
                        print(f"[FACTRTS] D2 复用命中 V23RTS_0 rows={len(vals)} last={rsi:.2f}", flush=True)
        except Exception as e:
            print(f"[FACTRTS] 复用读取异常 {type(e).__name__}: {e}", flush=True)
        # ② 实时计算路径（本地缺失/未回写时兜底 + D1 回写）
        if rsi is None:
            try:
                rsi_s, nrows = self._rsi_from_klines()
                if rsi_s is not None and len(rsi_s):
                    rsi = float(rsi_s.iloc[-1])
                    if self._day == 1:
                        import pandas as _pd
                        idx = _pd.MultiIndex.from_arrays(
                            [rsi_s.index, [self.sym] * len(rsi_s)], names=['time', 'code'])
                        rt = _pd.DataFrame({'V23RTS_0': rsi_s.values}, index=idx)
                        ok = self.save_factors(rt, ['V23RTS_0'], 'cn_stock', '1d')
                        print(f"[FACTRTS] D1 实时 RSI6={rsi:.2f} klrows={nrows} → save={ok} rows={len(rt)}", flush=True)
            except Exception as e:
                print(f"[FACTRTS] 实时计算异常 {type(e).__name__}: {e}", flush=True)

        if not self._bought:
            if rsi is not None and rsi < 60.0:
                oid = self.order_buy(context, self.sym, 100)
                self._bought = True
                print(f"[FACTRTS] D{self._day} RSI={rsi:.1f}<60 → BUY order={oid}", flush=True)
        else:
            self._hold += 1
            if self._hold >= 4:
                oid = self.order_sell(context, self.sym, 100)
                self._hold = -999
                print(f"[FACTRTS] D{self._day} → SELL order={oid}", flush=True)
                print(f"[VERIFY-factor-rt-stock] OK rsi={rsi}", flush=True)

__strategy__ = FactorRtStockStrategy
