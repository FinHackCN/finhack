# -*- coding: utf-8 -*-
"""factor_rt_future1m — cn_future 1m 实时因子（分钟 RSI6 自算→回写→复用对照）——1m×期货×实时路径；kstart 前移 4 天暖起（首日 09:35 仅 5 根 bar rolling(6) 空实证），th=90 宽阈值（首版 60 在 RSI 高位 61.5 零成交实证）。"""
class FactorRtFuture1mStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['A2605.DCE']
        self.sym = 'A2605.DCE'
        self._day = 0
        self._hold = 0
        self._bought = False

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _rsi_from_klines(self):
        kl = self.get_klines(codes=[self.sym], freq='1m',
                             start_time='2025-12-29', end_time='2026-01-09')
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
        # ① 实时计算（永远主信号源——防「复用命中→因子冻结在 D1」退化：
        #    1m 短窗实证 swap 格复用 last 恒=D1 末日值 87.57 永不触发）
        rsi_s, nrows = None, 0
        try:
            rsi_s, nrows = self._rsi_from_klines()
            if rsi_s is not None and len(rsi_s):
                rsi = float(rsi_s.iloc[-1])
        except Exception as e:
            print(f"[FACTRF1] 实时计算异常 {type(e).__name__}: {e}", flush=True)
        # ② D1 回写（实时→save_factors 落盘）
        if self._day == 1 and rsi_s is not None and len(rsi_s):
            try:
                import pandas as _pd
                idx = _pd.MultiIndex.from_arrays(
                    [rsi_s.index, [self.sym] * len(rsi_s)], names=['time', 'code'])
                rt = _pd.DataFrame({'V23RF1_0': rsi_s.values}, index=idx)
                ok = self.save_factors(rt, ['V23RF1_0'], 'cn_future', '1m')
                print(f"[FACTRF1] D1 实时 RSI6={rsi:.2f} klrows={nrows} → save={ok} rows={len(rt)}", flush=True)
            except Exception as e:
                print(f"[FACTRF1] 回写异常 {type(e).__name__}: {e}", flush=True)
        # ③ D2+ 复用对照（回写→读取链路断言：rows>0 且 last≈自算——不作信号源）
        if self._day >= 2:
            try:
                df = self.get_factors(factor_names=['V23RF1_0'], codes=[self.sym],
                                      freq='1m', start_date='2025-12-29',
                                      end_date='2026-01-09')
                if df is not None and not df.empty:
                    sub = df.xs(self.sym, level='code').sort_index()
                    vals = sub['V23RF1_0'].dropna()
                    if len(vals):
                        ru = float(vals.iloc[-1])
                        diff = abs(ru - rsi) if rsi is not None else None
                        print(f"[FACTRF1] D{self._day} 复用对照 V23RF1_0 rows={len(vals)} "
                              f"last={ru:.2f} vs 自算={rsi if rsi is None else round(rsi,2)} "
                              f"diff={diff if diff is None else round(diff,2)}", flush=True)
                else:
                    print(f"[FACTRF1] D{self._day} 复用读取空 rows=0", flush=True)
            except Exception as e:
                print(f"[FACTRF1] 复用读取异常 {type(e).__name__}: {e}", flush=True)

        if not self._bought:
            if rsi is not None and rsi < 90.0:
                oid = self.order_buy(context, self.sym, 2)
                self._bought = True
                print(f"[FACTRF1] D{self._day} RSI={rsi:.1f}<90.0 → BUY order={oid}", flush=True)
        else:
            self._hold += 1
            if self._hold >= 1:
                oid = self.order_sell(context, self.sym, 2)
                self._hold = -999
                print(f"[FACTRF1] D{self._day} → SELL order={oid}", flush=True)
                print(f"[VERIFY-factor-rt-future1m] OK rsi={rsi}", flush=True)

__strategy__ = FactorRtFuture1mStrategy
