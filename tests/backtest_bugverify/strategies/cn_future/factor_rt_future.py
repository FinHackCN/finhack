# -*- coding: utf-8 -*-
"""factor_rt_future — cn_future 因子策略（实时计算路径跨市场验证）。

cn_future 本地因子仅量价（open/close/volume/returns/pred）无技术指标——
本探针走「实时计算」路径：get_klines 自算 RSI6 → save_factors 回写
（V22RTF_0）→ 本地化复用；信号 RSI<55 买/持 5 日卖。
（跨市场因子管线：缺失→实时计算→回写→复用，与 cn_stock 本地命中路径互补）
"""
class FactorRtFutureStrategy:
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
        rsi = None
        try:
            kl = self.get_klines(codes=[self.sym], freq='1d',
                                 start_time='2026-01-05', end_time='2026-03-31')
            if kl is not None and not kl.empty:
                sub = kl.xs(self.sym, level='code').sort_index()
                delta = sub['close'].diff()
                up = delta.clip(lower=0).rolling(6).mean()
                dn = (-delta.clip(upper=0)).rolling(6).mean()
                rs = up / dn.replace(0, 1e-12)
                rsi_s = (100 - 100 / (1 + rs)).dropna()
                if len(rsi_s):
                    rsi = float(rsi_s.iloc[-1])
                    # 实时因子回写（D1 一次）
                    if self._day == 1:
                        import pandas as _pd
                        idx = _pd.MultiIndex.from_arrays(
                            [rsi_s.index, [self.sym] * len(rsi_s)], names=['time', 'code'])
                        rt = _pd.DataFrame({'V22RTF_0': rsi_s.values}, index=idx)
                        ok = self.save_factors(rt, ['V22RTF_0'], 'cn_future', '1d')
                        print(f"[FACTRTF] D1 实时 RSI6 因子回写 save={ok} rows={len(rt)}", flush=True)
        except Exception as e:
            print(f"[FACTRTF] 计算异常 {type(e).__name__}: {e}", flush=True)

        if not self._bought:
            if rsi is not None and rsi < 55.0:
                oid = self.order_buy(context, self.sym, 2)
                self._bought = True
                print(f"[FACTRTF] D{self._day} RSI={rsi:.1f}<55 → BUY order={oid}", flush=True)
        else:
            self._hold += 1
            if self._hold >= 5:
                oid = self.order_sell(context, self.sym, 2)
                self._hold = -999
                print(f"[FACTRTF] D{self._day} 持5日 → SELL order={oid}", flush=True)
                print(f"[VERIFY-factor-rt-future] OK rsi={rsi if rsi is None else round(rsi,1)}", flush=True)

__strategy__ = FactorRtFutureStrategy
