# -*- coding: utf-8 -*-
"""rsel_ma_trend — cn_future A2605 MA5/20 金叉死叉趋势（klines 自算+save_factors 回写）。"""
import pandas as pd


class RselMaTrendStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['A2605.DCE']
        self.sym = 'A2605.DCE'
        self._day = 0
        self._pos = 0
        self._kl = None

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _load_kl(self, dt):
        try:
            self._kl = self.get_klines(codes=[self.sym], freq='1d',
                                       start_time='2025-06-01', end_time='2026-05-19')
            print(f"[RSMAT] D1 klines rows={0 if self._kl is None else len(self._kl)}", flush=True)
        except Exception as e:
            print(f"[RSMAT] klines 异常 {type(e).__name__}: {e}", flush=True)

    def _mas(self, dt):
        if self._kl is None or self._kl.empty:
            return None, None
        idx = self._kl.index
        df = self._kl[idx.get_level_values('time') < pd.Timestamp(dt)]
        if df.empty:
            return None, None
        sub = df.xs(self.sym, level='code').sort_index()['close']
        if len(sub) < 20 + 2:
            return None, None
        f5 = sub.rolling(5).mean()
        f20 = sub.rolling(20).mean()
        # 因子回写（真实策略走实时因子路径：MA5/MA20 → save_factors 复用）
        if self._day == 1:
            try:
                import pandas as _pd
                rt = _pd.DataFrame({
                    'V23MA5_0': f5.dropna().values, 'V23MA20_0': f20.dropna().values},
                    index=_pd.MultiIndex.from_arrays(
                        [f5.dropna().index, [self.sym] * len(f5.dropna())],
                        names=['time', 'code']))
                ok = self.save_factors(rt, ['V23MA5_0', 'V23MA20_0'], 'cn_future', '1d')
                print(f"[RSMAT] D1 MA 因子回写 save={ok} rows={len(rt)}", flush=True)
            except Exception as e:
                print(f"[RSMAT] 回写异常 {type(e).__name__}: {e}", flush=True)
        return float(f5.iloc[-1]), float(f20.iloc[-1])

    def _daily(self, context):
        self._day += 1
        dt = context.get('current_dt')
        self._kl = None    # 每日重拉（D1 加载被防未来截断至 20 行，MA 停滞实证）
        self._load_kl(dt)
        f5, f20 = self._mas(dt)
        if f5 is None:
            return
        if self._pos == 0 and f5 > f20:
            oid = self.order_buy(context, self.sym, 2)
            self._pos = 2
            print(f"[RSMAT] D{self._day} 金叉 MA5={f5:.1f}>MA20={f20:.1f} → BUY order={oid}", flush=True)
        elif self._pos > 0 and f5 < f20:
            oid = self.order_sell(context, self.sym, self._pos)
            print(f"[RSMAT] D{self._day} 死叉 MA5={f5:.1f}<MA20={f20:.1f} → SELL order={oid}", flush=True)
            self._pos = 0
            print(f"[VERIFY-rsel-ma-trend] 一轮趋势完成", flush=True)


__strategy__ = RselMaTrendStrategy
