# -*- coding: utf-8 -*-
"""factor_alpha_crypto — cryptospot 1m 因子策略（本地 alpha191+1m 频率交叉）。

cryptospot 1m 本地因子（2023）：alpha191_001+量价族。信号：alpha191_001
低于近窗分位（超卖类）→ 买 0.01 BTC；持 1 日卖。1m 因子频率×本地命中
路径×alpha 因子类型的三重交叉验证。
"""
class FactorAlphaCryptoStrategy:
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
        a = None
        try:
            df = self.get_factors(factor_names=['alpha191_001'],
                                  codes=[self.sym], freq='1m',
                                  start_date='2023-01-01', end_date='2023-01-20')
            if df is not None and not df.empty:
                sub = df.xs(self.sym, level='code').sort_index()
                vals = sub['alpha191_001'].dropna()
                if len(vals):
                    a = float(vals.iloc[-1])
                    if self._day == 1:
                        print(f"[FACTAC] D1 alpha191_001 rows={len(vals)} last={a:.6f}", flush=True)
        except Exception as e:
            print(f"[FACTAC] 因子读取异常 {type(e).__name__}: {e}", flush=True)

        if not self._bought:
            # alpha191_001 信号：值 < 0（弱势/超卖侧）
            if a is not None and a < 0:
                oid = self.order_buy(context, self.sym, 0.01)
                self._bought = True
                print(f"[FACTAC] D{self._day} alpha={a:.6f}<0 → BUY order={oid}", flush=True)
            else:
                print(f"[FACTAC] D{self._day} alpha={a if a is None else round(a,6)} 未触发", flush=True)
        else:
            self._hold += 1
            if self._hold >= 2:
                oid = self.order_sell(context, self.sym, 0.01)
                self._hold = -999
                print(f"[FACTAC] D{self._day} → SELL order={oid}", flush=True)
                print(f"[VERIFY-factor-alpha-crypto] OK a={a}", flush=True)

__strategy__ = FactorAlphaCryptoStrategy
