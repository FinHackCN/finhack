# -*- coding: utf-8 -*-
"""rsel_crypto_mom — cryptospot 10 币 20 日动量 top2 轮动（7 日调仓）。"""
import pandas as pd


class RselCryptoMomStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = 'BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,XRPUSDT,ADAUSDT,DOGEUSDT,AVAXUSDT,LINKUSDT,LTCUSDT'.split(',')
        self.pool = self.universe
        self._day = 0
        self._hold = {}
        self._kl = None

    def initialize(self, context):
        self.cash0 = float(context.get('settings', {}).get('cash', 1_000_000))
        self.run_daily(self._daily, time="09:35")

    def _load_kl(self, dt):
        """D1 首调加载（同 PORT_TPL 教训：initialize 时 context 未就绪）。"""
        try:
            self._kl = self.get_klines(codes=self.pool, freq='1d',
                                       start_time='2023-11-01', end_time='2024-06-30',
                                       adj_type='none')
            n = 0 if self._kl is None or self._kl.empty else len(self._kl)
            print(f"[RSCRY] D1 klines 加载 rows={n}", flush=True)
        except Exception as e:
            print(f"[RSCRY] klines 异常 {type(e).__name__}: {e}", flush=True)

    def _mom(self, dt, win=20):
        if self._kl is None or self._kl.empty:
            return None
        idx = self._kl.index
        tmask = idx.get_level_values('time') < pd.Timestamp(dt)
        df = self._kl[tmask]
        if df.empty:
            return None
        return df.groupby('code')['close'].apply(
            lambda s: (float(s.iloc[-1]) / float(s.iloc[-win]) - 1.0)
            if len(s) > win and float(s.iloc[-win]) > 0 else float('nan')).dropna()

    def _daily(self, context):
        self._day += 1
        dt = context.get('current_dt')
        if (self._day - 1) % 7 != 0:
            return
        self._kl = None    # 调仓日重拉（同 rselma 实证）
        self._load_kl(dt)
        m = self._mom(dt)
        if m is None or len(m) < 2 + 2:
            return
        target = set(m.nlargest(2).index)
        for c in list(self._hold):
            if c not in target:
                px = self.get_current_price(context, c)
                oid = self.order_sell(context, c, self._hold[c])
                print(f"[RSCRY] D{self._day} 卖出 {c} @{px} order={oid}", flush=True)
                del self._hold[c]
        acct = self.get_account(context)
        cash = float(getattr(acct, 'cash_available', None) or
                     (acct.get('cash_available') if isinstance(acct, dict) else None) or 0)
        to_buy = [c for c in target if c not in self._hold]
        if not to_buy:
            return
        per = cash / len(to_buy)
        for c in to_buy:
            px = self.get_current_price(context, c)
            if not px or px <= 0:
                continue
            if 0 > 0:
                qty = int(per / px / 0) * 0
            else:
                qty = int(per / px * 10000) / 10000.0   # 小数市场（crypto 1e-4 精度）
            if qty <= 0:
                continue
            oid = self.order_buy(context, c, qty)
            self._hold[c] = qty
            print(f"[RSCRY] D{self._day} 买入 {c} qty={qty} @{px} order={oid}", flush=True)
        print(f"[RSCRY] D{self._day} 轮动完成 持仓={len(self._hold)} top={sorted(target)}", flush=True)


__strategy__ = RselCryptoMomStrategy
