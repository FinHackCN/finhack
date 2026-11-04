# -*- coding: utf-8 -*-
"""rsel_pred_topn — cn_stock pred 因子 top5 选股（10 日调仓，50 只池，真实 AI 选股形态）。"""
import pandas as pd


class RselPredTopnStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = '603019.SH,300394.SZ,600733.SH,603986.SH,002371.SZ,601288.SH,000725.SZ,300735.SZ,002156.SZ,601919.SH,002129.SZ,600276.SH,300045.SZ,600580.SH,002459.SZ,600919.SH,600031.SH,603799.SH,601225.SH,002625.SZ,002236.SZ,002271.SZ,600690.SH,601390.SH,000831.SZ,000733.SZ,300442.SZ,600160.SH,600256.SH,600489.SH,301091.SZ,300459.SZ,603533.SH,002273.SZ,300182.SZ,002812.SZ,300475.SZ,002920.SZ,688036.SH,300782.SZ,601816.SH,603721.SH,002304.SZ,600383.SH,600129.SH,002384.SZ,300913.SZ,000617.SZ,600571.SH,688169.SH'.split(',')
        self.pool = self.universe
        self._day = 0
        self._hold = {}          # code -> shares
        self._fac = None

    def initialize(self, context):
        self.cash0 = float(context.get('settings', {}).get('cash', 1_000_000))
        self.run_daily(self._daily, time="09:35")

    def _load_fac(self, dt):
        """D1 首调加载（initialize 时 context/backtest_time 未就绪——首版 initialize
        调 get_factors 返回空实证，探针均在 _daily 内调用）。"""
        try:
            self._fac = self.get_factors(factor_names=['pred_6ecdf481d6dd15ac15b10efb8ba51fb6'], codes=self.pool,
                                         freq='1d', start_date='2024-01-02',
                                         end_date='2024-06-30')
            n = 0 if self._fac is None or self._fac.empty else len(self._fac)
            print(f"[RSPRD] D1 因子 pred_6ecdf481d6dd15ac15b10efb8ba51fb6 加载 rows={n}", flush=True)
        except Exception as e:
            print(f"[RSPRD] 因子加载异常 {type(e).__name__}: {e}", flush=True)

    def _latest(self, dt):
        """dt 前最后一日各 code 因子值（内存过滤防未来）。"""
        if self._fac is None or self._fac.empty or 'pred_6ecdf481d6dd15ac15b10efb8ba51fb6' not in self._fac.columns:
            return None
        idx = self._fac.index
        tmask = idx.get_level_values('time') < pd.Timestamp(dt)
        df = self._fac[tmask]
        if df.empty:
            return None
        return df.groupby('code')['pred_6ecdf481d6dd15ac15b10efb8ba51fb6'].last().dropna()

    def _daily(self, context):
        self._day += 1
        dt = context.get('current_dt')
        if (self._day - 1) % 10 != 0:
            return
        self._fac = None   # 调仓日重拉（一次性加载被防未来截断无增量——rselma 实证）
        self._load_fac(dt)
        s = self._latest(dt)
        if s is None or len(s) < 5 + 3:
            print(f"[RSPRD] D{self._day} 因子样本不足 n={0 if s is None else len(s)}", flush=True)
            return
        target = set(s.nlargest(5).index)
        # 先卖（跌出榜者）
        for c in list(self._hold):
            if c not in target:
                px = self.get_current_price(context, c)
                oid = self.order_sell(context, c, self._hold[c])
                print(f"[RSPRD] D{self._day} 卖出 {c} @{px} order={oid}", flush=True)
                del self._hold[c]
        # 后买（等权）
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
            if 100 > 0:
                qty = int(per / px / 100) * 100
            else:
                qty = int(per / px * 10000) / 10000.0   # 小数市场（crypto 1e-4 精度）
            if qty <= 0:
                continue
            oid = self.order_buy(context, c, qty)
            self._hold[c] = qty
            print(f"[RSPRD] D{self._day} 买入 {c} qty={qty} @{px} order={oid}", flush=True)
        print(f"[RSPRD] D{self._day} 调仓完成 持仓={len(self._hold)}", flush=True)


__strategy__ = RselPredTopnStrategy
