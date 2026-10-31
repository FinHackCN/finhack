# -*- coding: utf-8 -*-
"""v19b_short_liquidation — cryptoswap 空头强平路径探针（native）。

反思缺口 #1 补强（v19 期货多头之后的另一半）：crypto 永续走独立的
CryptoLiquidationCalculator 路径（标记价模型：liq_price=cost×(1+1/lev−mmr)，
价格触线即强平，与权益独立）——同样零测试。

数学（BTCUSDT 永续，leverage=10、mmr=0.005）：
  D1 2024-02-27 开空 N≈0.057 BTC（cash 100000×10×0.3/px，3 倍杠杆——强平价价格模型与仓位无关，小仓位强平后现金为正不触发穿仓终止，保留次日复核路径）
    成交 entry≈56775（当日收盘−滑点）→ 强平价≈entry×1.095≈61,9xx
  D3 2024-02-29 close 62809（较 02-27 +10.6%）≥ 强平价 → 日终触发强平@62809
  断言：持仓清零/残值∈(0,初始)/trades 含 SHORT_OPEN+强平平仓笔
引擎日志锚（verify.sh grep）：「[强制平仓] BTCUSDT 空头触发强平」
"""
class V19bShortLiquidationStrategy:
    def __init__(self, config=None):
        self.config = config or {}
        self.event_handlers = {}
        self.universe = ['BTCUSDT']
        self.sym = 'BTCUSDT'
        self._day = 0
        self._entry_n = 0.0
        self._final_done = False

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")
        self.run_daily(self._review, time="14:50")

    def _pos(self, context):
        return [p for p in (self.get_positions(context) or [])
                if p.symbol == self.sym]

    def _daily(self, context):
        self._day += 1
        dt = context.get('current_dt')
        if self._day == 1:
            acct = self.get_account(context)
            cash = float(getattr(acct, 'cash_available', 0) or 0)
            px = self.get_current_price(context, self.sym) or 56775.0
            n = round(cash * 10 * 0.3 / px, 4)   # 3 倍杠杆 30% 仓位——避免强平后穿仓负现金触发回测终止（90% 仓位实证：强平日回测即停，策略侧无法复核）
            oid = self.order_short(context, self.sym, n)
            self._entry_n = n
            print(f"[V19b] D1 {str(dt)[:10]} 开空 {self.sym} {n} BTC @px≈{px:.0f} "
                  f"cash={cash:.0f} order={oid}", flush=True)
            return
        trades = self.get_trades(context) or []
        opens = [t for t in trades if 'SHORT' in str(getattr(t, 'side', '')).upper()
                 and 'CLOSE' not in str(getattr(t, 'side', '')).upper()]
        pos = self._pos(context)
        if not opens:
            return
        if not pos and not self._final_done:
            self._final(context, dt, trades, opens)
        elif pos and self._day >= 4:
            print(f"[V19b] {str(dt)[:10]} 空头持仓未强平 vol={pos[0].volume}（形态记录）", flush=True)

    def _review(self, context):
        dt = context.get('current_dt')
        pos = self._pos(context)
        acct = self.get_account(context)
        if pos:
            p = pos[0]
            print(f"[V19b] {str(dt)[:10]} 14:50 空头 vol={p.volume} cost={p.cost_price:.0f} "
                  f"last={getattr(p, 'last_price', None)} cash={getattr(acct,'cash_available',0):.0f} "
                  f"total={getattr(acct,'total_assets',0):.0f}", flush=True)

    def _final(self, context, dt, trades, opens):
        self._final_done = True
        pos = self._pos(context)
        acct = self.get_account(context)
        total = float(getattr(acct, 'total_assets', 0) or 0)
        # 强平平仓笔：SHORT_CLOSE（含引擎强平）或 BUY（桥形态差异）
        closes = [t for t in trades if 'CLOSE' in str(getattr(t, 'side', '')).upper()
                  or str(getattr(t, 'side', '')).upper() == 'BUY']
        entry_px = float(getattr(opens[0], 'price', 0) or 0)
        print(f"[VERIFY-v19b-liquidated] {'OK' if not pos else 'FAIL'} "
              f"remain={[(p.symbol, p.volume) for p in pos]}（空头强平应清零）", flush=True)
        ok_resid = 0 < total < 100000
        print(f"[VERIFY-v19b-residual] {'OK' if ok_resid else 'FAIL'} total={total:.2f}"
              f"（残值∈(0,初始 100000)：亏损实现未穿仓）", flush=True)
        vol_sum = sum(float(getattr(t, 'volume', 0) or 0) for t in closes)
        ok_tr = len(closes) >= 1 and abs(vol_sum - self._entry_n) <= 1e-3
        close_info = (f"{str(getattr(closes[-1],'trade_time',''))[:10]}@{float(getattr(closes[-1],'price',0))}"
                      if closes else '无平仓笔')
        print(f"[VERIFY-v19b-trades] {'OK' if ok_tr else 'FAIL'} entry={self._entry_n}@{entry_px:.0f} "
              f"→ 强平 {close_info} closes={len(closes)} vol_sum={vol_sum:.4f}", flush=True)

__strategy__ = V19bShortLiquidationStrategy
