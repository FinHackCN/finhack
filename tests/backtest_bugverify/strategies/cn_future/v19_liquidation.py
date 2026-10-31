# -*- coding: utf-8 -*-
"""v19_liquidation — 期货强平（margin call）路径探针（cn_future）。

反思缺口 #1（强平零测试）补强：引擎 _handle_margin_call_check_sync（日终
保证金检查）+ _force_liquidate_position（绕撮合直建 Trade@当日收盘价，
commission=0）实现存在但无回归防线——本探针首次锚定强平链路。
首跑实证（2026-11-01）抓出并已修强平权益口径 bug：原 current_equity=
cash_available+pnl 漏算 margin_used → 开仓当日即误强平；修复后权益=
cash+margin_used+pnl。

数学（EG2605 乙二醇，10吨/手，默认保证金 initial 7%/maintenance 5%）：
  D1 2026-03-23 全仓开多 35 手（成交 @5577≈当日收 5574×1.0005）
    权益=cash 63168+margin 136636+pnl 0=199,804 > 维持 97,597 → 不强平（修复后）
  D2 2026-03-24 close 5119（-8.16%）→ pnl=35×10×(5119-5577)=-160,300
    权益 39,504 < 维持 89,582 → 日终强平 @5119，残值未穿仓
  D3+ 复核：持仓清零 / 残值 ∈ (0, 初始) / trades=开仓 BUY+强平 SELL
断言路径不依赖「策略曾见持仓」（开仓当日强平的教训：撮合在收盘、日终
强平随其后，策略视角持仓从未存在）——以 trades 的 BUY 笔为基准。
锚点：[VERIFY-v19-liquidated]/[VERIFY-v19-residual]/[VERIFY-v19-trades]
引擎日志锚（verify.sh grep）：「[强制平仓] EG2605.DCE 卖出平仓」
"""
class V19LiquidationStrategy:
    def __init__(self, config=None):
        self.config = config or {}
        self.event_handlers = {}
        self.universe = ['EG2605.DCE']
        self.sym = 'EG2605.DCE'
        self._day = 0
        self._entry_n = 0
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
            px = self.get_current_price(context, self.sym) or 5574.0
            # 保守估算手数：假设 initial=9%（实际 7%），85% 资金使用率
            n = max(1, int(cash * 0.85 / (px * 10 * 0.09)))
            oid = self.order_buy(context, self.sym, n)
            self._entry_n = n
            print(f"[V19] D1 {str(dt)[:10]} 开多 {self.sym} {n} 手 @px≈{px:.0f} "
                  f"cash={cash:.0f} order={oid}", flush=True)
            return
        # D2+：以 trades BUY 笔为基准复核强平形态
        trades = self.get_trades(context) or []
        buys = [t for t in trades if str(getattr(t, 'side', '')).upper() == 'BUY']
        pos = self._pos(context)
        if not buys:
            return
        if not pos and not self._final_done:
            self._final(context, dt, trades, buys)
        elif pos and self._day >= 3:
            print(f"[V19] {str(dt)[:10]} 持仓未强平 vol={pos[0].volume}（形态记录）", flush=True)

    def _review(self, context):
        dt = context.get('current_dt')
        pos = self._pos(context)
        acct = self.get_account(context)
        if pos:
            p = pos[0]
            print(f"[V19] {str(dt)[:10]} 14:50 持仓 {p.volume} 手 cost={p.cost_price:.0f} "
                  f"last={getattr(p, 'last_price', None)} cash={getattr(acct,'cash_available',0):.0f} "
                  f"total={getattr(acct,'total_assets',0):.0f}", flush=True)

    def _final(self, context, dt, trades, buys):
        self._final_done = True
        pos = self._pos(context)
        acct = self.get_account(context)
        total = float(getattr(acct, 'total_assets', 0) or 0)
        sells = [t for t in trades if str(getattr(t, 'side', '')).upper().startswith('SELL')]
        entry_px = float(getattr(buys[0], 'price', 0) or 0)
        print(f"[VERIFY-v19-liquidated] {'OK' if not pos else 'FAIL'} "
              f"remain={[(p.symbol, p.volume) for p in pos]}（日终强平应清零多头）", flush=True)
        ok_resid = 0 < total < 200000
        print(f"[VERIFY-v19-residual] {'OK' if ok_resid else 'FAIL'} total={total:.2f}"
              f"（残值∈(0,初始 200000)：亏损实现未穿仓）", flush=True)
        vol_sum = sum(float(getattr(t, 'volume', 0) or 0) for t in sells)
        ok_tr = len(sells) >= 1 and abs(vol_sum - self._entry_n) <= 0.001
        sell_info = (f"{str(getattr(sells[-1],'trade_time',''))[:10]}@{float(getattr(sells[-1],'price',0))}"
                     if sells else '无SELL')
        print(f"[VERIFY-v19-trades] {'OK' if ok_tr else 'FAIL'} entry={self._entry_n}手@{entry_px:.0f} "
              f"→ 强平 {sell_info} sells={len(sells)} vol_sum={vol_sum}", flush=True)

__strategy__ = V19LiquidationStrategy
