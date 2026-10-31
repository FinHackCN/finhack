# -*- coding: utf-8 -*-
"""V2b: 涨停日买入验证（v2 跌停拒卖的对称方向）— 2024-02-21 000001.SZ 涨停(+9.98%)

反思缺口 #4（涨跌停对称性未证）补强：
  D1 2024-02-19 正常日买入 100 股（对照锚：应成交）
  D3 2024-02-21 涨停日（close 10.80 = 前收 9.82×1.0998）再买 100 股
  D4 复核持仓：100=涨停拒买生效（对称语义成立）/ 200=涨停日买入成交（FAIL）
锚点：[VERIFY-V2b-protect] / [VERIFY-V2b-trade]
"""
class V2bLimitUpStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['000001.SZ']   # vendor 宿主 data feed 注册用
        self.day = 0
        self.sym = '000001.SZ'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day == 1:  # 2024-02-19 正常日买入（对照）
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-V2b] {dt} 对照日买入 order={oid}")
        elif self.day == 2:  # 2024-02-20 复核对照持仓
            pos = self.get_positions(context)
            print(f"[VERIFY-V2b] {dt} 对照持仓 {[(p.symbol, p.volume) for p in pos]}")
        elif self.day == 3:  # 2024-02-21 涨停日买入
            px = self.get_current_price(context, self.sym)
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-V2b] {dt} 涨停日买入 px={px} order={oid} (None=提交即拒, 有id=进撮合)")
        elif self.day == 4:  # 2024-02-22 复核：涨停拒买是否生效
            pos = self.get_positions(context)
            trades = self.get_trades(context)
            for t in trades:
                print(f"[VERIFY-V2b] trade: {t.symbol} {t.side} vol={t.volume} price={t.price:.4f} time={t.trade_time}")
            v = sum(p.volume for p in pos if p.symbol == self.sym)
            print(f"[VERIFY-V2b-protect] {'OK' if v == 100 else 'FAIL'} pos_vol={v}"
                  f"（100=涨停拒买生效，200=涨停日买入成交）")
            print(f"[VERIFY-V2b-trade] n_buy_trades={sum(1 for t in trades if str(t.side).upper()=='BUY')}")

__strategy__ = V2bLimitUpStrategy
