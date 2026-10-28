# -*- coding: utf-8 -*-
"""V7: 期货逐日盯市验证 — 开多持有5日，每日打印总资产 vs 理论权益
理论权益 = C0 - fees + (P_t - P_open) * vol * contract_size
若引擎多算 margin_ratio×浮盈 → 盯市缺失实锤"""
class V7MtmStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = 'ZN2611.SHF'
        self.open_price = None
        self.C0 = 200000.0
        self.vol = 2
        self.mult = 5  # ZN 合约乘数 5吨/手

    def initialize(self, context):
        # 1d 事件序列无 15:00 ON_TIME——单调度 09:35 完成全部打印
        # （1d 语义下 09:35 可见 T-1 收盘，盯市对比用 T-1 close，等价验证）
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        acct = self.get_account(context)
        ta = acct.get('total_assets') if isinstance(acct, dict) else getattr(acct, 'total_assets', None)
        # get_current_price 对期货返回 None（独立缺陷线索另档）；盯市验证用
        # 持仓 last_price——引擎权益重估同款价，对比才同口径
        px = None
        for p_ in self.get_positions(context):
            if p_.symbol == self.sym:
                px = float(getattr(p_, 'last_price', 0) or 0) or None
        if self.day == 1:
            oid = self.order_buy(context, self.sym, self.vol)
            print(f"[VERIFY-V7] day1 开多{self.vol}手 order={oid}")
        else:
            # day1 的单在当日收盘撮合——day2 起才拿得到成交价（理论基线）
            if self.open_price is None:
                for t in self.get_trades(context):
                    if t.symbol == self.sym:
                        self.open_price = float(t.price)
                        print(f"[VERIFY-V7] 开仓成交价={t.price}")
            if self.open_price and px and ta is not None:
                theory = self.C0 + (px - self.open_price) * self.vol * self.mult
                diff = ta - theory
                print(f"[VERIFY-V7] day={self.day} ref_close={px:.0f} 引擎总资产={ta:.2f} "
                      f"理论权益(不含费用)={theory:.2f} 差额={diff:+.2f}")
                # A1 断言（2026-10-29 修复后）：差额恒定=开仓手续费
                # （open×vol×mult×1bp）；修复前差额=margin_ratio×浮盈-fees
                # 随价乱跳（实测 -33~+398）
                fee = self.open_price * self.vol * self.mult * 0.0001
                ok = abs(abs(diff) - fee) < 0.5
                self._mtm_ok = getattr(self, '_mtm_ok', True) and ok
        if self.day == 7:
            print(f"[VERIFY-V7-mtm] {'OK' if getattr(self, '_mtm_ok', False) else 'FAIL'} "
                  f"逐日盯市权益=理论-手续费常数（差额不再随浮盈漂移）")

__strategy__ = V7MtmStrategy
