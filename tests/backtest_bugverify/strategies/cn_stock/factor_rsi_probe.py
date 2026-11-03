# -*- coding: utf-8 -*-
"""factor_rsi_probe — 因子驱动交易跨引擎对账策略（回测×因子引擎结合）。

信号源=本地因子 RSI_0（matrix pkl 盘载，两侧引擎经 DataCenter 同源）：
  D1 09:35：读多类型因子（RSI_0 信号源 + pe_0/pb_0 财务 + pred_* alpha 各一）
           → RSI 低于阈值（40）买入 100 股；否则 D2 复核再判
  首个买入日起第 5 个交易日 09:35：市价卖出
锚点：[FACTORSI-]（对账矩阵消费）+ [VERIFY-factor-rsi]
"""
class FactorRsiProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['600036.SH']
        self.sym = '600036.SH'
        self._day = 0
        self._hold_days = 0
        self._bought = False

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _daily(self, context):
        self._day += 1
        dt = context.get('current_dt')
        # 多类型因子读取（管线验证，D1 一次）
        if self._day == 1:
            try:
                multi = self.get_factors(
                    factor_names=['RSI_0', 'pe_0', 'pb_0'],
                    codes=[self.sym], freq='1d',
                    start_date='2024-06-01', end_date='2024-06-14')
                n = 0 if multi is None or multi.empty else len(multi)
                print(f"[FACTORSI] D1 多类型因子（RSI/pe/pb）rows={n}", flush=True)
            except Exception as e:
                print(f"[FACTORSI] 多因子读取 EXC {type(e).__name__}: {e}", flush=True)
            try:
                pred = self.get_factors(
                    factor_names=['pred_267ea7899752bb337a2ef7b8d6b6cfc8'],
                    codes=[self.sym], freq='1d',
                    start_date='2024-06-01', end_date='2024-06-14')
                np_ = 0 if pred is None or pred.empty else len(pred)
                print(f"[FACTORSI] D1 alpha 因子（pred）rows={np_}", flush=True)
            except Exception as e:
                print(f"[FACTORSI] alpha EXC {type(e).__name__}: {e}", flush=True)

        # 信号：RSI_0
        rsi = None
        try:
            df = self.get_factors(factor_names=['RSI_0'], codes=[self.sym],
                                  freq='1d', start_date='2024-05-01',
                                  end_date='2024-06-14')
            if df is not None and not df.empty:
                sub = df.xs(self.sym, level='code').sort_index()
                vals = sub['RSI_0'].dropna()
                if len(vals):
                    rsi = float(vals.iloc[-1])
        except Exception as e:
            print(f"[FACTORSI] RSI 读取 EXC: {e}", flush=True)

        if not self._bought:
            if rsi is not None and rsi < 55.0:
                oid = self.order_buy(context, self.sym, 100)
                self._bought = True
                print(f"[FACTORSI] D{self._day} {str(dt)[:10]} RSI={rsi:.2f}<55 → BUY order={oid}", flush=True)
            else:
                print(f"[FACTORSI] D{self._day} RSI={rsi if rsi is None else round(rsi,2)} 未触发", flush=True)
        else:
            self._hold_days += 1
            if self._hold_days >= 5:
                oid = self.order_sell(context, self.sym, 100)
                print(f"[FACTORSI] D{self._day} 持有{self._hold_days}日 → SELL order={oid}", flush=True)
                self._hold_days = -999   # 止卖：卖出后不再每日重复下单（T+1 引擎拦、
                                          # 无 T+1 引擎成交=卖空——能力差异放大器，勿留）
                trades = self.get_trades(context) or []
                print(f"[VERIFY-factor-rsi] OK trades={len(trades)} "
                      f"last_rsi={rsi if rsi is None else round(rsi, 2)} "
                      f"（因子信号→交易→对账锚）", flush=True)

__strategy__ = FactorRsiProbeStrategy
