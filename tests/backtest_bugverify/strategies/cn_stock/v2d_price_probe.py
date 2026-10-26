# -*- coding: utf-8 -*-
"""V2d: 02-07 当天不同时点取价探测 — 撮合价时序之谜"""
class V2dPriceProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '002830.SZ'

    def initialize(self, context):
        self.run_daily(self.am, time="09:35")
        self.run_daily(self.close_probe, time="15:00")

    def am(self, context):
        self.day += 1
        dt = context.get('current_dt')
        px = self.get_current_price(context, self.sym)
        kl = self.get_klines(codes=[self.sym], freq='1d',
                             start_time='2024-02-01', end_time='2024-02-07')
        tail_info = ''
        try:
            t = kl.xs(self.sym, level='code').sort_index().tail(2)
            tail_info = '; '.join(f"{i}->{r['close']}" for i, r in t.iterrows())
        except Exception as e:
            tail_info = f'err {e}'
        print(f"[VERIFY-V2d] {dt} 09:35 get_current_price={px} klines尾部: {tail_info}")

    def close_probe(self, context):
        dt = context.get('current_dt')
        px = self.get_current_price(context, self.sym)
        print(f"[VERIFY-V2d] {dt} 15:00 get_current_price={px}")

__strategy__ = V2dPriceProbeStrategy
