# -*- coding: utf-8 -*-
"""V2b: 回测运行时直接检查 adapter 状态 + 复现 validate_order 调用（跌停日 09:35）"""
class V2bAdapterProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '002830.SZ'

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        if self.day != 3:  # 只在 2024-02-05 跌停日探测
            if self.day == 1:
                self.order_buy(context, self.sym, 100)
            return
        eng = globals().get('engine')
        tc = (context.get('trade_center') if hasattr(context, 'get') else getattr(context, 'trade_center', None))
        if tc is None:
            tc = getattr(eng, 'trade_center', None) if eng else None
        print(f"[VERIFY-V2b] {dt} engine={type(eng).__name__} trade_center={type(tc).__name__ if tc else None}")
        adapter = getattr(tc, 'market_adapter', None) if tc else None
        print(f"[VERIFY-V2b] adapter={type(adapter).__name__ if adapter else None}")
        if adapter is None:
            print(f"[VERIFY-V2b] tc attrs: {[a for a in dir(tc) if 'adapter' in a.lower()]}")
            print(f"[VERIFY-V2b] eng attrs: {[a for a in dir(eng) if 'adapter' in a.lower()]}")
            return
        print(f"[VERIFY-V2b] adapter._data_center={adapter._data_center}")
        print(f"[VERIFY-V2b] adapter._current_date={getattr(adapter,'_current_date',None)}")
        # 引擎侧的市价单 validation_price
        last_px = tc._get_last_price(self.sym)
        print(f"[VERIFY-V2b] tc._get_last_price({self.sym}) = {last_px}")
        # 直接调 adapter.validate_order（同引擎路径）
        try:
            ok, msg = adapter.validate_order(self.sym, 100, last_px, 'sell')
            print(f"[VERIFY-V2b] adapter.validate_order(sell@{last_px}) -> valid={ok} msg={msg!r}")
        except Exception as e:
            import traceback
            print(f"[VERIFY-V2b] adapter.validate_order 抛异常: {e}")
            traceback.print_exc()
        # prev_close 内部值
        try:
            pc = adapter._get_prev_close(self.sym)
            print(f"[VERIFY-V2b] adapter._get_prev_close = {pc}")
        except Exception as e:
            print(f"[VERIFY-V2b] _get_prev_close 异常: {e}")
        # 深挖：真实 get_klines(只传end_time=date) 返回什么
        try:
            from datetime import date as _date
            df = self.get_klines(codes=[self.sym], freq='1d', end_time=_date(2024, 2, 5))
            print(f"[VERIFY-V2b] get_klines(end=date) -> type={type(df).__name__} empty={getattr(df,'empty',None)} shape={getattr(df,'shape',None)}")
            if df is not None and not df.empty:
                print(f"[VERIFY-V2b]   index.names={getattr(df.index,'names',None)} cols={list(df.columns)[:8]}")
                print(f"[VERIFY-V2b]   tail:\n{df.tail(3)}")
        except Exception as e:
            import traceback
            print(f"[VERIFY-V2b] get_klines(end=date) 异常: {e}")
            traceback.print_exc()

__strategy__ = V2bAdapterProbeStrategy
