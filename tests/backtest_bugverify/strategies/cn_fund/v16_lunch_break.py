# -*- coding: utf-8 -*-
"""V16: cn_fund 1m 午休/收盘边界探针（2026-10-29 定案版）。

【A1 翻案】加载层对 1m 时间戳统一 -1min 归一（csv 结束标记→bar 开始时刻
语义）：上午最后 bar 标签=11:29（close=csv 11:30 行值 4.626）、收盘最后
bar 标签=14:59——与引擎 strict< 防未来语义配合正确，**非缺陷**（初版探针
期望 11:30 是作者用 csv 标签的误设；bar 11:29 close=4.626=csv 11:30 行
值实锤偏移）。v13a（09:35 见「09:34」）同语义。
【A2 已修】get_quotes price_dict 回退窗口 10→136 分钟（午休 31 分钟距离
原窗口够不到→错误 fallback 首根 09:30 的 4.538）。

断言：①午休 12:00 最后 bar=11:29 且 get_quotes 与 kline 同口径一致；
②收盘后 15:01 最后 bar=14:59。
"""
class V16LunchBreakStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.done = {'noon': False, 'close': False}
        self.sym = '510300.SH'
        self.universe = [self.sym]

    def initialize(self, context):
        self.run_daily(self.noon_check, time="12:00")
        self.run_daily(self.close_check, time="15:01")

    def _last_bar(self, end_hms):
        kl = self.get_klines(codes=[self.sym], freq='1m',
                             start_time='2025-09-11 09:00',
                             end_time=f'2025-09-11 {end_hms}')
        if kl is None or kl.empty:
            return None, None
        sub = kl.xs(self.sym, level='code').sort_index()
        return sub.index.max(), float(sub['close'].iloc[-1])

    def noon_check(self, context):
        ts, c = self._last_bar('12:00:00')
        ok_ts = (ts is not None and str(ts)[-8:-3] == '11:29')   # -1min 归一
        q = self.get_quotes([self.sym])
        qc = None
        if q is not None and not q.empty:
            try:
                row = q.loc[self.sym] if self.sym in q.index else q.iloc[0]
                qc = float(row['close'])
            except Exception:
                pass
        ok_q = (qc is not None and c is not None and abs(qc - c) < 1e-4)
        self.done['noon'] = True
        print(f"[VERIFY-v16-noon] {'OK' if (ok_ts and ok_q) else 'FAIL'} "
              f"午休12:00 最后bar={str(ts)[-8:-3] if ts is not None else 'NA'}"
              f"(期望11:29,-1min归一) kline_close={c} quotes_close={qc} "
              f"两接口一致={ok_q}")

    def close_check(self, context):
        ts, c = self._last_bar('15:01:00')
        ok = (ts is not None and str(ts)[-8:-3] == '14:59')      # 同上
        self.done['close'] = True
        print(f"[VERIFY-v16-close] {'OK' if ok else 'FAIL'} "
              f"收盘后15:01 最后bar={str(ts)[-8:-3] if ts is not None else 'NA'}"
              f"(期望14:59,-1min归一)")

__strategy__ = V16LunchBreakStrategy
