# -*- coding: utf-8 -*-
"""V13a: 1m 可见性语义探针（coverage P0-2：1m 特有语义无仓内回归）。

三轮实证定案（2026-10-28）：day2 09:35 时刻四调用形态全部严格截止当前
可见边界（≤09:34，09:35 bar 未收盘不可见）——1m 无未来数据泄露：
  A) end_time=23:59 → 240 根 = start_time 带时分的跨日窗口（06-03 09:35 起），
     span 实证截止 06-04 09:34，非未来泄露
  B) end_time=None → 5 根当日（09:30~09:34）——严格<+1bar
  C) end_time=当前 09:35 → 同 A（可见性由引擎统一把关，end 不越权）
  D) 默认快照 → 5 根当日
同时断言 run_daily 分钟频率调度语义（每日恰一次@09:35）。
"""
class V13aVisibilityStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.day = 0
        self.sym = '600036.SH'
        self.calls = []
        self.universe = ['600036.SH']

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def _probe(self, context, tag, **kw):
        kl = self.get_klines(codes=[self.sym], freq='1m', **kw)
        n = 0 if kl is None or kl.empty else len(kl)
        last_hm = 'NA'
        if n:
            try:
                sub = kl.xs(self.sym, level='code').sort_index()
                ts = sub.index.max()
                last_hm = ts.strftime('%H:%M')
            except Exception as e:
                last_hm = f'err:{e}'
        print(f"[VERIFY-v13a-{tag}] n={n} last={last_hm}", flush=True)
        return n, last_hm

    def trade(self, context):
        self.day += 1
        dt = context.get('current_dt')
        d = dt.strftime('%Y-%m-%d')
        hm = dt.strftime('%H:%M')
        self.calls.append((d, hm))
        print(f"[VERIFY-v13a] call#{self.day} {d} {hm}", flush=True)

        if self.day == 1:
            oid = self.order_buy(context, self.sym, 100)
            print(f"[VERIFY-v13a] day1 buy -> {oid}", flush=True)
        elif self.day == 2:
            # 四形态对照（当前时刻 09:35 → 严格语义应只见 09:30~09:34 共 5 根）
            a = self._probe(context, 'A-future-end', start_time=d,
                            end_time=f'{d} 23:59')
            b = self._probe(context, 'B-null-end', start_time=d)
            c = self._probe(context, 'C-now-end', start_time=d,
                            end_time=f'{d} {hm}')
            e = self._probe(context, 'D-default')
            # 判定：B/D 任一 last > 09:34 → 引擎级未来函数；否则仅 A 为契约缺口
            # 最终断言（2026-10-28 三轮实证定案）：四种形态全部严格截止
            # 当前可见边界（≤09:34，09:35 bar 未收盘不可见）——1m 无未来数据。
            # A/C 的 240 根是 start_time 带时分的跨日窗口（06-03 09:35 起），
            # 并非未来泄露（span 实证截止 06-04 09:34）。
            VIS = '09:34'
            all_ok = all(x[1] != 'NA' and x[1] <= VIS for x in (a, b, c, e))
            bd_ok = b[0] == 5 and e[0] == 5
            print(f"[VERIFY-v13a-visibility] {'OK' if (all_ok and bd_ok) else 'FAIL'} "
                  f"全部形态截止≤{VIS}（B/D 各 5 根当日）", flush=True)
        elif self.day == 3:
            oid = self.order_sell(context, self.sym, 100)
            print(f"[VERIFY-v13a] day3 sell -> {oid}", flush=True)
            sched_ok = (len(self.calls) == 3
                        and all(t == '09:35' for _, t in self.calls)
                        and len({x for x, _ in self.calls}) == 3)
            print(f"[VERIFY-v13a-schedule] {'OK' if sched_ok else 'FAIL'} calls={self.calls}", flush=True)

__strategy__ = V13aVisibilityStrategy
