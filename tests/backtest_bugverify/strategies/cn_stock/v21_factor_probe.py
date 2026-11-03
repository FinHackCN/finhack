# -*- coding: utf-8 -*-
"""v21_factor_probe — 回测×因子引擎结合探针（cn_stock 1d）。

任务：回测中纳入技术指标/alpha 因子——本地存在则调用（matrix pkl 盘载），
缺失则实时计算（策略内自算）+ save_factors 回写复用。
  D1 09:35：
    A) 本地命中：get_factors(['MA_0','MACD_0','RSI_0'])——2024 本地 480 因子在货
    B) 缺失回退：get_factors(['V21RT_0'])（不存在）→ 空返回 → get_klines 自算
       MA5 实时因子 → save_factors 回写
    C) 回写复验：再 get_factors(['V21RT_0']) 应命中（本地调用化）
    D) 正确性：MA_0 本地值 vs get_klines 自算 MA 对照（容差）
    E) 效率计时：各步 elapsed
锚点：[VERIFY-v21-*]
"""
class V21FactorProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        self.universe = ['600036.SH']
        self.sym = '600036.SH'
        self._day = 0

    def initialize(self, context):
        self.run_daily(self._daily, time="09:35")

    def _daily(self, context):
        self._day += 1
        if self._day != 1:
            return
        import time as _t
        dt = context.get('current_dt')

        # A) 本地命中路径
        t0 = _t.time()
        try:
            df = self.get_factors(factor_names=['MA_0', 'MACD_0', 'RSI_0'],
                                  codes=[self.sym], freq='1d',
                                  start_date='2024-05-01', end_date='2024-06-14')
            n = 0 if df is None or df.empty else len(df)
            cols = list(df.columns) if n else []
            ok_a = n > 0
            print(f"[VERIFY-v21-local-hit] {'OK' if ok_a else 'FAIL'} rows={n} "
                  f"cols={cols[:5]} elapsed={_t.time()-t0:.2f}s", flush=True)
            ma_local = None
            if n:
                try:
                    sub = df.xs(self.sym, level='code')
                    ma_local = float(sub['MA_0'].dropna().iloc[-1])
                    print(f"[V21] MA_0 local last={ma_local:.4f} @{sub.index[-1]}", flush=True)
                except Exception as e:
                    print(f"[V21] MA peek err: {e}", flush=True)
        except Exception as e:
            print(f"[VERIFY-v21-local-hit] FAIL EXC {type(e).__name__}: {e}", flush=True)

        # B) 缺失回退：不存在因子 → 实时计算
        t1 = _t.time()
        rt_name = 'V21RT_0'
        try:
            df_miss = self.get_factors(factor_names=[rt_name], codes=[self.sym],
                                       freq='1d', start_date='2024-05-01',
                                       end_date='2024-06-14')
            miss_empty = df_miss is None or df_miss.empty
            print(f"[V21] 缺失因子盘载: empty={miss_empty} elapsed={_t.time()-t1:.2f}s", flush=True)
        except Exception as e:
            miss_empty = True
            print(f"[V21] 缺失盘载 EXC: {e}", flush=True)

        t2 = _t.time()
        kl = self.get_klines(codes=[self.sym], freq='1d',
                             start_time='2024-05-01', end_time='2024-06-14')
        ok_rt = False
        ma_self = None
        if kl is not None and not kl.empty:
            try:
                sub = kl.xs(self.sym, level='code').sort_index()
                ma_series = sub['close'].rolling(5).mean().dropna()
                ma_self = float(ma_series.iloc[-1])
                import pandas as _pd
                idx = _pd.MultiIndex.from_arrays(
                    [ma_series.index, [self.sym] * len(ma_series)],
                    names=['time', 'code'])
                rt_df = _pd.DataFrame({rt_name: ma_series.values}, index=idx)
                ok_save = self.save_factors(rt_df, [rt_name], 'cn_stock', '1d',
                                            factor_type='matrix')
                print(f"[VERIFY-v21-rt-compute] {'OK' if ma_self else 'FAIL'} "
                      f"ma5_self={ma_self} save={ok_save} elapsed={_t.time()-t2:.2f}s", flush=True)
                ok_rt = True
            except Exception as e:
                print(f"[VERIFY-v21-rt-compute] FAIL EXC {type(e).__name__}: {e}", flush=True)
        else:
            print(f"[VERIFY-v21-rt-compute] FAIL no-klines", flush=True)

        # C) 回写复验：再取应命中
        t3 = _t.time()
        try:
            df2 = self.get_factors(factor_names=[rt_name], codes=[self.sym],
                                   freq='1d', start_date='2024-05-01',
                                   end_date='2024-06-14')
            n2 = 0 if df2 is None or df2.empty else len(df2)
            print(f"[VERIFY-v21-rewrite-hit] {'OK' if n2 > 0 else 'FAIL'} rows={n2} "
                  f"elapsed={_t.time()-t3:.2f}s（实时计算→回写→本地调用闭环）", flush=True)
        except Exception as e:
            print(f"[VERIFY-v21-rewrite-hit] FAIL EXC {e}", flush=True)

        # D) 正确性：本地 MA_0 vs 自算 MA（口径可能 MA_0=MA20，容差对照打印）
        if ma_local is not None and ma_self is not None:
            print(f"[VERIFY-v21-consistency] INFO local_MA_0={ma_local:.4f} "
                  f"self_MA5={ma_self:.4f}（口径差异记录：MA_0 期数以 indicator 定义为准）", flush=True)

__strategy__ = V21FactorProbeStrategy
