# -*- coding: utf-8 -*-
"""
BacktraderTrader：finhack trader 的 backtrader vendor 入口（vendor #4）。

CLI（BaseLoader 自动路由）：
  finhack trader run --vendor=backtrader --project_path=<demo_project> \\
    market=cn_stock start_time=2024-03-01 end_time=2024-06-30 freq=1d \\
    strategy=ma_cross cash=1000000 account_type=stock

引擎：backtrader Cerebro（cheat_on_close=True → 当根收盘成交 = native 语义）。
许可证注记：backtrader 为 GPLv3——内部研究用途、不改其源码、以依赖方式引用。

环境：conda finhack env（py3.12，backtrader 1.9.78）。
"""
from __future__ import annotations

import importlib.util
import os
import sys
import traceback


class BacktraderTrader:
    """与 BacktestTrader/NautilusTrader/RqalphaTrader/VeighnaTrader 同构入口。"""

    def __init__(self, args):
        self.args = args
        self.result = None

    def run(self):
        try:
            from finhack.trader.vendor_common.base import VendorContext
            from finhack.trader.backtrader.host import BacktraderHost

            ctx = VendorContext.from_args(self.args, vendor='backtrader')
            base_dir = ctx.project_path
            print(f"[bt-trader] ctx: {ctx.market} {ctx.start_time}~{ctx.end_time} "
                  f"freq={ctx.freq} strategy={ctx.strategy_name} cash={ctx.cash}", flush=True)

            host = BacktraderHost()
            host.setup(ctx)

            strategy_path = os.path.join(base_dir, 'strategies', ctx.market, f"{ctx.strategy_name}.py")
            if not os.path.exists(strategy_path):
                raise FileNotFoundError(f"策略文件不存在: {strategy_path}")
            # 策略文件内的包内绝对导入（from strategies.universe_utils import ...）
            # 需 project_path 在 sys.path——单文件 spec 加载无包上下文（cn_fund_test 实测）
            if base_dir not in sys.path:
                sys.path.insert(0, base_dir)
            spec = importlib.util.spec_from_file_location('strategy', strategy_path)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            strat_cls = getattr(mod, '__strategy__', None)
            if strat_cls is None:
                for n in dir(mod):
                    if n.endswith('Strategy') and n != 'Strategy':
                        strat_cls = getattr(mod, n)
                        break
            if strat_cls is None:
                raise RuntimeError(f"策略模块无 __strategy__ 导出: {strategy_path}")

            probe = strat_cls(config={})
            universe = getattr(probe, 'universe', None)
            if not universe:
                # 【dry-run universe 探测】很多策略在 initialize() 里才设置股票池
                # （__init__ 时为空），如 cn_stock_1d_realistic——只看 __init__ 会
                # 回退数据前 10 只，与策略实际池错位 → 下单"标的未注册 data feed"。
                # 用临时策略实例跑一次 initialize 提取池（副作用：宿主 API 绑定与
                # run_daily 注册——探测后还原 _daily_tasks，正式跑用全新实例）。
                try:
                    from finhack.trader.vendor_common.base import bind_strategy_apis
                    probe2 = strat_cls(config={})
                    bind_strategy_apis(host, probe2, strict=False)
                    _saved_tasks = list(getattr(host, '_daily_tasks', []))
                    probe2.initialize(host._fh_context())
                    universe = getattr(probe2, 'universe', None) or universe
                    host._daily_tasks = _saved_tasks   # 还原（丢弃探测期的任务注册）
                    print(f"[bt-trader] dry-run initialize 探测 universe({len(universe) if universe else 0})", flush=True)
                except Exception as e:
                    print(f"[bt-trader] universe 探测失败（回退默认）: {type(e).__name__}: {e}", flush=True)
            if not universe:
                host._ensure_klines(None)
                universe = host._stock_universe(limit=10)
            print(f"[bt-trader] universe({len(universe)}): {universe[:10]}", flush=True)
            host._ensure_klines(universe)
            host.load_strategy(strat_cls, strategy_config=getattr(probe, 'config', {}) or {})

            res = self._build_and_run(ctx, host, universe)
            self.result = res

            out_dir = os.path.join(base_dir, 'backtest', 'backtrader_results')
            prefix = res.save(out_dir, name=f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")
            print(f"[bt-trader] 结果落盘: {prefix}__*", flush=True)
            s = res.summary or {}
            print(f"[VERIFY-backtrader] total_return={s.get('total_return')}% "
                  f"final_equity={s.get('final_equity')} orders_submitted={s.get('orders_submitted')} "
                  f"fills={0 if res.trades_df is None else len(res.trades_df)} "
                  f"equity_points={0 if res.equity_df is None else len(res.equity_df)}", flush=True)
            return res
        except Exception:
            traceback.print_exc()
            raise

    # ------------------------------------------------------------------

    def _build_and_run(self, ctx, host, universe):
        import pandas as pd
        import backtrader as bt

        class FinhackBridge(bt.Strategy):
            """next → host 任务补放；notify_order → host 成交捕获。"""
            params = (('host', None),)

            def __init__(self):
                self.host = self.params.host
                self.host._bridge = self   # run 期间 host 下单/查询需立即可用

            def start(self):
                # finhack initialize：注册 run_daily/set_benchmark（current_dt 此时
                # 尚无意义，任务在 next() 里按 bar 时间触发）
                st = self.host._strategy_impl
                if st is not None and hasattr(st, 'initialize'):
                    st.initialize(self.host._fh_context())

            def next(self):
                dt = bt.num2date(self.datas[0].datetime[0]).replace(tzinfo=None)
                self.host.on_bt_next(dt)

            def notify_order(self, order):
                self.host.on_bt_notify_order(order)

        cerebro = bt.Cerebro(stdstats=False)
        cerebro.broker.setcash(float(ctx.cash))
        cerebro.broker.setcommission(commission=0.0)  # v1 零费（费用语义进白名单）
        cerebro.broker.set_coc(True)                  # cheat-on-close：当根收盘成交（native 同语义）

        kl = host._klines
        names = getattr(kl.index, 'names', None) or []
        for code in universe:
            sym_df = kl.xs(code, level='code') if 'code' in names else kl
            win = sym_df[(sym_df.index >= pd.Timestamp(ctx.start_time)) &
                         (sym_df.index <= pd.Timestamp(ctx.end_time) + pd.Timedelta(days=1))]
            if win.empty:
                continue
            win = win.copy()
            win.index = pd.DatetimeIndex(win.index).tz_localize(None)
            for col, default in (('volume', 0.0), ('open_interest', 0.0)):
                if col not in win.columns:
                    win[col] = default
            data = bt.feeds.PandasData(dataname=win, name=code,
                                       fromdate=pd.Timestamp(ctx.start_time),
                                       todate=pd.Timestamp(ctx.end_time) + pd.Timedelta(days=1))
            cerebro.adddata(data, name=code)

        # adddata 后 cerebro.datas 追加序 = universe 序
        for code, d in zip(universe, cerebro.datas):
            host._data_map[code] = d

        cerebro.addstrategy(FinhackBridge, host=host)
        cerebro.run(runonce=False, preload=False)

        print("[bt-trader] cerebro.run 完成", flush=True)
        return host.build_result()
