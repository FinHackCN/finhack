# -*- coding: utf-8 -*-
"""
RqalphaTrader：finhack trader 的 rqalpha vendor 入口（镜像 NautilusTrader）。

CLI（BaseLoader 自动路由）：
  finhack trader run --vendor=rqalpha --project_path=<demo_project> \\
    market=cn_stock start_time=2024-03-01 end_time=2024-06-30 freq=1d \\
    strategy=ma_cross cash=1000000 account_type=stock

流程：VendorContext → klines 预加载（DataCenter/parquet 单源）→ 策略加载绑定
→ FinhackRqDataSource 注入（monkeypatch rqalpha.main.BaseDataSource）→
main.run(config, user_funcs=宿主桥) → VendorResult 落盘 + [VERIFY- 摘要。

环境：conda finhack env（py3.12，rqalpha 6.4.2）。
"""
from __future__ import annotations

import importlib.util
import os
import traceback


class RqalphaTrader:
    """与 BacktestTrader/NautilusTrader 同构的 vendor 入口（__init__(args) + run()）。"""

    def __init__(self, args):
        self.args = args
        self.result = None

    def run(self):
        try:
            from finhack.trader.vendor_common.base import VendorContext
            from finhack.trader.rqalpha.host import RqalphaHost

            ctx = VendorContext.from_args(self.args, vendor='rqalpha')
            base_dir = ctx.project_path
            print(f"[rqalpha-trader] ctx: {ctx.market} {ctx.start_time}~{ctx.end_time} "
                  f"freq={ctx.freq} strategy={ctx.strategy_name} cash={ctx.cash}", flush=True)

            # 1) 宿主 + 数据（finhack 单源）
            host = RqalphaHost()
            host.setup(ctx)

            # 2) 策略加载（与 BacktestTrader L444-577 同型）
            strategy_path = os.path.join(base_dir, 'strategies', ctx.market, f"{ctx.strategy_name}.py")
            if not os.path.exists(strategy_path):
                raise FileNotFoundError(f"策略文件不存在: {strategy_path}")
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

            # 3) universe 圈定（策略实例属性优先）
            probe = strat_cls(config={})
            universe = getattr(probe, 'universe', None)
            if not universe:
                host._ensure_klines(None)
                universe = host._stock_universe(limit=10)
            print(f"[rqalpha-trader] universe({len(universe)}): {universe[:10]}", flush=True)
            host._ensure_klines(universe)

            host.load_strategy(strat_cls, strategy_config=getattr(probe, 'config', {}) or {})

            # 4) rqalpha 装配 + 驱动
            res = self._build_and_run(ctx, host)
            self.result = res

            # 5) 落盘 + 摘要
            out_dir = os.path.join(base_dir, 'backtest', 'rqalpha_results')
            prefix = res.save(out_dir, name=f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")
            print(f"[rqalpha-trader] 结果落盘: {prefix}__*", flush=True)

            s = res.summary or {}
            print(f"[VERIFY-rqalpha] total_return={s.get('total_return')}% "
                  f"final_equity={s.get('final_equity')} orders_submitted={s.get('orders_submitted')} "
                  f"fills={0 if res.trades_df is None else len(res.trades_df)} "
                  f"equity_points={0 if res.equity_df is None else len(res.equity_df)}", flush=True)
            st = host._strategy_impl
            print(f"[diag] daily_tasks={[(t['time'], t['func'].__name__) for t in host._daily_tasks]}", flush=True)
            print(f"[diag] final_signals={getattr(st, '_signals', None)}", flush=True)
            print(f"[diag] current_dt={host._current_dt}", flush=True)
            return res
        except Exception:
            traceback.print_exc()
            raise

    # ------------------------------------------------------------------

    def _build_and_run(self, ctx, host):
        """装配 rqalpha main.run（数据源注入 + user_funcs 桥）。"""
        import rqalpha.main as rq_main
        from finhack.trader.rqalpha.data_source import (
            build_data_source, ensure_skeleton_bundle,
        )

        skeleton = ensure_skeleton_bundle()
        ds = build_data_source(host._klines, skeleton,
                               index_df=host._ensure_index_klines())

        orig_factory = rq_main.BaseDataSource

        def _factory(base_config, market=None):
            return ds

        rq_main.BaseDataSource = _factory
        try:
            from rqalpha.utils.config import parse_config
            from rqalpha.utils.functools import clear_all_cached_functions
            clear_all_cached_functions()
            config = parse_config(self._config(ctx), source_code=None)
            results = rq_main.run(config, source_code=None,
                                  user_funcs=host.rq_user_funcs())
        finally:
            rq_main.BaseDataSource = orig_factory
        return host.build_result(results or {})

    def _config(self, ctx) -> dict:
        return {
            'base': {
                'start_date': ctx.start_time,
                'end_date': ctx.end_time,
                'frequency': '1d',
                'accounts': {'STOCK': ctx.cash},
                # v1 对账先零费（与 nautilus vendor 同策略；费用语义差异进白名单）
                'commission_multiplier': 0,
            },
            'mod': {
                # record=True 才会生成 results['trades'/'orders'/...]（默认关）
                'sys_analyser': {'enabled': True, 'record': True, 'plot': False,
                                 'output_file': None,
                                 # rqrisk 需 benchmark 与策略日收益等长（None 会断言炸）
                                 'benchmark': '000300.XSHG'},
                'sys_simulation': {
                    'enabled': True,
                    'matching_type': 'current_bar',
                    'volume_limit': False,
                },
                'sys_risk': {'enabled': True},
            },
        }
