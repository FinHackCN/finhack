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
            from finhack.trader.vendor_common.base import (
                VendorContext, strategy_config_from_args, code_list,
            )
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

            # 【v26 B190】策略配置与内置引擎同一函数（params 的 JSON 打底 + 命令行 key=value 覆盖），只建一个实例。
            # 原来 getattr(probe, 'config', {}) 恒为空字典（实例不存 config），宿主再建第二个实例去跑：
            # 命令行的 universe= / max_positions= 到不了策略。
            strategy_config = strategy_config_from_args(self.args)
            probe = strat_cls(config=strategy_config)
            universe = code_list(getattr(probe, 'universe', None)) or code_list(ctx.universe)
            if not universe:
                # 【dry-run universe 探测】很多策略在 initialize() 里才设置股票池
                # （__init__ 时为空），如 cn_stock_1d_realistic——只看 __init__ 会
                # 回退数据前 10 只，与策略实际池错位 → 下单"标的未注册 data feed"。
                # 用临时策略实例跑一次 initialize 提取池（副作用：宿主 API 绑定与
                # run_daily 注册——探测后还原 _daily_tasks，正式跑用全新实例）。
                try:
                    from finhack.trader.vendor_common.base import bind_strategy_apis
                    probe2 = strat_cls(config=strategy_config)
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
            host.load_strategy(strat_cls, strategy_config=strategy_config, instance=probe)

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

    def _fees(self) -> dict:
        """【v26】费率与内置引擎同一来源、同一默认值：args.conf [trader] + 命令行覆盖
        （open_commission / close_commission 默认 0.0003，close_tax 默认 0.001，min_commission 默认 5）。
        backtrader 买卖佣金是同一个率，开平费率不同时取较大的那个；买入印花税（open_tax）与滑点（slip）不生效，
        对账时算已知差异。
        【F13 2026-12-20】没被 CLI / cn 系 conf 接管的费率键取 MARKET_CONFIG 的市场默认（与内置引擎
        _apply_market_defaults 同一条优先级链），并带上 adapter 规则表的监管费键——此前只读 args、拿不到
        就落 A 股默认（万 3 / 最低 5 / 印花 0.1%），us/hk 下与内置引擎不同源。"""
        from finhack.library.market_context import _REGULATORY_FEE_KEYS, resolve_market_fees
        a = self.args
        eff = resolve_market_fees(getattr(a, 'market', None) or 'cn_stock',
                                  getattr(a, '_cmdline_args', {}) or {},
                                  vars(a) if hasattr(a, '__dict__') else {})

        def _g(key, default):
            try:
                return float(getattr(a, key, default) or 0)
            except (TypeError, ValueError):
                return float(default)

        def _v(key, default):
            return float(eff[key]) if key in eff else _g(key, default)

        f = {'commission': max(_v('open_commission', 0.0003), _v('close_commission', 0.0003)),
             'stamp_tax': _v('close_tax', 0.001),
             'min_commission': _v('min_commission', 5.0),
             'open_tax': _v('open_tax', 0.0), 'slip': _g('slip', 0.0)}
        f.update({k: float(eff[k]) for k in _REGULATORY_FEE_KEYS if k in eff})
        return f

    def _commission_info(self, bt):
        """费用：双边佣金 max(成交额 × 佣金率, 最低佣金)、卖出另收印花税，再加 adapter 规则表的监管费
        （与内置引擎 TradeCenter._calculate_regulatory_fees 同一实现）。"""
        from finhack.library.market_context import calculate_regulatory_fees
        f = self._fees()

        class _StockCommInfo(bt.CommInfoBase):
            params = (('stocklike', True), ('percabs', True), ('comm', f['commission']),
                      ('stamp_tax', f['stamp_tax']), ('min_commission', f['min_commission']))

            def _getcommission(self, size, price, pseudoexec):
                notional = abs(size) * price
                comm = max(notional * self.p.comm, self.p.min_commission) if self.p.comm > 0 else 0.0
                if size < 0 and self.p.stamp_tax:
                    comm += notional * self.p.stamp_tax
                comm += calculate_regulatory_fees(notional, size > 0, f)
                return comm
        return _StockCommInfo()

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
        host._fees_used = self._fees()                 # 【v26】费率与内置引擎同一来源、同一默认值；口径记进结果 meta
        cerebro.broker.addcommissioninfo(self._commission_info(bt))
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
        host.on_bt_run_finished()

        print("[bt-trader] cerebro.run 完成", flush=True)
        return host.build_result()
