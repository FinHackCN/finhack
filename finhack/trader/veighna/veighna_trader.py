# -*- coding: utf-8 -*-
"""
VeighnaTrader：finhack trader 的 veighna vendor 入口（vendor #3，镜像前两者）。

CLI（BaseLoader 自动路由）：
  finhack trader run --vendor=veighna --project_path=<demo_project> \\
    market=cn_stock start_time=2024-03-01 end_time=2024-06-30 freq=1d \\
    strategy=ma_cross cash=1000000 account_type=stock

引擎：vnpy_portfoliostrategy.BacktestingEngine（多标的组合回测）。
- 数据：finhack parquet → BarData 注入 engine.history_data（无数据库）
- 撮合：限价单 D 收盘价提交 → D+1 cross（末根 bar 的单永不成交 → 追加一根
  合成 bar（复制末日收盘）让末日订单结算，meta 记录）
- 暖机：引擎 days 参数只用于回放起点定位；finhack 策略的历史需求由
  host._kline_view 直接满足，故 days=0 从窗口首日交易（与 native 对齐）。

环境：conda finhack env（py3.12，vnpy 4.5.0 + vnpy_portfoliostrategy）。
"""
from __future__ import annotations

import importlib.util
import os
import traceback
from datetime import datetime, timedelta


class VeighnaTrader:
    """与 BacktestTrader/NautilusTrader/RqalphaTrader 同构的 vendor 入口。"""

    def __init__(self, args):
        self.args = args
        self.result = None

    def run(self):
        try:
            from finhack.trader.vendor_common.base import VendorContext
            from finhack.trader.veighna.host import VeighnaHost, to_vt_symbol

            ctx = VendorContext.from_args(self.args, vendor='veighna')
            base_dir = ctx.project_path
            print(f"[veighna-trader] ctx: {ctx.market} {ctx.start_time}~{ctx.end_time} "
                  f"freq={ctx.freq} strategy={ctx.strategy_name} cash={ctx.cash}", flush=True)

            # 1) 宿主 + 数据
            host = VeighnaHost()
            host.setup(ctx)

            # 2) 策略加载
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

            probe = strat_cls(config={})
            universe = getattr(probe, 'universe', None)
            if not universe:
                host._ensure_klines(None)
                universe = host._stock_universe(limit=10)
            print(f"[veighna-trader] universe({len(universe)}): {universe[:10]}", flush=True)
            host._ensure_klines(universe)
            host.load_strategy(strat_cls, strategy_config=getattr(probe, 'config', {}) or {})

            # 3) 引擎装配 + 驱动
            res = self._build_and_run(ctx, host, universe)
            self.result = res

            # 4) 落盘 + 摘要
            out_dir = os.path.join(base_dir, 'backtest', 'veighna_results')
            prefix = res.save(out_dir, name=f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")
            print(f"[veighna-trader] 结果落盘: {prefix}__*", flush=True)
            s = res.summary or {}
            print(f"[VERIFY-veighna] total_return={s.get('total_return')}% "
                  f"final_equity={s.get('final_equity')} orders_submitted={s.get('orders_submitted')} "
                  f"fills={0 if res.trades_df is None else len(res.trades_df)} "
                  f"equity_points={0 if res.equity_df is None else len(res.equity_df)}", flush=True)
            return res
        except Exception:
            traceback.print_exc()
            raise

    # ------------------------------------------------------------------

    def _fee_schedule(self) -> dict:
        """finhack 费率表（与内置引擎 _apply_market_defaults 同一条优先级链：CLI 显式 > cn 系 conf > 市场默认，
        含 adapter 规则表的监管费键）。【2026-12-20 用户裁决「六个宿主费率同源」】"""
        from finhack.library.market_context import _REGULATORY_FEE_KEYS, resolve_market_fees
        a = self.args
        eff = resolve_market_fees(getattr(a, 'market', None) or 'cn_stock',
                                  getattr(a, '_cmdline_args', {}) or {},
                                  vars(a) if hasattr(a, '__dict__') else {})

        cmd = getattr(a, '_cmdline_args', {}) or {}

        def _v(key, default):
            if key in eff:
                return float(eff[key])
            if cmd.get(key) is not None:          # CLI 显式（core.py 把裸 key=value 记进 args._cmdline_args）
                return float(cmd[key])
            return float(getattr(a, key, default) or 0.0)

        fees = {'open_commission': _v('open_commission', 0.0003),
                'close_commission': _v('close_commission', 0.0003),
                'close_tax': _v('close_tax', 0.001), 'open_tax': _v('open_tax', 0.0),
                'min_commission': _v('min_commission', 5.0)}
        for k in _REGULATORY_FEE_KEYS:
            if k in eff:
                fees[k] = float(eff[k])
        return fees

    def _build_and_run(self, ctx, host, universe):
        import pandas as pd
        from vnpy.trader.object import BarData
        from vnpy.trader.constant import Exchange, Interval
        from vnpy_portfoliostrategy import StrategyTemplate
        from vnpy_portfoliostrategy.backtesting import BacktestingEngine
        from finhack.trader.veighna.host import to_vt_symbol

        engine = BacktestingEngine()
        host._engine = engine
        # 【2026-12-20 用户裁决「六个宿主费率同源」】veighna 引擎只支持「成交额×单一费率」（rates 置 0），
        # 逐笔费用（佣金含最低 + 印花税 + 监管费）由宿主影子账本按 finhack 费率表计算：见 host._trade_fee。
        host._fh_fees = self._fee_schedule()
        self._fees_used = host._fh_fees

        vt_symbols = [to_vt_symbol(c) for c in universe]

        def _exch(vt: str):
            return Exchange.SSE if vt.endswith('.SSE') else Exchange.SZSE

        # ---- 数据注入：仅回测窗口（暖机历史由 host._kline_view 供策略查询）----
        kl = host._klines
        names = getattr(kl.index, 'names', None) or []
        win = kl.reset_index()
        win = win[(win['time'] >= pd.Timestamp(ctx.start_time)) &
                  (win['time'] <= pd.Timestamp(ctx.end_time) + pd.Timedelta(days=1))]
        last_day, last_close = None, {}
        for _, row in win.iterrows():
            dt = pd.Timestamp(row['time']).to_pydatetime().replace(hour=15, minute=0, second=0)
            vt = to_vt_symbol(row['code'])
            bar = BarData(
                symbol=vt.split('.')[0], exchange=_exch(vt), datetime=dt,
                open_price=float(row['open']), high_price=float(row['high']),
                low_price=float(row['low']), close_price=float(row['close']),
                volume=float(row.get('volume', 0) or 0),
                turnover=float(row.get('amount', 0) or 0),
                open_interest=0.0, gateway_name='FINHACK',
            )
            engine.history_data[(dt, vt)] = bar
            engine.dts.add(dt)
            last_day, last_close[vt] = dt, float(row['close'])

        # 末日合成 bar：末根提交的订单永不 cross——复制末日收盘再补一根
        if last_day is not None:
            synth = last_day + timedelta(days=1)
            while synth.weekday() >= 5:
                synth += timedelta(days=1)
            for vt in vt_symbols:
                px = last_close.get(vt)
                if px is None:
                    continue
                old = engine.history_data[(last_day, vt)]
                engine.history_data[(synth, vt)] = BarData(
                    symbol=old.symbol, exchange=old.exchange, datetime=synth,
                    open_price=px, high_price=px, low_price=px, close_price=px,
                    volume=old.volume, turnover=old.turnover,
                    open_interest=0.0, gateway_name='FINHACK',
                )
            engine.dts.add(synth)

        # ---- bridge 策略 ----
        class FinhackBridge(StrategyTemplate):
            """on_bars → VeighnaHost（trading=False 为引擎暖机期，不触发任务）。"""

            def on_init(self):
                st = host._strategy_impl
                if st is not None and hasattr(st, 'initialize'):
                    host._current_dt = engine.start
                    st.initialize(host._fh_context())

            def on_start(self):
                pass

            def on_bars(self, bars: dict):
                host.on_bridge_bars(engine.datetime, self.trading)

        engine.set_parameters(
            vt_symbols=vt_symbols,
            interval=Interval.DAILY,
            start=pd.Timestamp(ctx.start_time).to_pydatetime(),
            end=(pd.Timestamp(ctx.end_time) + pd.Timedelta(days=1)).to_pydatetime(),
            rates={vt: 0.0 for vt in vt_symbols},
            slippages={vt: 0.0 for vt in vt_symbols},
            sizes={vt: 1.0 for vt in vt_symbols},
            priceticks={vt: 0.01 for vt in vt_symbols},
            capital=ctx.cash,
            annual_days=252,
        )
        engine.days = 0   # 从首日交易（历史需求由 host 侧数据满足；非 set_parameters 参数）
        engine.add_strategy(FinhackBridge, {})
        host._bridge = engine.strategy

        engine.run_backtesting()
        print("[veighna-trader] run_backtesting 完成", flush=True)
        return host.build_result()
