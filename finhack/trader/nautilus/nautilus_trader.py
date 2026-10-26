# -*- coding: utf-8 -*-
"""
NautilusTrader：finhack trader 的 nautilus vendor 入口。

CLI（与 native 同型，BaseLoader 自动路由）：
  finhack trader run --vendor=nautilus --project_path=<demo_project> \\
    market=cn_stock start_time=2023-01-01 end_time=2023-06-30 freq=1d \\
    strategy=ma_cross cash=1000000 account_type=stock

流程：VendorContext → DataCenter 预加载 → 策略加载绑定 → nautilus 装配
（venue/instrument/bars/bridge）→ engine.run → VendorResult 落盘 + [VERIFY- 摘要。
"""
from __future__ import annotations

import importlib.util
import os
import sys
import traceback
from datetime import datetime, timedelta


class NautilusTrader:
    """与 BacktestTrader/DefaultTrader 同构的 vendor 入口（__init__(args) + run()）。"""

    def __init__(self, args):
        self.args = args
        self.result = None

    # ------------------------------------------------------------------

    def run(self):
        try:
            from finhack.trader.vendor_common.base import VendorContext
            from finhack.trader.nautilus.host import NautilusHost

            ctx = VendorContext.from_args(self.args, vendor='nautilus')
            base_dir = ctx.project_path
            print(f"[nautilus-trader] ctx: {ctx.market} {ctx.start_time}~{ctx.end_time} "
                  f"freq={ctx.freq} strategy={ctx.strategy_name} cash={ctx.cash}", flush=True)

            # 1) 宿主 + 数据（finhack DataCenter 单源）
            host = NautilusHost()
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
                # 兜底：模块内第一个以 Strategy 结尾的类
                for n in dir(mod):
                    if n.endswith('Strategy') and n != 'Strategy':
                        strat_cls = getattr(mod, n)
                        break
            if strat_cls is None:
                raise RuntimeError(f"策略模块无 __strategy__ 导出: {strategy_path}")

            # 3) universe 圈定（v1：策略实例属性优先，否则全市场截断）
            probe = strat_cls(config={})
            universe = getattr(probe, 'universe', None)
            if not universe:
                host._ensure_klines(None)
                universe = host._stock_universe(limit=10)
            print(f"[nautilus-trader] universe({len(universe)}): {universe[:10]}", flush=True)

            # 数据按 universe 加载（惰性：DataCenter 优先，parquet 直读兜底）
            host._ensure_klines(universe)

            host.load_strategy(strat_cls, strategy_config=getattr(probe, 'config', {}) or {})

            # 4) nautilus 装配
            res = self._build_and_run(ctx, host, universe)
            self.result = res

            # 5) 落盘 + 摘要（对账器直接消费 parquet/json）
            out_dir = os.path.join(base_dir, 'backtest', 'nautilus_results')
            prefix = res.save(out_dir, name=f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")
            print(f"[nautilus-trader] 结果落盘: {prefix}__*", flush=True)

            s = res.summary or {}
            print(f"[VERIFY-nautilus] total_return={s.get('total_return')}% "
                  f"final_equity={s.get('final_equity')} orders_submitted={s.get('orders_submitted')} "
                  f"fills={0 if res.trades_df is None else len(res.trades_df)} "
                  f"equity_points={0 if res.equity_df is None else len(res.equity_df)}", flush=True)
            # 诊断打点（对账初期保留）：终态信号/任务注册
            st = host._strategy_impl
            print(f"[diag] daily_tasks={[(t['time'], t['func'].__name__) for t in host._daily_tasks]}", flush=True)
            print(f"[diag] final_signals={getattr(st, '_signals', None)}", flush=True)
            print(f"[diag] current_dt={host._current_dt}", flush=True)
            return res
        except Exception:
            traceback.print_exc()
            raise

    # ------------------------------------------------------------------

    def _build_and_run(self, ctx, host, universe):
        """装配 nautilus BacktestEngine 并驱动（v2.0.0rc8 API，与调研源码同版）。"""
        import pandas as pd
        # v2：核心类型从 nautilus_trader.model 顶层导入
        from nautilus_trader.backtest import BacktestEngine
        from nautilus_trader.config import BacktestEngineConfig
        from nautilus_trader.execution import MakerTakerFeeModel
        from nautilus_trader.model import (
            AccountType, Bar, BarType, Currency, CurrencyPair, Equity, InstrumentId,
            Money, OmsType, Price, Quantity, Symbol, Venue, TraderId,
        )

        venue_name = host._venue_name
        venue = Venue(venue_name)
        # crypto 系市场：小数数量（0.01 BTC）——Equity 固定整数股，会把 0.01
        # 规约成 0 静默不成交（BTCUSDT 实测）；CurrencyPair 带 size_precision=8。
        # 计价随之切 USDT（相对收益 gap_bp 对账不受计价币影响）。
        is_crypto = any('USDT' in str(s) for s in universe) or \
            getattr(ctx, 'market', '') in ('global_cryptospot', 'global_cryptoswap')
        currency = Currency.from_str('USDT' if is_crypto else 'CNY')

        engine = BacktestEngine(config=BacktestEngineConfig(
            trader_id=TraderId("FINHACK-001"),
        ))
        host._engine = engine
        host._quote_currency = currency

        engine.add_venue(
            venue=venue,
            oms_type=OmsType.NETTING,
            # 多币现货（CurrencyPair）要求 MARGIN 账户（CASH 仅单币）；
            # 非加密市场保持 CASH 语义不变
            account_type=AccountType.MARGIN if is_crypto else AccountType.CASH,
            starting_balances=[Money(ctx.cash, currency)],
            base_currency=currency,
            # v2 要求显式 fee_model：v1 对账先零费（费用语义差异进白名单，后续与 native 费率参数对齐）
            fee_model=MakerTakerFeeModel(maker_rate=0.0, taker_rate=0.0),
        )

        # ---- instrument + bars（从 host 预加载 klines 生成，数据单源） ----
        kl = host._klines
        sym_col = None
        if 'code' in (getattr(kl.index, 'names', None) or []):
            sym_col = ('code', 1)
        elif 'code' in kl.columns:
            pass

        bar_types = []
        for sym in universe:
            instrument_id = InstrumentId(Symbol(sym), venue)
            host._instrument_ids[sym] = instrument_id
            if is_crypto:
                # BTCUSDT → base BTC / quote USDT（尾部 USDT/USD/BTC 依次剥离）
                s = str(sym)
                quote = next((q for q in ('USDT', 'USDC', 'USD') if s.endswith(q)), 'USDT')
                base = s[:-len(quote)] or s
                instr = CurrencyPair(
                    instrument_id=instrument_id,
                    raw_symbol=Symbol(sym),
                    base_currency=Currency.from_str(base),
                    quote_currency=Currency.from_str(quote),
                    price_precision=2,
                    size_precision=8,
                    price_increment=Price(0.01, 2),
                    size_increment=Quantity(1e-8, 8),
                    ts_event=0,
                    ts_init=0,
                )
            else:
                instr = Equity(
                    instrument_id=instrument_id,
                    raw_symbol=Symbol(sym),
                    currency=currency,
                    price_precision=2,
                    price_increment=Price(0.01, 2),
                    ts_event=0,
                    ts_init=0,
                )
            engine.add_instrument(instr)

            bt = BarType.from_str(f"{instrument_id}-1-DAY-LAST-EXTERNAL")
            bar_types.append(bt)

            # bar 灌入仅限回测窗口（暖机历史只供信号计算，不进撮合流）
            df = host._kline_view([sym], ctx.start_time, None)
            if df.empty:
                continue
            bars = self._df_to_bars(df, bt, vol_precision=8 if is_crypto else 0)
            engine.add_data(bars)

        # ---- bridge strategy ----
        from finhack.trader.nautilus.bridge import FinhackBridgeStrategy
        bridge = FinhackBridgeStrategy(host, bar_types)
        host._bridge = bridge
        engine.add_strategy(bridge)

        engine.run()
        print("[nautilus-trader] engine.run() 完成", flush=True)
        return host.build_result()

    def _df_to_bars(self, df, bar_type, vol_precision: int = 0):
        """finhack klines（time 索引，OHLCV 列）→ nautilus Bar 列表。

        时间戳语义：日线 bar 的 ts_event = 当日 15:00（收盘时刻）→ epoch ns。
        vol_precision：须与 instrument size_precision 一致——crypto=8 时
        volume 用 0 精度会被 matching engine 跳过（Invalid bar volume
        precision，BTCUSDT 实测 → No market → 全部拒单）。
        """
        from nautilus_trader.model import Bar, Price, Quantity

        tidx = df.index.get_level_values('time') if 'time' in (getattr(df.index, 'names', None) or []) else df.index
        rows = []
        for i, ts in enumerate(tidx):
            d = pd_ts_date = ts.date() if hasattr(ts, 'date') else ts
            from datetime import datetime as _dt
            close_dt = _dt(d.year, d.month, d.day, 15, 0, 0)
            ns = int(close_dt.timestamp() * 1_000_000_000)
            r = df.iloc[i]
            rows.append(Bar(
                bar_type,
                Price(float(r['open']), 2),
                Price(float(r['high']), 2),
                Price(float(r['low']), 2),
                Price(float(r['close']), 2),
                Quantity(float(r.get('volume', 0) or 0), vol_precision),
                ns, ns,
            ))
        return rows
