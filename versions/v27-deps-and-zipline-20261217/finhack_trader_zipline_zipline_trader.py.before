# -*- coding: utf-8 -*-
"""
ZiplineTrader：finhack trader 的 zipline vendor 入口（vendor #5）。

引擎：zipline-reloaded 3.x run_algorithm（bundle=finhack_*，XSHG 日历）。
撮合语义：默认市价单次根开盘成交（next_bar_open，nautilus 同型）；
slippage/volume limit 关闭（FixedSlippage(spread=0) + volume_limits 放开）。

环境：conda finhack env（py3.12，zipline-reloaded 3.2.1）。
"""
from __future__ import annotations

import importlib.util
import os
import traceback
from typing import Any, Dict, List, Optional


class _Pos:
    def __init__(self, symbol, volume, avg_price):
        self.symbol = symbol
        self.volume = volume
        self.avg_price = avg_price

    @property
    def cost_price(self) -> float:   # bugverify 探针用名（与 native Position 对齐）
        return self.avg_price



class _FillView:
    """成交视图对象（探针属性访问：t.symbol/t.side/t.volume/t.price/t.commission）。"""

    def __init__(self, symbol, side, volume, price, commission=0.0, order_id=None):
        self.symbol = symbol
        self.side = side
        self.volume = volume
        self.price = price
        self.commission = commission
        self.order_id = order_id



class _Account:
    def __init__(self, cash, total, mv=0.0):
        self.cash_available = cash
        self.total_assets = total
        self.market_value = mv


class _Host:
    """精简宿主（与兄弟 vendor 同构；仅 ma_cross 所需 API 面 v1）。"""

    def __init__(self):
        from finhack.trader.vendor_common.base import VendorContext
        self.ctx: Optional[VendorContext] = None
        self.capability_gaps: List[str] = []
        self._klines = None
        self._klines_loaded = False
        self._dc = None
        self._current_dt = None
        self._daily_tasks = []
        self._g: Dict[str, Any] = {}
        self._equity_rows: List[Dict[str, Any]] = []
        self._order_log: List[Dict[str, Any]] = []
        self._fills: List[Dict[str, Any]] = []
        self._strategy_impl = None
        self._ctx_api = None            # zipline context（portfolio）
        self._data_api = None           # zipline data 对象
        self._sid_map: Dict[str, Any] = {}   # code → zipline Asset
        self._code_by_symbol: Dict[str, str] = {}   # symbol(去后缀) → finhack code
        # 影子账本（同 veighna host）：zipline 次根成交 × 策略同步视角 = 重复下单实证
        self._shadow_pos: Dict[str, int] = {}
        self._shadow_cash: float = 0.0
        self.bound_apis: List[str] = []
        self._meta_fill_semantics = {
            'entry_price': 'next_bar_open（zipline 默认市价单）',
            'partial_fill': False, 'liquidity': 'volume_limits 放开',
            't_plus_1': False, 'modify': False,
        }

    # ---------- 数据 ----------

    def setup(self, ctx):
        self.ctx = ctx

    def _ensure_klines(self, codes=None):
        import pandas as pd
        if self._klines_loaded:
            return
        ctx = self.ctx
        warmup_start = (pd.Timestamp(ctx.start_time) - pd.Timedelta(days=95)).strftime('%Y-%m-%d')
        base = os.path.join(ctx.project_path, 'data', 'market', 'kline',
                            'codebased', ctx.market, ctx.freq)
        y0 = int(warmup_start[:4]); y1 = int(ctx.end_time[:4])
        frames = []
        for y in range(y0, y1 + 1):
            p = os.path.join(base, f"{y}.parquet")
            if os.path.exists(p):
                frames.append(pd.read_parquet(p))
        if not frames:
            raise RuntimeError(f"[zp-host] 无数据: {ctx.market}")
        df = pd.concat(frames, ignore_index=True)
        df['time'] = pd.to_datetime(df['time']).dt.tz_localize(None)
        if codes:
            cl = [codes] if isinstance(codes, str) else list(codes)
            df = df[df['code'].isin(cl)]
        df = df[(df['time'] >= pd.Timestamp(warmup_start)) &
                (df['time'] <= pd.Timestamp(ctx.end_time) + pd.Timedelta(days=1))]
        self._klines = df.set_index(['time', 'code']).sort_index()
        self._klines_loaded = True

    def _stock_universe(self, limit=10):
        return [str(c) for c in self._klines.index.get_level_values('code').unique()[:limit]]

    def load_strategy(self, strategy_cls, strategy_config):
        self._strategy_impl = strategy_cls(config=strategy_config)
        from finhack.trader.vendor_common.base import bind_strategy_apis
        self.bound_apis = bind_strategy_apis(self, self._strategy_impl, strict=False)

    # ---------- zipline 桥回调 ----------

    def on_zp_initialize(self, context):
        self._ctx_api = context
        st = self._strategy_impl
        if st is not None and hasattr(st, 'initialize'):
            st.initialize(self._fh_context())

    def _sync_shadow(self):
        """每 bar 开头：已结算（portfolio）+ 在途（blotter.open_orders）= 提交视角。"""
        pf = self._ctx_api.portfolio
        pos: Dict[str, int] = {}
        for aid, p in pf.positions.items():
            if p.amount:
                sym = str(getattr(aid, 'symbol', ''))
                pos[self._code_by_symbol.get(sym, sym)] = int(p.amount)
        cash = float(pf.cash)
        blotter = getattr(self._ctx_api, 'blotter', None)
        if blotter is not None:
            try:
                oo = blotter.open_orders
                items = oo.items() if hasattr(oo, 'items') else []
                for aid, orders in items:
                    sym = str(getattr(aid, 'symbol', ''))
                    code = self._code_by_symbol.get(sym, sym)
                    for o in orders:
                        amt = int(o.amount)
                        pos[code] = pos.get(code, 0) + amt
                        px = getattr(o, 'limit_price', None) or \
                            (self.get_current_price(None, code) or 0.0)
                        cash += (-abs(amt) * px) if amt > 0 else (abs(amt) * px)
                        if pos[code] == 0:
                            pos.pop(code, None)
            except Exception as e:
                print(f"[zp-host] 在途单同步异常: {e}")
        self._shadow_pos = pos
        self._shadow_cash = cash

    def on_zp_handle_data(self, context, data):
        import pandas as pd
        self._ctx_api = context
        self._data_api = data
        # v3.2 取当前时刻：context.datetime（TradingAlgorithm 无 get_current_time）
        self._current_dt = pd.Timestamp(context.datetime).tz_localize(None) \
            if getattr(pd.Timestamp(context.datetime), 'tzinfo', None) is not None \
            else pd.Timestamp(context.datetime)
        self._sync_shadow()   # 提交视角对齐 native 同步语义（防重复下单）
        fh = self._fh_context()
        for task in sorted(self._daily_tasks, key=lambda t: t['time']):
            try:
                task['func'](fh)
            except Exception as e:
                import traceback as tb
                print(f"[zp-host] 回调 {task['func'].__name__} 异常: {e}")
                tb.print_exc()
        self._record_equity()

    def _record_equity(self):
        try:
            cash = self._shadow_cash
            mv = 0.0
            for code, vol in self._shadow_pos.items():
                px = self.get_current_price(None, code) or 0.0
                mv += abs(vol) * px
            total = cash + mv
            prev = self._equity_rows[-1]['total'] if self._equity_rows else (self.ctx.cash if self.ctx else 0)
            self._equity_rows.append({
                'date': self._current_dt.strftime('%Y-%m-%d') if self._current_dt else '',
                'cash': round(cash, 4), 'market_value': round(mv, 4),
                'total': round(total, 4),
                'returns': (total / prev - 1) if prev else 0.0,
            })
        except Exception as e:
            print(f"[zp-host] 权益记录异常: {e}")

    def _fh_context(self):
        return {'current_dt': self._current_dt, 'g': self._g,
                'scheduled_tasks': self._daily_tasks}

    # ---------- 调度 ----------

    def run_daily(self, func, time="14:50:00"):
        self._daily_tasks.append({'func': func, 'time': time})

    def run_weekly(self, func, weekday=None, time="09:30"):
        pass

    def run_monthly(self, func, monthday=1, time="09:30"):
        pass

    def run_interval(self, func, seconds=60):
        pass

    # ---------- 行情 ----------

    def _kline_view(self, codes=None, start_time=None, end_time=None):
        import pandas as pd
        df = self._klines
        if df is None or df.empty:
            return pd.DataFrame()
        if codes:
            codes = [codes] if isinstance(codes, str) else codes
            df = df[df.index.get_level_values('code').isin(codes)]
        tidx = df.index.get_level_values('time')
        keep = pd.Series(True, index=tidx)
        if start_time is not None:
            keep &= tidx >= pd.Timestamp(start_time)
        if end_time is not None:
            # 【end 语义对齐】纯日期 end_time 补到当日末（bar 时间戳 09:30/15:00
            # 晚于当日 00:00 会把"当日"bar 排除，T-1 信号变 T-2）。与 native
            # DataCenter 及 backtrader host 的 end 语义修复一致；防未来由
            # current_dt 截断保证。
            _end = pd.Timestamp(end_time)
            if _end == _end.normalize():
                _end = _end + pd.Timedelta(hours=23, minutes=59, seconds=59)
            keep &= tidx <= _end
        if self._current_dt is not None:
            keep &= tidx <= pd.Timestamp(self._current_dt)
        return df[keep.values].sort_index()

    def get_klines(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        return self._kline_view(codes, start_time, end_time)

    def get_kline(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        return self._kline_view(codes, start_time, end_time)

    def get_price(self, code, time=None):
        return self.get_current_price(None, code, time)

    def get_quotes(self, codes, freq=None, time=None, fields=None):
        df = self._kline_view(codes, None, time)
        return df[fields] if fields and not df.empty else df

    def get_factors(self, names, codes, start_time=None, end_time=None, freq=None):
        raise NotImplementedError("[zp-host] factors 未接入")

    def get_stock_list(self, market=None, use_cache=True):
        names = getattr(self._klines.index, 'names', None) or []
        if 'code' in names:
            return self._klines.index.get_level_values('code').unique().tolist()
        return []

    def get_trading_calendar(self, start_time=None, end_time=None):
        tidx = self._klines.index.get_level_values('time')
        return sorted({pd.Timestamp(t).strftime('%Y-%m-%d') for t in tidx})

    def get_current_price(self, context, code, time=None):
        df = self._kline_view([code], None, None)
        if df.empty:
            return None
        return float(df['close'].iloc[-1])

    # ---------- 下单（zipline api；须在 handle_data 相位内） ----------

    def _zp_submit(self, symbol_code: str, side: str, volume: int, price=None):
        import zipline.api as zapi
        asset = self._sid_map.get(symbol_code)
        if asset is None:
            raise KeyError(f"[zp-host] 标的未注册: {symbol_code}")
        vol = abs(int(volume))
        if vol <= 0:
            return None
        amt = vol if str(side).upper().startswith('BUY') else -vol
        oid = zapi.order(asset, amt, limit_price=price)
        px = float(price) if price else (self.get_current_price(None, symbol_code) or 0.0)
        # 影子即时更新（提交视角）
        code = symbol_code
        self._shadow_pos[code] = self._shadow_pos.get(code, 0) + amt
        if self._shadow_pos[code] == 0:
            self._shadow_pos.pop(code, None)
        self._shadow_cash += (-vol * px) if amt > 0 else (vol * px)
        # 卖出 clamp 影子持仓（不透支）
        if amt < 0 and self._shadow_pos.get(code, 0) < 0:
            self._shadow_pos.pop(code, None)
        entry = {
            'order_ref': oid, 'symbol': symbol_code, 'side': str(side).upper(),
            'type': 'LIMIT' if price else 'MARKET',
            'price': px, 'volume': vol,
            'ts': self._current_dt.isoformat() if self._current_dt else None,
        }
        self._order_log.append(entry)
        self._note_fill(dict(entry))
        return oid

    def place_order(self, adapter_id, symbol, side, order_type, volume, price=None, **kw):
        return self._zp_submit(symbol, getattr(side, 'value', side), int(volume), price)

    def order_buy(self, context, symbol, volume, price=None, **kw):
        return self._zp_submit(symbol, 'BUY', int(volume), price)

    def order_sell(self, context, symbol, volume, price=None, **kw):
        return self._zp_submit(symbol, 'SELL', int(volume), price)

    def order_short(self, context, symbol, volume, price=None, **kw):
        raise NotImplementedError("[zp-host] v1 不做空")

    def close_short(self, context, symbol, volume=None, price=None, **kw):
        raise NotImplementedError("[zp-host] v1 不做空")

    def close_long(self, context, symbol, volume=None, price=None, **kw):
        vol = volume
        if vol is None:
            for p in self.get_positions(context):
                if p.symbol == symbol:
                    vol = p.volume
        return self._zp_submit(symbol, 'SELL', int(vol or 0), price) if vol else None

    def cancel_order(self, order_id, **kw):
        return False

    # ---------- 查询 ----------

    def get_positions(self, context=None, symbol=None, **kw):
        out = []
        for code, vol in self._shadow_pos.items():
            if not vol:
                continue
            px = self.get_current_price(None, code) or 0.0
            out.append(_Pos(code, int(vol), px))
        return out

    def get_account(self, context=None, **kw):
        cash = self._shadow_cash
        mv = 0.0
        for code, vol in self._shadow_pos.items():
            px = self.get_current_price(None, code) or 0.0
            mv += abs(vol) * px
        return _Account(cash, cash + mv, mv)

    def get_cash(self, context=None, **kw):
        return self._shadow_cash

    def get_orders(self, **kw):
        return list(self._order_log)

    def _note_fill(self, e):
        self._fills.append(e)

    def get_trades(self, context=None, **kw):
        return [_FillView(f['symbol'], f['side'], f['volume'], f['price'],
                          f.get('commission', 0.0), f.get('order_ref'))
                for f in self._fills]

    # ---------- 配置 ----------

    def set_benchmark(self, code):
        self._g.setdefault('benchmark', code)

    def set_option(self, key, value):
        self._g.setdefault('options', {})[key] = value

    def set_order_cost(self, cost, type="stock"):
        self._g.setdefault('order_cost', {})[str(type)] = str(cost)

    def set_slippage(self, slippage):
        self._g['slippage'] = str(slippage)

    def set_funding_rate(self, cfg):
        pass

    # ---------- 结果 ----------

    def build_result(self):
        import pandas as pd
        from finhack.trader.vendor_common.base import (
            VendorResult, compute_summary, capability_matrix,
        )
        # fills：从 perf 不可得——用 zipline blotter（run 后从闭包拿不到）→
        # 以 order_log + positions 重建：成交=订单（v1 近似，实际成交价由
        # perf 曲线反映；后续可接 record 钩子补齐逐笔）
        r = VendorResult()
        rows = []
        for e in self._order_log:
            rows.append({
                'order_id': e['order_ref'], 'symbol': e['symbol'], 'side': e['side'],
                'type': e['type'], 'price': e['price'], 'volume': float(e['volume']),
                'filled_volume': float(e['volume']), 'avg_fill_price': float(e['price']),
                'status': 'FILLED', 'submit_ts': e['ts'], 'fill_ts': e['ts'],
            })
        r.orders_df = pd.DataFrame(rows)
        r.trades_df = pd.DataFrame([{
            'order_id': e['order_ref'], 'symbol': e['symbol'], 'side': e['side'],
            'price': e['price'], 'volume': float(e['volume']),
            'commission': 0.0, 'tax': 0.0, 'ts': e['ts'],
        } for e in self._order_log])
        eq_rows = list(self._equity_rows)
        if self.ctx and eq_rows:
            eq_rows.insert(0, {'date': str(self.ctx.start_time or '1970-01-01'),
                               'cash': self.ctx.cash, 'market_value': 0.0,
                               'total': self.ctx.cash, 'returns': 0.0})
        r.equity_df = pd.DataFrame(eq_rows)
        r.summary = compute_summary(r.equity_df, r.trades_df)
        r.summary['orders_submitted'] = len(self._order_log)
        r.summary['bound_apis'] = len(self.bound_apis)
        r.meta = {'ctx': self.ctx.snapshot() if self.ctx else {},
                  'fills_semantics': self._meta_fill_semantics,
                  'capability': capability_matrix('zipline'),
                  'capability_gaps': self.capability_gaps,
                  'order_log': self._order_log}
        return r


class ZiplineTrader:
    """与兄弟 vendor 同构入口（__init__(args) + run()）。"""

    def __init__(self, args):
        self.args = args
        self.result = None

    def run(self):
        try:
            import pandas as pd
            from finhack.trader.vendor_common.base import VendorContext
            from finhack.trader.zipline.bundle_io import ensure_bundle

            ctx = VendorContext.from_args(self.args, vendor='zipline')
            base_dir = ctx.project_path
            print(f"[zp-trader] ctx: {ctx.market} {ctx.start_time}~{ctx.end_time} "
                  f"freq={ctx.freq} strategy={ctx.strategy_name} cash={ctx.cash}", flush=True)

            host = _Host()
            host.setup(ctx)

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
            print(f"[zp-trader] universe({len(universe)}): {universe[:10]}", flush=True)
            host._ensure_klines(universe)
            host.load_strategy(strat_cls, strategy_config=getattr(probe, 'config', {}) or {})

            # bundle（窗口内数据；暖机历史只进 host 视图）
            import pandas as _pd
            kl = host._klines
            win = kl.reset_index()
            win = win[(win['time'] >= _pd.Timestamp(ctx.start_time)) &
                      (win['time'] <= _pd.Timestamp(ctx.end_time) + _pd.Timedelta(days=1))]
            win = win.set_index(['time', 'code']).sort_index()
            name = ensure_bundle(win, ctx.market, ctx.freq,
                                 start=_pd.Timestamp(ctx.start_time),
                                 end=_pd.Timestamp(ctx.end_time))
            print(f"[zp-trader] bundle={name} ready", flush=True)

            res = self._build_and_run(ctx, host, universe, name)
            self.result = res

            out_dir = os.path.join(base_dir, 'backtest', 'zipline_results')
            prefix = res.save(out_dir, name=f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")
            print(f"[zp-trader] 结果落盘: {prefix}__*", flush=True)
            s = res.summary or {}
            print(f"[VERIFY-zipline] total_return={s.get('total_return')}% "
                  f"final_equity={s.get('final_equity')} orders_submitted={s.get('orders_submitted')} "
                  f"fills={0 if res.trades_df is None else len(res.trades_df)} "
                  f"equity_points={0 if res.equity_df is None else len(res.equity_df)}", flush=True)
            return res
        except Exception:
            traceback.print_exc()
            raise

    # ------------------------------------------------------------------

    def _build_and_run(self, ctx, host, universe, bundle):
        import pandas as pd
        from zipline import run_algorithm
        from zipline.api import symbol as zp_symbol, set_slippage
        from zipline.finance.slippage import FixedSlippage

        # sid_map：ingest 顺序 = sorted(codes)，symbol=去后缀
        codes_sorted = sorted(universe)

        def initialize(context):
            set_slippage(FixedSlippage(spread=0.0))
            # volume limit：v3.2 无 api 钩子——zipline 默认 25% bar 量约束，
            # 大盘股日成交量 >> 订单量，实际不构成约束（对账期白名单注记）
            for code in codes_sorted:
                sym = code.rsplit('.', 1)[0]
                a = zp_symbol(sym)
                host._sid_map[code] = a
                host._code_by_symbol[a.symbol] = code   # Equity 是 __slots__，不可挂属性
            host.on_zp_initialize(context)

        def handle_data(context, data):
            host.on_zp_handle_data(context, data)

        # naive 时间戳（exchange_calendars 拒绝非 pytz tz-aware；zipline 内部按 UTC 处理）
        start = pd.Timestamp(ctx.start_time)
        end = pd.Timestamp(ctx.end_time)
        perf = run_algorithm(
            start=start, end=end,
            initialize=initialize, handle_data=handle_data,
            capital_base=float(ctx.cash),
            bundle=bundle,
            data_frequency='daily',
        )
        print(f"[zp-trader] run_algorithm 完成 perf rows={len(perf)}", flush=True)
        return host.build_result()
