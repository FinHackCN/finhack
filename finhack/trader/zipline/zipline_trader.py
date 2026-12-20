# -*- coding: utf-8 -*-
"""
ZiplineTrader：finhack trader 的 zipline vendor 入口（vendor #5）。

引擎：zipline-reloaded 3.x run_algorithm（bundle=finhack_<market>_<freq>_<窗口>，XSHG / XNYS 日历）。

撮合语义（【v28】实证，work/v28_probe_fill.py）：T 日 handle_data 里下的市价单，在 T+1 这根 bar 开头撮合；
执行价用 T+1 **开盘价**（自定义 SlippageModel；zipline 默认是用当日收盘价）。与内置引擎「T 日收盘价成交」
差一天——不强对齐，文档写明。策略在 T 日看到的行情视图截至 T-1 收盘（防未来：看不到自己下单之后才有的价格），
zipline 自己的 data.current 另算。

费率：与内置引擎同一来源、同一默认（open_commission / close_commission / min_commission / close_tax）——
自定义 CommissionModel：佣金 = max(成交额 × 费率, 最低佣金)，卖出另收印花税。

环境：pip install -e ".[zipline]"（zipline-reloaded 3.2.1，Python 3.11～3.13 的 wheel 都有）。
"""
from __future__ import annotations

import importlib.util
import os
import traceback
from typing import Any, Dict, List, Optional

import pandas as pd

from finhack.trader.vendor_common.base import (
    VendorContext, VendorResult, bind_strategy_apis, capability_matrix, code_list,
    compute_summary, strategy_config_from_args, strategy_context,
)


def _zp_dt_to_local(dt) -> pd.Timestamp:
    """zipline 的日线时刻是「当日 21:00 UTC」（日线的 dt 记在当日，21:00 只是钟点）→ 当日 09:30（开盘成交时刻）。
    不能 tz_convert('Asia/Shanghai')：会变成次日 05:00，日期多算一天。"""
    t = pd.Timestamp(dt)
    if t.tzinfo is not None:
        t = t.tz_localize(None)
    return t.normalize() + pd.Timedelta(hours=9, minutes=30)


class _Pos:
    def __init__(self, symbol, volume, avg_price):
        self.symbol = symbol
        self.volume = volume
        self.avg_price = avg_price

    @property
    def cost_price(self) -> float:   # 与 native Position 对齐
        return self.avg_price


class _FillView:
    """成交视图对象（symbol / side / volume / price / commission）。"""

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
    """zipline 宿主：与 rqalpha / backtrader 宿主同一套契约（取数走 DataCenter、给策略的 context 同原生、
    命令行 key=value 进策略、universe 优先级 = 策略属性 → 命令行 → 行情里前 10 只）。"""

    def __init__(self):
        self.ctx: Optional[VendorContext] = None
        self.capability_gaps: List[str] = []
        self._klines = None
        self._klines_loaded = False
        self._dc = None
        self._current_dt = None            # 回测时刻 = 回测日的收盘时刻（任务登记的时刻用不到：zipline 只在收盘后跑 handle_data）
        self._daily_tasks: List[Dict[str, Any]] = []
        self._g: Dict[str, Any] = {}
        self._equity_rows: List[Dict[str, Any]] = []
        self._order_log: List[Dict[str, Any]] = []
        self._fills: List[Dict[str, Any]] = []
        self._strategy_impl = None
        self._ctx_api = None               # zipline context
        self._data_api = None              # zipline data
        self._sid_map: Dict[str, Any] = {}     # code → Asset
        self._code_by_sid: Dict[int, str] = {}  # sid → code
        self._code_by_symbol: Dict[str, str] = {}
        self.bound_apis: List[str] = []
        self._meta_fill_semantics = {
            'entry_price': 'next_bar_open（自定义 SlippageModel：T 日下单、T+1 开盘价成交；zipline 默认是 T+1 收盘价）',
            'partial_fill': False, 'liquidity': 'volume_limits 放开',
            't_plus_1': True, 'modify': False,
        }

    # ================================================================
    # 数据
    # ================================================================

    def setup(self, ctx):
        self.ctx = ctx

    def _stock_codes(self) -> List[str]:
        """项目的股票列表（与原生回测同源：reference/<market>/<market>_list.csv，经 DataInterface）；读不到返回空。"""
        try:
            from finhack.library.data import get_data_interface
            lst = get_data_interface(self.ctx.project_path).get_stock_list(
                market=self.ctx.market, use_cache=True)
            if hasattr(lst, 'columns') and 'code' in lst.columns:
                return [str(c) for c in lst['code'].tolist() if isinstance(c, str) and c.strip()]
            return [str(c) for c in list(lst)]
        except Exception as e:
            print(f"[zp-host] 股票列表读不到（{type(e).__name__}: {e}）", flush=True)
            return []

    def _ensure_klines(self, codes=None):
        if self._klines_loaded:
            return
        ctx = self.ctx
        warmup_start = (pd.Timestamp(ctx.start_time) - pd.Timedelta(days=95)).strftime('%Y-%m-%d')
        # 【v28 B189】codes=None（全市场）先换成项目的股票列表：DataCenter.get_klines 不接受 None；
        # 原来主路径只读整年 parquet 分片（codebased/<market>/<freq>/<年>.parquet），按文档新建的项目没有分片 → 「无数据」。
        want = code_list(codes) or (self._stock_codes() or None)
        df = None
        try:
            from finhack.trader.backtest.core.data_center import DataCenter
            dc = DataCenter(project_path=ctx.project_path, market=ctx.market, freq=ctx.freq)
            self._dc = dc
            df = dc.get_klines(codes=want, freq=ctx.freq,
                               start_time=warmup_start, end_time=ctx.end_time)
        except Exception as e:
            print(f"[zp-host] DataCenter 不可用（{type(e).__name__}: {e}），回退 parquet 直读", flush=True)
        if df is None or (hasattr(df, 'empty') and df.empty):
            df = self._load_klines_parquet(want, start_override=warmup_start)
        if df is None or (hasattr(df, 'empty') and df.empty):
            raise RuntimeError(f"[zp-host] 无数据: {ctx.market} {ctx.start_time}~{ctx.end_time}")
        names = getattr(df.index, 'names', None) or []
        if 'time' not in names:
            df = df.set_index(['time', 'code']) if 'time' in df.columns else df.set_index(df.columns[0])
        if 'code' not in (getattr(df.index, 'names', None) or []):
            if 'code' in df.columns:
                df = df.reset_index().set_index(['time', 'code'])
        self._klines = df.sort_index()
        self._klines_loaded = True

    def _load_klines_parquet(self, codes=None, start_override=None):
        """回退：整年 parquet 分片（跑过 `finhack kline cache` 的项目才有）。"""
        base = os.path.join(self.ctx.project_path, 'data', 'market', 'kline',
                            'codebased', self.ctx.market, self.ctx.freq)
        start = start_override or self.ctx.start_time
        y0 = int(start[:4]); y1 = int(self.ctx.end_time[:4])
        frames = []
        for y in range(y0, y1 + 1):
            p = os.path.join(base, f"{y}.parquet")
            if os.path.exists(p):
                frames.append(pd.read_parquet(p))
        if not frames:
            return None
        df = pd.concat(frames, ignore_index=True)
        df['time'] = pd.to_datetime(df['time']).dt.tz_localize(None)
        cl = code_list(codes)
        if cl:
            df = df[df['code'].isin(cl)]
        df = df[(df['time'] >= pd.Timestamp(start)) & (df['time'] <= pd.Timestamp(self.ctx.end_time) + pd.Timedelta(days=1))]
        return df.set_index(['time', 'code']).sort_index()

    def _stock_universe(self, limit: int = 10) -> List[str]:
        names = getattr(self._klines.index, 'names', None) or []
        if 'code' in names:
            return [str(c) for c in self._klines.index.get_level_values('code').unique()[:limit]]
        return []

    def load_strategy(self, strategy_cls, strategy_config, instance=None):
        # 【v28 B190】instance：外面已按配置建好的策略实例——传了就复用，不再建第二个
        self._strategy_impl = instance if instance is not None else strategy_cls(config=strategy_config)
        self.bound_apis = bind_strategy_apis(self, self._strategy_impl, strict=False)

    # ================================================================
    # zipline 桥回调
    # ================================================================

    def on_zp_initialize(self, context):
        self._ctx_api = context
        st = self._strategy_impl
        if st is not None and hasattr(st, 'initialize'):
            st.initialize(self._fh_context())

    def on_zp_handle_data(self, context, data):
        self._ctx_api = context
        self._data_api = data
        # 回测时刻 = 当日 15:00（zipline 在收盘后跑 handle_data；给策略的行情视图按「T-1 收盘前」截断，见 _kline_view）。
        # zipline 日线的 context.datetime 是「当日 21:00 UTC」（日线的 dt 记在当日，21:00 只是时区换算后的钟点）：
        # 取日期要用 tz_localize(None)（= 当日）；tz_convert('Asia/Shanghai') 会变成次日 05:00，日期多算一天，
        # 可见性就多看到 T 日收盘（未来函数）——两版都实测过，8.64% 是对的，6.72% 那版看错了。
        dt = pd.Timestamp(context.datetime)
        if dt.tzinfo is not None:
            dt = dt.tz_localize(None)
        self._current_dt = dt.normalize() + pd.Timedelta(hours=15)
        self._record_equity()
        fh = self._fh_context()
        for task in sorted(self._daily_tasks, key=lambda t: t['time']):
            try:
                task['func'](fh)
            except Exception as e:
                print(f"[zp-host] 回调 {task['func'].__name__} 异常: {e}")
                traceback.print_exc()

    def _record_equity(self):
        """日权益：zipline portfolio（上一根 bar 的单已在今日开盘成交、持仓按今日收盘估值——zipline 的记账）。"""
        try:
            pf = self._ctx_api.portfolio
            cash = float(pf.cash)
            total = float(pf.portfolio_value)
            mv = total - cash           # zipline 的 portfolio 没有 market_value 属性（修后第一版恒 0）
            prev = self._equity_rows[-1]['total'] if self._equity_rows else float(self.ctx.cash)
            self._equity_rows.append({
                'date': self._current_dt.strftime('%Y-%m-%d'),
                'cash': round(cash, 4), 'market_value': round(mv, 4), 'total': round(total, 4),
                'returns': (total / prev - 1) if prev else 0.0,
            })
        except Exception as e:
            print(f"[zp-host] 权益记录异常: {e}")

    def _fh_context(self):
        # 【v28 B190】与原生引擎同一契约（settings / account / positions / g / scheduled_tasks）
        return strategy_context(self, self._current_dt)

    # ================================================================
    # 调度
    # ================================================================

    def run_daily(self, func, time="14:50:00"):
        self._daily_tasks.append({'func': func, 'time': time})

    def run_weekly(self, func, weekday=None, time="09:30"):
        pass

    def run_monthly(self, func, monthday=1, time="09:30"):
        pass

    def run_interval(self, func, seconds=60):
        pass

    # ================================================================
    # 行情（防未来：截至 T-1 收盘——策略在 T 日收盘后决策、T+1 开盘成交，不能看 T 日收盘来定 T 日要下的单）
    # ================================================================

    def _visible_until(self):
        """可见性截止 = 回测日的前一天 23:59:59（日线 bar 的时间戳是当日，T 日的 bar 整根不可见）。"""
        if self._current_dt is None:
            return None
        return self._current_dt.normalize() - pd.Timedelta(seconds=1)

    def _kline_view(self, codes=None, start_time=None, end_time=None):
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
            # 纯日期 end_time 补到当日末（bar 时间戳 09:30 晚于 00:00 会把当日 bar 排除）
            _end = pd.Timestamp(end_time)
            if _end == _end.normalize():
                _end = _end + pd.Timedelta(hours=23, minutes=59, seconds=59)
            keep &= tidx <= _end
        vis = self._visible_until()
        if vis is not None:
            keep &= tidx <= vis
        return df[keep.values].sort_index()

    def get_klines(self, codes=None, freq=None, start_time=None, end_time=None, fields=None, **kw):
        df = self._kline_view(codes, start_time, end_time)
        if fields and not df.empty:
            df = df[[f for f in fields if f in df.columns]]
        return df

    def get_kline(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        return self._kline_view(codes, start_time, end_time)

    def get_price(self, code, time=None):
        return self.get_current_price(None, code, time)

    def get_quotes(self, codes, freq=None, time=None, fields=None):
        """【v28 B190】与内置引擎同形态：index 为代码、列为 fields；每只取「不晚于 time（且不晚于可见性截止）的最后一根」。
        原来把 (time, code) 多级行情丢给策略——模板里 `c in quotes.index` 全是 False，一只都买不进。"""
        fields = list(fields) if fields else ['open', 'high', 'low', 'close', 'volume']
        cutoff = pd.Timestamp(time) if time is not None else self._current_dt
        if cutoff is None:
            raise ValueError("get_quotes 需要指定时间（time=…），或处在回测的 bar 事件里")
        df = self._kline_view(code_list(codes), None, cutoff)
        if df.empty:
            return pd.DataFrame(columns=fields, index=pd.Index([], name='code'))
        out = df.groupby(level='code', sort=False).tail(1).droplevel('time')
        out.index.name = 'code'
        return out[[f for f in fields if f in out.columns]]

    def get_factors(self, names, codes, start_time=None, end_time=None, freq=None):
        raise NotImplementedError("[zp-host] factors 未接入")

    def get_stock_list(self, market=None, use_cache=True):
        """【v28 B190】项目的股票列表（list[str]），与原生回测同源；读不到才退回已加载行情里的代码。"""
        if market in (None, self.ctx.market):
            codes = self._stock_codes()
            if codes:
                return codes
        try:
            return self._dc.get_stock_list(market=market or self.ctx.market, use_cache=use_cache)
        except Exception:
            return self._stock_universe(limit=10 ** 9)

    def get_trading_calendar(self, start_time=None, end_time=None):
        tidx = self._klines.index.get_level_values('time')
        return sorted({pd.Timestamp(t).strftime('%Y-%m-%d') for t in tidx})

    def get_current_price(self, context, code, time=None):
        """参考价 = 可见范围内的最后一根收盘价（T 日决策时 = T-1 收盘）。"""
        df = self._kline_view([code], None, None)
        if df.empty:
            return None
        return float(df['close'].iloc[-1])

    # ================================================================
    # 下单（zipline api；须在 handle_data 相位内）
    # ================================================================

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
        entry = {
            'order_ref': oid, 'symbol': symbol_code, 'side': str(side).upper(),
            'type': 'LIMIT' if price else 'MARKET', 'price': px, 'volume': vol,
            'ts': self._current_dt.isoformat() if self._current_dt else None,
        }
        self._order_log.append(entry)
        return oid

    def place_order(self, adapter_id, symbol, side, order_type, volume, price=None, **kw):
        return self._zp_submit(symbol, getattr(side, 'value', side), int(volume), price)

    def order_buy(self, context, symbol, volume, price=None, **kw):
        return self._zp_submit(symbol, 'BUY', int(volume), price)

    def order_sell(self, context, symbol, volume, price=None, **kw):
        return self._zp_submit(symbol, 'SELL', int(volume), price)

    def order_short(self, context, symbol, volume, price=None, **kw):
        raise NotImplementedError("[zp-host] 现货做空不支持")

    def close_short(self, context, symbol, volume=None, price=None, **kw):
        raise NotImplementedError("[zp-host] 现货做空不支持")

    def close_long(self, context, symbol, volume=None, price=None, **kw):
        vol = volume
        if vol is None:
            for p in self.get_positions(context):
                if p.symbol == symbol:
                    vol = p.volume
        return self._zp_submit(symbol, 'SELL', int(vol or 0), price) if vol else None

    def cancel_order(self, order_id, **kw):
        import zipline.api as zapi
        return zapi.cancel_order(order_id)

    # ================================================================
    # 查询（从 zipline portfolio 读：T 日的 handle_data 里已是「T-1 的单在 T 日开盘成交后」的账户）
    # ================================================================

    def get_positions(self, context=None, symbol=None, **kw):
        out = []
        pf = self._ctx_api.portfolio if self._ctx_api is not None else None
        if pf is None:
            return out
        for aid, p in (pf.positions.items() if hasattr(pf.positions, 'items') else []):
            vol = int(getattr(p, 'amount', 0) or 0)
            if not vol:
                continue
            code = self._code_by_sid.get(int(aid), str(getattr(aid, 'symbol', aid)))
            if symbol is not None and code != symbol:
                continue
            out.append(_Pos(code, vol, float(getattr(p, 'cost_basis', 0.0) or 0.0)))
        return out

    def get_account(self, context=None, **kw):
        if self._ctx_api is None:
            return _Account(float(self.ctx.cash), float(self.ctx.cash), 0.0)
        pf = self._ctx_api.portfolio
        cash = float(pf.cash)
        total = float(pf.portfolio_value)
        return _Account(cash, total, total - cash)

    def get_cash(self, context=None, **kw):
        return self.get_account(context).cash_available

    def get_orders(self, **kw):
        return list(self._order_log)

    def get_trades(self, context=None, **kw):
        return [_FillView(f['symbol'], f['side'], f['volume'], f['price'], f.get('commission', 0.0), f.get('order_ref'))
                for f in self._fills]

    # ================================================================
    # 配置
    # ================================================================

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

    # ================================================================
    # 结果
    # ================================================================

    def collect_fills(self, perf):
        """从 run_algorithm 返回的 perf 里取真实成交与佣金（transactions / orders 每行是 list）。"""
        if perf is None or not len(perf):
            return
        fees = getattr(self, '_fees_used', {}) or {}
        comm_by_order: Dict[Any, float] = {}
        for orders in perf['orders']:
            for o in orders or []:
                comm_by_order[o['id']] = float(o.get('commission') or 0.0)
        for txns in perf['transactions']:
            for t in txns or []:
                sid = int(t['sid'])
                code = self._code_by_sid.get(sid, str(t['sid']))
                amt = int(t['amount'])
                total_cost = comm_by_order.get(t['order_id'], 0.0)      # zipline 的 commission 是一个数（佣金 + 税 + 监管费）
                notional = abs(amt) * float(t['price'])
                tax = notional * float(fees.get('close_tax') or 0.0) if amt < 0 else 0.0
                # 【F13】监管费与印花税同列「税费」，佣金 = 总费 − 税费——与内置引擎成交表的列口径一致
                from finhack.library.market_context import calculate_regulatory_fees
                tax += calculate_regulatory_fees(notional, amt > 0, fees)
                self._fills.append({
                    'order_ref': t['order_id'], 'symbol': code,
                    'side': 'BUY' if amt > 0 else 'SELL',
                    'price': round(float(t['price']), 4), 'volume': abs(amt),
                    'commission': round(total_cost - tax, 4), 'tax': round(tax, 4),   # 按费率把税拆出来，与内置引擎的成交表同列
                    'ts': _zp_dt_to_local(t['dt']).isoformat(),   # 开盘成交
                })

    def build_result(self):
        from finhack.trader.vendor_common.base import VendorResult, compute_summary, capability_matrix
        r = VendorResult()
        fills = list(self._fills)
        r.orders_df = pd.DataFrame([{
            'order_id': e['order_ref'], 'symbol': e['symbol'], 'side': e['side'],
            'type': e['type'], 'price': e['price'], 'volume': float(e['volume']),
            'submit_ts': e['ts'],
        } for e in self._order_log])
        r.trades_df = pd.DataFrame([{
            'order_id': f['order_ref'], 'symbol': f['symbol'], 'side': f['side'],
            'price': f['price'], 'volume': float(f['volume']),
            'commission': f['commission'], 'tax': f.get('tax', 0.0), 'ts': f['ts'],
        } for f in fills])
        eq_rows = list(self._equity_rows)
        if self.ctx and eq_rows and abs(float(eq_rows[0]['total']) - float(self.ctx.cash)) > 0.005:
            # 第一根 bar 之前就有成交 / 费用时补一行初始资金；否则第一天那行就是初始资金（不重复记）
            eq_rows.insert(0, {'date': str(self.ctx.start_time or '1970-01-01'),
                               'cash': self.ctx.cash, 'market_value': 0.0,
                               'total': self.ctx.cash, 'returns': 0.0})
        r.equity_df = pd.DataFrame(eq_rows)
        r.summary = compute_summary(r.equity_df, r.trades_df)
        r.summary['orders_submitted'] = len(self._order_log)
        r.summary['bound_apis'] = len(self.bound_apis)
        r.summary['unfilled_orders'] = len(self._order_log) - len(fills)
        r.meta = {'ctx': self.ctx.snapshot() if self.ctx else {},
                  'fills_semantics': self._meta_fill_semantics,
                  'transaction_cost': getattr(self, '_fees_used', None),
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
            from finhack.trader.zipline.bundle_io import ensure_bundle

            ctx = VendorContext.from_args(self.args, vendor='zipline')
            base_dir = ctx.project_path
            print(f"[zp-trader] ctx: {ctx.market} {ctx.start_time}~{ctx.end_time} "
                  f"freq={ctx.freq} strategy={ctx.strategy_name} cash={ctx.cash}", flush=True)

            host = _Host()
            host.setup(ctx)

            # 1) 策略加载（与 BacktestTrader 同型）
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

            # 【v28 B190】策略配置与原生回测同一函数（params 的 JSON 打底 + 命令行 key=value 覆盖），只建一个实例。
            strategy_config = strategy_config_from_args(self.args)
            strat = strat_cls(config=strategy_config)

            # 2) universe：策略实例属性 → 命令行 universe= → dry-run initialize 探测 → 行情里有数据的前 10 只
            universe = (code_list(getattr(strat, 'universe', None)) or code_list(ctx.universe)
                        or code_list(strategy_config.get('universe')))
            if not universe:
                # 【v28】很多策略在 initialize() 里才圈股票池（模板 ma_cross：项目股票列表的前 max_universe=30 只），
                # __init__ 时为空；bundle 又必须在回测前装好——用临时实例跑一次 initialize 把池子拿出来
                # （与 backtrader 宿主同一做法；副作用只有 run_daily 注册，探测后还原 _daily_tasks，正式跑用全新实例）。
                # 不探测就只能装「行情里前 10 只」：策略以为池子是 30 只、bundle 里只有 10 只 → 下单「标的未注册」。
                try:
                    from finhack.trader.vendor_common.base import bind_strategy_apis
                    probe = strat_cls(config=strategy_config)
                    bind_strategy_apis(host, probe, strict=False)
                    host._ensure_klines(None)                  # 全市场（项目股票列表），initialize 里的 get_stock_list 才给全
                    probe.initialize(host._fh_context())
                    universe = code_list(getattr(probe, 'universe', None))
                    host._daily_tasks = []                     # 还原：丢弃探测期注册的任务
                    print(f"[zp-trader] dry-run initialize 探测 universe({len(universe)})", flush=True)
                except Exception as e:
                    universe = []
                    host._daily_tasks = []
                    print(f"[zp-trader] universe 探测失败（回退默认）: {type(e).__name__}: {e}", flush=True)
            if not universe:
                host._ensure_klines(None)
                universe = host._stock_universe(limit=10)
            print(f"[zp-trader] universe({len(universe)}): {universe[:10]}", flush=True)
            host._ensure_klines(universe)
            host.load_strategy(strat_cls, strategy_config=strategy_config, instance=strat)

            # 3) bundle：只装 universe 的、窗口内的行情（暖机历史只进宿主视图）
            kl = host._klines
            kl = kl[kl.index.get_level_values('code').isin(universe)]
            win = kl.reset_index()
            win = win[(win['time'] >= pd.Timestamp(ctx.start_time)) &
                      (win['time'] <= pd.Timestamp(ctx.end_time) + pd.Timedelta(days=1))]
            win = win.set_index(['time', 'code']).sort_index()
            name = ensure_bundle(win, ctx.market, ctx.freq,
                                 start=pd.Timestamp(ctx.start_time), end=pd.Timestamp(ctx.end_time))
            print(f"[zp-trader] bundle={name} ready", flush=True)

            res = self._build_and_run(ctx, host, universe, name)
            self.result = res
            res.meta['transaction_cost'] = dict(getattr(self, '_fees_used', {}), model='佣金 max(成交额×费率, 最低佣金) + 卖出印花税 + adapter 规则表监管费；成交 = T+1 开盘价')

            out_dir = os.path.join(base_dir, 'backtest', 'zipline_results')
            prefix = res.save(out_dir, name=f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")
            print(f"[zp-trader] 结果落盘: {prefix}__*", flush=True)
            s = res.summary or {}
            print(f"[VERIFY-zipline] total_return={s.get('total_return')}% "
                  f"final_equity={s.get('final_equity')} orders_submitted={s.get('orders_submitted')} "
                  f"fills={0 if res.trades_df is None else len(res.trades_df)} "
                  f"equity_points={0 if res.equity_df is None else len(res.equity_df)}", flush=True)
            st = host._strategy_impl
            print(f"[diag] daily_tasks={[(t['time'], t['func'].__name__) for t in host._daily_tasks]}", flush=True)
            return res
        except Exception:
            traceback.print_exc()
            raise

    # ------------------------------------------------------------------

    def _build_and_run(self, ctx, host, universe, bundle):
        from zipline import run_algorithm
        from zipline.api import symbol as zp_symbol, set_commission, set_slippage

        codes_sorted = sorted(universe)

        def initialize(context):
            fees = self._fees()
            set_slippage(_make_next_open_slippage())
            set_commission(_make_fh_commission(fees))
            self._fees_used = dict(fees)
            for code in codes_sorted:
                sym = code.rsplit('.', 1)[0]
                a = zp_symbol(sym)
                host._sid_map[code] = a
                host._code_by_sid[int(a)] = code
                host._code_by_symbol[a.symbol] = code
            host.on_zp_initialize(context)

        def handle_data(context, data):
            host.on_zp_handle_data(context, data)

        start = pd.Timestamp(ctx.start_time)
        end = pd.Timestamp(ctx.end_time)
        perf = run_algorithm(
            start=start, end=end, initialize=initialize, handle_data=handle_data,
            capital_base=float(ctx.cash), bundle=bundle, data_frequency='daily',
        )
        print(f"[zp-trader] run_algorithm 完成 perf rows={len(perf)}", flush=True)
        host._fees_used = dict(self._fees_used)
        host.collect_fills(perf)
        return host.build_result()

    def _fees(self):
        """finhack 的费率参数（与内置引擎同一来源、同一默认）。
        【F13 2026-12-20】没被 CLI / cn 系 conf 接管的费率键取 MARKET_CONFIG 的市场默认（与内置引擎
        _apply_market_defaults 同一条优先级链），并带上 adapter 规则表的监管费键——此前只读 args、
        拿不到就落 A 股默认，us/hk 下与内置引擎不同源。"""
        from finhack.library.market_context import _REGULATORY_FEE_KEYS, resolve_market_fees
        a = self.args
        eff = resolve_market_fees(getattr(a, 'market', None) or 'cn_stock',
                                  getattr(a, '_cmdline_args', {}) or {},
                                  vars(a) if hasattr(a, '__dict__') else {})

        def _v(key, default):
            if key in eff:
                return float(eff[key])
            return float(getattr(a, key, default) or 0.0)

        fees = {
            'open_commission': _v('open_commission', 0.0003),
            'close_commission': _v('close_commission', 0.0003),
            'close_tax': _v('close_tax', 0.001),
            'min_commission': _v('min_commission', 5.0),
        }
        for k in _REGULATORY_FEE_KEYS:
            if k in eff:
                fees[k] = float(eff[k])
        return fees


def _make_next_open_slippage():
    """【v28】T 日下单、T+1 开盘价成交、不限量（内置引擎的「关滑点、关量比」口径）。
    zipline 默认用成交当日的收盘价撮合（修前 FixedSlippage(0) 也是收盘价）。"""
    from zipline.finance.slippage import SlippageModel

    class _NextOpen(SlippageModel):
        def process_order(self, data, order):
            price = data.current(order.asset, 'open')
            if price != price or price <= 0:       # NaN / 停牌（补齐的 bar 量 0 → simulate 根本不会进来）
                return None, None
            return price, order.amount

    return _NextOpen()


def _make_fh_commission(fees):
    """佣金 = max(成交额 × 费率, 最低佣金)，卖出另收印花税（成交额 × 税率），再加 adapter 规则表的监管费
    （与内置引擎 TradeCenter 同一实现）；费率与内置引擎同源。"""
    from zipline.finance.commission import CommissionModel
    from finhack.library.market_context import calculate_regulatory_fees

    class _Model(CommissionModel):
        def calculate(self, order, transaction):
            notional = abs(transaction.amount) * transaction.price
            rate = fees['open_commission'] if transaction.amount > 0 else fees['close_commission']
            comm = max(notional * rate, fees['min_commission']) if rate > 0 else 0.0
            tax = notional * fees['close_tax'] if transaction.amount < 0 else 0.0
            return comm + tax + calculate_regulatory_fees(notional, transaction.amount > 0, fees)

    return _Model()
