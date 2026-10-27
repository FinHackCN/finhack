# -*- coding: utf-8 -*-
"""
RqalphaTrader vendor 宿主（v1：cn_stock 1d；镜像 nautilus/host.py 架构）。

职责（vendor_common/base.py::ITraderHost）：
1. 数据：finhack DataCenter/parquet 预加载（与 nautilus host 同逻辑，v1 复制
   待抽 mixin）→ FinhackRqDataSource 注入
2. 桥接：UserFuncStrategyLoader 的 user_funcs = {init/before_trading/
   handle_bar/after_trading} → 宿主方法 → finhack 策略 23-API
3. 撮合：rqalpha SimBroker + matcher（matching_type=current_bar_close，
   volume_limit 关——与 native 语义对齐）
4. 回收：env.portfolio + analyzer 报表 → VendorResult

已知语义差异（meta.fills_semantics）：
- 入场价：current_bar_close（matching_type 配置，与 native 同）→ 理论上可 MATCH
- 首日：rqalpha 首根 bar 即可按当根收盘撮合 → 无 nautilus 的冷启动拒单问题
- T+1：rqalpha CS 默认强制（native cn_stock 同）
"""
from __future__ import annotations

import os
from datetime import datetime
from typing import Any, Dict, List, Optional

import pandas as pd

from finhack.trader.vendor_common.base import (
    VendorContext, VendorResult, bind_strategy_apis, compute_summary,
    capability_matrix,
)


class _Pos:
    def __init__(self, symbol: str, volume: int, avg_price: float):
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
    def __init__(self, cash: float, total: float, market_value: float = 0.0):
        self.cash_available = cash
        self.total_assets = total
        self.market_value = market_value


class RqalphaHost:
    def __init__(self):
        self.ctx: Optional[VendorContext] = None
        self.capability_gaps: List[str] = []
        self._klines: Optional[pd.DataFrame] = None
        self._klines_loaded = False
        self._dc = None
        self._current_dt: Optional[datetime] = None
        self._daily_tasks: List[Dict[str, Any]] = []
        self._g: Dict[str, Any] = {}
        self._equity_rows: List[Dict[str, Any]] = []
        self._order_log: List[Dict[str, Any]] = []
        self._strategy_impl = None
        self._env = None                      # rqalpha Environment（_rq_init 后可用）
        self._rq_orders: List[Any] = []       # 提交的 rqalpha Order 对象
        self._trades_view: List[Dict[str, Any]] = []   # analyzer trades（build_result 前）
        self.bound_apis: List[str] = []
        self._meta_fill_semantics = {
            'entry_price': 'current_bar_close',
            'partial_fill': False, 'liquidity': 'volume_limit=off',
            't_plus_1': 'CS默认强制', 'modify': '撤单重发',
        }

    # ================================================================
    # 数据（与 nautilus host 同逻辑；v1 复制，稳定后抽 vendor_common mixin）
    # ================================================================

    def setup(self, ctx: VendorContext) -> None:
        self.ctx = ctx

    def _ensure_klines(self, codes=None):
        if self._klines_loaded:
            return
        ctx = self.ctx
        warmup_start = (pd.Timestamp(ctx.start_time) - pd.Timedelta(days=95)).strftime('%Y-%m-%d')
        df = None
        try:
            from finhack.trader.backtest.core.data_center import DataCenter
            dc = DataCenter(project_path=ctx.project_path, market=ctx.market, freq=ctx.freq)
            self._dc = dc
            df = dc.get_klines(codes=codes, freq=ctx.freq,
                               start_time=warmup_start, end_time=ctx.end_time)
        except Exception as e:
            print(f"[rqalpha-host] DataCenter 不可用（{type(e).__name__}: {e}），回退 parquet 直读", flush=True)
        if df is None or (hasattr(df, 'empty') and df.empty):
            df = self._load_klines_parquet(codes, start_override=warmup_start)
        if df is None or df.empty:
            raise RuntimeError(f"[rqalpha-host] 无数据: {ctx.market} {ctx.start_time}~{ctx.end_time}")
        names = getattr(df.index, 'names', None) or []
        if 'time' not in names:
            df = df.set_index(['time', 'code']) if 'time' in df.columns else df.set_index(df.columns[0])
        if 'code' not in (getattr(df.index, 'names', None) or []):
            if 'code' in df.columns:
                df = df.reset_index().set_index(['time', 'code'])
        self._klines = df.sort_index()
        self._klines_loaded = True

    def _load_klines_parquet(self, codes=None, start_override=None):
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
        if codes:
            cl = [codes] if isinstance(codes, str) else list(codes)
            df = df[df['code'].isin(cl)]
        df = df[(df['time'] >= pd.Timestamp(start)) &
                (df['time'] <= pd.Timestamp(self.ctx.end_time) + pd.Timedelta(days=1))]
        return df.set_index(['time', 'code']).sort_index()

    def _stock_universe(self, limit: int = 10) -> List[str]:
        names = getattr(self._klines.index, 'names', None) or []
        if 'code' in names:
            return [str(c) for c in self._klines.index.get_level_values('code').unique()[:limit]]
        if 'code' in self._klines.columns:
            return [str(c) for c in self._klines['code'].unique()[:limit]]
        return []

    def _ensure_index_klines(self, codes=('000001.SH', '000300.SH')):
        """加载指数天线（cn_index；rqalpha available_data_range 硬编码查
        INDX '000001.XSHG'，benchmark/数据范围判定也需要）。"""
        if getattr(self, '_index_klines', None) is not None:
            return self._index_klines
        ctx = self.ctx
        base = os.path.join(ctx.project_path, 'data', 'market', 'kline',
                            'codebased', 'cn_index', ctx.freq)
        y0 = int(ctx.start_time[:4]); y1 = int(ctx.end_time[:4])
        frames = []
        for y in range(y0, y1 + 1):
            p = os.path.join(base, f"{y}.parquet")
            if os.path.exists(p):
                frames.append(pd.read_parquet(p))
        if not frames:
            self._index_klines = pd.DataFrame()
            return self._index_klines
        df = pd.concat(frames, ignore_index=True)
        df['time'] = pd.to_datetime(df['time']).dt.tz_localize(None)
        df = df[df['code'].isin(list(codes))]
        self._index_klines = df.sort_values(['code', 'time'])
        return self._index_klines

    def load_strategy(self, strategy_cls, strategy_config: Dict[str, Any]):
        self._strategy_impl = strategy_cls(config=strategy_config)
        self.bound_apis = bind_strategy_apis(self, self._strategy_impl, strict=False)

    # ================================================================
    # rqalpha 桥（user_funcs 协议）
    # ================================================================

    def rq_user_funcs(self) -> Dict[str, Any]:
        return {
            'init': self._rq_init,
            'before_trading': self._rq_before_trading,
            'handle_bar': self._rq_handle_bar,
            'after_trading': self._rq_after_trading,
        }

    def _rq_init(self, rq_context):
        from rqalpha.environment import Environment
        self._env = Environment.get_instance()
        dbg = os.environ.get('FH_DS_DEBUG')
        if dbg and self._env is not None:
            try:
                with open(dbg, 'a', encoding='utf-8') as f:
                    b = self._env.config.base
                    f.write(f"_rq_init: start={b.start_date} end={b.end_date} "
                            f"cal_len={len(getattr(b, 'trading_calendar', []))}\n")
            except Exception:
                pass
        st = self._strategy_impl
        if st is not None and hasattr(st, 'initialize'):
            st.initialize(self._fh_context())

    def _rq_before_trading(self, rq_context, bar_dict=None):
        pass  # finhack 日内任务在 bar 事件统一补放（与 native 调度对齐）

    def _rq_handle_bar(self, rq_context, bar_dict):
        dt = self._env.calendar_dt
        self._current_dt = dt
        ctx = self._fh_context()
        # 按注册时刻顺序补放当日任务（09:25 → 09:35 ...；bar 到达=该日收盘事件，
        # 与 native 调度语义对齐；rqalpha 每日单次 handle_bar，无需按标的去重）
        for task in sorted(self._daily_tasks, key=lambda t: t['time']):
            try:
                task['func'](ctx)
            except Exception as e:
                import traceback
                print(f"[rqalpha-host] 回调 {task['func'].__name__} 异常: {e}")
                traceback.print_exc()

    def _rq_after_trading(self, rq_context, bar_dict=None):
        # 权益按日记录（bar 收盘后，含当日成交）
        try:
            pf = self._env.portfolio
            total = float(getattr(pf, 'total_value', 0) or 0)
            cash = float(getattr(pf, 'cash', 0) or 0)
            mv = float(getattr(pf, 'market_value', 0) or 0)
            prev = self._equity_rows[-1]['total'] if self._equity_rows else (self.ctx.cash if self.ctx else 0)
            self._equity_rows.append({
                'date': self._current_dt.strftime('%Y-%m-%d') if self._current_dt else '',
                'cash': round(cash, 4), 'market_value': round(mv, 4),
                'total': round(total, 4),
                'returns': (total / prev - 1) if prev else 0.0,
            })
        except Exception as e:
            print(f"[rqalpha-host] 权益记录异常: {e}")

    def _fh_context(self) -> Dict[str, Any]:
        return {'current_dt': self._current_dt, 'g': self._g,
                'scheduled_tasks': self._daily_tasks}

    # ================================================================
    # 调度域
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
    # 行情域（直查预加载 df：与 native/nautilus 同数据同视图）
    # ================================================================

    def _kline_view(self, codes=None, start_time=None, end_time=None, freq=None):
        df = self._klines
        if df is None or df.empty:
            return pd.DataFrame()
        if codes:
            codes = [codes] if isinstance(codes, str) else codes
            lvl = 'code' if (hasattr(df.index, 'names') and 'code' in (df.index.names or [])) else None
            if lvl:
                df = df[df.index.get_level_values('code').isin(codes)]
        if hasattr(df.index, 'names') and 'time' in (df.index.names or []):
            tidx = df.index.get_level_values('time')
        else:
            tidx = df.index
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
        raise NotImplementedError("[rqalpha-host] factors 未接入（v2 计划）")

    def get_stock_list(self, market=None, use_cache=True):
        try:
            return self._dc.get_stock_list(market=market or self.ctx.market, use_cache=use_cache)
        except Exception:
            names = getattr(self._klines.index, 'names', None) or []
            if 'code' in names:
                return self._klines.index.get_level_values('code').unique().tolist()
            return []

    def get_trading_calendar(self, start_time=None, end_time=None):
        names = getattr(self._klines.index, 'names', None) or []
        tidx = self._klines.index.get_level_values('time') if 'time' in names else self._klines.index
        return sorted({pd.Timestamp(t).strftime('%Y-%m-%d') for t in tidx})

    def get_current_price(self, context, code, time=None):
        df = self._kline_view([code], None, None)
        if df.empty:
            return None
        return float(df['close'].iloc[-1])

    # ================================================================
    # 下单域：rqalpha api（须在 handle_bar 执行相位内——本桥调用链天然满足）
    # ================================================================

    def _rq_submit(self, symbol: str, side: str, volume: int, price=None):
        from rqalpha import api as rq_api
        from rqalpha.model.order import LimitOrder, MarketOrder
        from finhack.trader.rqalpha.data_source import to_rq_symbol
        obi = to_rq_symbol(symbol)
        vol = int(volume)
        style = LimitOrder(float(price)) if price else MarketOrder()
        amt = vol if str(side).upper().startswith('BUY') else -vol
        ob = rq_api.order_shares(obi, amt, price_or_style=style)
        self._order_log.append({
            'order_ref': getattr(ob, '_order_id', None) or getattr(ob, 'order_id', None),
            'symbol': symbol, 'side': str(side).upper(),
            'type': 'LIMIT' if price else 'MARKET',
            'price': price, 'volume': vol,
            'ts': self._current_dt.isoformat() if self._current_dt else None,
        })
        return ob

    def place_order(self, adapter_id, symbol, side, order_type, volume, price=None, **kw):
        return self._rq_submit(symbol, getattr(side, 'value', side), int(volume), price)

    def order_buy(self, context, symbol, volume, price=None, **kw):
        return self._rq_submit(symbol, 'BUY', int(volume), price)

    def order_sell(self, context, symbol, volume, price=None, **kw):
        return self._rq_submit(symbol, 'SELL', int(volume), price)

    def order_short(self, context, symbol, volume, price=None, **kw):
        raise NotImplementedError("[rqalpha-host] 现货做空不支持（rqalpha CS 无 SHORT）")

    def close_short(self, context, symbol, volume=None, price=None, **kw):
        raise NotImplementedError("[rqalpha-host] 现货做空不支持")

    def close_long(self, context, symbol, volume=None, price=None, **kw):
        vol = volume
        if vol is None:
            for p in self.get_positions(context):
                if p.symbol == symbol:
                    vol = p.volume
        return self._rq_submit(symbol, 'SELL', int(vol or 0), price) if vol else None

    def cancel_order(self, order_id, **kw):
        return False  # v1：日线市价单即时撮合，无撤单场景

    # ================================================================
    # 查询域
    # ================================================================

    def get_positions(self, context=None, symbol=None, **kw):
        from finhack.trader.rqalpha.data_source import from_rq_symbol
        out = []
        pf = self._env.portfolio
        pos_map = getattr(pf, 'positions', {}) or {}
        items = pos_map.items() if hasattr(pos_map, 'items') else []
        for obi, p in items:
            vol = int(getattr(p, 'quantity', 0) or 0)
            if not vol:
                continue
            out.append(_Pos(from_rq_symbol(obi), vol, float(getattr(p, 'avg_price', 0) or 0)))
        return out

    def get_account(self, context=None, **kw):
        pf = self._env.portfolio
        cash = float(getattr(pf, 'cash', 0) or 0)
        total = float(getattr(pf, 'total_value', 0) or 0)
        mv = float(getattr(pf, 'market_value', 0) or 0)
        return _Account(cash, total, mv)

    def get_cash(self, context=None, **kw):
        return self.get_account(context).cash_available

    def get_orders(self, **kw):
        return list(self._order_log)

    def get_trades(self, context=None, **kw):
        from finhack.trader.rqalpha.data_source import from_rq_symbol
        out = []
        for t in self._trades_view:
            out.append(_FillView(
                symbol=from_rq_symbol(t['symbol']) if '.' in str(t['symbol']) else t['symbol'],
                side=t.get('side'), volume=t.get('volume'),
                price=t.get('price'), commission=t.get('commission', 0.0),
                order_id=t.get('order_id')))
        return out

    # ================================================================
    # 配置域（noop 记录）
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
    # 结果回收
    # ================================================================

    def build_result(self, rq_results: Dict[str, Any]) -> VendorResult:
        from finhack.trader.rqalpha.data_source import to_rq_symbol
        # main.run 返回 {mod_name: {summary/trades/portfolio/...}} 嵌套结构
        inner = rq_results.get('sys_analyser')
        if isinstance(inner, dict):
            rq_results = inner
        r = VendorResult()
        # orders_df：analyzer trades 报表 + 本宿主 order_log 合成
        rows = []
        for e in self._order_log:
            rows.append({
                'order_id': e['order_ref'], 'symbol': e['symbol'], 'side': e['side'],
                'type': e['type'], 'price': e['price'], 'volume': float(e['volume']),
                'filled_volume': 0.0, 'avg_fill_price': 0.0,
                'status': 'SUBMITTED', 'submit_ts': e['ts'], 'fill_ts': None,
            })
        orders_df = pd.DataFrame(rows)
        trades = rq_results.get('trades')
        if trades is not None and hasattr(trades, 'columns'):
            # rqalpha trades df：datetime 既是索引又是列（tear_down set_index 未删列）
            # ——直接丢弃索引，保留列
            tdf = trades.reset_index(drop=True)
            def col(*cands):
                for c in cands:
                    if c in tdf.columns:
                        return c
                return None
            c_sym, c_px = col('order_book_id'), col('last_price', 'price')
            c_vol, c_dt = col('last_quantity', 'deal_quantity', 'quantity'), col('datetime')
            c_side, c_fee, c_tax = col('side', 'order_side'), col('commission'), col('tax')
            trows = []
            for _, t in tdf.iterrows():
                obi = str(t[c_sym]) if c_sym else ''
                from finhack.trader.rqalpha.data_source import from_rq_symbol
                sym = from_rq_symbol(obi)
                # 回填成交状态到 rows（注意：必须在构造 orders_df 之前完成——
                # DataFrame 构造后改 dict 不会反映）
                for r_ in rows:
                    if r_['symbol'] == sym and r_['filled_volume'] == 0:
                        r_['filled_volume'] = float(t[c_vol] or 0) if c_vol else 0.0
                        r_['avg_fill_price'] = float(t[c_px] or 0) if c_px else 0.0
                        r_['status'] = 'FILLED'
                        r_['fill_ts'] = str(t[c_dt]) if c_dt else None
                        break
                trows.append({
                    'order_id': t.get('order_id', None), 'symbol': sym,
                    'side': str(t[c_side]).upper() if c_side else '',
                    'price': float(t[c_px] or 0) if c_px else 0.0,
                    'volume': float(t[c_vol] or 0) if c_vol else 0.0,
                    'commission': float(t[c_fee] or 0) if c_fee else 0.0,
                    'tax': float(t[c_tax] or 0) if c_tax else 0.0,
                    'ts': str(t[c_dt]) if c_dt else '',
                })
            r.trades_df = pd.DataFrame(trows)
            self._trades_view = trows
            orders_df = pd.DataFrame(rows)   # 回填后重建
        r.orders_df = orders_df
        # equity：前置初始资金行（与 native_host 对称）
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
                  'capability': capability_matrix('rqalpha'),
                  'capability_gaps': self.capability_gaps,
                  'order_log': self._order_log}
        return r
