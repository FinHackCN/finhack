# -*- coding: utf-8 -*-
"""
VeighnaTrader vendor 宿主（v1：cn_stock 1d；镜像 rqalpha/nautilus host 架构）。

引擎：vnpy_portfoliostrategy.BacktestingEngine
- 数据：history_data[(dt, vt_symbol)] = BarData 直接注入（无数据库依赖）
- 桥接：StrategyTemplate 子类 on_bars → 宿主 → finhack 策略 23-API
- 撮合：限价单 cross_limit_order 在 on_bars 之前（D 日收盘价提交 → D+1 撮合，
  成交价 = D 收盘（bar.low≤price 即过），结算滞后一根——与 native 的
  current_bar_close 价相同但确认时点晚一天，warmup/末日需补一根合成 bar）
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


def to_vt_symbol(code: str) -> str:
    """finhack 代码 → vnpy vt_symbol（600519.SH → 600519.SSE）。"""
    c = str(code)
    if '.' not in c:
        return c
    sym, suf = c.rsplit('.', 1)
    suf = suf.upper()
    if suf in ('SH', 'SSE'):
        return f"{sym}.SSE"
    if suf in ('SZ', 'SZSE', 'XSHE'):
        return f"{sym}.SZSE"
    return c


def from_vt_symbol(vt: str) -> str:
    if '.' not in str(vt):
        return str(vt)
    sym, suf = str(vt).rsplit('.', 1)
    u = suf.upper()
    if u in ('SH', 'SSE'):
        return f"{sym}.SH"
    if u in ('SZ', 'SZSE', 'XSHE'):
        return f"{sym}.SZ"
    # 期货/其他交易所后缀（DCE/SHFE/CZCE/CFFEX/INE/GFEX/HK...）原样保留——
    # 全折 SZ 会把 A.DCE 变 A.SZ（cn_future 对账 symbol 字段错位实测）
    return f"{sym}.{suf}"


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


class VeighnaHost:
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
        self._engine = None                      # vnpy BacktestingEngine
        self._bridge = None                      # StrategyTemplate 桥实例
        # 影子持仓/现金流：vnpy 限价单 D 提交 D+1 结算，但策略视角需同步
        # （否则重复下单：ma_cross 连日重卖同一持仓实证）。每 bar 开头与引擎
        # 已结算状态对账，当日提交即时反映。
        self._shadow_pos: Dict[str, int] = {}
        self._shadow_cash: float = 0.0
        self.bound_apis: List[str] = []
        self._meta_fill_semantics = {
            'entry_price': 'submit_bar_close（D收盘提交，D+1 结算确认）',
            'partial_fill': False, 'liquidity': False,
            't_plus_1': '无（vnpy 组合引擎默认无 T+1）', 'modify': '撤单重发',
        }

    # ================================================================
    # 数据（与 nautilus/rqalpha host 同逻辑）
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
            print(f"[veighna-host] DataCenter 不可用（{type(e).__name__}: {e}），回退 parquet 直读", flush=True)
        if df is None or (hasattr(df, 'empty') and df.empty):
            df = self._load_klines_parquet(codes, start_override=warmup_start)
        if df is None or df.empty:
            raise RuntimeError(f"[veighna-host] 无数据: {ctx.market} {ctx.start_time}~{ctx.end_time}")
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

    def load_strategy(self, strategy_cls, strategy_config: Dict[str, Any]):
        self._strategy_impl = strategy_cls(config=strategy_config)
        self.bound_apis = bind_strategy_apis(self, self._strategy_impl, strict=False)

    # ================================================================
    # 桥回调（StrategyTemplate.on_bars 链内；trading 标志区分暖机期）
    # ================================================================

    def on_bridge_bars(self, dt: datetime, trading: bool) -> None:
        self._current_dt = dt
        if not trading:
            return   # 暖机期：不触发策略任务（native 从窗口首日起触发）
        self._sync_shadow()   # 上一根提交的单已在 new_bars 开头结算
        ctx = self._fh_context()
        for task in sorted(self._daily_tasks, key=lambda t: t['time']):
            try:
                task['func'](ctx)
            except Exception as e:
                import traceback
                print(f"[veighna-host] 回调 {task['func'].__name__} 异常: {e}")
                traceback.print_exc()
        self._record_equity()

    def _record_equity(self):
        try:
            total, mv = self._total_now()
            cash = self._cash_now()
            prev = self._equity_rows[-1]['total'] if self._equity_rows else (self.ctx.cash if self.ctx else 0)
            self._equity_rows.append({
                'date': self._current_dt.strftime('%Y-%m-%d') if self._current_dt else '',
                'cash': round(cash, 4), 'market_value': round(mv, 4),
                'total': round(total, 4),
                'returns': (total / prev - 1) if prev else 0.0,
            })
        except Exception as e:
            print(f"[veighna-host] 权益记录异常: {e}")

    # ================================================================
    # 影子账本：同步策略视角（native 同步撮合语义）
    # ================================================================

    def _trade_fee(self, t) -> tuple:
        """一笔 veighna 成交按 finhack 费率表算 (佣金, 税费)（market_context.split_trade_fee，与内置引擎同源）。

        【2026-12-20 用户裁决「六个宿主费率同源」】veighna 的 rates 只是「成交额×单一费率」，表达不了
        最低佣金 / 卖出印花税 / 监管费——引擎侧置 0，由影子账本逐笔扣。未注入费率（旧调用方）→ (0, 0)。
        """
        fees = getattr(self, '_fh_fees', None) or {}
        if not fees:
            return 0.0, 0.0
        from vnpy.trader.constant import Direction
        from finhack.library.market_context import split_trade_fee
        return split_trade_fee(float(t.price) * float(t.volume), t.direction != Direction.SHORT, fees)

    def _sync_shadow(self):
        """每 bar 开头：与引擎已结算状态对账 + 叠加在途挂单。

        已结算 = trades 现金流 + pos_data。在途 = active_limit_orders
        （D-N 提交未成交的单）——不加回会被 pos_data 读回旧持仓，
        策略重复下单实证（600036 卖 12600/买 6300）。
        提交视角（settled+outstanding）≈ native 同步撮合语义。
        """
        from vnpy.trader.constant import Direction
        cash = self.ctx.cash if self.ctx else 0.0
        for t in (getattr(self._engine, 'trades', None) or {}).values():
            v = float(t.price) * float(t.volume)
            cash += v if t.direction == Direction.SHORT else -v
            cash -= sum(self._trade_fee(t))   # 逐笔费用（佣金含最低 + 税 + 监管费），与 native 现金流同口径
        pos = {vt: int(p) for vt, p in
               (getattr(self._bridge, 'pos_data', None) or {}).items()
               if int(p or 0) != 0}
        for o in (getattr(self._engine, 'active_limit_orders', None) or {}).values():
            vol = int(o.volume or 0)
            if o.direction == Direction.LONG:
                pos[o.vt_symbol] = pos.get(o.vt_symbol, 0) + vol
                cash -= float(o.price) * vol
            else:
                pos[o.vt_symbol] = pos.get(o.vt_symbol, 0) - vol
                cash += float(o.price) * vol
            if pos[o.vt_symbol] == 0:
                pos.pop(o.vt_symbol)
        self._shadow_cash = cash
        self._shadow_pos = pos

    def _cash_now(self) -> float:
        """策略视角现金：已结算现金流 + 当日已提交未结算部分（提交价计）。"""
        return self._shadow_cash

    def _total_now(self):
        """总权益 = 影子现金 + 影子持仓×当前价。"""
        from finhack.trader.veighna.host import from_vt_symbol
        mv = 0.0
        bars = getattr(self._engine, 'bars', None) or {}
        for vt, pos in self._shadow_pos.items():
            bar = bars.get(vt)
            mv += abs(pos) * (bar.close_price if bar else
                              (self.get_current_price(None, from_vt_symbol(vt)) or 0.0))
        cash = self._cash_now()
        return cash + mv, mv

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
    # 行情域（直查预加载 df）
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
        raise NotImplementedError("[veighna-host] factors 未接入（v2 计划）")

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
    # 下单域：限价单（市价用当根收盘价模拟——D 提交 D+1 结算）
    # ================================================================

    def _vt_submit(self, symbol: str, side: str, volume: int, price=None):
        from finhack.trader.veighna.host import to_vt_symbol
        vt = to_vt_symbol(symbol)
        px = float(price) if price else (self.get_current_price(None, symbol) or 0.0)
        st = self._bridge
        vol = abs(int(volume))
        is_buy = str(side).upper().startswith('BUY')
        # 影子限仓：卖出不超影子持仓（引擎 D+1 结算，策略视角同步）
        if not is_buy:
            held = self._shadow_pos.get(vt, 0)
            vol = min(vol, max(held, 0))
            if vol <= 0:
                return None
        if is_buy:
            st.buy(vt, px, vol)
        else:
            st.sell(vt, px, vol)
        # 影子即时更新（提交价≈当根收盘≈成交价）
        self._shadow_pos[vt] = self._shadow_pos.get(vt, 0) + (vol if is_buy else -vol)
        if self._shadow_pos[vt] == 0:
            self._shadow_pos.pop(vt, None)
        self._shadow_cash += (-vol * px) if is_buy else (vol * px)
        self._order_log.append({
            'order_ref': None, 'symbol': symbol, 'side': str(side).upper(),
            'type': 'LIMIT' if price else 'MARKET(LIMIT@close)',
            'price': px, 'volume': vol,
            'ts': self._current_dt.isoformat() if self._current_dt else None,
        })

    def place_order(self, adapter_id, symbol, side, order_type, volume, price=None, **kw):
        return self._vt_submit(symbol, getattr(side, 'value', side), int(volume), price)

    def order_buy(self, context, symbol, volume, price=None, **kw):
        return self._vt_submit(symbol, 'BUY', int(volume), price)

    def order_sell(self, context, symbol, volume, price=None, **kw):
        return self._vt_submit(symbol, 'SELL', int(volume), price)

    def order_short(self, context, symbol, volume, price=None, **kw):
        raise NotImplementedError("[veighna-host] 组合引擎 v1 不做空")

    def close_short(self, context, symbol, volume=None, price=None, **kw):
        raise NotImplementedError("[veighna-host] 组合引擎 v1 不做空")

    def close_long(self, context, symbol, volume=None, price=None, **kw):
        vol = volume
        if vol is None:
            for p in self.get_positions(context):
                if p.symbol == symbol:
                    vol = p.volume
        return self._vt_submit(symbol, 'SELL', int(vol or 0), price) if vol else None

    def cancel_order(self, order_id, **kw):
        return False

    # ================================================================
    # 查询域
    # ================================================================

    def get_positions(self, context=None, symbol=None, **kw):
        out = []
        for vt, pos in self._shadow_pos.items():
            vol = int(pos or 0)
            if not vol:
                continue
            sym = from_vt_symbol(vt)
            out.append(_Pos(sym, vol, self.get_current_price(None, sym) or 0.0))
        return out

    def get_account(self, context=None, **kw):
        total, mv = self._total_now()
        return _Account(total - mv, total, mv)

    def get_cash(self, context=None, **kw):
        return self.get_account(context).cash_available

    def get_orders(self, **kw):
        return list(self._order_log)

    def get_trades(self, context=None, **kw):
        eng = self._engine
        out = []
        for t in (getattr(eng, 'trades', None) or {}).values():
            d = getattr(t, 'direction', None)
            side = 'SELL' if str(getattr(d, 'value', d)) in ('空', 'SHORT') else 'BUY'
            out.append(_FillView(
                symbol=from_vt_symbol(getattr(t, 'vt_symbol', '')),
                side=side, volume=getattr(t, 'volume', None),
                price=getattr(t, 'price', None),
                order_id=getattr(t, 'vt_orderid', None)))
        return out

    # ================================================================
    # 配置域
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

    def build_result(self) -> VendorResult:
        eng = self._engine
        r = VendorResult()
        # orders/trades：从引擎成交记录 + 本宿主 order_log 合成
        trades = list((getattr(eng, 'trades', None) or {}).values())
        rows = []
        filled_by_symbol: Dict[str, List[Any]] = {}
        for t in trades:
            filled_by_symbol.setdefault(from_vt_symbol(t.vt_symbol), []).append(t)
        for e in self._order_log:
            sym = e['symbol']
            # 同标的按提交序消耗成交记录（一单一成交）
            tl = filled_by_symbol.get(sym, [])
            t = tl.pop(0) if tl else None
            rows.append({
                'order_id': e.get('order_ref') or (t.vt_orderid if t else None),
                'symbol': sym, 'side': e['side'], 'type': e['type'],
                'price': e['price'], 'volume': float(e['volume']),
                'filled_volume': float(t.volume) if t else 0.0,
                'avg_fill_price': float(t.price) if t else 0.0,
                'status': 'FILLED' if t else 'SUBMITTED',
                'submit_ts': e['ts'], 'fill_ts': str(t.datetime) if t else None,
            })
        r.orders_df = pd.DataFrame(rows)
        trows = [{
            'order_id': getattr(t, 'vt_orderid', None),
            'symbol': from_vt_symbol(t.vt_symbol),
            'side': str(getattr(getattr(t, 'direction', None), 'value', '')),
            'price': float(t.price), 'volume': float(t.volume),
            'commission': round(self._trade_fee(t)[0], 6), 'tax': round(self._trade_fee(t)[1], 6),
            'ts': str(t.datetime),
        } for t in trades]
        r.trades_df = pd.DataFrame(trows)
        # equity：前置初始资金行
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
                  'capability': capability_matrix('veighna'),
                  'capability_gaps': self.capability_gaps,
                  'order_log': self._order_log}
        return r
