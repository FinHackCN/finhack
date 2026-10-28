# -*- coding: utf-8 -*-
"""
NautilusTrader vendor 宿主（v1：cn_stock 1d 冒烟 → 逐市场扩展）

职责（见 vendor_common/base.py::ITraderHost）：
1. 数据：finhack DataCenter → nautilus Bar（数据单源原则，与 native 同一视图）
2. 桥接：finhack 策略（23 方法 API 面）→ nautilus Strategy 事件模型
3. 撮合：nautilus BacktestEngine + add_venue(bar_execution)
4. 回收：engine 报表 → VendorResult（五表 + summary + meta）

已知语义差异（对账白名单，meta.fills_semantics 记录）：
- 入场价：native=当日收盘撮合；nautilus bar_execution=下一根 bar open 撮合
  （nautilus matching_engine/mod.rs process_bar：open 以市价撮合缺口）
- 订单流（笔数/方向/时序/数量）应严格一致，价格差异进白名单。
"""
from __future__ import annotations

import os
import types
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import pandas as pd

from finhack.trader.vendor_common.base import (
    VendorContext, VendorResult, bind_strategy_apis, compute_summary,
    capability_matrix,
)


class _Pos:
    """nautilus Position → finhack 策略可见的持仓视图（p.symbol/p.volume）。"""
    def __init__(self, symbol: str, volume: int, avg_price: float):
        self.symbol = symbol
        self.volume = volume
        self.avg_price = avg_price
        # 与 bt/rq/vn host 对齐：v1 探针打印 {p.cost_price:.4f}，
        # 缺属性 AttributeError 会中断策略回调（day2 卖单被吞实测根因）
        self.cost_price = avg_price


class _Account:
    """finhack 策略可见的账户视图（cash_available/total_assets）。"""
    def __init__(self, cash: float, total: float, market_value: float = 0.0):
        self.cash_available = cash
        self.total_assets = total
        self.market_value = market_value


class NautilusHost:
    """ITraderHost 实现：在 nautilus BacktestEngine 内驱动 finhack 策略。

    v1 面向日线（1d）策略：每根 bar 到达 = 该交易日收盘事件，
    按 time 顺序触发当日注册的 run_daily 回调（与 native 调度语义对齐：
    native 在 09:25/09:35 等时刻调用，本桥在 bar 到达时顺序补放）。
    """

    def __init__(self):
        self.ctx: Optional[VendorContext] = None
        self.capability_gaps: List[str] = []
        # 运行期状态
        self._klines: Optional[pd.DataFrame] = None   # 预加载全窗口（数据单源）
        self._current_dt: Optional[datetime] = None   # 策略视角的当前时间
        self._daily_tasks: List[Dict[str, Any]] = []  # run_daily 注册队列
        self._g: Dict[str, Any] = {}                  # 策略全局变量命名空间
        self._equity_rows: List[Dict[str, Any]] = []
        self._order_log: List[Dict[str, Any]] = []    # finhack 侧下单记录（对账主键）
        self._engine = None
        self._venue_name = "SIMFINHACK"
        self._instrument_ids: Dict[str, Any] = {}
        self._strategy_impl = None                    # finhack 策略实例
        self._meta_fill_semantics = {
            'entry_price': 'next_bar_open',           # native 为 current_bar_close
            'partial_fill': True, 'liquidity': 'optional(默认关)',
            't_plus_1': 'venue配置(默认关)', 'modify': 'native支持',
        }

    # ================================================================
    # 生命周期
    # ================================================================

    def setup(self, ctx: VendorContext) -> None:
        self.ctx = ctx
        self._klines_loaded = False

    def _ensure_klines(self, codes=None):
        """惰性加载 klines（load_strategy 后才知 universe，按需过滤降载）。

        数据单源：优先 finhack DataCenter（native 同接口）；解释器缺依赖时
        直接读同源 parquet。暖机：预载窗口前 95 天（仅供信号热身期计算，
        bar 灌入仍限窗口内）——对齐 native DataCenter 预加载行为，否则
        rolling(slow) 迟启动导致跨引擎笔数不可比（实测 10 vs 18 笔）。
        """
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
            print(f"[nautilus-host] DataCenter 不可用（{type(e).__name__}: {e}），回退 parquet 直读", flush=True)
        if df is None or (hasattr(df, 'empty') and df.empty):
            df = self._load_klines_parquet(codes, start_override=warmup_start)
        if df is None or df.empty:
            raise RuntimeError(f"[nautilus-host] 无数据: {ctx.market} {ctx.start_time}~{ctx.end_time}")
        names = getattr(df.index, 'names', None) or []
        if 'time' not in names:
            df = df.set_index(['time', 'code']) if 'time' in df.columns else df.set_index(df.columns[0])
        if 'code' not in (getattr(df.index, 'names', None) or []):
            # 单级 time 索引且无 code 列：兜底构造
            if 'code' in df.columns:
                df = df.reset_index().set_index(['time', 'code'])
        self._klines = df.sort_index()
        self._klines_loaded = True

    def _load_klines_parquet(self, codes=None, start_override=None):
        """直读 demo_project 的按年 parquet（与 DataCenter 同源文件）。"""
        import glob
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
        """兜底标的池：从预加载 klines 取代码唯一值前 N。"""
        names = getattr(self._klines.index, 'names', None) or []
        if 'code' in names:
            codes = self._klines.index.get_level_values('code').unique().tolist()
            return [str(c) for c in codes[:limit]]
        if 'code' in self._klines.columns:
            return [str(c) for c in self._klines['code'].unique()[:limit]]
        return []

    def load_strategy(self, strategy_cls, strategy_config: Dict[str, Any]):
        """实例化 finhack 策略并绑定 API（nautilus 侧由 FinhackBridgeStrategy 持有本宿主）。"""
        self._strategy_impl = strategy_cls(config=strategy_config)
        self.bound_apis = bind_strategy_apis(self, self._strategy_impl, strict=False)

    # ================================================================
    # 调度域（v1：daily；weekly/monthly/interval 见 capability_gaps）
    # ================================================================

    def run_daily(self, func, time="14:50:00"):
        self._daily_tasks.append({'func': func, 'time': time})

    def run_weekly(self, func, weekday=None, time="09:30"):
        # v1 未实现（nautilus Clock 可实现，后续版本）
        pass

    def run_monthly(self, func, monthday=1, time="09:30"):
        pass

    def run_interval(self, func, seconds=60):
        pass

    # ================================================================
    # 行情域（直查预加载 DataFrame：与 native 同数据同视图）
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
        # time 索引（MultiIndex time,code 或 Index time）
        def _to_ts(x):
            return pd.Timestamp(x)
        if hasattr(df.index, 'names') and 'time' in (df.index.names or []):
            tidx = df.index.get_level_values('time')
        else:
            tidx = df.index
        keep = pd.Series(True, index=tidx)
        if start_time is not None:
            keep &= tidx >= _to_ts(start_time)
        if end_time is not None:
            keep &= tidx <= _to_ts(end_time)
        # 防未来函数双保险：end_time 不晚于策略当前日期（native daily_close_time 守卫同语义）
        if self._current_dt is not None:
            keep &= tidx <= pd.Timestamp(self._current_dt)
        out = df[keep.values]
        return out.sort_index()

    def get_klines(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        return self._kline_view(codes, start_time, end_time)

    def get_kline(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        return self._kline_view(codes, start_time, end_time)

    def get_price(self, code, time=None):
        return self.get_current_price(code, time)

    def get_quotes(self, codes, freq=None, time=None, fields=None):
        df = self._kline_view(codes, None, time)
        return df[fields] if fields and not df.empty else df

    def get_factors(self, names, codes, start_time=None, end_time=None, freq=None):
        raise NotImplementedError("[nautilus-host] factors 未接入（v2 计划）")

    def get_stock_list(self, market=None, use_cache=True):
        try:
            return self._dc.get_stock_list(market=market or self.ctx.market, use_cache=use_cache)
        except Exception:
            codes = self._klines.index.get_level_values('code').unique().tolist() \
                if 'code' in (getattr(self._klines.index, 'names', None) or []) else []
            return codes

    def get_trading_calendar(self, start_time=None, end_time=None):
        tidx = self._klines.index.get_level_values('time') if 'time' in (getattr(self._klines.index, 'names', None) or []) else self._klines.index
        return sorted({pd.Timestamp(t).strftime('%Y-%m-%d') for t in tidx})

    def get_current_price(self, context, code, time=None):
        # 对齐 native 签名 get_current_price_sync(context, code)（L1250）：context 首位
        df = self._kline_view([code], None, None)
        if df.empty:
            return None
        return float(df['close'].iloc[-1])

    # ================================================================
    # 下单域：finhack 语义 → nautilus 订单
    # ================================================================

    def _to_nautilus_order(self, symbol: str, side: str, volume: int, price=None):
        """side: BUY/SELL（finhack Side 枚举值或字符串）。返回提交后的 client_order_id。"""
        from nautilus_trader.model import OrderSide, Price, Quantity
        factory = self._bridge.order_factory
        instrument_id = self._instrument_ids[symbol]
        o_side = OrderSide.BUY if str(side).upper().endswith('BUY') else OrderSide.SELL
        # 小数市场（crypto 0.01 BTC）：int() 截 0 → Quantity not positive 报错。
        # 精度自适应：v>=1 取整（整数股/手），v<1 保留 8 位小数（crypto 精度）。
        v = float(volume)
        if v >= 1:
            qty = Quantity(int(v), 0)
        else:
            qty = Quantity(round(v, 8), 8)
        if price is not None:
            order = factory.limit(instrument_id, o_side, qty, Price(float(price), 2))
        else:
            order = factory.market(instrument_id, o_side, qty)
        self._bridge.submit_order(order)
        self._order_log.append({
            'order_ref': order.client_order_id.value,
            'symbol': symbol, 'side': str(side), 'type': 'LIMIT' if price else 'MARKET',
            'price': price, 'volume': round(float(volume)),
            'ts': self._current_dt.isoformat() if self._current_dt else None,
        })
        return order.client_order_id.value

    def place_order(self, adapter_id, symbol, side, order_type, volume, price=None, **kw):
        return self._to_nautilus_order(symbol, getattr(side, 'value', side), int(volume), price)

    def cancel_order(self, order_id, **kw):
        from finhack.trader.vendor_common.base import capability_matrix  # noqa
        # nautilus：从 cache 取单撤销
        order = self._bridge.cache.order(order_id) if hasattr(self._bridge, 'cache') else None
        if order is not None:
            self._bridge.cancel_order(order)
            return True
        return False

    # ================================================================
    # 查询域：nautilus 状态 → finhack 视图
    # ================================================================

    def get_positions(self, context=None, symbol=None, **kw):
        out = []
        for p in self._bridge.cache.positions_open():
            sym = str(p.instrument_id.symbol.value)
            vol = int(p.quantity.as_double())
            if vol:
                px = self.get_current_price(None, sym) or float(p.avg_px_open() or 0)
                out.append(_Pos(sym, vol, px))
        return out

    def get_account(self, context=None, **kw):
        from nautilus_trader.model import Venue
        account = self._bridge.portfolio.account(Venue(self._venue_name))
        cash = 0.0
        total_eq = 0.0
        if account is not None:
            # 现金：balances_total() -> dict[Currency, Money]
            cash = sum(float(m.as_double()) for m in account.balances_total().values())
            # 总权益自算：cash + 持仓市值（latest 价）——不依赖 total_pnls 的口径
            #（其含已实现/浮动拆分细节，持有期会漏计市值造成假回撤，实测 -58% 毛刺）
            mv = 0.0
            for p in self._bridge.cache.positions_open():
                sym = str(p.instrument_id.symbol.value)
                vol = int(p.quantity.as_double())
                if not vol:
                    continue
                sym_clean = sym.split('.')[0] + '.' + sym.split('.')[1] if sym.count('.') >= 2 else sym
                px = self.get_current_price(None, sym) or float(p.avg_px_open() or 0)
                mv += abs(vol) * px
            total_eq = cash + mv
        else:
            mv = 0.0
            total_eq = cash
        mv = total_eq - cash
        return _Account(cash, total_eq, mv)

    def get_cash(self, context=None):
        return self.get_account().cash_available

    def get_orders(self, context=None, **kw):
        return self._bridge.cache.orders()

    def get_trades(self, context=None, **kw):
        # nautilus rc7 Cache 无 orders_filled（orders_closed 存在）——
        # 过滤 FILLED 状态单保证语义一致
        return [o for o in self._bridge.cache.orders()
                if getattr(o.status, 'value', str(o.status)) == 'FILLED']

    # ================================================================
    # 便利域（与 order_buy_sync 同语义：市价/限价直接转发）
    # ================================================================

    def order_buy(self, context, symbol, volume, price=None, **kw):
        return self._to_nautilus_order(symbol, 'BUY', self._norm_vol(volume), price)

    def order_sell(self, context, symbol, volume, price=None, **kw):
        return self._to_nautilus_order(symbol, 'SELL', self._norm_vol(volume), price)

    @staticmethod
    def _norm_vol(volume) -> float:
        """整数市场去尾差；小数市场（crypto）保留（int() 截 0 实测）。"""
        v = float(volume)
        return int(v) if v >= 1 else v

    def order_short(self, context, symbol, volume, price=None, **kw):
        # 现货市场做空准入与 native 对齐：拒绝（native 3396e99 修复后语义）
        print(f"[nautilus-host] order_short 拒绝（现货市场，与 native 一致）: {symbol}")
        return None

    def close_short(self, context, symbol, volume=None, price=None, **kw):
        return None

    def close_long(self, context, symbol, volume=None, price=None, **kw):
        pos = next((p for p in self.get_positions() if p.symbol == symbol), None)
        if pos is None:
            return None
        vol = int(volume or pos.volume)
        return self._to_nautilus_order(symbol, 'SELL', min(vol, pos.volume), price)

    def sell_all_stocks(self, context=None, **kw):
        refs = []
        for p in self.get_positions():
            refs.append(self._to_nautilus_order(p.symbol, 'SELL', p.volume))
        return refs

    # ================================================================
    # 配置域（v1 记录进 ctx；费用参数在 add_venue 时统一生效）
    # ================================================================

    def set_benchmark(self, code):
        if self.ctx:
            self.ctx.benchmark = code

    def set_option(self, key, value):
        if self.ctx:
            self.ctx.extra[key] = value

    def set_order_cost(self, cost, type="stock"):
        if self.ctx:
            self.ctx.order_cost = {'open_tax': getattr(cost, 'open_tax', 0),
                                   'close_tax': getattr(cost, 'close_tax', 0),
                                   'open_commission': getattr(cost, 'open_commission', 0),
                                   'close_commission': getattr(cost, 'close_commission', 0),
                                   'min_commission': getattr(cost, 'min_commission', 0)}

    def set_slippage(self, slippage):
        if self.ctx:
            self.ctx.slippage = {'value': getattr(slippage, 'value', slippage)}

    def set_funding_rate(self, cfg):
        if self.ctx:
            self.ctx.extra['funding_rate'] = {'mode': getattr(cfg, 'mode', 'fixed'),
                                              'rate': getattr(cfg, 'rate', 0.0001)}

    # ================================================================
    # 事件泵（由 FinhackBridgeStrategy 回调驱动）
    # ================================================================

    def on_bar_close(self, bar_dt: datetime):
        """每根日线 bar 到达：更新时间线 → 触发当日回调 → 记录权益。"""
        self._current_dt = bar_dt
        context = {'current_dt': bar_dt, 'g': self._g, 'scheduled_tasks': self._daily_tasks}
        if self._strategy_impl is not None:
            for task in sorted(self._daily_tasks, key=lambda t: t['time']):
                try:
                    task['func'](context)
                except Exception as e:  # 单回调失败不中断回测（native 容错同）
                    import traceback
                    print(f"[nautilus-host] 回调 {task['func'].__name__} 异常: {e}")
                    traceback.print_exc()
        self._record_equity(bar_dt)

    def on_strategy_start(self):
        context = {'current_dt': self._current_dt, 'g': self._g, 'scheduled_tasks': self._daily_tasks}
        if self._strategy_impl is not None and hasattr(self._strategy_impl, 'initialize'):
            self._strategy_impl.initialize(context)
        for name in ('on_strategy_start', 'before_trading_start'):
            fn = getattr(self._strategy_impl, name, None)
            if callable(fn):
                fn(context)

    def on_strategy_end(self):
        if self._strategy_impl is None:
            return
        context = {'current_dt': self._current_dt, 'g': self._g, 'scheduled_tasks': self._daily_tasks}
        fn = getattr(self._strategy_impl, 'on_strategy_end', None)
        if callable(fn):
            fn(context)

    def _record_equity(self, dt: datetime):
        try:
            acct = self.get_account()
            prev_total = self._equity_rows[-1]['total'] if self._equity_rows else self.ctx.cash
            self._equity_rows.append({
                'date': dt.strftime('%Y-%m-%d'),
                'cash': round(acct.cash_available, 4),
                'market_value': round(acct.market_value, 4),
                'total': round(acct.total_assets, 4),
                'returns': (acct.total_assets / prev_total - 1) if prev_total else 0.0,
            })
        except Exception as e:
            print(f"[nautilus-host] 权益记录异常: {e}")

    # ================================================================
    # 结果回收
    # ================================================================

    def build_result(self) -> VendorResult:
        r = VendorResult()
        # orders/trades：nautilus 报表 + finhack 下单日志对齐
        try:
            orders = self._engine.generate_orders_report()
            fills = self._engine.generate_order_fills_report()
        except Exception as e:
            print(f"[nautilus-host] 报表生成异常: {e}")
            orders, fills = pd.DataFrame(), pd.DataFrame()
        if orders is not None and not orders.empty:
            r.orders_df = orders.reset_index() if orders.index.name else orders
        if fills is not None and not fills.empty:
            r.trades_df = fills.reset_index() if fills.index.name else fills
        # 前置初始资金行（与 native_host._equity_df 对称：total_return 以初始资金为基，
        # 对齐引擎官方绩效口径）——copy 后插入，不污染逐日记录。
        # 日期用回测 start_time（compute_summary 年化需 pd.Timestamp 可解析）。
        eq_rows = list(self._equity_rows)
        if self.ctx and eq_rows:
            eq_rows.insert(0, {'date': str(self.ctx.start_time or '1970-01-01'),
                               'cash': self.ctx.cash,
                               'market_value': 0.0, 'total': self.ctx.cash,
                               'returns': 0.0})
        r.equity_df = pd.DataFrame(eq_rows)
        try:
            pos = self._engine.generate_positions_report()
            if pos is not None and not pos.empty:
                r.positions_df = pos.reset_index() if pos.index.name else pos
        except Exception:
            pass
        r.summary = compute_summary(r.equity_df, r.trades_df)
        r.summary['orders_submitted'] = len(self._order_log)
        r.summary['bound_apis'] = len(getattr(self, 'bound_apis', []))
        r.meta = {'ctx': self.ctx.snapshot() if self.ctx else {},
                  'fills_semantics': self._meta_fill_semantics,
                  'capability': capability_matrix('nautilus'),
                  'capability_gaps': self.capability_gaps,
                  'order_log': self._order_log}
        return r

    # 桥接器注入（FinhackBridgeStrategy 构造时回填 self._bridge）
    _quote_currency = None
