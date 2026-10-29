# -*- coding: utf-8 -*-
"""UnitraderHost：unitrader vendor 宿主（ITraderHost 同构面）。

数据回放驱动（parquet 直读，跨 env 无 runtime 依赖）+ 交易日历推进 +
run_daily 调度 → ExecutionChannel 调用。paper 通道下与回测引擎同数据
同策略可对账；实盘通道接通后同一 host 面零改动切换。
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import pandas as pd


class UnitraderHost:
    """23-API 宿主（duck-typing ITraderHost）。"""

    def __init__(self):
        self.ctx = None
        self.channel = None
        self._strategy_impl = None
        self.bound_apis: List[str] = []
        self._daily_tasks: List[Dict[str, Any]] = []
        self._current_dt: Optional[datetime] = None
        self._klines: Optional[pd.DataFrame] = None
        self._klines_loaded = False
        self._equity_rows: List[Dict[str, Any]] = []
        self._g: Dict[str, Any] = {}
        self._smoke_tag = 'unitrader'

    # ================================================================
    # 装配
    # ================================================================
    def setup(self, ctx, channel) -> None:
        self.ctx = ctx
        self.channel = channel

    def load_strategy(self, strategy_cls, strategy_config: Dict[str, Any]):
        self._strategy_impl = strategy_cls(config=strategy_config)

    # ---- 数据（bt host 同款 parquet 直读）----
    def _load_klines_parquet(self, codes=None, start_override=None):
        base = os.path.join(self.ctx.project_path, 'data', 'market', 'kline',
                            'codebased', self.ctx.market, self.ctx.freq)
        start = start_override or self.ctx.start_time
        y0, y1 = int(start[:4]), int(self.ctx.end_time[:4])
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

    def _ensure_klines(self, codes=None):
        if self._klines_loaded:
            return
        df = self._load_klines_parquet(codes)
        if df is None or df.empty:
            raise RuntimeError(
                f"[ut-host] 无数据: {self.ctx.market} {self.ctx.start_time}~{self.ctx.end_time}")
        self._klines = df
        self._klines_loaded = True

    # ================================================================
    # 回放主循环
    # ================================================================
    def run(self):
        from finhack.trader.vendor_common.base import VendorResult, compute_summary

        ctx = self.ctx
        self._ensure_klines(None)
        kl = self._klines
        days = sorted({t.date() for t in kl.index.get_level_values('time')})

        st = self._strategy_impl
        if st is None:
            raise RuntimeError("[ut-host] 策略未加载")
        from finhack.trader.vendor_common.base import bind_strategy_apis
        self.bound_apis = bind_strategy_apis(self, st, strict=False)
        if hasattr(st, 'initialize'):
            st.initialize(self._fh_context())

        task_days = {t['time']: t for t in self._daily_tasks}
        last_px_day = {}  # code → (day, price) 当日已见收盘
        for d in days:
            day_df = kl[kl.index.get_level_values('time').date == d]
            if day_df.empty:
                continue
            close_map = day_df.groupby(level='code')['close'].last()
            for code, px in close_map.items():
                self.channel.on_bar_price(str(code), float(px))
                last_px_day[str(code)] = (d, float(px))
            # 快照时间取当日 23:59（收盘后视角：当日 close 已知）
            self._current_dt = datetime.combine(d + timedelta(days=1),
                                                datetime.min.time())
            for tstr in sorted(task_days):
                hh, mm = int(tstr[:2]), int(tstr[3:5])
                # 调度时刻在收盘后视角统一补放（回测等价：当日收盘数据可见）
                self._current_dt = datetime.combine(d, datetime.min.time()) \
                    .replace(hour=hh, minute=mm)
                try:
                    task_days[tstr]['func'](self._fh_context())
                except Exception as e:
                    print(f"[ut-host] 回调 {task_days[tstr]['func'].__name__} 异常: {e}")
            # 日终权益（收盘价快照）
            acct = self.channel.get_account()
            self._equity_rows.append({'date': str(d), 'total': acct['total'],
                                      'cash': acct['cash'],
                                      'market_value': acct['market_value']})

        res = self.build_result()
        return res

    def build_result(self):
        from finhack.trader.vendor_common.base import VendorResult, compute_summary

        res = VendorResult()
        res.orders_df = pd.DataFrame([
            {'order_id': o['order_id'], 'symbol': o['symbol'], 'side': o['side'],
             'type': 'MARKET' if o.get('price') else 'LIMIT',
             'price': o.get('price'), 'volume': o['volume'],
             'status': o['status'], 'ts': self._current_dt.isoformat()
             if self._current_dt else None}
            for o in self.channel.orders.values()])
        res.trades_df = pd.DataFrame(self.channel.fills)
        if self._equity_rows:
            eq = pd.DataFrame(self._equity_rows)
            eq['date'] = pd.to_datetime(eq['date'])
            first = eq.iloc[0]
            eq2 = pd.concat([pd.DataFrame([{
                'date': first['date'] - timedelta(days=1),
                'total': self.ctx.cash, 'cash': self.ctx.cash, 'market_value': 0.0}]),
                eq], ignore_index=True)
            res.equity_df = eq2
            res.summary = compute_summary(eq2, res.trades_df)
        res.meta = {
            'vendor': 'unitrader',
            'channel': self.channel.name,
            'fill_semantics': {
                'entry_price': 'current_day_close（paper 回放）',
                'partial_fill': False, 'liquidity': False,
                't_plus_1': False, 'fees': False,
            },
        }
        return res

    # ================================================================
    # 策略 API（23 面子集，语义同 backtest_trader）
    # ================================================================
    def _fh_context(self):
        return {'current_dt': self._current_dt, 'g': self._g}

    # 调度
    def run_daily(self, func, time="09:30", **kw):
        self._daily_tasks.append({'func': func, 'time': time})

    def run_weekly(self, func, weekday=None, time="09:30", **kw):
        self._daily_tasks.append({'func': func, 'time': time, '_weekly': weekday})

    def run_monthly(self, func, monthday=1, time="09:30", **kw):
        self._daily_tasks.append({'func': func, 'time': time, '_monthly': monthday})

    def run_interval(self, func, seconds=60, **kw):
        raise NotImplementedError("[ut-host] run_interval 暂未接入回放泵")

    # 行情
    def get_klines(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        self._ensure_klines(None)
        df = self._klines
        if freq and freq != self.ctx.freq:
            return None
        if start_time:
            df = df[df.index.get_level_values('time') >= pd.Timestamp(start_time)]
        if end_time:
            # 【end 语义对齐】纯日期 end_time 补到当日末（bar 时间戳 09:30/15:00
            # 晚于当日 00:00 会把"当日"bar 排除，T-1 信号变 T-2）。与 native
            # DataCenter 及各 vendor host 的 end 语义修复一致。
            _end = pd.Timestamp(end_time)
            if _end == _end.normalize():
                _end = _end + pd.Timedelta(hours=23, minutes=59, seconds=59)
            df = df[df.index.get_level_values('time') <= _end]
        if codes:
            cl = [codes] if isinstance(codes, str) else list(codes)
            df = df[df.index.get_level_values('code').isin(cl)]
        return df if not df.empty else None

    def get_quotes(self, codes, freq=None, time=None, fields=None, **kw):
        rows = []
        cl = [codes] if isinstance(codes, str) else list(codes)
        for c in cl:
            base = str(c).split('_')[0]
            acct_px = None
            pos = self.channel.positions.get(base)
            if pos and pos.get('last_price'):
                acct_px = pos['last_price']
            if acct_px is None and self._klines is not None:
                try:
                    sub = self._klines.xs(base, level='code')
                    if not sub.empty:
                        acct_px = float(sub['close'].iloc[-1])
                except KeyError:
                    pass
            if acct_px:
                rows.append({'code': base, 'close': acct_px})
        return pd.DataFrame(rows) if rows else pd.DataFrame()

    def get_current_price(self, code, time=None, **kw):
        q = self.get_quotes(code)
        if not q.empty:
            return float(q['close'].iloc[0])
        return None

    def get_factors(self, *a, **kw):
        raise NotImplementedError("[ut-host] 因子面走 research 通道，暂未接入")

    def get_stock_list(self, market=None, use_cache=True, **kw):
        self._ensure_klines(None)
        return sorted({str(c) for c in self._klines.index.get_level_values('code')})

    def get_trading_calendar(self, start_time=None, end_time=None, **kw):
        self._ensure_klines(None)
        days = sorted({t for t in self._klines.index.get_level_values('time').date})
        if start_time:
            days = [d for d in days if str(d) >= start_time[:10]]
        if end_time:
            days = [d for d in days if str(d) <= end_time[:10]]
        return days

    # 下单（channel 转发；签名对齐 unitrader BaseAdapter，side 经通道 map_side 归一）
    def place_order(self, adapter_id, symbol, side, order_type, volume, price=None,
                    position_effect=None, client_order_id=None, **kw):
        return self.channel.place_order(symbol, getattr(side, 'value', side), volume,
                                        price,
                                        order_type=str(getattr(order_type, 'value', order_type or 'MARKET')).upper(),
                                        position_effect=position_effect,
                                        client_order_id=client_order_id)

    def cancel_order(self, order_id, **kw):
        return self.channel.cancel_order(order_id)

    def order_buy(self, context, symbol, volume, price=None, **kw):
        return self.channel.place_order(symbol, 'BUY', volume, price,
                                        client_order_id=kw.get('client_order_id'))

    def order_sell(self, context, symbol, volume, price=None, **kw):
        return self.channel.place_order(symbol, 'SELL', volume, price,
                                        client_order_id=kw.get('client_order_id'))

    def order_short(self, context, symbol, volume, price=None, **kw):
        # finhack SHORT_OPEN → unitrader SELL+OPEN（channels.map_side 归一；
        # paper 股票语义无券拒单，实盘期货/永续通道接通后生效）
        return self.channel.place_order(symbol, 'SHORT_OPEN', volume, price)

    def close_short(self, context, symbol, volume=None, price=None, **kw):
        # SHORT_CLOSE → BUY+CLOSE；缺省全平需通道提供 position_side=SHORT 持仓
        vol = volume
        if vol is None:
            for p in self.channel.get_positions():
                if p.get('symbol') == symbol and str(p.get('position_side', '')).upper() == 'SHORT':
                    vol = p['volume']
        if not vol:
            raise ValueError("[ut-host] close_short 需显式 volume（或通道提供 position_side=SHORT 持仓）")
        return self.channel.place_order(symbol, 'SHORT_CLOSE', vol, price)

    def close_long(self, context, symbol, volume=None, price=None, **kw):
        vol = volume
        if vol is None:
            for p in self.channel.get_positions():
                if p['symbol'] == symbol:
                    vol = p['volume']
        return self.channel.place_order(symbol, 'SELL', vol, price) if vol else None

    def sell_all_stocks(self, **kw):
        oids = []
        for p in self.channel.get_positions():
            oids.append(self.channel.place_order(p['symbol'], 'SELL', p['volume']))
        return oids

    # 查询
    def get_orders(self, **kw):
        return list(self.channel.orders.values())

    def get_trades(self, context=None, **kw):
        class _F:
            def __init__(self, f):
                self.__dict__.update(f)
        return [_F(f) for f in self.channel.fills]

    def get_account(self, **kw):
        return self.channel.get_account()

    def get_positions(self, context=None, symbol=None, **kw):
        class _P:
            def __init__(self, p):
                self.__dict__.update(p)
        out = self.channel.get_positions()
        if symbol:
            out = [p for p in out if p['symbol'] == symbol]
        return [_P(p) for p in out]

    def get_cash(self, context=None, **kw):
        return self.channel.get_account()['available']

    # 配置（paper 通道零费用口径，差异进白名单）
    def set_benchmark(self, code):
        self._g.setdefault('benchmark', code)

    def set_option(self, key, value):
        self._g.setdefault('options', {})[key] = value

    def set_order_cost(self, cost, type="stock"):
        pass  # paper 零费用

    def set_slippage(self, slippage):
        pass

    def set_funding_rate(self, cfg):
        pass
