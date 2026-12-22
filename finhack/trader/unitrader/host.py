# -*- coding: utf-8 -*-
"""UnitraderHost：unitrader vendor 宿主（ITraderHost 同构面）。

数据回放驱动（parquet 直读，跨 env 无 runtime 依赖）+ 交易日历推进 +
run_daily 调度 → ExecutionChannel 调用。paper 通道下与回测引擎同数据
同策略可对账；实盘通道接通后同一 host 面零改动切换。
"""
from __future__ import annotations

import math
import os
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import pandas as pd


class UnitraderHost:
    """23-API 宿主（duck-typing ITraderHost）。"""

    def __init__(self):
        self.ctx = None
        self.channel = None
        self.ledger = None          # PaperLedger（三张表埋点，M8-1b）
        self._strategy_impl = None
        self.bound_apis: List[str] = []
        self._daily_tasks: List[Dict[str, Any]] = []
        self._current_dt: Optional[datetime] = None
        self._klines: Optional[pd.DataFrame] = None
        self._klines_loaded = False
        self._equity_rows: List[Dict[str, Any]] = []
        self._g: Dict[str, Any] = {}
        self._smoke_tag = 'unitrader'
        self._bad_frames = 0           # 回放泵跳过的畸形 bar 数（可见性）

    # ================================================================
    # 装配
    # ================================================================
    def setup(self, ctx, channel, ledger=None) -> None:
        self.ctx = ctx
        self.channel = channel
        self.ledger = ledger

    def attach_ledger(self, ledger) -> None:
        """挂载三张表账本（日终快照埋点用）。"""
        self.ledger = ledger

    def load_strategy(self, strategy_cls, strategy_config: Dict[str, Any]):
        self._strategy_impl = strategy_cls(config=strategy_config)

    # ---- 数据（bt host 同款 parquet 直读）----
    # 回看预热窗：策略（如 ma_cross 90 日均线）在首日就需要 start_time 之前的
    # 历史——与 native DataCenter 的回看能力对齐，否则首段信号全灭。
    WARMUP_DAYS = 120  # 日历日；可用 ctx.extra['warmup_days'] 覆盖

    def _load_klines_parquet(self, codes=None, start_override=None):
        base = os.path.join(self.ctx.project_path, 'data', 'market', 'kline',
                            'codebased', self.ctx.market, self.ctx.freq)
        start = start_override or self.ctx.start_time
        warmup = int((getattr(self.ctx, 'extra', None) or {}).get(
            'warmup_days', self.WARMUP_DAYS))
        try:
            start = str(pd.Timestamp(start) - pd.Timedelta(days=warmup))[:10]
        except Exception:
            pass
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
            # 【v19 2026-12-16】原来是一行 RuntimeError 的 traceback；现在说清缺什么、怎么办，命令行退出码 4
            from finhack.library.user_error import UserFacingError
            # 【2026-12-22 净室走查 B24】行情 CSV 在、只是 parquet 缓存没建（手工拷入 / demo init 放进来的数据就是这样），
            # 原来一律说「先采行情」，把人引向采集；现在先看区间那几年有没有 CSV，有就只让他转缓存。
            import glob as _glob
            base = os.path.join(str(self.ctx.project_path), 'data', 'market', 'kline', 'codebased', self.ctx.market, self.ctx.freq)
            try:
                _y0, _y1 = int(str(self.ctx.start_time)[:4]), int(str(self.ctx.end_time)[:4])
            except Exception:  # noqa: BLE001
                _y0 = _y1 = 0
            _csv_years = [y for y in range(_y0, _y1 + 1) if _glob.glob(os.path.join(base, str(y), '*.csv'))]
            _where = (f"（{base} 下没有 {self.ctx.start_time}~{self.ctx.end_time} 这些年份的 {self.ctx.freq} parquet 缓存）")
            if _csv_years:
                _how = (f"  行情 CSV 已在（{_csv_years[0]}～{_csv_years[-1]} 年目录有文件），只差 parquet 缓存——模拟盘只读缓存：\n"
                        f"    finhack kline cache --market={self.ctx.market} --freq={self.ctx.freq}\n"
                        f"  然后重跑本命令。")
            else:
                _how = ("  最省事：finhack demo init（仓库自带的演示数据包，100 只 A 股 + 8 个指数 2019～2025；零网络、不用 token）；"
                        "  自己采：finhack collector run --vendor=akshare limit=50（免费；有 token 用 --vendor=tushare），"
                        "采完 finhack kline cache --market=<市场> --freq=<频率> 生成 parquet；\n"
                        "  或者区间写错了：核对 start_time / end_time。")
            raise UserFacingError(
                f"模拟盘区间 {self.ctx.start_time}~{self.ctx.end_time} 内 {self.ctx.market} 没有任何行情{_where}。\n" + _how)
        self._klines = df
        self._klines_loaded = True

    @staticmethod
    def _bar_values(row):
        """bar 行 → (open, high, low, close, volume)；不可用返回 None。

        object 列里的 None / 字符串此前在 float() 处 TypeError/ValueError 直接炸掉整轮
        回放（通道侧只挡得住已经是 float 的 NaN/inf）；NaN/inf/非正价同样跳过，
        与 PaperChannel.on_bar 的判据一致；成交量 NaN/inf/负数按无成交（0.0），不可解析则整根丢弃。
        """
        try:
            o, h, l, c = (float(row[k]) for k in ('open', 'high', 'low', 'close'))
            v = float(row['volume'])
        except (KeyError, TypeError, ValueError):
            return None
        if not all(math.isfinite(x) and x > 0 for x in (o, h, l, c)):
            return None
        if not (math.isfinite(v) and v >= 0):
            v = 0.0
        return o, h, l, c, v

    @staticmethod
    def _close_value(px):
        """收盘价 → 有限正数 float；否则 None。"""
        try:
            f = float(px)
        except (TypeError, ValueError):
            return None
        return f if math.isfinite(f) and f > 0 else None

    # ================================================================
    # 回放主循环
    # ================================================================
    def run(self):
        ctx = self.ctx
        st = self._strategy_impl
        if st is None:
            raise RuntimeError("[ut-host] 策略未加载")
        # 按 universe 限载（全市场 parquet 过大；策略未声明时保持全量回退）
        uni = getattr(st, 'universe', None)
        self._ensure_klines(uni)
        kl = self._klines
        days = sorted({t.date() for t in kl.index.get_level_values('time')})
        if ctx.start_time:  # 预热窗只供策略回看，不参与回放日迭代
            _sd = pd.Timestamp(str(ctx.start_time)[:10]).date()
            days = [d for d in days if d >= _sd]

        bar_mode = str(getattr(self.channel, 'match_mode', 'legacy')) == 'bar_replay'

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
            if bar_mode:
                # M8-3a：bar 序列回放——日界开启，逐 bar（time, code 序）推给通道撮合
                self.channel.on_day_start(d)
                day_sorted = day_df.sort_index()
                for (t, code), row in day_sorted.iterrows():
                    vals = self._bar_values(row)
                    if vals is None:
                        self._bad_frames += 1
                        continue   # 畸形 bar：跳过（此前 object 列的 None/字符串在这里炸整轮回放）
                    self.channel.on_bar(str(code), t, *vals)
            else:
                close_map = day_df.groupby(level='code')['close'].last()
                for code, px in close_map.items():
                    px_f = self._close_value(px)
                    if px_f is None:
                        self._bad_frames += 1
                        continue   # 畸形收盘：跳过
                    self.channel.on_bar_price(str(code), px_f)
                    last_px_day[str(code)] = (d, px_f)
            # 快照时间取当日 23:59（收盘后视角：当日 close 已知）
            self._current_dt = datetime.combine(d + timedelta(days=1),
                                                datetime.min.time())
            for tstr in sorted(task_days):
                hh, mm = int(tstr[:2]), int(tstr[3:5])
                # 调度时刻在收盘后视角统一补放（回测等价：当日收盘数据可见）
                self._current_dt = datetime.combine(d, datetime.min.time()) \
                    .replace(hour=hh, minute=mm)
                if hasattr(self.channel, 'on_clock'):
                    self.channel.on_clock(self._current_dt)  # 通道时间戳留痕
                try:
                    task_days[tstr]['func'](self._fh_context())
                except Exception as e:
                    print(f"[ut-host] 回调 {task_days[tstr]['func'].__name__} 异常: {e}")
            if bar_mode:
                self.channel.on_day_end(d)  # 日终：未成交 DAY 单撤销
            # 日终权益（收盘价快照）+ 三张表快照埋点（M8-1b）
            acct = self.channel.get_account()
            self._equity_rows.append({'date': str(d), 'total': acct['total'],
                                      'cash': acct['cash'],
                                      'market_value': acct['market_value']})
            if self.ledger is not None:
                try:
                    self.ledger.record_day(str(d), acct, self.channel.get_positions())
                except Exception as e:
                    print(f"[ut-host] ledger 日终快照异常: {e}")

        res = self.build_result()
        return res

    def build_result(self):
        from finhack.trader.vendor_common.base import VendorResult, compute_summary

        # http 通道：先从服务端回填订单状态，成交从服务端拉（M10-T4）
        if hasattr(self.channel, 'refresh_orders'):
            try:
                self.channel.refresh_orders()
            except Exception as e:
                print(f"[ut-host] refresh_orders 失败（用本地订单簿）: {e}")

        res = VendorResult()
        res.orders_df = pd.DataFrame([
            {'order_id': o['order_id'], 'symbol': o['symbol'], 'side': o['side'],
             'type': str(o.get('order_type') or ('MARKET' if not o.get('limit_price') else 'LIMIT')),
             'price': o.get('limit_price'), 'volume': o['volume'],
             'filled_volume': float(o.get('filled_volume') or 0),
             'avg_fill_price': float(o.get('avg_fill_price') or 0),
             'status': o['status'], 'ts': o.get('ts_submit')
             if o.get('ts_submit') else (self._current_dt.isoformat()
                                         if self._current_dt else None)}
            for o in self.channel.orders.values()])
        fills = getattr(self.channel, 'fills', None)
        if fills is None and hasattr(self.channel, 'get_trades'):
            try:
                fills = self.channel.get_trades()
            except Exception as e:
                print(f"[ut-host] 拉成交失败: {e}")
                fills = []
        res.trades_df = pd.DataFrame(fills or [])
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
        res.summary['orders_submitted'] = int(len(res.orders_df))
        bar_mode = str(getattr(self.channel, 'match_mode', 'legacy')) == 'bar_replay'
        if bar_mode:
            res.meta = {
                'vendor': 'unitrader',
                'channel': self.channel.name,
                'fill_semantics': {
                    'entry_price': 'next_day_bar_replay（bar open/limit touch）',
                    'partial_fill': True, 'liquidity': True,
                    't_plus_1': False,
                    'fees': bool(getattr(self.channel, 'fees', {}).get('enabled')),
                    'slippage': {'type': getattr(self.channel, 'slip_type', None),
                                 'value': getattr(self.channel, 'slip_value', None)},
                },
            }
        else:
            res.meta = {
                'vendor': 'unitrader',
                'channel': self.channel.name,
                'fill_semantics': {
                    'entry_price': 'current_day_close（paper 回放）',
                    'partial_fill': False, 'liquidity': False,
                    't_plus_1': False, 'fees': False,
                },
            }
        if self.ledger is not None:
            res.meta['paper_run_id'] = self.ledger.run_id
            res.meta['paper_dir'] = self.ledger.dir
        return res

    # ================================================================
    # 策略 API（23 面子集，语义同 backtest_trader）
    # ================================================================
    def _fh_context(self):
        """策略回调收到的 context。

        【B150 2026-12-15】与回测引擎（backtest_engine._sync_context_state）同构：除 current_dt / g 外补
        settings / account / positions。原来只有 {current_dt, g}——按 README 写的策略（读
        context['settings'] / ['account'] / ['positions']）在模拟盘里每天 KeyError、0 委托、退出码 0。
        """
        ctx = {'current_dt': self._current_dt, 'g': self._g}
        try:
            c = self.ctx
            settings = {'market': getattr(c, 'market', 'cn_stock'), 'freq': getattr(c, 'freq', '1d'),
                        'strategy': getattr(c, 'strategy_name', ''),
                        'start_time': getattr(c, 'start_time', ''), 'end_time': getattr(c, 'end_time', '')}
            settings.update({k: v for k, v in (getattr(c, 'strategy_config', None) or {}).items() if v is not None})
            for k in ('model_id', 'universe', 'benchmark', 'account_type'):
                v = (getattr(c, 'extra', None) or {}).get(k, getattr(c, k, None))
                if v not in (None, ''):
                    settings[k] = v
            ctx['settings'] = settings
            ch = self.channel
            if ch is not None and hasattr(ch, 'get_account'):
                acct = ch.get_account() or {}
                ctx['account'] = {'cash_available': acct.get('available', acct.get('cash', 0.0)),
                                  'cash': acct.get('cash', 0.0),
                                  'total_assets': acct.get('total', 0.0),
                                  'market_value': acct.get('market_value', 0.0)}
                positions = {}
                for p in ch.get_positions() or []:
                    sym, vol = p.get('symbol'), float(p.get('volume') or 0)
                    if not sym or vol <= 1e-4:
                        continue
                    cost, last = float(p.get('cost_price') or 0), float(p.get('last_price') or 0)
                    positions[sym] = {'volume': vol, 'available_volume': float(p.get('available') or 0),
                                      'cost_price': cost, 'avg_price': cost, 'last_price': last, 'last_close': last,
                                      'market_value': vol * last, 'total_value': vol * last, 'side': 'long'}
                ctx['positions'] = positions
        except Exception as e:
            print(f"[ut-host] 组装策略 context 失败: {e}", flush=True)
        return ctx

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
        if codes is None:
            return pd.DataFrame()
        cl = [codes] if isinstance(codes, str) else list(codes)
        for c in cl:
            base = str(c).split('_')[0]
            acct_px = None
            # 只有 paper 通道本地维护 positions；http 等实盘通道没有该属性——
            # 此前直接 AttributeError（实盘下策略每次取价都炸，异常被回调兜住 → 0 委托）
            pos_map = getattr(self.channel, 'positions', None)
            pos = pos_map.get(base) if isinstance(pos_map, dict) else None
            if pos and pos.get('last_price'):
                acct_px = pos['last_price']
            if acct_px is None and self._klines is not None:
                # 【B154 2026-12-15】原来取 iloc[-1]（整段行情的最后一根 = 回测结束日的价格，未来函数）：
                # 没有持仓的标的在回放中拿到的「现价」是几天/几个月后的收盘价，按它算的买入股数在当日撮合时
                # 「资金不足」被拒（buyhold 买满实测：委托 REJECTED、全程 0 成交）。改为「当日及之前的最后一根」。
                try:
                    sub = self._klines.xs(base, level='code')
                    if not sub.empty:
                        asof = time if time is not None else self._current_dt
                        if asof is None or pd.isna(asof):
                            sub = sub.iloc[0:0]  # 【fulltest-r2】宿主时钟未初始化：不回退 K 线（此前 NaT.normalize() 崩溃）
                        else:
                            cutoff = pd.Timestamp(asof).normalize() + pd.Timedelta(
                                hours=23, minutes=59, seconds=59)
                            sub = sub[sub.index <= cutoff]
                        if not sub.empty:
                            acct_px = float(sub['close'].iloc[-1])
                except KeyError:
                    pass
            if acct_px:
                rows.append({'code': base, 'close': acct_px})
        # 【B150】与回测引擎的 get_quotes 同构：index=code、列=fields（原来 RangeIndex，策略按 quotes.loc[code] 取价会 KeyError）
        if not rows:
            return pd.DataFrame()
        df = pd.DataFrame(rows).set_index('code')
        if fields:
            keep = [f for f in fields if f in df.columns]
            df = df[keep] if keep else df
        return df

    def get_current_price(self, context, code, time=None, **kw):
        # 策略面签名（backtest_trader/backtrader host 同款）：首参 context
        q = self.get_quotes(code)
        if not q.empty:
            return float(q['close'].iloc[0])
        return None

    def get_factors(self, factor_names=None, freq=None, start_date=None,
                    end_date=None, **kw):
        """因子面（M10-T4 实装）：DataInterface 读因子库（matrix pkl）。

        AITopN 等 AI 策略在 paper/http 通道下与回测同源取 pred_{md5}；
        延迟导入避免通道单测拖整个 data 模块。日期统一 YYYY-MM-DD。
        """
        from finhack.library.data import get_data_interface
        di = get_data_interface(self.ctx.project_path)

        def _norm(d):
            if not d:
                return None
            s = str(d).replace('-', '')[:8]
            return f"{s[:4]}-{s[4:6]}-{s[6:8]}"

        return di.get_factors(
            factor_names=list(factor_names or []),
            codes=kw.get('codes'),
            market=self.ctx.market,
            freq=freq or self.ctx.freq,
            start_date=_norm(start_date) or '1990-01-01',
            end_date=_norm(end_date) or '2099-12-31')

    def get_stock_list(self, market=None, use_cache=True, **kw):
        self._ensure_klines(None)
        return sorted({str(c) for c in self._klines.index.get_level_values('code')})

    # ---- M10-T2/T4：目标持仓执行域高层 API（策略通道无关入口）----

    def reconcile_positions(self, target, prices):
        """把执行账户持仓推向 target（股数 dict），返回执行报告 dict。

        内部走 ReconcileExecutor（目标持仓 diff + 五类失败路径状态机 +
        预校验双保险）；策略侧与逐单 order_buy/order_sell 等价的更高层入口，
        三态联调（backtest/paper/实盘）同一策略零改动切换的执行域载体。
        """
        if getattr(self, '_reconcile_executor', None) is None:
            from finhack.trader.unitrader.executor import ReconcileExecutor
            settle = float((getattr(self.ctx, 'extra', None) or {}).get(
                'settle_timeout', 10.0))
            self._reconcile_executor = ReconcileExecutor(
                self.channel, settle_timeout=settle, log=print)
        rep = self._reconcile_executor.reconcile(target or {}, prices or {})
        return rep.to_dict()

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
    def get_orders(self, context=None, **kw):
        return list(self.channel.orders.values())

    def get_trades(self, context=None, **kw):
        class _F:
            def __init__(self, f):
                self.__dict__.update(f)
        fills = getattr(self.channel, 'fills', None)
        if fills is None and hasattr(self.channel, 'get_trades'):
            # http 等实盘通道没有本地 fills：从服务端拉（与 build_result 同款；此前直接 AttributeError）
            fills = self.channel.get_trades()
        return [_F(f) for f in (fills or [])]

    def get_account(self, context=None, **kw):
        # 策略面（native Account 语义）属性化：cash_available/total_assets 别名
        a = dict(self.channel.get_account())

        class _A:
            def __init__(self, d):
                self.__dict__.update(d)
                self.cash_available = d.get('available')
                self.total_assets = d.get('total')
        return _A(a)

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
