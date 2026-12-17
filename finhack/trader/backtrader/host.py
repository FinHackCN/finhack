# -*- coding: utf-8 -*-
"""
BacktraderTrader vendor 宿主（v1：cn_stock 1d；镜像 veighna/rqalpha host 架构）。

引擎：backtrader Cerebro（cheat_on_close=True → 当根收盘成交，与 native 同语义）
- 数据：bt.feeds.PandasData 逐标的灌入（仅回测窗口；暖机历史由 host._kline_view 供策略）
- 桥接：bt.Strategy 子类 next() → 宿主 → finhack 策略 23-API
- 撮合：市价单在当根 close 成交（coc）——四个外部引擎中与 native 语义最贴近
"""
from __future__ import annotations

import os
from datetime import datetime
from typing import Any, Dict, List, Optional

import glob
import pandas as pd

from finhack.trader.vendor_common.base import (
    VendorContext, VendorResult, bind_strategy_apis, compute_summary,
    capability_matrix, strategy_context, code_list,
)


class _Pos:
    def __init__(self, symbol: str, volume: int, avg_price: float,
                 last_price: float = None, is_short: bool = False):
        self.symbol = symbol
        self.volume = volume
        self.avg_price = avg_price
        # native Position 同名字段：当前最新市场价格（策略算盈亏/止损用）
        self.last_price = avg_price if last_price is None else last_price
        # native Position 同名属性：空头持仓标志（cn_future_1d_realistic 等
        # 双向策略靠它区分多空仓：pos.is_short → close_short / else → order_sell）
        self.position_side = 'SHORT' if is_short else 'LONG'
        self._is_short = is_short

    @property
    def is_short(self) -> bool:
        return self._is_short

    @property
    def cost_price(self) -> float:   # bugverify 探针用名（与 native Position 对齐）
        return self.avg_price


class _Fill:
    """成交视图对象（探针用属性访问：t.symbol/t.side/t.volume/t.price/t.commission）。"""

    def __init__(self, d: Dict[str, Any]):
        self.symbol = d.get('symbol')
        self.side = d.get('side')
        self.volume = d.get('volume')
        self.price = d.get('price')
        self.commission = d.get('commission', 0.0)
        self.order_id = d.get('order_ref')
        self.ts = d.get('ts')


class _Account:
    def __init__(self, cash: float, total: float, market_value: float = 0.0):
        self.cash_available = cash
        self.total_assets = total
        self.market_value = market_value


class BacktraderHost:
    def __init__(self):
        self.ctx: Optional[VendorContext] = None
        self.capability_gaps: List[str] = []
        self._klines: Optional[pd.DataFrame] = None
        self._klines_loaded = False
        self._dc = None
        self._current_dt: Optional[datetime] = None
        self._daily_tasks: List[Dict[str, Any]] = []
        self._daily_task_last: Dict[Any, Any] = {}   # (func_id, time) -> last date（分钟频率 run_daily 去重）
        self._g: Dict[str, Any] = {}
        self._equity_rows: List[Dict[str, Any]] = []
        self._order_log: List[Dict[str, Any]] = []
        self._fills: List[Dict[str, Any]] = []     # notify_order 捕获的成交
        self._strategy_impl = None
        self._bridge = None                        # bt.Strategy 桥实例
        self._pending_eq_dt = None                 # 【v26】当日权益留到下一根 bar 开盘前记（那时成交已入账）
        self._data_map: Dict[str, Any] = {}        # code → bt data feed
        self.bound_apis: List[str] = []
        self._meta_fill_semantics = {
            'entry_price': 'current_bar_close（cheat_on_close）',
            'partial_fill': False, 'liquidity': False,
            't_plus_1': False, 'modify': False,
        }

    # ================================================================
    # 数据（与其他 host 同逻辑）
    # ================================================================

    def setup(self, ctx: VendorContext) -> None:
        self.ctx = ctx

    def _ensure_klines(self, codes=None):
        if self._klines_loaded:
            return
        ctx = self.ctx
        warmup_start = (pd.Timestamp(ctx.start_time) - pd.Timedelta(days=95)).strftime('%Y-%m-%d')
        # 【v26 B189】codes=None（全市场）先换成项目的股票列表：DataCenter.get_klines 不接受 None（缓存键
        # sorted(None) 必抛 TypeError），下面的回退路径拿到 None 也什么都不读——原来每次都退回、最后「无数据」。
        codes = code_list(codes) or (self._stock_codes() or None)
        df = None
        try:
            # runtime 包在 {project}/data/cache（demo_project 运行时目录）——
            # 矩阵主进程 cwd=finhack 仓不含它，DataCenter import 链
            # （library.data → from runtime.constant import *）会 ModuleNotFoundError
            # → 回退 parquet 全市场直读（cn_stock 1m 33GB/25 分钟性能坑，
            # 2026-11-01 新基线实证）。补 path 后 DataCenter 可用（native 子进程
            # cwd=demo_project 天然可见，本处与其对齐）。
            import sys as _sys
            _rp = os.path.join(str(ctx.project_path), 'data', 'cache')
            if os.path.isdir(_rp) and _rp not in _sys.path:
                _sys.path.insert(0, _rp)
            from finhack.trader.backtest.core.data_center import DataCenter
            dc = DataCenter(project_path=ctx.project_path, market=ctx.market, freq=ctx.freq)
            self._dc = dc
            df = dc.get_klines(codes=codes, freq=ctx.freq,
                               start_time=warmup_start, end_time=ctx.end_time)
        except Exception as e:
            print(f"[bt-host] DataCenter 不可用（{type(e).__name__}: {e}），回退 parquet 直读", flush=True)
        if df is None or (hasattr(df, 'empty') and df.empty):
            df = self._load_klines_parquet(codes, start_override=warmup_start)
        # 部分覆盖补齐（2026-10-30 多标的矩阵实证）：parquet 年度文件存在但其
        # code 覆盖不含全部请求 codes（cn_index 2023：930903.CSI 只在 timebased，
        # 不在 codebased parquet——df 非空故 L113 全空回退不触发）→ 对缺失
        # codes 单独走第三级 timebased 补齐合并。全空路径保持不变。
        cl0 = [codes] if isinstance(codes, str) else (list(codes) if codes else [])
        if cl0 and df is not None and hasattr(df, 'index') and not df.empty:
            names = getattr(df.index, 'names', None) or []
            have = set(df.index.get_level_values('code').unique()) \
                if 'code' in names else set(df['code'].unique()) if 'code' in getattr(df, 'columns', []) else set()
            missing = [c for c in cl0 if c not in have]
            if missing:
                extra = self._load_klines_timebased(missing, start_override=warmup_start)
                if extra is not None and not extra.empty:
                    df = pd.concat([df.reset_index() if names else df,
                                    extra.reset_index() if getattr(extra.index, 'names', None)
                                    else extra], ignore_index=True)
                    df = df.set_index(['time', 'code']).sort_index()
        if (df is None or (hasattr(df, 'empty') and df.empty)) and codes:
            # 第三级回退：timebased 日文件——codebased parquet 存在但 code 不覆盖时
            # （cn_index 实证：tushare 源有 000905.SH 而 codebuilt parquet 189 codes 无）
            df = self._load_klines_timebased(codes, start_override=warmup_start)
        if df is None or df.empty:
            raise RuntimeError(f"[bt-host] 无数据: {ctx.market} {ctx.start_time}~{ctx.end_time}")
        names = getattr(df.index, 'names', None) or []
        if 'time' not in names:
            df = df.set_index(['time', 'code']) if 'time' in df.columns else df.set_index(df.columns[0])
        if 'code' not in (getattr(df.index, 'names', None) or []):
            if 'code' in df.columns:
                df = df.reset_index().set_index(['time', 'code'])
        self._klines = df.sort_index()
        self._klines_loaded = True

    _CSV_COLS = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']

    def _load_klines_parquet(self, codes=None, start_override=None):
        base = os.path.join(self.ctx.project_path, 'data', 'market', 'kline',
                            'codebased', self.ctx.market, self.ctx.freq)
        start = start_override or self.ctx.start_time
        y0 = int(start[:4]); y1 = int(self.ctx.end_time[:4])
        frames = []
        cl = [codes] if isinstance(codes, str) else (list(codes) if codes else [])
        for y in range(y0, y1 + 1):
            p = os.path.join(base, f"{y}.parquet")
            if os.path.exists(p):
                f_df = pd.read_parquet(p)
                # 逐 frame 归一 time（剥 tz 保钟面）：warmup 跨年时年度 parquet(naive)
                # 与次年 CSV(+08:00) 混合会在 concat 后统一 to_datetime 抛
                # Mixed timezones（cn_future 2026 实锤）
                f_df['time'] = pd.to_datetime(f_df['time']).dt.tz_localize(None)
                frames.append(f_df)
                continue
            # 年度 parquet 缺失 → 回退 per-code CSV（cn_option 全量 / cn_future 2026 /
            # crypto、us 部分年份只有 per-code 目录）。CSV 无表头，列序与 parquet 同：
            # time,code,open,high,low,close,volume,amount。
            ydir = os.path.join(base, str(y))
            if os.path.isdir(ydir):
                for code in cl:
                    cp = os.path.join(ydir, f"{code}.csv")
                    if os.path.exists(cp):
                        c_df = pd.read_csv(cp, names=self._CSV_COLS)
                        c_df['time'] = pd.to_datetime(c_df['time']).dt.tz_localize(None)
                        frames.append(c_df)
        if not frames:
            return None
        df = pd.concat(frames, ignore_index=True)
        if cl:
            df = df[df['code'].isin(cl)]
        df = df[(df['time'] >= pd.Timestamp(start)) &
                (df['time'] <= pd.Timestamp(self.ctx.end_time) + pd.Timedelta(days=1))]
        return df.set_index(['time', 'code']).sort_index()

    def _load_klines_timebased(self, codes=None, start_override=None):
        """第三级回退：timebased 日文件（{market}_kline_merged.csv）。

        场景：codebased parquet 存在但所需 code 不在其覆盖内（cn_index 实证：
        timebased tushare 源有 000905.SH，codebased 189 codes 无——双源 code
        覆盖不一致）。日历日遍历读日文件，仅当目录存在才读。
        健壮化（2026-10-30 G6 补格首跑即抓两坑）：
        ① 表头嗅探——iquant 源 merged 文件带表头（cn_cb 1m 实证，首行 'time,code,…'），
          tushare 源无表头（cn_index 1d）——固定 names= 会把表头行当数据致列错位
          过滤恒空；② 文件名多形态——cn_option 日文件是 {market}_kline_1d.csv
          非 _merged，miss 时 glob 任意 {market}_kline_*.csv 回退。
        """
        base = os.path.join(self.ctx.project_path, 'data', 'market', 'kline',
                            'timebased', self.ctx.market, self.ctx.freq)
        if not os.path.isdir(base):
            return None
        start = start_override or self.ctx.start_time
        d = pd.Timestamp(start).normalize()
        end = pd.Timestamp(self.ctx.end_time).normalize() + pd.Timedelta(days=1)
        cl = [codes] if isinstance(codes, str) else (list(codes) if codes else [])
        frames = []
        while d <= end:
            dp = os.path.join(base, f"{d.year}", f"{d.month:02d}", f"{d.day:02d}")
            mp = os.path.join(dp, f"{self.ctx.market}_kline_merged.csv")
            if not os.path.exists(mp):
                cands = sorted(glob.glob(os.path.join(dp, f"{self.ctx.market}_kline_*.csv")))
                mp = cands[0] if cands else None
            if mp and os.path.exists(mp):
                with open(mp) as fh:
                    head = fh.readline().lower()
                has_header = ('time' in head) or ('code' in head)
                m_df = pd.read_csv(mp, names=self._CSV_COLS,
                                   header=0 if has_header else None)
                if cl:
                    m_df = m_df[m_df['code'].isin(cl)]
                if not m_df.empty:
                    m_df['time'] = pd.to_datetime(m_df['time']).dt.tz_localize(None)
                    frames.append(m_df)
            d += pd.Timedelta(days=1)
        if not frames:
            return None
        df = pd.concat(frames, ignore_index=True)
        df = df[(df['time'] >= pd.Timestamp(start)) &
                (df['time'] <= pd.Timestamp(self.ctx.end_time) + pd.Timedelta(days=1))]
        return df.set_index(['time', 'code']).sort_index() if not df.empty else None

    def _stock_codes(self) -> List[str]:
        """项目的股票列表（与内置引擎同源：reference/<market>/<market>_list.csv，经 DataInterface）；读不到返回空。"""
        try:
            from finhack.library.data import get_data_interface
            lst = get_data_interface(self.ctx.project_path).get_stock_list(
                market=self.ctx.market, use_cache=True)
            if hasattr(lst, 'columns') and 'code' in lst.columns:
                return [str(c) for c in lst['code'].tolist() if isinstance(c, str) and c.strip()]
            return [str(c) for c in list(lst)]
        except Exception as e:
            print(f"[bt-host] 股票列表读不到（{type(e).__name__}: {e}）", flush=True)
            return []

    def _stock_universe(self, limit: int = 10) -> List[str]:
        names = getattr(self._klines.index, 'names', None) or []
        if 'code' in names:
            return [str(c) for c in self._klines.index.get_level_values('code').unique()[:limit]]
        if 'code' in self._klines.columns:
            return [str(c) for c in self._klines['code'].unique()[:limit]]
        return []

    def load_strategy(self, strategy_cls, strategy_config: Dict[str, Any], instance=None):
        # 【v26 B190】instance：外面已按配置建好的策略实例（trader 为了读 universe 属性先建了一个）——
        # 传了就复用，不再建第二个（原来两个实例：带配置的那个没被用，跑的是配置为空的那个）
        self._strategy_impl = instance if instance is not None else strategy_cls(config=strategy_config)
        self.bound_apis = bind_strategy_apis(self, self._strategy_impl, strict=False)

    # ================================================================
    # 桥回调（bt.Strategy.next 链内）
    # ================================================================

    def on_bt_next(self, dt: datetime) -> None:
        day = pd.Timestamp(dt).normalize()
        if self._pending_eq_dt is not None:
            # 【v26】上一交易日的权益在「这一根 bar 开盘前」记：cheat_on_close 的成交在下一根 bar 之前才入账，
            # 原来在当日任务跑完立刻记，日权益比成交晚一天（与内置引擎逐日对不上）
            self._current_dt = self._pending_eq_dt
            self._record_equity()
        self._pending_eq_dt = dt
        self._current_dt = dt
        ctx = self._fh_context()
        # 分钟频率下 run_daily 语义修复：每天在"越过 task.time 的第一根 bar"执行一次。
        # 修复前每根 bar 无条件执行（task['time'] 被忽略）——1m 下每天数百根 bar，
        # "每天一次"退化为"每分钟一次"（donchian_cross_1m 实测：5 天窗口 bt 翻转
        # 10 笔 vs native 0 笔；buyhold day3 卖实为第 3 分钟卖，笔数对齐纯属巧合）。
        # 1d 频率每天恰一根 bar，退化行为恰好等价"每天一次"，保持每 bar 执行（零漂移）。
        _intraday = bool(self.ctx and str(getattr(self.ctx, 'freq', '1d')) != '1d')
        for task in sorted(self._daily_tasks, key=lambda t: t['time']):
            if _intraday:
                t_key = (id(task['func']), str(task['time']))
                if self._daily_task_last.get(t_key) == dt.date():
                    continue
                try:
                    hh, mm = (int(x) for x in str(task['time']).split(':')[:2])
                except Exception:
                    hh, mm = 0, 0
                if (dt.hour, dt.minute) < (hh, mm):
                    continue
                self._daily_task_last[t_key] = dt.date()
            try:
                if not _intraday:
                    # 【v26 B190】策略看到的回测时刻 = 任务登记的时刻（T 日 14:50），不是 bar 的时间戳——
                    # 与内置引擎的调度和「日线收盘守卫」同口径；原来的 ctx 是一根 bar 建一次、账户 / 持仓不刷新
                    hh, mm = (int(x) for x in str(task['time']).split(':')[:2])
                    self._current_dt = day + pd.Timedelta(hours=hh, minutes=mm)
                task['func'](self._fh_context())
            except Exception as e:
                import traceback
                print(f"[bt-host] 回调 {task['func'].__name__} 异常: {e}")
                traceback.print_exc()
        self._current_dt = dt

    def on_bt_run_finished(self) -> None:
        """【v26】cerebro.run 跑完后补记最后一个交易日的权益（那时它的成交已入账）。"""
        if self._pending_eq_dt is not None:
            self._current_dt = self._pending_eq_dt
            self._record_equity(final=True)
            self._pending_eq_dt = None

    def on_bt_notify_order(self, order) -> None:
        """notify_order → 记录成交（executed 才有成交价）。"""
        try:
            if order.executed and order.executed.size:
                self._fills.append({
                    'order_ref': order.ref,
                    'symbol': self._vt_of_data(order.data),
                    'side': 'BUY' if order.isbuy() else 'SELL',
                    'price': float(order.executed.price),
                    'volume': float(abs(order.executed.size)),
                    'commission': float(getattr(order.executed, 'comm', 0) or 0),
                    'ts': self._current_dt.isoformat() if self._current_dt else None,
                })
            elif not order.alive() and not (order.executed and order.executed.size):
                why = {order.Margin: '资金不足', order.Canceled: '已撤销', order.Rejected: '被拒绝',
                       order.Expired: '已过期'}.get(order.status, order.getstatusname())
                print(f"[bt-host] 订单未成交（{why}）: {self._vt_of_data(order.data)} "
                      f"{'BUY' if order.isbuy() else 'SELL'} {abs(order.created.size)}", flush=True)
        except Exception:
            pass

    def _vt_of_data(self, data) -> str:
        for code, d in self._data_map.items():
            if d is data:
                return code
        # data feed 注册名可能已剥交易所后缀（A.DCE 注册为 A）——成交回报
        # 找不到映射时按 _name 兜底并尝试从 ctx.universe 恢复完整代码
        name = getattr(data, '_name', '?')
        for u in (getattr(self.ctx, 'universe', None) or []):
            if str(u).split('.')[0] == name:
                return u
        return name

    def _position_value(self, final: bool = False) -> float:
        """【v26】持仓市值按「上一根 bar 的收盘价」估：next(T) 里 data.close[0] 已经是 T 日收盘，
        直接用 broker.getvalue() 会把 T-1 的权益按 T 日收盘算（第一天就对不上）；策略在 14:50 看到的
        也应是上一收盘价（与内置引擎同口径）。final=True（回测结束后补记最后一天）用当根收盘。"""
        total = 0.0
        for code, d in self._data_map.items():
            pos = self._bridge.getposition(d)
            size = int(pos.size or 0)
            if not size or not len(d):
                continue
            px = float(d.close[0]) if (final or len(d) == 1) else float(d.close[-1])
            total += abs(size) * px
        return total

    def _record_equity(self, final: bool = False):
        try:
            br = self._bridge.broker
            cash = float(br.getcash())
            mv = self._position_value(final)
            total = cash + mv
            prev = self._equity_rows[-1]['total'] if self._equity_rows else (self.ctx.cash if self.ctx else 0)
            self._equity_rows.append({
                'date': self._current_dt.strftime('%Y-%m-%d') if self._current_dt else '',
                'cash': round(cash, 4), 'market_value': round(mv, 4),
                'total': round(total, 4),
                'returns': (total / prev - 1) if prev else 0.0,
            })
        except Exception as e:
            print(f"[bt-host] 权益记录异常: {e}")

    def _fh_context(self) -> Dict[str, Any]:
        # 【v26 B190】与内置引擎同一契约（settings / account / positions…），由 vendor_common.strategy_context 统一构造。
        # 原来只有 current_dt / g / scheduled_tasks / settings：按 README 写的策略读 context['account']['cash_available']
        # 直接 KeyError、读 context.get('positions', {}) 永远是空。
        return strategy_context(self, self._current_dt)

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

    def _daily_close_time(self) -> Optional[str]:
        """当前市场的日线收盘时刻 'HH:MM:SS'（与内置引擎同一来源：MARKET_CONFIG[market]['daily_close_time']）；
        取不到返回 None（不启用守卫）。"""
        cached = getattr(self, '_daily_close_time_cache', None)
        if cached is not None:
            return cached or None
        close_t = None
        try:
            from finhack.library.market_context import get_market_config
            val = get_market_config(self.ctx.market).get('daily_close_time')
            if val:
                close_t = str(val)
                if len(close_t) == 5:
                    close_t += ':00'
        except Exception:
            close_t = None
        self._daily_close_time_cache = close_t or ''
        return close_t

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
            # 【end 语义对齐】纯日期 end_time（如 '2024-03-27'）解析为当日 00:00，
            # 早于日线 bar 时间戳（09:30/15:00）会把"当日"bar 排除——策略查
            # "截至昨日"实际拿到截至前日（T-1 信号变 T-2）。与 native DataCenter
            # 的 end 语义修复一致：补到当日末尾，防未来由 current_dt 截断保证。
            _end = pd.Timestamp(end_time)
            if _end == _end.normalize():
                _end = _end + pd.Timedelta(hours=23, minutes=59, seconds=59)
            keep &= tidx <= _end
        if self._current_dt is not None:
            cur = pd.Timestamp(self._current_dt)
            keep &= tidx <= cur
            # 【v26 B190】日线收盘守卫，与内置引擎 DataCenter._filter_future_data 同口径：日线 bar 的时间戳是开盘时刻，
            # 只比「时间 ≤ 回测时刻」拦不住——回测时刻还没到当日收盘时刻时，当日 bar 一律不可见。
            if str(getattr(self.ctx, 'freq', '1d') or '1d').endswith('d'):
                close_t = self._daily_close_time()
                if close_t and cur.strftime('%H:%M:%S') < close_t:
                    keep &= ~(tidx.normalize() == cur.normalize())
        return df[keep.values].sort_index()

    def get_klines(self, codes=None, freq=None, start_time=None, end_time=None, fields=None, **kw):
        df = self._kline_view(codes, start_time, end_time)
        if fields and not df.empty:                      # 【v26】与内置引擎同参（只要这几列；不传 = 全部）
            df = df[[f for f in fields if f in df.columns]]
        return df

    def get_kline(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        return self._kline_view(codes, start_time, end_time)

    def get_price(self, code, time=None):
        return self.get_current_price(None, code, time)

    def get_quotes(self, codes, freq=None, time=None, fields=None):
        """【v26 B190】与内置引擎同形态：index 为代码、列为 fields（缺省 open/high/low/close/volume）；每只取「不晚于 time
        （且不晚于回测当前时间）的最后一根」，没行情的代码不出现。原来把 (time, code) 多级行情丢给策略——
        模板里 `c in quotes.index` 全是 False，一只都买不进（退出码 0、零成交）。"""
        code_l = code_list(codes)
        fields = list(fields) if fields else ['open', 'high', 'low', 'close', 'volume']
        cutoff = pd.Timestamp(time) if time is not None else self._current_dt
        if cutoff is None:
            raise ValueError("get_quotes 需要指定时间（time=…），或处在回测的 bar 事件里")
        df = self._kline_view(code_l, None, cutoff)
        if df.empty:
            return pd.DataFrame(columns=fields, index=pd.Index([], name='code'))
        out = df.groupby(level='code', sort=False).tail(1).droplevel('time')
        out.index.name = 'code'
        return out[[f for f in fields if f in out.columns]]

    def get_factors(self, names=None, codes=None, start_time=None, end_time=None,
                    freq=None, factor_names=None, factor_list=None,
                    start_date=None, end_date=None, **kw):
        # 参数名兼容（native DataCenter 风格：factor_names/start_date/end_date；
        # 历史桥签名：names/start_time/end_time）——因子管线跨引擎签名统一，
        # v21/factor_rsi 探针连环实证三处关键字坑（names→factor_names 后
        # start_date 进 **kw 被丢 → DC 全量/空查询）。
        names = factor_names or factor_list or names
        start_time = start_date or start_time
        end_time = end_date or end_time
        """因子数据接入（2026-11-01，回测×因子引擎结合任务）：优先 DataCenter
        （runtime path 补齐后可用，与 native 同源同缓存）；无 _dc 时 NotImplemented
        语义保留。写侧 save_factors 同款转发——跨引擎因子管线对称。"""
        dc = getattr(self, '_dc', None)
        if dc is not None and hasattr(dc, 'get_factors'):
            try:
                _df = dc.get_factors(factor_names=names, codes=codes,
                                     freq=freq or self.ctx.freq,
                                     start_date=start_time, end_date=end_time)
                # 防未来（与 native DC._filter_future_data 对齐，2026-11-01）：
                # bt DC 无 backtest context → 返回全量含未来——factor_rsi 探针
                # 实证 bt 恒取末日值（50.55 不变）vs native 逐日更新（53.24→53.0）。
                # 按 bt 当前时间过滤 time < current_dt（因子 time=09:30 生成、
                # 09:35 调度可见——与 native 可见性语义一致）。
                if _df is not None and not _df.empty and self._current_dt is not None:
                    try:
                        names_lv = _df.index.names
                        tlv = 'time' if 'time' in (names_lv or []) else None
                        if tlv:
                            tidx = _df.index.get_level_values(tlv)
                            _df = _df[tidx < pd.Timestamp(self._current_dt)]
                    except Exception:
                        pass
                return _df
            except Exception as e:
                print(f"[bt-host] get_factors 转发失败（{type(e).__name__}: {e})", flush=True)
                return None
        raise NotImplementedError("[bt-host] factors 未接入（DataCenter 不可用）")

    def save_factors(self, df_factors, factor_list, market=None, freq="1d",
                     factor_type="matrix", **kw):
        dc = getattr(self, "_dc", None)
        if dc is not None and hasattr(dc, "save_factors"):
            try:
                return dc.save_factors(df_factors, factor_list,
                                       market=market or self.ctx.market,
                                       freq=freq or self.ctx.freq,
                                       factor_type=factor_type)
            except Exception as e:
                print(f"[bt-host] save_factors 转发失败（{type(e).__name__}: {e})", flush=True)
                return False
        raise NotImplementedError("[bt-host] save_factors 未接入（DataCenter 不可用）")

    def get_stock_list(self, market=None, use_cache=True):
        """【v26 B190】项目的股票列表（list[str]），与内置引擎同源；读不到列表才退回已加载行情里的代码。"""
        if market in (None, self.ctx.market):
            codes = self._stock_codes()
            if codes:
                return codes
        try:
            return self._dc.get_stock_list(market=market or self.ctx.market, use_cache=use_cache)
        except Exception:
            # DataCenter 不可用（vendor env 无 runtime）→ 从 parquet 全量数据提取
            # code 列表（期货具体合约号 IF2506.CFX 等由此而来——cn_future_1d_
            # realistic 的 _pick_contracts 依赖它筛合约，空列表会退化成品种名
            # 兜底 → parquet 无此代码 → 0 信号 0 成交）
            try:
                self._ensure_klines(None)
            except Exception:
                pass
            names = getattr(self._klines.index, 'names', None) if self._klines is not None else None
            if names and 'code' in names:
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
    # 下单域：市价单 + cheat_on_close（当根收盘成交）
    # ================================================================

    def _bt_submit(self, symbol: str, side: str, volume, price=None):
        import backtrader as bt
        data = self._data_map.get(symbol)
        if data is None:
            raise KeyError(f"[bt-host] 标的未注册 data feed: {symbol}")
        # 整数市场去尾差；小数市场（crypto 0.01 BTC）保留——int() 会折成 0 静默丢单
        vol = abs(self._norm_vol(volume))
        if vol <= 0:
            return None
        br = self._bridge
        if str(side).upper().startswith('BUY'):
            order = br.buy(data=data, size=vol,
                           exectype=bt.Order.Market if price is None else bt.Order.Limit,
                           price=price)
        else:
            order = br.sell(data=data, size=vol,
                            exectype=bt.Order.Market if price is None else bt.Order.Limit,
                            price=price)
        self._order_log.append({
            'order_ref': order.ref if order else None,
            'symbol': symbol, 'side': str(side).upper(),
            'type': 'LIMIT' if price else 'MARKET',
            'price': float(price) if price else None,
            'volume': vol,
            'ts': self._current_dt.isoformat() if self._current_dt else None,
        })
        return order

    def place_order(self, adapter_id, symbol, side, order_type, volume, price=None, **kw):
        return self._bt_submit(symbol, getattr(side, 'value', side), int(volume), price)

    def order_buy(self, context, symbol, volume, price=None, **kw):
        # 科创板 200 股起买（与 native place_order_sync 同款，2026-11-01 规则
        # 同步：native 实现后 bt 桥未跟——top10_cn_stock 新基线首跑实锤分叉
        # 「vendor 独有 ('688981','BUY',100)」→ 18 vs 20 笔级联 MISMATCH。
        # lot=1 股递增（250 合法勿截整），与 cn_stock_adapter.get_lot_size 一致。
        if str(symbol).startswith('688') and float(volume) < 200:
            print(f"[bt-host] 科创板 200 股起买拒单: {symbol} BUY {volume}", flush=True)
            return None
        return self._bt_submit(symbol, 'BUY', self._norm_vol(volume), price)

    def order_sell(self, context, symbol, volume, price=None, **kw):
        return self._bt_submit(symbol, 'SELL', self._norm_vol(volume), price)

    @staticmethod
    def _norm_vol(volume) -> float:
        """整数市场去浮点尾差；小数市场（crypto 0.01 BTC）保留小数。

        历史 bug：int(volume) 把 0.01 折成 0 → crypto 下单静默丢失。
        """
        v = float(volume)
        return int(v) if v >= 1 else v

    def order_short(self, context, symbol, volume, price=None, **kw):
        # 期货做空：bt broker 允许负持仓（shortcash 默认计入现金），无持仓时
        # 卖出自动建负仓；已有空仓时加仓同理。
        return self._bt_submit(symbol, 'SELL', self._norm_vol(volume), price)

    def close_short(self, context, symbol, volume=None, price=None, **kw):
        vol = volume
        if vol is None:
            for p in self.get_positions(context):
                if p.symbol == symbol and p.is_short:
                    vol = p.volume
        return self._bt_submit(symbol, 'BUY', self._norm_vol(vol or 0), price) if vol else None

    def close_long(self, context, symbol, volume=None, price=None, **kw):
        vol = volume
        if vol is None:
            for p in self.get_positions(context):
                if p.symbol == symbol:
                    vol = p.volume
        return self._bt_submit(symbol, 'SELL', int(vol or 0), price) if vol else None

    def cancel_order(self, order_id, **kw):
        """G3（2026-10-31 实装，替换 return False 桩）：backtrader broker.cancel 桥接。

        下单返回 bt.Order 对象（策略持有后撤单直传该对象）；pending 订单可撤，
        已成交/已撤销抛异常 → False。时序注：bt 订单在下根 bar 撮合检查——
        同根 bar 内「挂单→更晚时刻撤单」（1d 的 09:35 挂/14:50 撤）时订单尚
        pending 可撤；跨 bar 已成交则撤不掉（与 native 限价撮合时序语义差
        由对账白名单管）。
        """
        try:
            self._bridge.broker.cancel(order_id)
            return True
        except Exception:
            return False

    # ================================================================
    # 查询域
    # ================================================================

    def get_positions(self, context=None, symbol=None, **kw):
        out = []
        for code, d in self._data_map.items():
            pos = self._bridge.getposition(d)
            vol = int(pos.size or 0)
            if not vol:
                continue
            avg = float(pos.price or 0)
            # last_price：持仓标的最新市价（native Position 同名字段，策略
            # 用它算盈亏/止损，如 cn_stock_1d_realistic L382/481）。当前
            # bar 已完成（next 语境）→ data feed 的 close 即最新价。
            last = (float(d.close[0]) if len(d) == 1 else float(d.close[-1])) if len(d) else avg   # 【v26】上一收盘价
            # 负持仓 = bt 空头仓（order_short 卖出建立），volume 取正量、
            # is_short=True（native 语义：多空仓都是正 volume + 方向标志）
            is_short = vol < 0
            out.append(_Pos(code, abs(vol), avg, last_price=last,
                            is_short=is_short))
        return out

    def get_account(self, context=None, **kw):
        if self._bridge is None or getattr(self._bridge, 'broker', None) is None:
            # 【v26】回测还没开始（例如 dry-run 跑 initialize 探测股票池时）：账户 = 初始资金
            cash = float(self.ctx.cash) if self.ctx else 0.0
            return _Account(cash, cash, 0.0)
        br = self._bridge.broker
        cash = float(br.getcash())
        mv = self._position_value()          # 【v26】上一收盘价估值（见 _position_value）
        return _Account(cash, cash + mv, mv)

    def get_cash(self, context=None, **kw):
        return float(self._bridge.broker.getcash())

    def get_orders(self, **kw):
        return list(self._order_log)

    def get_trades(self, context=None, **kw):
        return [_Fill(f) for f in self._fills]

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
        r = VendorResult()
        fills = list(self._fills)
        rows = []
        by_ref = {f['order_ref']: f for f in fills}
        for e in self._order_log:
            f = by_ref.get(e['order_ref'])
            rows.append({
                'order_id': e['order_ref'], 'symbol': e['symbol'], 'side': e['side'],
                'type': e['type'], 'price': e['price'], 'volume': float(e['volume']),
                'filled_volume': float(f['volume']) if f else 0.0,
                'avg_fill_price': float(f['price']) if f else 0.0,
                'status': 'FILLED' if f else 'SUBMITTED',
                'submit_ts': e['ts'], 'fill_ts': f['ts'] if f else None,
            })
        r.orders_df = pd.DataFrame(rows)
        r.trades_df = pd.DataFrame([{
            'order_id': f['order_ref'], 'symbol': f['symbol'], 'side': f['side'],
            'price': f['price'], 'volume': f['volume'],
            'commission': float(f.get('commission', 0.0) or 0), 'tax': 0.0, 'ts': f['ts'],
        } for f in fills])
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
                  'capability': capability_matrix('backtrader'),
                  'capability_gaps': self.capability_gaps,
                  'order_log': self._order_log,
                  'transaction_cost': getattr(self, '_fees_used', None)}
        return r
