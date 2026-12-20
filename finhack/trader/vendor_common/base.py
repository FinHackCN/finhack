# -*- coding: utf-8 -*-
"""
统一回测 Vendor SPI 公共层（v1）

设计文档：本任务工作区 artifacts/vendor-spi-design.md
调研依据：notes/research/{nautilus,lean,freqtrade,veighna,rqalpha,backtrader,zipline-reloaded}.md

核心思想：finhack 策略已有一套稳定的 API 面（backtest_trader.py::_bind_strategy_apis，
23 个方法）。本层把"策略 API 的提供者"抽象为可切换的执行后端（vendor）：
  - native（trader/backtest）为基线与裁判；
  - 各开源框架 vendor（nautilus/veighna/rqalpha/backtrader/zipline/lean/freqtrade）
    实现同一套接口，策略代码零改动切换后端；
  - 后续 unitrader 实盘/模拟盘（qmt/ctp/binance/ibkr）同接口接入（Mode C）。

vendor 发现遵循 finhack 既有路由：`finhack trader run --vendor=X` →
`finhack/trader/X/X_trader.py` 的 `XTrader` 类（与 BacktestTrader/DefaultTrader 同构）。
本包提供各 vendor 共享的协议与工具，不参与路由。
"""
from __future__ import annotations

import dataclasses
import json
import math
import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Protocol, runtime_checkable

import pandas as pd

# ============================================================
# 策略 config：回测引擎与各 vendor 同源（【B151 2026-12-15】）
# ============================================================

def strategy_config_from_args(args: Any) -> Dict[str, Any]:
    """策略构造时拿到的 config：`params='{json}'` 打底，命令行 key=value（args._cmdline_args）覆盖。

    README 承诺「finhack trader run ... top_n=10 universe=… 可以直接覆盖 config 里的参数」——
    修前只有 params 的 JSON 进 config，裸 key=value 到不了策略（回测引擎），unitrader 更是固定传 {}。
    命令行的值都是字符串（'10' / '600036.SH,000001.SZ'），策略按需 int() / split(',')。
    """
    cfg: Dict[str, Any] = {}
    raw = getattr(args, 'params', None)
    if raw:
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else dict(raw)
            if isinstance(parsed, dict):
                cfg.update(parsed)
        except Exception:
            pass
    cli = getattr(args, '_cmdline_args', None) or {}
    cfg.update({k: v for k, v in cli.items() if k != 'params'})
    return cfg


# ============================================================
# VendorContext：标准化回测上下文（从 CLI args 提取）
# ============================================================

def _parse_universe(value) -> Optional[List[str]]:
    """【v25 B190】universe 参数 → 去重后的 list[str]；没给（None / 空）→ None（= 全市场，策略自行圈定）。

    命令行给的是字符串 '600036.SH,000001.SZ'（中英文逗号、分号都认），也接受列表。
    VendorContext.universe 字段一直有，from_args 却从不填——外部宿主想认 universe= 也拿不到。
    """
    if value is None:
        return None
    if isinstance(value, str):
        parts = value.replace('，', ',').replace(';', ',').split(',')
    else:
        try:
            parts = list(value)
        except TypeError:
            parts = [value]
    out: List[str] = []
    for p in parts:
        c = str(p).strip()
        if c and c not in out:
            out.append(c)
    return out or None


def code_list(codes) -> List[str]:
    """【v26】codes：None / '600036.SH' / '600036.SH,000001.SZ' / 可迭代 → 去重后的 list[str]（保持顺序）；空 → []。
    各外部引擎宿主共用（rqalpha 宿主里同名的 _code_list 先于它出现，保留）。"""
    if codes is None:
        return []
    if isinstance(codes, str):
        codes = codes.replace('，', ',').split(',')
    out: List[str] = []
    for c in codes:
        s = str(c).strip()
        if s and s not in out:
            out.append(s)
    return out


@dataclass
class VendorContext:
    """跨 vendor 统一的回测参数快照。

    字段对齐 `finhack trader run` 的 CLI 参数（见 core.py argparse 与
    functional.py::bt_run 的 sys.argv 构造），外部 vendor 不得私自增删语义。
    """
    vendor: str                       # vendor 名（nautilus/veighna/.../native）
    market: str                       # cn_stock / hk_stock / cn_future / crypto / ...
    freq: str                         # 1d / 1m / ...
    start_time: str
    end_time: str
    strategy_name: str
    cash: float
    account_type: str                 # stock / futures / crypto
    project_path: str                 # demo_project 根（策略与数据定位）
    strategy_config: Dict[str, Any] = field(default_factory=dict)
    universe: Optional[List[str]] = None     # None=全市场（策略自行圈定）
    order_cost: Optional[Dict[str, Any]] = None  # set_order_cost 等价参数
    slippage: Optional[Dict[str, Any]] = None    # set_slippage 等价参数
    benchmark: Optional[str] = None
    extra: Dict[str, Any] = field(default_factory=dict)  # vendor 专属开关（须记入 meta）

    @classmethod
    def from_args(cls, args: Any, vendor: str) -> "VendorContext":
        """从 argparse Namespace 提取（trader_loader 链路的 args）。"""
        g = lambda k, d=None: getattr(args, k, d)
        return cls(
            vendor=vendor,
            market=g('market', 'cn_stock'),
            freq=g('freq', '1d'),
            start_time=str(g('start_time', '')),
            end_time=str(g('end_time', '')),
            strategy_name=g('strategy', ''),
            cash=float(g('cash', 1_000_000)),
            account_type=g('account_type', 'stock'),
            # 【B13 修复】CLI 不传 --project_path 时该属性是 None（argparse 默认值），
            # getattr(args, 'project_path', os.getcwd()) 的默认值只在属性缺失时生效，
            # 对 None 无效 → 下游 os.path.join(None, ...) TypeError。改为对假值兜底。
            project_path=g('project_path') or os.getcwd(),
            universe=_parse_universe(g('universe', None)),
        )

    def snapshot(self) -> Dict[str, Any]:
        """撮合语义快照（对账归因用，进 VendorResult.meta）。"""
        return {
            'vendor': self.vendor, 'market': self.market, 'freq': self.freq,
            'start_time': self.start_time, 'end_time': self.end_time,
            'strategy': self.strategy_name, 'cash': self.cash,
            'account_type': self.account_type,
            'order_cost': self.order_cost, 'slippage': self.slippage,
            'benchmark': self.benchmark, 'universe': self.universe,
            'extra': self.extra,
        }


# ============================================================
# VendorResult：跨 vendor 统一的结果契约（对账数据源）
# ============================================================

@dataclass
class VendorResult:
    """标准化回测输出。native 与外部 vendor 均产出同构五表 + summary。

    对账器（vendor_common.compare）只消费本结构，无需特判基线方。
    """
    orders_df: pd.DataFrame = field(default_factory=pd.DataFrame)
        # order_id,symbol,side,type,price,volume,filled_volume,avg_fill_price,status,submit_ts,fill_ts
    trades_df: pd.DataFrame = field(default_factory=pd.DataFrame)
        # trade_id,order_id,symbol,side,price,volume,commission,tax,ts
    equity_df: pd.DataFrame = field(default_factory=pd.DataFrame)
        # date,cash,market_value,total,returns
    positions_df: pd.DataFrame = field(default_factory=pd.DataFrame)
        # date,symbol,volume,avg_price,market_value
    summary: Dict[str, Any] = field(default_factory=dict)
    meta: Dict[str, Any] = field(default_factory=dict)

    # ---------- 落盘/加载（parquet + json，路径约定 <dir>/<name>.{ext}） ----------

    def save(self, out_dir: str, name: Optional[str] = None) -> str:
        os.makedirs(out_dir, exist_ok=True)
        name = name or datetime.now().strftime('%Y%m%d_%H%M%S')
        base = os.path.join(out_dir, name)
        for attr in ('orders_df', 'trades_df', 'equity_df', 'positions_df'):
            df: pd.DataFrame = getattr(self, attr)
            if not df.empty:
                df.to_parquet(f"{base}__{attr}.parquet")
                # 双写 JSON：跨 env 回收时 pyarrow 版本错配（Repetition level
                # histogram mismatch）的降级读源（成本可忽略，表均为小表）
                try:
                    df.to_json(f"{base}__{attr}.json", orient='records',
                               force_ascii=False, date_format='iso')
                except Exception:
                    pass
        with open(f"{base}__result.json", 'w', encoding='utf-8') as f:
            json.dump({'summary': self.summary, 'meta': self.meta},
                      f, ensure_ascii=False, indent=2, default=str)
        return base

    @classmethod
    def load(cls, path_prefix: str) -> "VendorResult":
        r = cls()
        for attr in ('orders_df', 'trades_df', 'equity_df', 'positions_df'):
            p = f"{path_prefix}__{attr}.parquet"
            if os.path.exists(p):
                try:
                    setattr(r, attr, pd.read_parquet(p))
                except Exception:
                    # 跨 env pyarrow 版本错配降级：读同目录 JSON 双写副本
                    pj = f"{path_prefix}__{attr}.json"
                    if os.path.exists(pj):
                        df = pd.read_json(pj)
                        # JSON roundtrip 恢复常用时间列 dtype（iso 串→datetime64）
                        for col in ('date', 'time', 'datetime', 'trade_time'):
                            if col in df.columns:
                                df[col] = pd.to_datetime(df[col], errors='coerce')
                        setattr(r, attr, df)
                    else:
                        raise
        p = f"{path_prefix}__result.json"
        if os.path.exists(p):
            with open(p, encoding='utf-8') as f:
                d = json.load(f)
            r.summary, r.meta = d.get('summary', {}), d.get('meta', {})
        return r


# ============================================================
# 标准绩效（各 vendor 共用同一实现 → 口径唯一）
# ============================================================

def compute_summary(equity_df: pd.DataFrame, trades_df: pd.DataFrame) -> Dict[str, Any]:
    """从 equity_df（date,total,returns）与 trades_df 计算标准绩效。

    与内置引擎日志口径对齐（总收益/年化/夏普/回撤/胜率/笔数），
    算子集中一处，避免各 vendor 自算漂移。
    """
    out: Dict[str, Any] = {}
    if equity_df.empty or 'total' not in equity_df:
        return out
    total = equity_df['total'].astype(float)
    first, last = float(total.iloc[0]), float(total.iloc[-1])
    out['first_equity'] = round(first, 2)
    out['final_equity'] = round(last, 2)
    # 起始权益非正时总收益无意义：与下方 annual_return 的 first > 0 口径一致（修前符号失真）
    out['total_return'] = round((last / first - 1) * 100, 4) if first > 0 else None
    # 年化：按交易日数折算（252 日历年），频率自适应（用 equity 行数与真实天数比）
    if 'date' in equity_df and len(equity_df) > 1:
        d0, d1 = equity_df['date'].iloc[0], equity_df['date'].iloc[-1]
        days = abs((pd.Timestamp(d1) - pd.Timestamp(d0)).days) or 1
        yrs = max(days / 365.25, 1e-9)
        # 年化：短跨度 × 大比值会溢出（1 日 10× → 10**365 OverflowError）；期末为负时负底数的
        # 非整数次幂是复数（round 抛 TypeError）。两种情况年化本就无意义——给 None，
        # 不能让 host.build_result 在回放全部跑完后崩溃、结果不落盘（全面测试第二轮实测）。
        annual = None
        if first > 0 and last >= 0:
            try:
                annual = ((last / first) ** (1 / yrs) - 1) * 100
            except OverflowError:
                annual = None
        out['annual_return'] = (round(annual, 4)
                                if annual is not None and math.isfinite(annual) else None)
        out['span_days'] = days
    rets = equity_df['returns'].astype(float) if 'returns' in equity_df else None
    if rets is not None and len(rets) > 2 and rets.std(ddof=1) > 0:
        out['sharpe'] = round(rets.mean() / rets.std(ddof=1) * math.sqrt(252), 4)
    roll_max = total.cummax()
    # 回撤分母（running max）≤ 0 的行不可计算（起始权益为 0 / 负）：剔除，
    # 否则 0/0 与 x/0 让 max_drawdown 变成 NaN / -inf
    dd = (total / roll_max - 1)[roll_max > 0]
    out['max_drawdown'] = (round(float(dd.min()) * 100, 4)
                           if len(dd) and dd.notna().any() else 0.0)
    if not trades_df.empty and all(c in trades_df for c in ('price', 'volume')):
        # 胜率按成对开平不可靠（无方向配对信息），以 equity 层为主；笔数为成交笔数
        out['trades_count'] = int(len(trades_df))
        out['commission_total'] = round(float(trades_df.get('commission', pd.Series(dtype=float)).sum() or 0), 2)
        out['tax_total'] = round(float(trades_df.get('tax', pd.Series(dtype=float)).sum() or 0), 2)
    return out


# ============================================================
# 策略 context（外部宿主与原生同一契约）
# ============================================================

def strategy_context(host: Any, current_dt: Any) -> Dict[str, Any]:
    """【v25 B190】外部引擎宿主给策略的 context——与原生引擎同一契约，策略文件不用改就能换引擎。

    原生：backtest_trader 初始化 context（settings / account / portfolio / g / scheduled_tasks），每个事件前
    把撮合中心的账户与持仓写回 context['account'] / context['positions']（B148）。外部宿主原来只给
    current_dt / g / scheduled_tasks：按 README 写的策略读 context['account']['cash_available'] 直接 KeyError，
    读 context.get('positions', {}) 永远是空（从不卖出）。

    host 需提供：ctx（VendorContext）、_g、_daily_tasks、get_account()、get_positions()。
    positions 形态与原生一致：{code: {volume, available_volume, cost_price / avg_price, last_price / last_close,
    market_value / total_value, unrealized_pnl, side}}（尘埃持仓不列）；g / scheduled_tasks 是宿主上那同一个对象。
    """
    ctx = getattr(host, 'ctx', None)
    g = getattr(host, '_g', None)
    if g is None:
        g = {}
        setattr(host, '_g', g)
    tasks = getattr(host, '_daily_tasks', None)
    if tasks is None:
        tasks = []
        setattr(host, '_daily_tasks', tasks)
    acct = host.get_account()

    def _f(obj, name, default=0.0):
        try:
            return float(getattr(obj, name, default) or 0)
        except (TypeError, ValueError):
            return float(default)

    positions: Dict[str, Any] = {}
    for p in (host.get_positions() or []):
        vol = _f(p, 'volume')
        if vol <= 1e-4:
            continue
        cost = _f(p, 'cost_price', _f(p, 'avg_price'))
        mv = _f(p, 'market_value')
        side = getattr(p, 'side', None)
        if side is None and getattr(p, 'is_short', False):
            side = 'SHORT'
        positions[str(getattr(p, 'symbol', ''))] = {
            'volume': vol,
            'available_volume': _f(p, 'available_volume', vol),
            'cost_price': cost, 'avg_price': cost,
            'last_price': _f(p, 'last_price', _f(p, 'last_close', cost)),
            'last_close': _f(p, 'last_close', cost),
            'market_value': mv, 'total_value': _f(p, 'total_value', mv),
            'unrealized_pnl': _f(p, 'unrealized_pnl'),
            'side': getattr(side, 'value', side) or 'LONG',
        }
    return {
        'current_dt': current_dt,
        'previous_date': None,
        'settings': {
            'market': getattr(ctx, 'market', None),
            'freq': getattr(ctx, 'freq', None),
            'strategy_name': getattr(ctx, 'strategy_name', None),
            'start_date': getattr(ctx, 'start_time', None),
            'end_date': getattr(ctx, 'end_time', None),
            'benchmark': g.get('benchmark') if isinstance(g, dict) else None,
            'universe': list(getattr(ctx, 'universe', None) or []),
            'initial_capital': _f(ctx, 'cash'),
        },
        'account': {
            'total_assets': _f(acct, 'total_assets'),
            'cash_available': _f(acct, 'cash_available'),
            'cash_frozen': _f(acct, 'cash_frozen'),
            'market_value': _f(acct, 'market_value'),
        },
        'positions': positions,
        'portfolio': {'positions': positions, 'orders': {}},
        'g': g,
        'scheduled_tasks': tasks,
    }


# ============================================================
# ITraderHost：vendor 宿主协议
# ============================================================

@runtime_checkable
class ITraderHost(Protocol):
    """vendor 宿主必须实现的协议（duck-typing，非强制继承）。

    实现者负责：加载数据→驱动目标框架→把 finhack 策略 API 映射到目标框架→
    回收标准化 VendorResult。回测单线程推进天然可把异步事件模型同步化。
    """

    def setup(self, ctx: VendorContext) -> None:
        """装配：数据导出、venue/账户/费用参数、策略实例加载。"""
        ...

    def run(self) -> VendorResult:
        """驱动回测到底并返回标准化结果。"""
        ...

    # ---- 策略 API 23 方法（供 TraderShell 绑定，语义同 backtest_trader）----
    # 调度
    def run_daily(self, func, time="09:30"): ...
    def run_weekly(self, func, weekday=None, time="09:30"): ...
    def run_monthly(self, func, monthday=1, time="09:30"): ...
    def run_interval(self, func, seconds=60): ...
    # 行情
    def get_klines(self, codes=None, freq=None, start_time=None, end_time=None, **kw): ...
    def get_quotes(self, codes, freq=None, time=None, fields=None): ...
    def get_factors(self, names, codes, start_time=None, end_time=None, freq=None): ...
    def get_stock_list(self, market=None, use_cache=True): ...
    def get_trading_calendar(self, start_time=None, end_time=None): ...
    def get_current_price(self, code, time=None): ...
    # 下单
    def place_order(self, adapter_id, symbol, side, order_type, volume, price=None, **kw): ...
    def cancel_order(self, order_id, **kw): ...
    # 查询
    def get_orders(self, **kw): ...
    def get_trades(self, **kw): ...
    def get_account(self, **kw): ...
    def get_positions(self, **kw): ...
    def get_cash(self, **kw): ...
    # 便利
    def order_buy(self, symbol, volume, price=None, **kw): ...
    def order_sell(self, symbol, volume, price=None, **kw): ...
    def order_short(self, symbol, volume, price=None, **kw): ...
    def close_short(self, symbol, volume=None, price=None, **kw): ...
    def close_long(self, symbol, volume=None, price=None, **kw): ...
    def sell_all_stocks(self, **kw): ...
    # 配置
    def set_benchmark(self, code): ...
    def set_option(self, key, value): ...
    def set_order_cost(self, cost, type="stock"): ...
    def set_slippage(self, slippage): ...
    def set_funding_rate(self, cfg): ...


# ============================================================
# TraderShell：策略绑定公共件（把 host 的 API 面绑到策略实例）
# ============================================================

_STRATEGY_API_METHODS = [
    # 与 backtest_trader.py::_bind_strategy_apis（L620-668）逐一对应
    'run_daily', 'run_weekly', 'run_monthly', 'run_interval',
    'get_quotes', 'get_klines', 'get_factors', 'get_stock_list',
    'get_trading_calendar', 'get_price', 'get_current_price',
    'place_order', 'cancel_order',
    'get_orders', 'get_trades', 'get_account', 'get_positions',
    'get_cash',
    'order_buy', 'order_sell', 'order_short', 'close_short',
    'close_long', 'sell_all_stocks',
    'set_benchmark', 'set_option', 'set_order_cost', 'set_slippage',
    'set_funding_rate',
    # M10-T2：目标持仓执行域高层 API（unitrader host 提供——内部走
    # ReconcileExecutor；native/其他 vendor 缺号进 capability_gaps，
    # 策略侧 getattr 探测后走逐单 fallback，通道无关）
    'reconcile_positions',
]


def bind_strategy_apis(host: Any, strategy: Any, strict: bool = False) -> List[str]:
    """把 host 实现的 API 方法绑定到策略实例属性上（与 native 行为一致）。

    strict=True 时要求 host 实现全部方法（首版外部 vendor 允许渐进实现，
    未实现方法保持策略属性缺失——策略调用会 AttributeError，冒烟时暴露）。
    返回实际绑定的方法名列表（进 meta 便于对账时核对能力面）。
    """
    bound = []
    missing = []
    for name in _STRATEGY_API_METHODS:
        fn = getattr(host, name, None)
        if callable(fn):
            setattr(strategy, name, fn)
            bound.append(name)
        else:
            missing.append(name)
    if strict and missing:
        raise NotImplementedError(f"host 未实现策略 API: {missing}")
    if missing:
        # 与 native 不同：缺号记录进 host.capability_gaps（自动创建）供归因
        if not isinstance(getattr(host, 'capability_gaps', None), list):
            host.capability_gaps = []
        # 同一 host 重复绑定（多次 setup / 重载策略）不重复登记
        host.capability_gaps.extend(m for m in missing
                                    if m not in host.capability_gaps)
    return bound


# ============================================================
# 工具：vendor 能力声明（对账归因白名单的机器可读载体）
# ============================================================

def capability_matrix(vendor: str) -> Dict[str, bool]:
    """各 vendor 能力面速查（来自七框架调研，对账差异归因时引用）。

    modify: 原生改单（nautilus modify_order / lean OrderTicket.Update；其余撤单重发模拟）
    partial_fill: 部分成交语义
    liquidity: 成交量/流动性约束
    t_plus_1: A股 T+1 前端校验
    next_bar_open: 默认入场价语义（False=当前 bar 收盘/最后一价）
    """
    m = {
        'native':     dict(modify=False, partial_fill=True,  liquidity=False, t_plus_1=True,  next_bar_open=False),
        'nautilus':   dict(modify=True,  partial_fill=True,  liquidity=True,  t_plus_1=True,  next_bar_open=False),
        'veighna':    dict(modify=False, partial_fill=False, liquidity=False, t_plus_1=False, next_bar_open=False),
        'rqalpha':    dict(modify=False, partial_fill=True,  liquidity=True,  t_plus_1=True,  next_bar_open=True),
        'backtrader': dict(modify=False, partial_fill=True,  liquidity=False, t_plus_1=False, next_bar_open=True),
        'zipline':    dict(modify=False, partial_fill=True,  liquidity=True,  t_plus_1=True,  next_bar_open=True),
        'lean':       dict(modify=True,  partial_fill=True,  liquidity=False, t_plus_1=False, next_bar_open=True),
        'freqtrade':  dict(modify=False, partial_fill=False, liquidity=False, t_plus_1=False, next_bar_open=True),
        # unitrader paper：bar_replay 上限语义（T+1 逐 bar、量比部分成交、fees 可开）；
        # legacy 模式为当日收盘零摩擦（实际语义随 match_mode 记入 meta.fill_semantics）
        'unitrader':  dict(modify=False, partial_fill=True,  liquidity=True,  t_plus_1=True,  next_bar_open=True),
    }
    return m.get(vendor, dict())
