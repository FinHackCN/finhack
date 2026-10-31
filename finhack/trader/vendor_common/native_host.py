# -*- coding: utf-8 -*-
"""
NativeHost：把 finhack 内置回测引擎（trader/backtest）适配为 ITraderHost，
产出与外部 vendor 同构的 VendorResult —— 对账流水线的基线方。

用法（CLI 子进程模式，v2）：
    from finhack.trader.vendor_common.native_host import run_native
    res = run_native(args_namespace_like)   # 同 CLI 参数语义

原理：
    编程式裸调 BacktestTrader(args).run() 缺 Core 预热链
    （refresh_runtime 生成 runtime/constant.py + global_var、append_args 合并
    配置、generate_global、init_logger），实测会卡死——死路勿回退。
    故改走与 verify.sh 完全相同的 CLI 子进程链路：
      1. run_native 以 `python -m finhack.core.command.finhack trader run
         --vendor=backtest ...` 拉起子进程，注入 FINHACK_VENDOR_DUMP=<prefix>；
      2. BacktestTrader.run() 末尾的 dump_hook（见 backtest_trader）在
         context（trade_center / daily_history）尚存活时提取 VendorResult 落盘；
      3. 父进程 VendorResult.load(prefix) 回收。
    提取路径（全部现成结构，无重复撮合）：
        orders    → context['trade_center'].orders（order_id → Order dataclass 全历史）
        equity    → context['logs']['daily_history']（engine L1532 逐日记录）
        positions → context['trade_center'].positions
        summary   → compute_summary(equity_df, trades_df)（与外部 vendor 同一算子）
"""
from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from typing import Any, Dict, List, Optional

import pandas as pd

from finhack.trader.vendor_common.base import (
    VendorResult, compute_summary, capability_matrix,
)

DUMP_ENV = 'FINHACK_VENDOR_DUMP'   # 子进程落盘前缀：<dir>/<name>


def _norm_side(v: Any) -> str:
    s = str(getattr(v, 'value', v))
    return s.upper()


def _orders_df(tc) -> pd.DataFrame:
    rows = []
    for oid, o in (getattr(tc, 'orders', None) or {}).items():
        rows.append({
            'order_id': oid,
            'symbol': o.symbol,
            'side': _norm_side(o.side),
            'type': str(getattr(o.order_type, 'value', o.order_type)),
            'price': o.price,
            'volume': float(o.volume),
            'filled_volume': float(o.filled_volume or 0),
            'avg_fill_price': float(o.avg_fill_price or 0),
            'status': str(getattr(o.status, 'value', o.status)),
            'submit_ts': str(o.created_time),
            'fill_ts': str(o.updated_time),
        })
    return pd.DataFrame(rows)


def _order_log(tc) -> List[Dict[str, Any]]:
    """提交序列（与外部 vendor meta.order_log 同构：对账主键）。"""
    out = []
    items = sorted((getattr(tc, 'orders', None) or {}).items(),
                   key=lambda kv: str(getattr(kv[1], 'created_time', '')))
    for oid, o in items:
        out.append({
            'order_ref': oid, 'symbol': o.symbol, 'side': _norm_side(o.side),
            'type': str(getattr(o.order_type, 'value', o.order_type)),
            'price': o.price,
            # round：crypto 卖单 0.999953（费率扣量）被 int() 截 0
            # → 提交流伪差异（B1 补漏，2026-10-28 方法学复盘）
            'volume': round(float(o.volume)),
            'ts': str(o.created_time),
        })
    return out


def _equity_df(daily_history: List[Dict[str, Any]],
               initial_cash: Optional[float] = None,
               init_date: Optional[str] = None) -> pd.DataFrame:
    """前置初始资金行（与引擎官方绩效口径一致：nav_values=[initial_capital]+daily，
    engine L2226/BUG5 修复——否则首行已是首日交易后净值，total_return 会偏小）。
    与 nautilus host build_result 的 INIT 行对称，跨 vendor 可比。
    init_date 必须可被 pd.Timestamp 解析（compute_summary 年化要用，勿用 'INIT' 裸字符串）。"""
    rows = []
    prev = None
    if initial_cash:
        rows.append({'date': str(init_date or '1970-01-01'),
                     'cash': float(initial_cash), 'cash_frozen': 0.0,
                     'market_value': 0.0, 'total': float(initial_cash),
                     'returns': 0.0})
        prev = float(initial_cash)
    for d in daily_history or []:
        total = float(d.get('total_assets') or 0)
        rows.append({
            'date': str(d.get('date')),
            'cash': float(d.get('cash_available', d.get('cash', 0)) or 0),
            # 2026-11-01 修复（limit_buy_fill 跨日限价冻结×I1 抓获）：daily_record
            # 有 cash_frozen 键（engine L1738）但原投影丢弃 → 跨日冻结期
            # cash 已扣而 frozen 列恒 0，I1 守恒（cash+frozen+margin+mv=total）
            # 误报违例（cancel_probe 同日冻结同日释放从未暴露；跨日挂单首次
            # 显形）。同 2026-10-30 market_value 键错位一族（第三次投影缺失）。
            'cash_frozen': float(d.get('cash_frozen', 0) or 0),
            # 2026-10-30 修复（不变量检查器 I1 抓获）：daily_record 的键是
            # positions_value（backtest_engine L1740），原联 'market_value' 键
            # 不存在→恒 0——equity_df 持仓期间 market_value 列恒 0 而 total 含
            # 市值，三列不自洽（现金+市值≠总资产），外部消费者无法对账。
            'market_value': float(d.get('positions_value', d.get('market_value', 0)) or 0),
            'total': total,
            'returns': (total / prev - 1) if prev else 0.0,
        })
        prev = total
    return pd.DataFrame(rows)


def _positions_df(tc) -> pd.DataFrame:
    rows = []
    for sym, p in (getattr(tc, 'positions', None) or {}).items():
        vol = getattr(p, 'volume', None) or getattr(p, 'total_volume', 0)
        if not vol:
            continue
        rows.append({
            'date': '', 'symbol': sym,
            'volume': float(vol),
            'avg_price': float(getattr(p, 'avg_price', 0) or 0),
            'market_value': float(getattr(p, 'market_value', 0) or 0),
        })
    return pd.DataFrame(rows)


def assemble_result(bt, ctx_meta: Optional[Dict[str, Any]] = None) -> VendorResult:
    """从刚跑完的 BacktestTrader（context 存活）提取 VendorResult。"""
    from finhack.trader.vendor_common.base import VendorContext

    ctx = VendorContext.from_args(bt.args, vendor='native')
    context = bt.context or {}
    tc = context.get('trade_center')
    res = VendorResult()
    res.orders_df = _orders_df(tc)
    res.equity_df = _equity_df((context.get('logs') or {}).get('daily_history'),
                               initial_cash=ctx.cash, init_date=ctx.start_time)
    res.positions_df = _positions_df(tc)
    trades = res.orders_df
    # trades 表：成交订单投影（native 以订单为粒度；filled_volume>0 即有成交）
    if not trades.empty:
        res.trades_df = trades[trades['filled_volume'] > 0][
            ['order_id', 'symbol', 'side', 'avg_fill_price', 'filled_volume']].rename(
            columns={'avg_fill_price': 'price', 'filled_volume': 'volume'})
        # 2026-10-30 修复（不变量检查器 I2 抓获）：费用列原硬编码 0——引擎
        # 实际扣费（资金守恒链实证佣金 5 元/笔+印花税）但 Trade.commission/tax
        # 未被投影，成交表费用列失真（外部对账/用户分析会误判零费率）。
        # 按 order_id 聚合 tc.trades 真费用，无匹配兑底 0（兼容无费用场景）。
        _fee = {}
        try:
            _trs = getattr(tc, 'trades', None) or []
            if hasattr(_trs, 'values'):
                _trs = list(_trs.values())   # dict 形态（engine 绩效段用法）
            for t in _trs:                    # list 形态（get_trades_sync 用法）
                oid = getattr(t, 'order_id', None)
                if oid:
                    c, x = _fee.get(oid, (0.0, 0.0))
                    _fee[oid] = (c + float(getattr(t, 'commission', 0) or 0),
                                 x + float(getattr(t, 'tax', 0) or 0))
        except Exception:
            _fee = {}
        res.trades_df = res.trades_df.assign(
            commission=res.trades_df['order_id'].map(lambda o: _fee.get(o, (0.0, 0.0))[0]),
            tax=res.trades_df['order_id'].map(lambda o: _fee.get(o, (0.0, 0.0))[1]),
            ts=trades.loc[res.trades_df.index, 'submit_ts'])
    res.summary = compute_summary(res.equity_df, res.trades_df)
    res.summary['orders_submitted'] = int(len(res.orders_df))
    res.meta = {
        'ctx': dict(ctx_meta or ctx.snapshot()),
        'fills_semantics': {'entry_price': 'current_bar_close',
                            'partial_fill': True, 'liquidity': False,
                            't_plus_1': True, 'modify': False},
        'capability': capability_matrix('native'),
        'order_log': _order_log(tc),
    }
    return res


def dump_hook(bt) -> Optional[str]:
    """BacktestTrader.run() 末尾调用：FINHACK_VENDOR_DUMP 设定时提取并落盘。

    返回落盘前缀；未设环境变量返回 None（零开销）。异常由调用方兜底
    （对账期落盘失败不应影响回测本身）。
    """
    prefix = os.environ.get(DUMP_ENV)
    if not prefix:
        return None
    res = assemble_result(bt)
    out_dir, name = os.path.split(prefix)
    res.save(out_dir or '.', name or 'native')
    return prefix


# ============================================================
# CLI 子进程驱动（对账基线的唯一入口）
# ============================================================

def _build_argv(args: Any, extra_kv: Optional[Dict[str, str]] = None,
               python_exe: Optional[str] = None) -> List[str]:
    """从 args Namespace 构造与 verify.sh 同构的 CLI 命令行。

    python_exe：native CLI 解释器；缺省 sys.executable。跨环境编排时
    （如 strategy_matrix 在 vendor env 跑 bt 对账），显式传 dev env python。
    """
    vendor = getattr(args, 'vendor', None) or 'backtest'
    g = lambda k, d=None: getattr(args, k, d)
    argv = [python_exe or sys.executable, '-m', 'finhack.core.command.finhack',
            'trader', 'run', f'--vendor={vendor}']
    proj = g('project_path')
    if proj:
        argv.append(f'--project_path={proj}')
    kv = {}
    for k in ('market', 'freq', 'start_time', 'end_time', 'strategy',
              'cash', 'account_type', 'benchmark', 'universe'):
        v = g(k)
        if v is not None and str(v) != '':
            kv[k] = v
    kv.update(extra_kv or {})
    for k, v in kv.items():
        argv.append(f'{k}={v}')
    return argv


def run_native(args, ctx_meta: Optional[Dict[str, Any]] = None,
               timeout: int = 3600, keep_dir: Optional[str] = None,
               python_exe: Optional[str] = None) -> VendorResult:
    """CLI 子进程驱动 native 回测并回收 VendorResult。

    args：与 `finhack trader run --vendor=backtest` 同参数的 Namespace-like 对象。
    timeout：子进程超时秒数（超时杀进程并抛错，杜绝编程式裸调的挂死形态）。
    keep_dir：指定则产物留在该目录（调试用）；默认临时目录自动回收。
    python_exe：native CLI 解释器（跨 env 编排用，缺省 sys.executable）。
    """
    from finhack.trader.vendor_common.base import VendorContext

    ctx = VendorContext.from_args(args, vendor='native')
    proj = ctx.project_path or os.getcwd()
    work_dir = keep_dir or tempfile.mkdtemp(prefix='native_vendor_')
    os.makedirs(work_dir, exist_ok=True)
    prefix = os.path.join(work_dir, 'run')

    argv = _build_argv(args, python_exe=python_exe)
    env = dict(os.environ)
    env[DUMP_ENV] = prefix

    log_path = f'{prefix}.cli.log'
    with open(log_path, 'w', encoding='utf-8') as lf:
        proc = subprocess.run(argv, cwd=proj, env=env, stdout=lf,
                              stderr=subprocess.STDOUT, timeout=timeout)

    if not os.path.exists(f'{prefix}__result.json'):
        tail = ''
        try:
            with open(log_path, encoding='utf-8') as f:
                tail = f.read()[-4000:]
        except OSError:
            pass
        raise RuntimeError(
            f'native CLI 子进程未产出 VendorResult（exit={proc.returncode}）。'
            f'日志尾部：\n{tail}')

    res = VendorResult.load(prefix)
    res.meta['cli'] = {
        'argv': argv, 'exit_code': proc.returncode, 'log': log_path,
        'dump_prefix': prefix, 'keep_dir': keep_dir,
    }
    if ctx_meta:
        res.meta['ctx_override'] = dict(ctx_meta)
    if not keep_dir:
        # 临时目录：json/parquet 已回捞进内存，清掉避免堆积（日志一并删）
        import shutil
        shutil.rmtree(work_dir, ignore_errors=True)
        res.meta['cli']['log'] = None
        res.meta['cli']['dump_prefix'] = None
    return res
