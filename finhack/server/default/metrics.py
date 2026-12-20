# -*- coding: utf-8 -*-
"""富绩效指标（dashboard 回测报告用）。从 pickle 里的 returns/bench_returns/daily_history
服务端现算，零引擎改动，自动回填所有历史回测。empyrical(已装) 出标准比率，
VaR/CVaR/kelly/win_rate/duration 用 numpy（参考 performance_analyzer.py:322-437）。"""
import numpy as np

from finhack.library.return_alignment import to_date_key


def _safe(fn, *args, **kw):
    try:
        v = fn(*args, **kw)
        if v is None or (isinstance(v, float) and (np.isnan(v) or np.isinf(v))):
            return None
        return float(v)
    except Exception:
        return None


def _var(returns, cl=0.05):
    if not len(returns):
        return None
    s = np.sort(returns)
    i = int(len(s) * cl)
    if i < len(s):
        return float(-s[i])
    return 0.0


def _cvar(returns, cl=0.05):
    if not len(returns):
        return None
    s = np.sort(returns)
    i = int(len(s) * cl)
    if i > 0:
        tail = s[:i]
        return float(-tail.mean())
    return 0.0


def _win_rate(returns):
    if not len(returns):
        return None
    return float((returns > 0).sum() / len(returns))


def _profit_loss_ratio(returns):
    pos = returns[returns > 0]
    neg = returns[returns < 0]
    if len(pos) == 0 or len(neg) == 0:
        return None
    ap, al = pos.mean(), neg.mean()
    return float(ap / abs(al)) if al != 0 else None


def _kelly(returns):
    wr = _win_rate(returns)
    pl = _profit_loss_ratio(returns)
    if wr is None or pl is None or pl <= 0:
        return None
    k = (wr * pl - (1 - wr)) / pl
    return float(max(0, k))


def _max_dd_duration(equity):
    """最长回撤持续期（从峰值到恢复新高的天数）。equity=累计净值序列。"""
    if equity is None or len(equity) < 2:
        return None
    peak = equity[0]
    max_dur = 0
    cur = 0
    for v in equity:
        if v >= peak:
            peak = v
            max_dur = max(max_dur, cur)
            cur = 0
        else:
            cur += 1
    max_dur = max(max_dur, cur)
    return int(max_dur)


def _finite(a):
    a = np.asarray(a, dtype=float)
    return a[np.isfinite(a)]


def align_strategy_benchmark(returns, bench_returns, returns_dates=None, bench_dates=None):
    """与基准日收益逐日配对的策略日收益（口径见 finhack/library/return_alignment.py）。

    pkl 约定：bench_returns[i] 是基准在「回测第 i+2 个交易日」的收益——回测首日没有前收盘，
    不参与；所以按位置配对时是 returns[1:] 对 bench_returns（原来是 returns[:n] 对
    bench_returns[:n]，那是拿策略第 t 天对基准第 t+1 天）。新引擎的 pkl 带 bench_dates：
    给了日期就按日期落位（基准缺收盘价的日子不参与）。任一侧不是有限数的那一天一起丢掉。
    """
    r_all = np.asarray(returns, dtype=float)
    b_all = np.asarray(bench_returns, dtype=float)
    idx = None
    if returns_dates is not None and bench_dates is not None and len(bench_dates) == len(b_all):
        pos = {}
        for i, d in enumerate(returns_dates):
            k = to_date_key(d)
            if k is not None and k not in pos:
                pos[k] = i
        want = [to_date_key(d) for d in bench_dates]
        if all(w is not None for w in want):
            cand = [pos.get(w) for w in want]
            if all(c is not None for c in cand) and all(cand[j] < cand[j + 1] for j in range(len(cand) - 1)):
                idx = cand
    if idx is not None:
        s = r_all[idx]
    elif len(r_all) == len(b_all) + 1:
        s = r_all[1:]
    elif len(r_all) == len(b_all):
        s = r_all
    else:
        k = min(len(r_all), len(b_all))
        # 【fulltest M11-10 2026-12-20】原来写 r_all[-k:] / b_all[-k:]：k == 0 时 -0 == 0 取到的是整个数组，
        # 两侧行数不等 → 广播 ValueError。策略没有日收益（如单日回测）而基准有收益时，整个富指标计算直接抛异常。
        s = r_all[len(r_all) - k:]
        b_all = b_all[len(b_all) - k:]
    keep = np.isfinite(s) & np.isfinite(b_all)
    return s[keep], b_all[keep]


def bench_nav_aligned(n, bench_returns, dates=None, bench_dates=None):
    """基准净值曲线，与策略净值（n 个点、每点一个交易日）同一天一个点。

    bench_returns[i] 是基准在「第 i+2 个交易日」的收益 → 第 1 天是 0；给了日期就按日期落位
    （新引擎的 pkl 带 bench_dates；基准缺收盘价的日子保持 0，不挪到别的日子上）。
    返回长度 n 的 list；没有基准数据返回 []。
    """
    raw = np.asarray(bench_returns, dtype=float)
    if not len(raw):
        return []
    m = len(raw)
    slot = None
    if dates is not None and bench_dates is not None and len(bench_dates) == m and n:
        pos = {}
        for i, d in enumerate(dates):
            k = to_date_key(d)
            if k is not None and k not in pos:
                pos[k] = i
        want = [to_date_key(d) for d in bench_dates]
        if all(w is not None for w in want):
            cand = [pos.get(w) for w in want]
            if all(c is not None for c in cand) and all(cand[j] < cand[j + 1] for j in range(len(cand) - 1)):
                slot = cand
    if slot is None:
        # 按位置：bench_returns 从第 2 个交易日起逐日落位（第 1 个点是 0）；
        # 比策略交易日多出来的只留最后 n-1 个
        k = min(m, n - 1)
        if k <= 0:
            return [0.0] * n
        raw = raw[-k:] if k < m else raw
        slot = list(range(1, k + 1))
    out = np.zeros(n)
    for j, s in enumerate(slot):
        if np.isfinite(raw[j]):
            out[s] = raw[j]
    return (np.cumprod(1.0 + out) - 1.0).tolist()


def compute_rich_indicators(returns, bench_returns=None, daily_history=None, period='daily', trades=None,
                            bench_dates=None):
    """返回分组富指标 dict。returns/bench_returns 为日收益率 list/np。
    bench_dates（可选）：bench_returns 每个收益所在的交易日，与新引擎 pkl 的 performance['bench_dates'] 对应。"""
    import empyrical as ep
    r = _finite(returns)
    rb, bb = np.array([]), np.array([])
    if bench_returns is not None and len(np.asarray(bench_returns, dtype=float)):
        _rd = None
        if daily_history:
            _rd = [d.get('date') if isinstance(d, dict) else d for d in daily_history]
        rb, bb = align_strategy_benchmark(returns, bench_returns, returns_dates=_rd, bench_dates=bench_dates)

    out = {'return': {}, 'risk': {}, 'benchmark': {}, 'trades': {}}
    P = dict(period=period)

    # —— 收益性 ——
    out['return']['total_return'] = _safe(lambda: ep.cum_returns_final(r)) if len(r) else None
    out['return']['annual_return'] = _safe(ep.annual_return, r, **P) if len(r) else None
    out['return']['cagr'] = _safe(lambda: (1 + ep.cum_returns_final(r)) ** (252.0 / max(len(r), 1)) - 1) if len(r) else None

    # —— 风险 ——
    if len(r):
        out['risk']['annual_volatility'] = _safe(ep.annual_volatility, r, **P)
        out['risk']['downside_risk'] = _safe(ep.downside_risk, r, **P)
        out['risk']['sharpe'] = _safe(ep.sharpe_ratio, r, **P)
        out['risk']['sortino'] = _safe(ep.sortino_ratio, r, **P)
        out['risk']['calmar'] = _safe(ep.calmar_ratio, r, **P)
        out['risk']['omega'] = _safe(ep.omega_ratio, r)
        out['risk']['max_drawdown'] = _safe(ep.max_drawdown, r)
        out['risk']['tail_ratio'] = _safe(ep.tail_ratio, r)
        out['risk']['stability_r2'] = _safe(ep.stability_of_timeseries, r)
        out['risk']['var_95'] = _var(r, 0.05)
        out['risk']['var_99'] = _var(r, 0.01)
        out['risk']['cvar_95'] = _cvar(r, 0.05)
        out['risk']['cvar_99'] = _cvar(r, 0.01)
        out['risk']['win_rate'] = _win_rate(r)
        out['risk']['profit_loss_ratio'] = _profit_loss_ratio(r)
        out['risk']['kelly'] = _kelly(r)
    # 回撤持续期（自 daily_history 总资产）
    if daily_history:
        try:
            eq = np.array([float(d.get('total_assets', 0)) for d in daily_history], dtype=float)
            eq = eq / eq[0] if len(eq) and eq[0] else eq
            out['risk']['max_dd_duration_days'] = _max_dd_duration(eq)
        except Exception:
            pass

    # —— 基准相对 ——
    if len(bb) > 1:
        try:
            ab = ep.alpha_beta(rb, bb)
        except Exception:
            ab = None
        if ab is not None:
            # empyrical 0.5.x 返回 ndarray([alpha, beta])，旧版返回 (alpha, beta)——两种都认；
            # 原来只认 tuple，装了 0.5.x 时 alpha / beta 一直是空的
            try:
                arr = np.asarray(ab, dtype=float).reshape(-1)
            except Exception:
                arr = np.array([])
            if arr.size == 2:
                out['benchmark']['alpha'] = _safe(lambda: float(arr[0]))
                out['benchmark']['beta'] = _safe(lambda: float(arr[1]))
        out['benchmark']['information_ratio'] = _safe(ep.excess_sharpe, rb, bb)
        out['benchmark']['excess_return'] = _safe(lambda: ep.cum_returns_final(rb) - ep.cum_returns_final(bb))
        # tracking_error = 年化 std(rb-bb)
        try:
            diff = rb - bb
            out['benchmark']['tracking_error'] = float(np.std(diff, ddof=1) * np.sqrt(252)) if len(diff) > 1 else None
        except Exception:
            pass
        out['benchmark']['correlation'] = _safe(lambda: float(np.corrcoef(rb, bb)[0, 1])) if len(rb) > 1 else None

    # —— 交易（粗粒度，自交易笔数/方向）——
    if trades is not None:
        try:
            out['trades']['trade_count'] = len(trades)
            buys = [t for t in trades if (t.get('side') or '') == 'buy']
            sells = [t for t in trades if (t.get('side') or '') == 'sell']
            out['trades']['buys'] = len(buys)
            out['trades']['sells'] = len(sells)
        except Exception:
            pass

    # 去掉 None 值，JSON 友好
    for grp in out:
        out[grp] = {k: v for k, v in out[grp].items() if v is not None}
    return out
