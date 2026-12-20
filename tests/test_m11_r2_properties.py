"""【fulltest M11-r2 2026-12-20】未深测模块的关键判定深测：server/default/metrics.py（金融指标纯函数）与 data_stats.py（磁盘统计）。

每个判定：随机输入 ≥1000 次 + 参考实现逐值对照 + 不变量断言。目的是找真实缺陷，不是证明没问题。
"""
import datetime
import os
import random
import tempfile

import numpy as np
import pytest

M = pytest.importorskip('finhack.server.default.metrics')
DS = pytest.importorskip('finhack.server.default.data_stats')


def _rets(rnd, n=None):
    n = rnd.integers(0, 40) if n is None else n
    kind = rnd.random()
    if kind < 0.5:
        return rnd.normal(0.001, 0.02, n)
    if kind < 0.8:
        return rnd.choice([-0.03, -0.01, 0.0, 0.02, 0.05], n)
    return rnd.uniform(-0.1, 0.1, n)


def test_var_cvar_match_reference_and_bounds():
    """VaR = -sort(r)[i]、CVaR = -mean(sort(r)[:i])，i=int(n·cl)；两者落在 [-max, -min] 内；尾部非空时 CVaR ≥ VaR。"""
    rnd = np.random.default_rng(20261220)
    seen = {'empty': 0, 'tail_empty': 0}
    for _ in range(1000):
        r = _rets(rnd)
        cl = float(rnd.choice([0.01, 0.05, 0.1, 0.25, 0.5]))
        v, c = M._var(r, cl), M._cvar(r, cl)
        if len(r) == 0:
            assert v is None and c is None
            seen['empty'] += 1
            continue
        s = np.sort(r)
        i = int(len(s) * cl)
        assert v == float(-s[i])
        assert c == (float(-s[:i].mean()) if i > 0 else 0.0)
        assert -r.max() <= v <= -r.min()
        if i > 0:
            assert c >= v
        else:
            seen['tail_empty'] += 1
    assert seen['empty'] > 20 and seen['tail_empty'] > 20, seen


def test_win_rate_plr_kelly_match_reference():
    """胜率 = 盈利占比∈[0,1]；盈亏比 = 平均盈/平均亏；凯利 f*=wr-(1-wr)/plr，截到 ≥0。"""
    rnd = np.random.default_rng(99)
    n_none = 0
    for _ in range(1000):
        r = _rets(rnd)
        wr = M._win_rate(r)
        plr = M._profit_loss_ratio(r)
        k = M._kelly(r)
        pos, neg = r[r > 0], r[r < 0]
        if len(r) == 0:
            assert wr is None
        else:
            assert wr == float((r > 0).sum() / len(r)) and 0.0 <= wr <= 1.0
        if len(pos) == 0 or len(neg) == 0:
            assert plr is None
        else:
            assert plr == float(pos.mean() / abs(neg.mean())) and plr >= 0.0
        if wr is None or plr is None or plr <= 0:
            assert k is None
            n_none += 1
        else:
            assert k == float(max(0, (wr * plr - (1 - wr)) / plr)) and k >= 0.0
    assert n_none > 50


def test_kelly_textbook_values():
    """教科书数值：胜率 0.6、盈亏比 1.5 → f* = 1/3；胜率 0.5、盈亏比 1 → 0；必胜（无亏损）→ None。"""
    assert M._kelly(np.array([0.015] * 6 + [-0.01] * 4)) == pytest.approx(1 / 3, abs=1e-12)
    assert M._kelly(np.array([0.01, -0.01])) == 0.0
    assert M._kelly(np.array([0.01, 0.02])) is None
    assert M._kelly(np.array([])) is None


def test_max_dd_duration_match_reference_and_bounds():
    """水下最长天数：与独立写法的参考实现逐值相等；落在 [0, n-1]；单调不减的净值恒为 0；单调递减恒为 n-1。"""
    rnd = np.random.default_rng(7)
    for _ in range(1000):
        n = rnd.integers(0, 60)
        eq = np.cumsum(rnd.normal(0.0, 1.0, n)) + 100.0
        mode = rnd.random()
        if n and mode < 0.3:
            eq = np.maximum.accumulate(eq)
        elif n and mode < 0.5:
            eq = -np.cumsum(rnd.random(n) + 0.001)
        d = M._max_dd_duration(eq)
        if n < 2:
            assert d is None
            continue
        peak, cur, best = eq[0], 0, 0
        for v in eq:
            if v >= peak:
                peak, best, cur = v, max(best, cur), 0
            else:
                cur += 1
        best = max(best, cur)
        assert d == int(best) and 0 <= d <= n - 1
        if mode < 0.3:
            assert d == 0
        if 0.3 <= mode < 0.5:
            assert d == n - 1


def test_align_positional_fallback_match_reference():
    """不给日期时的按位置配对：长度相等→原样；策略多 1 天→returns[1:]；否则取尾部 min 个；再成对剔除非有限数。"""
    rnd = np.random.default_rng(2026)
    for _ in range(1000):
        n, m = rnd.integers(0, 14), rnd.integers(0, 14)
        r = rnd.normal(size=n)
        b = rnd.normal(size=m)
        if n and rnd.random() < 0.3:
            r[rnd.integers(n)] = np.nan
        if n and rnd.random() < 0.15:
            r[rnd.integers(n)] = np.inf
        if m and rnd.random() < 0.3:
            b[rnd.integers(m)] = np.nan
        if m and rnd.random() < 0.15:
            b[rnd.integers(m)] = -np.inf
        s, bb = M.align_strategy_benchmark(r, b)
        if len(r) == len(b) + 1:
            s0, b0 = r[1:], b
        elif len(r) == len(b):
            s0, b0 = r, b
        else:
            k = min(n, m)
            s0, b0 = r[n - k:], b[m - k:]
        keep = np.isfinite(s0) & np.isfinite(b0)
        assert len(s) == len(bb) == int(keep.sum())
        assert np.array_equal(s, s0[keep]) and np.array_equal(bb, b0[keep])
        assert bool(np.isfinite(s).all()) and bool(np.isfinite(bb).all())


def test_align_by_dates_match_reference():
    """给了两侧日期：按日期落位——基准日是策略日的严格递增子序列，配对结果必须等于 r[基准日位置] 与 b，再成对剔除非有限数。"""
    rnd = np.random.default_rng(5150)
    base = datetime.date(2024, 1, 1)
    for _ in range(1000):
        n = rnd.integers(1, 30)
        days = [base + datetime.timedelta(days=int(i)) for i in range(n)]
        r = rnd.normal(size=n)
        if rnd.random() < 0.5:
            r[int(rnd.integers(n))] = np.nan
        m = int(rnd.integers(0, n))
        bidx = sorted({int(x) for x in rnd.choice(n, size=m, replace=False)}) if m else []
        b = rnd.normal(size=len(bidx))
        if bidx and rnd.random() < 0.3:
            b[rnd.integers(len(b))] = np.nan
        s, bb = M.align_strategy_benchmark(r, b, returns_dates=days, bench_dates=[days[i] for i in bidx])
        s0 = r[bidx]
        keep = np.isfinite(s0) & np.isfinite(b)
        assert len(s) == len(bb) == int(keep.sum()), (n, bidx)
        assert np.array_equal(s, s0[keep]) and np.array_equal(bb, b[keep])


def test_safe_and_finite():
    """_safe：结果为 None/NaN/Inf 或抛异常 → None，否则有限 float；_finite：只留有限值且保序。"""
    rnd = np.random.default_rng(3)
    for i in range(1000):
        a = rnd.normal(size=rnd.integers(0, 12))
        if len(a) and rnd.random() < 0.5:
            a[rnd.integers(len(a))] = rnd.choice([np.nan, np.inf, -np.inf])
        out = M._safe(lambda x=a: float(np.sum(x)) if len(x) % 3 else np.nan)
        assert out is None or (isinstance(out, float) and np.isfinite(out))
        f = M._finite(a)
        assert np.array_equal(f, a[np.isfinite(a)])
        if i % 100 == 0:
            assert M._safe(lambda: 1 / 0) is None and M._safe(lambda: None) is None


_WEIRD = "ab _-.中文'\"`$*?[]{}~!@#%^&()=+,;"


def test_du_bytes_matches_file_sizes():
    """_du_bytes 对单个文件必须等于文件大小；不存在的路径 / None 返回 0；文件名含空格、引号、通配符、中文都不影响。"""
    rnd = random.Random(7)
    with tempfile.TemporaryDirectory() as td:
        for _ in range(300):
            name = ''.join(rnd.choice(_WEIRD) for _ in range(rnd.randrange(1, 14)))
            if name in ('.', '..'):
                name = 'x' + name
            p = os.path.join(td, name)
            size = rnd.randrange(0, 5000)
            with open(p, 'wb') as f:
                f.write(os.urandom(size))
            assert DS._du_bytes(p) == size, (name, size)
            os.remove(p)
    assert DS._du_bytes(None) == 0
    assert DS._du_bytes('') == 0
    assert DS._du_bytes('/nonexistent/definitely/not/here') == 0


def test_du_depth1_tree_invariants():
    """_du_depth1：根键 = _du_bytes(根)；每个一级子目录都有键且等于 _du_bytes(子目录)；子目录之和 ≤ 总量；文件不占键。"""
    rnd = random.Random(11)
    for _ in range(200):
        with tempfile.TemporaryDirectory() as td:
            subs = []
            for _s in range(rnd.randrange(0, 5)):
                sd = os.path.join(td, 'sub%d_%s' % (_s, ''.join(rnd.choice('abc中文-_') for _ in range(rnd.randrange(0, 5)))))
                os.makedirs(sd, exist_ok=True)
                for _f in range(rnd.randrange(0, 4)):
                    with open(os.path.join(sd, 'f%d' % _f), 'wb') as f:
                        f.write(os.urandom(rnd.randrange(0, 2000)))
                subs.append(sd)
            with open(os.path.join(td, 'loose.bin'), 'wb') as f:
                f.write(os.urandom(rnd.randrange(0, 1000)))
            res = DS._du_depth1(td)
            root = os.path.basename(td)
            assert res.get(root) == DS._du_bytes(td)
            for sd in subs:
                assert res.get(os.path.basename(sd)) == DS._du_bytes(sd)
            assert sum(res.get(os.path.basename(sd), 0) for sd in subs) <= res.get(root, 0)
            assert 'loose.bin' not in res
    assert DS._du_depth1('/nonexistent/definitely/not/here') == {} and DS._du_depth1(None) == {}


@pytest.mark.parametrize('r,b', [
    (np.array([]), np.arange(8.0)),          # 策略无日收益、基准有（单日回测 + 有基准）
    (np.arange(8.0), np.array([])),          # 基准无收益、策略有
    (np.array([]), np.array([0.01])),        # 长度差 1 的「反向」情形：不落进 +1 分支
    (np.arange(3.0), np.arange(8.0)),        # 两侧都非空但长度差 ≥ 2：取尾部 min 个（回归保护）
], ids=['empty_r', 'empty_b', 'empty_r_1', 'both'])
def test_align_empty_side_returns_empty(r, b):
    """【r2·M11-10】尾部对齐写的是 arr[-k:]：k == 0 时 -0 == 0 取到的是整个数组，两侧行数不等 → 广播 ValueError。
    期望：尾部可配对的长度为 0 就返回两个空数组；两侧都非空时照旧取尾部 min 个并成对剔除非有限数。"""
    s, bb = M.align_strategy_benchmark(r, b)
    k = min(len(r), len(b))
    assert len(s) == len(bb)
    assert len(s) <= k
    if k == 0:
        assert len(s) == 0 and len(bb) == 0


def test_compute_rich_indicators_single_day_backtest_with_benchmark():
    """【r2·M11-10】端到端：单日回测（策略无日收益）+ 基准有收益 → 富指标计算不得抛异常。
    compute_rich_indicators 对 align_strategy_benchmark 的调用没有 try/except。"""
    pytest.importorskip('empyrical')  # 缺 empyrical 的环境整条路径不可用：环境跳过
    out = M.compute_rich_indicators([], bench_returns=[0.01, -0.02, 0.03], daily_history=[{'date': '2024-01-02', 'total_assets': 100.0}],
                                    bench_dates=['2024-01-02', '2024-01-03', '2024-01-04'])
    assert isinstance(out, dict) and 'risk' in out
