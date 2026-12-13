# -*- coding: utf-8 -*-
"""走查 B78（2026-12-13，外部审稿「TE/IR 错位一天」）：跟踪误差 / 信息比率按日期配对。

引擎的策略日收益有 N 个（首日是「首日总资产 / 初始资金 - 1」），基准日收益只有 N-1 个
（首日没有前收盘）。原实现按长度从头截断 strategy[:N-1] - bench[:N-1]，等于拿策略第 t 天
对基准第 t+1 天。这里用一个「跟着指数走」的合成策略验证：同一天的收益相减，跟踪误差为 0；
指数中间缺一天，后面的日子不错位；dashboard 的富指标 / 基准净值曲线用同一口径。
生产库、真实行情、真实 pkl 一概不碰。"""
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

N = 242                                   # 2023 年的交易日数（与外部复算用的样本同长）
START = pd.Timestamp('2023-01-03')
CASH = 1_000_000.0
CODE = '000300.SH'


# ---------- 合成数据 ----------

def _scenario(n=N, seed=7, noise=0.0, first_cost=-0.001):
    """基准日收益 b（n-1 个）；策略首日相对初始资金 first_cost，之后「指数日收益 + e」。"""
    rng = np.random.default_rng(seed)
    b = rng.normal(0.0002, 0.012, n - 1)
    e = rng.normal(0, noise, n - 1) if noise else np.zeros(n - 1)
    s = np.concatenate([[first_cost], b + e])
    return b, s, e


def _dates(n=N, start=START):
    return [start + pd.Timedelta(days=i) for i in range(n)]


def _history(dates, s):
    """daily_history：第 i 天收盘后的总资产（首日之前是初始资金）。"""
    assets = np.cumprod(1 + np.asarray(s)) * CASH
    return [{'date': d, 'total_assets': float(a)} for d, a in zip(dates, assets)]


def _closes(b, p0=4000.0):
    """基准收盘价（n 个），相邻两天的收益正好是 b。"""
    return np.concatenate([[p0], p0 * np.cumprod(1 + b)])


def _frame(prices, dates, style):
    """同一个基准的几种数据接口形态。"""
    if style == 'multi_str_clock':        # codebased 主路径：MultiIndex(time, code)，时间戳带时刻
        idx = pd.MultiIndex.from_arrays([[d.strftime('%Y-%m-%d') + ' 09:30:00' for d in dates], [CODE] * len(dates)],
                                        names=['time', 'code'])
        return pd.DataFrame({'close': prices}, index=idx)
    if style == 'multi_ts':               # MultiIndex，Timestamp 索引
        idx = pd.MultiIndex.from_arrays([list(dates), [CODE] * len(dates)], names=['time', 'code'])
        return pd.DataFrame({'close': prices}, index=idx)
    if style == 'datetime_index':         # 单一 DatetimeIndex
        return pd.DataFrame({'close': prices}, index=pd.DatetimeIndex(dates))
    if style == 'time_column':            # 普通整数索引 + time 列
        return pd.DataFrame({'time': [d.strftime('%Y%m%d') for d in dates], 'close': prices})
    if style == 'range_index':            # 完全没有日期
        return pd.DataFrame({'close': prices})
    raise ValueError(style)


def _run(history, s, frame, total_return=0.05):
    """只跑真实引擎的 _calculate_benchmark_performance（数据接口换成假的，不起回测）。"""
    from finhack.trader.backtest.engine.backtest_engine import BacktestEngine
    eng = object.__new__(BacktestEngine)
    eng.context = {'benchmark': CODE,
                   'settings': {'market': 'cn_stock', 'benchmark_market': 'cn_index'},
                   'performance': {'indicators': {'total_return': total_return}}}
    eng.data_center = SimpleNamespace(data_interface=SimpleNamespace(get_klines=lambda **kw: frame))
    BacktestEngine._calculate_benchmark_performance(eng, history, np.asarray(s), len(s))
    return eng.context['performance']


STYLES = ['multi_str_clock', 'multi_ts', 'datetime_index', 'time_column', 'range_index']


# ---------- 引擎 ----------

class TestEngineTrackingError:
    @pytest.mark.parametrize('style', STYLES)
    def test_strategy_tracking_the_index_has_zero_tracking_error(self, style):
        b, s, _ = _scenario()
        dates = _dates()
        perf = _run(_history(dates, s), s, _frame(_closes(b), dates, style))
        ind = perf['indicators']
        assert ind['tracking_error'] == pytest.approx(0.0, abs=1e-12)
        assert ind['information_ratio'] == 0                       # 跟踪误差为 0 时按 0 处理
        assert len(perf['bench_returns']) == N - 1                 # 首日没有基准收益，不参与
        np.testing.assert_allclose(perf['bench_returns'], b, rtol=0, atol=1e-10)

    def test_head_truncation_was_the_bug(self):
        """旧口径 strategy[:N-1] - bench[:N-1]：对一个跟着指数走的策略它不是 0（修复前的值就来自这里）。"""
        b, s, _ = _scenario()
        assert np.std(s[:N - 1] - b) * np.sqrt(252) > 0.05         # ≈ 个股与指数「日收益 ×√2」的量级

    def test_te_is_std_of_same_day_excess_and_ir_is_excess_over_te(self):
        b, s, e = _scenario(noise=0.004)
        dates = _dates()
        p = _closes(b)
        perf = _run(_history(dates, s), s, _frame(p, dates, 'multi_str_clock'))
        ind = perf['indicators']
        expected_te = np.std(e) * np.sqrt(252)                     # 同一天相减，剩下的正好是 e（ddof=0）
        assert ind['tracking_error'] == pytest.approx(expected_te, rel=1e-9)
        assert ind['excess_return'] == pytest.approx(0.05 - (p[-1] / p[0] - 1), rel=1e-12)
        assert ind['information_ratio'] == pytest.approx(ind['excess_return'] / expected_te, rel=1e-9)

    def test_benchmark_totals_and_volatility(self):
        b, s, _ = _scenario()
        dates = _dates()
        p = _closes(b)
        perf = _run(_history(dates, s), s, _frame(p, dates, 'multi_ts'))
        bm = perf['benchmark']
        total = p[-1] / p[0] - 1
        assert bm['total_return'] == pytest.approx(total, rel=1e-12)
        # 年化期数 = 首末收盘价之间隔的基准交易日数（N-1），不是策略的交易日数 N
        assert bm['annual_return'] == pytest.approx((1 + total) ** (252 / (N - 1)) - 1, rel=1e-12)
        assert bm['annual_return'] != pytest.approx((1 + total) ** (252 / N) - 1, rel=1e-9)
        assert bm['volatility'] == pytest.approx(np.std(np.diff(p) / p[:-1]) * np.sqrt(252), rel=1e-12)

    def test_benchmark_missing_a_day_does_not_shift_the_rest(self):
        """指数中间缺一天：这天自己与它的下一个交易日都配不上（没有真实的日收益），其余照常。"""
        b, s, _ = _scenario()
        dates = _dates()
        p = _closes(b)
        keep = [i for i in range(N) if i != 100]
        perf = _run(_history(dates, s), s, _frame(p[keep], [dates[i] for i in keep], 'multi_ts'))
        assert len(perf['bench_returns']) == N - 3
        assert perf['indicators']['tracking_error'] == pytest.approx(0.0, abs=1e-12)
        keys = [d.strftime('%Y%m%d') for d in dates]
        assert perf['bench_dates'] == keys[1:100] + keys[102:]

    def test_benchmark_starting_late_pairs_from_its_second_available_day(self):
        b, s, _ = _scenario()
        dates = _dates()
        p = _closes(b)
        perf = _run(_history(dates, s), s, _frame(p[5:], dates[5:], 'multi_ts'))
        assert len(perf['bench_returns']) == N - 6                 # 第 6 天起到最后一天
        assert perf['indicators']['tracking_error'] == pytest.approx(0.0, abs=1e-12)
        total = p[-1] / p[5] - 1
        assert perf['benchmark']['total_return'] == pytest.approx(total, rel=1e-12)
        assert perf['benchmark']['annual_return'] == pytest.approx((1 + total) ** (252 / (N - 6)) - 1, rel=1e-12)

    def test_benchmark_dates_outside_the_strategy_calendar_pair_nothing(self):
        """基准的日期与策略交易日完全不相交：不算（不按位置硬凑）。"""
        b, s, _ = _scenario()
        dates = _dates()
        other = _dates(start=pd.Timestamp('2020-01-01'))
        perf = _run(_history(dates, s), s, _frame(_closes(b), other, 'multi_ts'))
        assert 'benchmark' not in perf and 'bench_returns' not in perf
        assert 'tracking_error' not in perf['indicators']

    def test_two_day_backtest_has_too_few_pairs(self):
        b, s, _ = _scenario(n=2)
        dates = _dates(2)
        perf = _run(_history(dates, s), s, _frame(_closes(b), dates, 'multi_ts'))
        assert 'benchmark' not in perf and 'bench_returns' not in perf

    def test_positional_fallback_drops_the_first_strategy_day(self):
        """拿不到日期时退回按位置：returns[1:] 对 bench_returns（末一天对末一天）。"""
        b, s, e = _scenario(noise=0.004)
        dates = _dates()
        perf = _run(_history(dates, s), s, _frame(_closes(b), dates, 'range_index'))
        assert len(perf['bench_returns']) == N - 1
        assert 'bench_dates' not in perf
        assert perf['indicators']['tracking_error'] == pytest.approx(np.std(e) * np.sqrt(252), rel=1e-9)


# ---------- 纯函数 ----------

class TestDateKey:
    @pytest.mark.parametrize('v', ['2023-01-03', '20230103', '2023/1/3', '2023-01-03 09:30:00',
                                   pd.Timestamp('2023-01-03 15:00'), 20230103, 20230103.0,
                                   np.int64(20230103), pd.Timestamp('2023-01-03').to_pydatetime()])
    def test_accepted(self, v):
        from finhack.library.return_alignment import to_date_key
        assert to_date_key(v) == '20230103'

    @pytest.mark.parametrize('v', [None, '', 'abc', '2023-13-40', 2023, True, float('nan'), 'x20230103'])
    def test_rejected(self, v):
        from finhack.library.return_alignment import to_date_key
        assert to_date_key(v) is None


# ---------- dashboard ----------

class TestDashboardMetrics:
    def test_rich_indicators_pair_same_days(self):
        from finhack.server.default.metrics import compute_rich_indicators
        b, s, e = _scenario(noise=0.004)
        dates = _dates()
        bm = compute_rich_indicators(s, b, daily_history=_history(dates, s))['benchmark']
        assert bm['tracking_error'] == pytest.approx(np.std(e, ddof=1) * np.sqrt(252), rel=1e-9)
        assert bm['correlation'] == pytest.approx(np.corrcoef(b + e, b)[0, 1], rel=1e-9)
        assert 'alpha' in bm and 'beta' in bm                    # empyrical 0.5.x 返回 ndarray 也要认

    def test_old_pkl_head_truncation_value_is_not_what_we_report(self):
        from finhack.server.default.metrics import compute_rich_indicators
        b, s, _ = _scenario()
        bm = compute_rich_indicators(s, b)['benchmark']
        assert bm['tracking_error'] == pytest.approx(0.0, abs=1e-12)
        assert bm['correlation'] == pytest.approx(1.0, rel=1e-9)
        assert np.std(s[:N - 1] - b, ddof=1) * np.sqrt(252) > 0.05   # 旧口径的数

    def test_alpha_beta_of_a_clone_of_the_benchmark(self):
        from finhack.server.default.metrics import compute_rich_indicators
        b, s, _ = _scenario(first_cost=0.0)
        bm = compute_rich_indicators(s, b)['benchmark']
        assert bm['beta'] == pytest.approx(1.0, abs=1e-9)
        assert bm['alpha'] == pytest.approx(0.0, abs=1e-9)

    def test_equal_lengths_pair_by_position(self):
        from finhack.server.default.metrics import compute_rich_indicators
        b, s, e = _scenario(noise=0.004)
        bm = compute_rich_indicators(list(b + e), list(b))['benchmark']
        assert bm['tracking_error'] == pytest.approx(np.std(e, ddof=1) * np.sqrt(252), rel=1e-9)

    def test_bench_dates_place_each_return_on_its_own_day(self):
        """新引擎的 pkl 带 bench_dates：基准中间缺两天时按日期配对，不按位置顺延。"""
        from finhack.server.default.metrics import compute_rich_indicators
        b, s, e = _scenario(noise=0.004)
        dates = _dates()
        keep = [i for i in range(1, N) if i not in (100, 101)]
        out = compute_rich_indicators(s, [b[i - 1] for i in keep], daily_history=_history(dates, s),
                                      bench_dates=[dates[i] for i in keep])
        want = np.std(e[[i - 1 for i in keep]], ddof=1) * np.sqrt(252)
        assert out['benchmark']['tracking_error'] == pytest.approx(want, rel=1e-9)

    def test_unusable_dates_fall_back_to_position(self):
        from finhack.server.default.metrics import compute_rich_indicators
        b, s, e = _scenario(noise=0.004)
        hist = [{'date': 'not-a-date', 'total_assets': 1.0}] * N
        out = compute_rich_indicators(s, b, daily_history=hist, bench_dates=_dates()[1:])
        assert out['benchmark']['tracking_error'] == pytest.approx(np.std(e, ddof=1) * np.sqrt(252), rel=1e-9)

    def test_non_finite_days_are_dropped_together(self):
        from finhack.server.default.metrics import compute_rich_indicators
        b, s, e = _scenario(noise=0.004)
        b2 = b.copy()
        b2[5] = np.nan
        keep = np.ones(N - 1, bool)
        keep[5] = False
        bm = compute_rich_indicators(s, b2)['benchmark']
        assert bm['tracking_error'] == pytest.approx(np.std(e[keep], ddof=1) * np.sqrt(252), rel=1e-9)

    def test_no_benchmark_still_returns_other_groups(self):
        from finhack.server.default.metrics import compute_rich_indicators
        _, s, _ = _scenario()
        out = compute_rich_indicators(s, None)
        assert out['benchmark'] == {} and 'annual_volatility' in out['risk']


class TestBenchmarkNav:
    def test_first_day_is_zero_and_length_matches_the_strategy_curve(self):
        from finhack.server.default.metrics import bench_nav_aligned
        got = bench_nav_aligned(6, [0.01, 0.02, -0.01, 0.03])
        nav = np.cumprod(1 + np.array([0.0, 0.01, 0.02, -0.01, 0.03, 0.0])) - 1   # 第 1 天与没有基准收益的第 6 天都是 0 收益
        assert got == pytest.approx(nav.tolist())
        assert len(got) == 6 and got[0] == 0.0

    def test_days_without_a_benchmark_return_stay_flat_in_place(self):
        from finhack.server.default.metrics import bench_nav_aligned
        dates = _dates(6)
        got = bench_nav_aligned(6, [0.05, 0.02, 0.03], dates=dates,
                                bench_dates=[dates[2], dates[3], dates[5]])
        assert got == pytest.approx([0.0, 0.0, 0.05, 1.05 * 1.02 - 1, 1.05 * 1.02 - 1, 1.05 * 1.02 * 1.03 - 1])

    def test_empty(self):
        from finhack.server.default.metrics import bench_nav_aligned
        assert bench_nav_aligned(5, []) == []

    def test_more_benchmark_returns_than_strategy_days_keeps_the_last_ones(self):
        from finhack.server.default.metrics import bench_nav_aligned
        assert bench_nav_aligned(3, [0.1, 0.2, 0.03, 0.04]) == pytest.approx([0.0, 0.03, 1.03 * 1.04 - 1])
        assert bench_nav_aligned(1, [0.1, 0.2]) == [0.0]
