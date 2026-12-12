# -*- coding: utf-8 -*-
"""回归测试（2026-12-12 晚，走查 B67）：前复权 / 后复权的基准因子要按日期取，不能按复权因子表的文件行序取。

背景：复权的定义——前复权 = 价格 × 当日因子 ÷ 该标的最新的因子；后复权 = 价格 × 当日因子 ÷ 该标的首个因子。
框架两处实现都把「文件里该标的的最后一行 / 第一行」当成「最新 / 首个」：
  · _apply_adjustment（逐标的版）：iloc[-1] / iloc[0]；
  · _apply_adjustment_fast（整表版，B66 新增）：groupby.first() / last()（行序）。
生产的 cn_stock_adj.csv 是「按日期分块追加」的：主体 2000-01-04 起，后来补采的 1995～2025 历史块排在文件后段
——行序 ≠ 日期序。实测 6179 只标的里 788 只的文件首行不是它最早的一天（因子不同），后复权基准取错：
同一只股票 2025 年文件（旧基准）与 2026 年文件（按日期取的新基准）的后复权价差 3 倍。

这里守三件事（真实的 DataInterface + 因子表 CSV，因子表故意写成「后补的历史块在文件后段」）：
  1. 整表版：前复权按「最晚一天」的因子、后复权按「最早一天」的因子；
  2. 逐标的版：同样按日期取，且与整表版逐值相同（整表版出任何错都会退回逐标的版——测试里把退路堵死）；
  3. 因子表按日期顺序写的时候，结果与原来一样（回归：B66 那组断言）。

零网络、不碰生产配置：项目目录是临时目录。
"""
import os

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

import finhack  # noqa: E402 —— 防呆：被测的 finhack 必须是本树
assert os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__))) == ROOT, finhack.__file__

CODES = ['000001.SZ', '600000.SH', '300001.SZ']


def _frame(days):
    idx = pd.MultiIndex.from_product([days, CODES], names=['time', 'code'])
    return pd.DataFrame({'open': 1.0, 'high': 2.0, 'low': 0.5, 'close': 1.5, 'vwap': 1.2, 'volume': 10.0}, index=idx)


def _factor_rows(days, codes=None):
    """600000.SH：第 12 天因子 2→4、第 30 天 4→8；其它给因子的标的全程 1；300001.SZ 不在清单里（没有因子）；第 5 天之前没有因子行。"""
    codes = list(codes or CODES[:2])
    rows = []
    for c in codes:
        for k, d in enumerate(days):
            if k < 5:
                continue
            if c == '600000.SH':
                f = 2.0 if k < 12 else (4.0 if k < 30 else 8.0)
            else:
                f = 1.0
            rows.append((c, int(d.strftime('%Y%m%d')), f))
    return rows


def _write_csv(interface, rows):
    ref = os.path.join(interface.reference_data_dir, 'cn_stock')
    os.makedirs(ref)
    pd.DataFrame(rows, columns=['code', 'date', 'adj_factor']).to_csv(os.path.join(ref, 'cn_stock_adj.csv'), index=False)


@pytest.fixture
def di(tmp_path):
    from finhack.library.data import DataInterface
    interface = DataInterface(project_path=str(tmp_path))
    yield interface
    interface.thread_pool.shutdown(wait=False)


def _both(interface, df, kind):
    """逐标的版与整表版的结果；整表版若退回逐标的版会在这里抛 AssertionError。"""
    slow = interface._apply_adjustment

    def _no_fallback(*a, **k):
        raise AssertionError('整表版退回了逐标的版')

    a = slow(df.copy(), 'cn_stock', kind)
    interface._apply_adjustment = _no_fallback
    try:
        b = interface._apply_adjustment_fast(df.copy(), 'cn_stock', kind)
    finally:
        interface._apply_adjustment = slow
    return a, b


class TestBasisByDate:

    def test_backfilled_history_block_appended_at_the_end(self, di):
        """因子表：主体（第 15 天起）在前、后补的更早一段（第 5～14 天）追加在文件后段——行序 ≠ 日期序。"""
        days = pd.bdate_range('2024-01-02', periods=40)
        rows = _factor_rows(days)
        main = [r for r in rows if r[1] >= int(days[15].strftime('%Y%m%d'))]
        backfill = [r for r in rows if r[1] < int(days[15].strftime('%Y%m%d'))]
        _write_csv(di, main + backfill)
        df = _frame(days)
        assert backfill[0][1] == int(days[5].strftime('%Y%m%d')) and backfill[-1][1] < main[0][1] <= main[-1][1]
        # 600000 的「文件首行」是第 15 天（因子 4）、「文件末行」是第 14 天（因子 4）；按日期：最早第 5 天（2）、最晚第 39 天（8）
        a_front, b_front = _both(di, df, 'front')
        a_back, b_back = _both(di, df, 'back')
        for name, a, b in (('front', a_front, b_front), ('back', a_back, b_back)):
            pd.testing.assert_frame_equal(a, b, check_exact=True)
        sh = lambda out, d: out.loc[(d, '600000.SH'), 'close']  # noqa: E731
        # 前复权：全部按「最晚一天的因子 8」折算——第 39 天等于原价，除权前等比缩小
        assert sh(b_front, days[10]) == 1.5 * 2.0 / 8.0
        assert sh(b_front, days[20]) == 1.5 * 4.0 / 8.0
        assert sh(b_front, days[39]) == 1.5
        # 后复权：全部按「最早一天的因子 2」折算——第 10 天等于原价，之后等比放大
        assert sh(b_back, days[10]) == 1.5
        assert sh(b_back, days[20]) == 1.5 * 4.0 / 2.0
        assert sh(b_back, days[39]) == 1.5 * 8.0 / 2.0
        # 因子表首日之前保持原价；没有因子的标的不动；因子不变的标的等于原价
        for out in (b_front, b_back):
            assert sh(out, days[4]) == 1.5
            assert (out.xs('300001.SZ', level='code')['close'] == 1.5).all()
            assert (out.xs('000001.SZ', level='code')['close'] == 1.5).all()

    def test_rows_before_first_factor_and_chronological_file_unchanged(self, di):
        """回归：因子表按日期顺序写时，结果与原来（B66 的断言）相同。"""
        days = pd.bdate_range('2024-01-02', periods=40)
        rows = []
        for c in ('000001.SZ', '600000.SH'):
            for d in days[10:]:
                rows.append((c, int(d.strftime('%Y%m%d')), (6.0 if (c.endswith('SH') and d >= days[20]) else 2.0) if c.endswith('SH') else 1.0))
        _write_csv(di, rows)
        df = _frame(days)
        f = di._apply_adjustment_fast(df.copy(), 'cn_stock', 'front')
        assert f.loc[(days[9], '000001.SZ'), 'close'] == 1.5 and f.loc[(days[10], '000001.SZ'), 'close'] == 1.5
        assert f.loc[(days[15], '600000.SH'), 'close'] == 1.5 * 2.0 / 6.0 and f.loc[(days[30], '600000.SH'), 'close'] == 1.5
        assert (f.xs('300001.SZ', level='code')['close'] == 1.5).all()
        b = di._apply_adjustment_fast(df.copy(), 'cn_stock', 'back')
        assert b.loc[(days[15], '600000.SH'), 'close'] == 1.5 and b.loc[(days[30], '600000.SH'), 'close'] == 1.5 * 3.0
        for t in ('front', 'back', 'qfq', 'hfq', 'none'):
            a, bb = _both(di, df, t)
            pd.testing.assert_frame_equal(a, bb, check_exact=True)

    def test_embellish_uses_the_same_basis_for_hfq(self, di):
        """基础字段入库（embellish，标的 ≥30 走整表版）与少量标的（逐标的版）写出的 close / close_hfq 逐值相同——两版的基准必须一致。"""
        from finhack.factor.default import baseFields as B
        days = pd.bdate_range('2024-01-02', periods=40)
        codes = ['600000.SH', '000001.SZ'] + ['600%03d.SH' % i for i in range(1, 40)]      # 41 只：走整表版
        rows = _factor_rows(days, codes)
        cut = int(days[15].strftime('%Y%m%d'))
        _write_csv(di, [r for r in rows if r[1] >= cut] + [r for r in rows if r[1] < cut])     # 后补的更早一段排在文件后段
        idx = pd.MultiIndex.from_product([days[5:], codes], names=['time', 'code'])
        raw = pd.DataFrame({'open': 1.0, 'high': 2.0, 'low': 0.5, 'close': 1.5, 'volume': 10.0, 'amount': 15.0}, index=idx)
        many = B.embellish(di, raw.copy(), 'cn_stock', '1d')
        assert raw.index.get_level_values('code').nunique() >= 30
        few = B.embellish(di, raw[raw.index.get_level_values('code').isin(['600000.SH', '000001.SZ'])].copy(), 'cn_stock', '1d')
        cols = ['close', 'open', 'vwap', 'returns', 'close_hfq', 'open_hfq', 'vwap_hfq']
        for code in ('600000.SH', '000001.SZ'):
            pd.testing.assert_frame_equal(few.xs(code, level='code')[cols], many.xs(code, level='code')[cols], check_exact=True)
        b = many.xs('600000.SH', level='code')
        assert b['close_hfq'].iloc[0] == 1.5 * 2.0 / 2.0 and b['close_hfq'].iloc[-1] == 1.5 * 8.0 / 2.0
        assert b['close'].iloc[0] == 1.5 * 2.0 / 8.0 and b['close'].iloc[-1] == 1.5
