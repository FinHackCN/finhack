# -*- coding: utf-8 -*-
"""B115（2026-12-15）：模板 MFI 的平盘容差——原始价上与 TA-Lib 逐位相同；前复权 4 位舍入价上恢复被舍入打破的平盘日；
真实的 1 个价位变动不会被当成平盘；精度不够（价格缩小到 ~5% 以下）时仍用 TA-Lib 并告警一次。
数值实验：work/mfi/diag_tick.py（20 / 60 只真实股票 × 15 个 k）。两份模板（_common / cn_stock）都要过。"""
import importlib.util
import os
import re
import sys
import types

import numpy as np
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATES = ['finhack/widgets/templates/empty_project/indicators/_common/x1d/ts_talib.py',
             'finhack/widgets/templates/empty_project/indicators/cn_stock/x1d/ts_talib.py']


def _load(rel):
    stub = types.ModuleType('finhack.factor.default.nodeRegistry')
    stub.factor_node = lambda **kw: (lambda f: f)
    sys.modules['finhack.factor.default.nodeRegistry'] = stub
    try:
        spec = importlib.util.spec_from_file_location('r14_ts_talib_' + re.sub(r'\W', '_', rel), os.path.join(ROOT, rel))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        sys.modules.pop('finhack.factor.default.nodeRegistry', None)


def _raw(n=400, seed=3):
    """2 位小数的 A 股式价格，故意塞进精确平盘日（三价之和与前一日相等）。"""
    talib = pytest.importorskip('talib')
    rng = np.random.default_rng(seed)
    close = np.round(10 * np.exp(np.cumsum(rng.normal(0.0, 0.01, n))), 2)
    high = np.round(close * (1 + np.abs(rng.normal(0, 0.01, n))), 2)
    low = np.round(close * (1 - np.abs(rng.normal(0, 0.01, n))), 2)
    # 每 7 根造一个平盘日：三价与前一根之和相等（交换高低各 1 分）
    for i in range(7, n, 7):
        high[i] = high[i - 1] - 0.01
        low[i] = low[i - 1] + 0.01
        close[i] = close[i - 1]
    volume = rng.integers(1000, 5000, n).astype(float)
    return high, low, close, volume, talib


@pytest.mark.parametrize('rel', TEMPLATES)
class TestMfiFlatTolerance:
    def test_raw_prices_identical_to_talib(self, rel):
        """原始价（2 位小数）：容差不会改判任何一天 → 走 TA-Lib，逐位相同。"""
        h, l, c, v, talib = _raw()
        m = _load(rel)
        got = m._mfi_tolerant(h, l, c, v, 14)
        assert np.array_equal(got, np.asarray(talib.MFI(h, l, c, v, 14), dtype=float), equal_nan=True)
        assert np.array_equal(m._mfi_flat_mask(h, l, c), m._mfi_ta_mask(h, l, c))
        assert m._mfi_flat_mask(h, l, c)[7::7].all()                      # 造出来的平盘日都被认出来

    def test_rounded_adjusted_prices_recover_flat_days(self, rel):
        """×k 后 4 位舍入（前复权文件的样子）：TA-Lib 直接算差到几十；容差后与原始价一致。"""
        h, l, c, v, talib = _raw()
        m = _load(rel)
        base = np.asarray(talib.MFI(h, l, c, v, 14), dtype=float)
        k = 0.80891
        hk, lk, ck = (np.round(x * k, 4) for x in (h, l, c))
        raw_diff = np.nanmax(np.abs(np.asarray(talib.MFI(hk, lk, ck, v, 14), dtype=float) - base))
        assert raw_diff > 5.0                                           # 舍入确实打破了平盘
        assert not np.array_equal(m._mfi_flat_mask(hk, lk, ck), m._mfi_ta_mask(hk, lk, ck))   # 所以走手写
        got = m._mfi_tolerant(hk, lk, ck, v, 14)
        fin = np.isfinite(got) & np.isfinite(base)
        assert np.abs(got[fin] - base[fin]).max() < 0.05                # 剩下的只是舍入对资金流大小的 1e-5 级影响
        # 平盘日集合被恢复：舍入价上判为平盘的 = 原始价上判为平盘的
        assert np.array_equal(m._mfi_flat_mask(hk, lk, ck), m._mfi_flat_mask(h, l, c))

    def test_one_tick_move_is_not_flat(self, rel):
        """真实的 1 个价位变动（收盘涨 1 分、高低不动）ΔTP=0.0033：不是平盘，资金流照常计入。"""
        h, l, c, v, talib = _raw()
        m = _load(rel)
        c2 = c.copy()
        c2[100] = c[99] + 0.01                                            # 相对前一根只动 1 分
        assert not m._mfi_flat_mask(h, l, c2)[100]
        assert np.array_equal(m._mfi_flat_mask(h, l, c2), m._mfi_ta_mask(h, l, c2))
        assert np.array_equal(m._mfi_tolerant(h, l, c2, v, 14), np.asarray(talib.MFI(h, l, c2, v, 14), dtype=float), equal_nan=True)

    def test_low_precision_falls_back_to_talib_and_warns_once(self, rel, capsys):
        """价格缩小到 1%（1 个价位 = 1e-4，与舍入噪声重叠）：不加容差、仍用 TA-Lib，告警一次。"""
        h, l, c, v, talib = _raw()
        m = _load(rel)
        m._MFI_LOWPREC_WARNED = False
        hk, lk, ck = (np.round(x * 0.01, 4) for x in (h, l, c))
        assert m._mfi_low_precision(hk, lk, ck)
        got = m._mfi_tolerant(hk, lk, ck, v, 14)
        assert np.array_equal(got, np.asarray(talib.MFI(hk, lk, ck, v, 14), dtype=float), equal_nan=True)
        m._mfi_tolerant(hk, lk, ck, v, 14)
        out = capsys.readouterr().out
        assert out.count('[MFI] 价格的最小变动') == 1
        assert not m._mfi_low_precision(h, l, c) and not m._mfi_low_precision(*(np.round(x * 0.80891, 4) for x in (h, l, c)))

    def test_hand_written_matches_talib_when_flat_sets_agree(self, rel):
        """手写实现本身：给定同一平盘集合，与 TA-Lib 的差只在浮点末位。"""
        h, l, c, v, talib = _raw()
        m = _load(rel)
        for n in (14, 90):
            a = m._mfi_hand(h, l, c, v, n, m._mfi_ta_mask(h, l, c))
            b = np.asarray(talib.MFI(h, l, c, v, n), dtype=float)
            fin = np.isfinite(a) & np.isfinite(b)
            assert np.abs(a[fin] - b[fin]).max() < 1e-9
