# -*- coding: utf-8 -*-
"""float_validation 单测——tick 校验 float32 尾差容差锚定（2026-10-30 修复回归）。

背景：数据层部分价格以 float32 存储（1m parquet），1245.70 → np.float32 →
1245.699951171875（尾差 4.9e-5 > 旧绝对容差 1e-6）→ AU2604.SHFE tick=0.02
市价单被误拒（multi_asset_matrix 期货 1m 用例 7 处实锤）。
修复：实际容差 = max(tolerance, tick_size * 1%)。
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from finhack.trader.backtest.utils.float_validation import is_valid_price


def test_float32_tail_error_absorbed():
    """float32 尾差（4.9e-5）不再误拒：AU2604 实测值。"""
    assert is_valid_price(1245.699951171875, 0.02) is True


def test_exact_tick_still_valid():
    assert is_valid_price(1245.70, 0.02) is True
    assert is_valid_price(8346.60, 0.2) is True
    assert is_valid_price(30286.0, 1.0) is True


def test_real_bad_price_still_rejected():
    """真错价（偏差显著小于 tick 但非浮点噪声级，如半 tick）仍被拒。"""
    assert is_valid_price(1245.71, 0.02) is False   # 半 tick 偏移
    assert is_valid_price(0.174355, 0.0001) is False  # 期权半 tick


def test_option_low_price_tolerance():
    """小 tick（0.0001）下 1e-6 下限不放宽——float64 尾差级通过。
    （注：真实期权数据存在 0.17435 半 tick 形态价——期权粒度语义归
    TICK_SIZE_RULES/期权专项，不在本 float32 容差修复范围。）"""
    assert is_valid_price(0.1744000000001, 0.0001) is True  # 整倍+1e-13 尾差
    assert is_valid_price(0.1744, 0.0001) is True
    assert is_valid_price(0.17445, 0.0001) is False  # 半 tick 仍拒
