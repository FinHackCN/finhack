# -*- coding: utf-8 -*-
"""成交量按最小交易单位取整（B03 回归）。

B03：trade_center._normalize_volume 用 (volume // lot_size) * lot_size，浮点除法
噪声会多吃掉一个最小变动单位——crypto lot=1e-8 时 100 // 1e-8 = 9999999999，
成交 99.99999999（每笔留一粒灰尘）。
"""
import pytest



@pytest.mark.parametrize('lot,volume,expected', [
    # 计划验收口径：lot=1e-8 时 100→100.0、1→1.0、2500→2500.0
    (1e-8, 100, 100.0),
    (1e-8, 1, 1.0),
    (1e-8, 2500, 2500.0),
    # lot=100 时 150→100（真不足一个单位的余量照旧截掉）
    (100, 150, 100),
    (100, 50, 0),
    # 持仓可用量的浮点尾差不再被截掉一整手
    (100, 299.99999999999994, 300),
    (100, 100.0, 100),
    (0.001, 1.234, 1.234),
    (0.001, 1.2349, 1.234),
    (0.0001, 0.30000000000000004, 0.3),
    # float 的 // 会把 0.3 // 0.1 算成 2（旧实现截成 0.2）
    (0.1, 0.3, 0.3),
    (0.1, 0.30000000000000004, 0.3),
    (1, 7, 7),
])
def test_round_volume_to_lot(lot, volume, expected):
    from finhack.trader.backtest.utils.float_validation import round_volume_to_lot
    got = round_volume_to_lot(volume, lot)
    assert got == pytest.approx(expected, abs=1e-12, rel=0)
    assert got <= volume + lot * 1e-12          # 向下取整：不得凭空多出数量


def test_old_floor_division_artifacts():
    from finhack.trader.backtest.utils.float_validation import round_volume_to_lot
    """锚定旧实现 (volume // lot) * lot 的出错形态，确保新实现不再复现。"""
    assert 100 // 1e-8 == 9999999999          # 旧实现 → 99.99999999
    assert 0.3 // 0.1 == 2.0                  # 旧实现 → 0.2
    assert round_volume_to_lot(100, 1e-8) == 100.0
    assert round_volume_to_lot(0.3, 0.1) == 0.3


def test_true_fractional_remainder_is_still_truncated():
    from finhack.trader.backtest.utils.float_validation import round_volume_to_lot
    """与整手差了 1e-7（相对 1e-9，远大于 1e-12 相对容差）就不算对齐——不放宽真实余量。"""
    assert round_volume_to_lot(99.99999, 1e-8) == pytest.approx(99.99999)
    assert round_volume_to_lot(299.9999, 100) == 200


def test_unlimited_lot_returns_volume_unchanged():
    from finhack.trader.backtest.utils.float_validation import round_volume_to_lot
    assert round_volume_to_lot(0.5, 0) == 0.5
    assert round_volume_to_lot(0.5, -1) == 0.5


def test_non_finite_passthrough():
    from finhack.trader.backtest.utils.float_validation import round_volume_to_lot
    assert round_volume_to_lot(float('nan'), 100) != round_volume_to_lot(float('nan'), 100)
    assert round_volume_to_lot(float('inf'), 100) == float('inf')


@pytest.mark.parametrize('unit,decimals', [(1e-8, 8), (1e-08, 8), (1.5e-7, 8), (0.001, 3), (0.1, 1), (100.0, 0), (1, 0)])
def test_decimals_of_unit(unit, decimals):
    from finhack.trader.backtest.utils.float_validation import decimals_of_unit
    assert decimals_of_unit(unit) == decimals


def test_trade_center_normalize_volume(cn_stock_tc, monkeypatch):
    """经 TradeCenter 入口（cn_stock lot=100）：整手不被截、带真实余量才截。"""
    assert cn_stock_tc._normalize_volume(2500, '600000.SH') == 2500
    assert cn_stock_tc._normalize_volume(150, '600000.SH') == 100
    assert cn_stock_tc._normalize_volume(299.99999999999994, '600000.SH') == 300
    monkeypatch.setattr(cn_stock_tc, '_get_lot_size', lambda symbol: 1e-8)
    assert cn_stock_tc._normalize_volume(100, 'BTCUSDT') == 100.0
    assert cn_stock_tc._normalize_volume(1, 'BTCUSDT') == 1.0
