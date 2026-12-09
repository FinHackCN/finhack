# -*- coding: utf-8 -*-
"""
浮点数验证工具
==============

提供浮点安全的数量/价格验证，避免 IEEE 754 精度导致的取模问题。

例如 volume=0.01, step=1e-8 时，0.01 % 1e-8 在浮点运算中
可能产生非零余数，导致正确的订单被拒绝。

除校验外还提供按最小交易单位向下取整的 round_volume_to_lot（浮点安全）。
"""
import math


def decimals_of_unit(unit: float) -> int:
    """最小变动单位的小数位数（1e-08 → 8，0.001 → 3，100 → 0）。"""
    s = f"{float(unit):.15g}"
    mant, _, exp = s.lower().partition('e')
    frac = mant.partition('.')[2].rstrip('0')
    return max(0, len(frac) - (int(exp) if exp else 0))


def round_volume_to_lot(volume: float, lot_size: float, rel_tol: float = 1e-12) -> float:
    """把 volume 向下取整到 lot_size 的整数倍（浮点安全）。

    与 ``volume // lot_size * lot_size`` 的差别（float 的 // 是先取模再除，
    100 // 1e-8 = 9999999999，而 100 / 1e-8 = 1e10 是精确的）：
    - 相对容差：volume / lot_size 距上一个整数只差浮点噪声时（如持仓可用量
      299.99999999999994 / 100 = 2.9999999999999996）视为已对齐，不再多吃掉
      一个最小交易单位；
    - 按 lot_size 的小数位取整，清掉乘法留下的尾数。

    真不足一个单位的余量照旧截掉（lot=100 时 150 → 100、50 → 0）。

    Args:
        volume: 待取整的数量
        lot_size: 最小交易单位（<=0 表示不限制，原样返回）
        rel_tol: volume 的相对误差容差（默认 1e-12——比浮点累加噪声高两三个
            数量级，比任何有业务含义的差额低若干个数量级）

    Returns:
        取整后的数量
    """
    if lot_size is None or lot_size <= 0:
        return volume
    n = volume / lot_size
    if not math.isfinite(n):
        return volume
    k = math.floor(n)
    if 0 < k + 1 - n <= n * rel_tol:   # 距上一个整数只差浮点噪声
        k += 1
    return round(k * lot_size, decimals_of_unit(lot_size))


def is_valid_volume(volume: float, step: float, tolerance: float = 1e-6) -> bool:
    """检查 volume 是否是 step 的整数倍（浮点安全）

    Args:
        volume: 订单数量
        step: 最小数量步长 (lot_size / min_order_quantity)
        tolerance: 允许的浮点误差

    Returns:
        bool: True 表示有效
    """
    if step <= 0 or volume <= 0:
        return True
    remainder = volume % step
    return remainder <= tolerance or abs(remainder - step) <= tolerance


def is_valid_price(price: float, tick_size: float, tolerance: float = 1e-6) -> bool:
    """检查 price 是否是 tick_size 的整数倍（浮点安全）

    Args:
        price: 订单价格
        tick_size: 最小价格变动单位
        tolerance: 允许的浮点误差（下限；实际容差 = max(tolerance, tick_size*0.01)）

    Returns:
        bool: True 表示有效

    2026-10-30 修复：数据层部分价格以 float32 存储（1m parquet），1245.70 →
    1245.699951171875（尾差 4.9e-5 > 旧绝对容差 1e-6）被误拒（AU2604.SHFE
    tick=0.02，multi_asset_matrix 期货 1m 用例 7 处实锤）。容差改为
    max(tolerance, tick_size*1%)：吸收 float32 尾差（尾差 << tick 的 1%）
    且真错价（偏差 ≥ tick 整数倍间距离的 1% 判别线内仍无法区分者属浮点
    噪声）不会被放过。
    """
    if tick_size <= 0 or price <= 0:
        return True
    eff_tol = max(tolerance, abs(tick_size) * 0.01)
    remainder = price % tick_size
    return remainder <= eff_tol or abs(remainder - tick_size) <= eff_tol
