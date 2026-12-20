# -*- coding: utf-8 -*-
"""
A股涨跌停价计算器

镜像 cn_future/future_calculator 与 cn_fund/etf_calculator 的结构，
按 **板块 + 日期 + ST + 新股** 计算涨跌停价，并校验委托价是否落在区间内。

与 etf_calculator 的差异：
  - 个股需要 `is_st`（ST/*ST → 5%，科创/创业/北交的 st_limit 已等于 daily_limit，自动无加严）。
  - 涨跌停价取整采用交易所口径：涨停向下取整(floor)、跌停向上取整(ceil)，保证限价"可达"。
"""

import math
from datetime import date
from typing import Dict, Optional
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP

from .cn_stock_trading_rules_versions import (
    get_stock_board_type,
    PRICE_LIMIT_VERSIONS,
    LIMIT_PRICE_CALCULATION_VERSIONS,
    RuleVersion,
    get_exchange_from_symbol,
)
class StockPriceCalculator:
    """A股涨跌停价计算器"""

    @staticmethod
    def calculate_limit_prices(symbol: str, prev_close: float,
                               query_date: date, is_st: bool = False,
                               list_date: Optional[date] = None,
                               category: Optional[str] = None) -> Dict:
        """计算涨跌停价

        Args:
            symbol: 股票代码，如 '600519.SH'
            prev_close: 前收盘价（基准）
            query_date: 查询（回测）日期
            is_st: 是否 ST/*ST
            list_date: 上市日期（判断新股无限制窗口）
            category: 标的分类（'主板'/'创业板'/...，辅助判板块）

        Returns:
            {'upper_limit','lower_limit','limit_ratio','is_new_stock','is_st','board'}
        """
        board = get_stock_board_type(symbol, category)
        exchange = get_exchange_from_symbol(symbol)

        limit_rule = RuleVersion.get_applicable_rule(
            PRICE_LIMIT_VERSIONS, board, query_date, exchange
        )

        limit_ratio = 0.10
        is_new_stock = False
        new_stock_days_left = 0

        if limit_rule:
            limit_ratio = limit_rule.get('daily_limit', 0.10)

            # ST：使用 st_limit（主板/老创业板=5%；科创/创业/北交 st_limit==daily_limit）
            if is_st and 'st_limit' in limit_rule:
                limit_ratio = limit_rule['st_limit']

            # 新股无涨跌幅限制窗口
            if list_date and 'new_stock_no_limit_days' in limit_rule:
                no_limit_days = limit_rule['new_stock_no_limit_days']
                days_since = (query_date - list_date).days
                if 0 <= days_since < no_limit_days:
                    is_new_stock = True
                    new_stock_days_left = no_limit_days - days_since
                    limit_ratio = float('inf')

        # 价格取整规则（tick）
        calc_rule = RuleVersion.get_applicable_rule(
            LIMIT_PRICE_CALCULATION_VERSIONS, board, query_date, exchange
        )

        if is_new_stock or prev_close is None or not (prev_close > 0):      # NaN 的比较结果是 False，不写 not 就能混进来
            upper_limit = float('inf')
            lower_limit = 0.0
        else:
            tick_size = StockPriceCalculator._get_tick_size(calc_rule, prev_close)
            # 【全面测试第二轮 2026-12-20】交易所口径是四舍五入：涨跌幅限制价格 = 前收盘价 × (1 ± 涨跌幅比例)，
            # 计算结果按四舍五入取至最小变动单位（沪深交易规则；本仓 ETF / 美股 / 加密规则表的 rounding_method 默认也是 round）。
            # 原实现「涨停向下取整、跌停向上取整」与真实行情不符：2024 年主板 14,999 个涨停样本里取整有影响的 7,317 个，
            # 实际涨停价 = 四舍五入 7,262 个（99.2%）、= floor 仅 32 个；跌停 2,609 个里四舍五入 2,528 个（96.9%）、ceil 仅 31 个。
            # 按原实现约一半交易日涨停价低一分、跌停价高一分，涨跌停校验会拒掉真实可成交的委托
            # （000002.SZ 2024-05-17 前收 8.18，涨停 9.00 被算成 8.99）。乘法在 Decimal 里做：先走 float 再转字符串，
            # 会把恰好的 .xx5 带偏（1.15 × 0.9 的 float 是 1.0349999999999999）。
            rounding = (calc_rule or {}).get('rounding_method', 'round')
            base, ratio = Decimal(str(prev_close)), Decimal(str(limit_ratio))
            upper_limit = StockPriceCalculator._round_limit(base * (1 + ratio), tick_size, rounding)
            lower_limit = StockPriceCalculator._round_limit(base * (1 - ratio), tick_size, rounding)

        return {
            'upper_limit': upper_limit,
            'lower_limit': lower_limit,
            'limit_ratio': None if is_new_stock else limit_ratio,
            'is_new_stock': is_new_stock,
            'new_stock_days_left': new_stock_days_left,
            'is_st': is_st,
            'board': board,
        }

    @staticmethod
    def _get_tick_size(calc_rule: Optional[Dict], ref_price: float) -> float:
        """从计算规则取 tick_size（支持科创/创业 ≥阈值 → 较大 tick 的分段）"""
        if calc_rule is None:
            return 0.01
        tick_size = calc_rule.get('tick_size', 0.01)
        threshold = calc_rule.get('tick_size_threshold')
        if threshold and ref_price and ref_price >= threshold:
            tick_size = calc_rule.get('tick_size_high', tick_size)
        return tick_size

    @staticmethod
    def _round_limit(price, tick_size: float, rounding: str = 'round') -> float:
        """按 tick 取整到分。

        rounding：'round' 四舍五入（交易所口径，默认）/ 'down' 向下 / 'up' 向上。
        price 可以是 Decimal：调用方先用 Decimal 做乘法——先走 float 再转字符串会把恰好的 .xx5 带偏
        （1.15 × 0.9 的 float 是 1.0349999999999999，四舍五入就错了）。
        """
        if price == float('inf') or price <= 0 or tick_size <= 0:
            return float(price)
        dec_price = price if isinstance(price, Decimal) else Decimal(str(price))
        dec_tick = Decimal(str(tick_size))
        mode = {'round': ROUND_HALF_UP, 'down': ROUND_FLOOR, 'up': ROUND_CEILING}.get(rounding, ROUND_HALF_UP)
        ticks = (dec_price / dec_tick).to_integral_value(rounding=mode)
        return float(ticks * dec_tick)

    @staticmethod
    def validate_order_price(symbol: str, order_price: float, side: str,
                             prev_close: float, query_date: date,
                             is_st: bool = False,
                             list_date: Optional[date] = None,
                             category: Optional[str] = None) -> Dict:
        """校验委托价是否在涨跌停区间内

        Args:
            order_price: 委托价（限价单）或最新价（市价单）
            side: 'buy' / 'sell'

        Returns:
            {'valid','message','limit_upper','limit_lower','is_new_stock'}
        """
        if not prev_close or prev_close <= 0 or not order_price or order_price <= 0:
            return {'valid': True, 'message': '无前收盘/委托价，跳过涨跌停校验',
                    'limit_upper': None, 'limit_lower': None, 'is_new_stock': False}

        limits = StockPriceCalculator.calculate_limit_prices(
            symbol, prev_close, query_date, is_st, list_date, category
        )

        if limits['is_new_stock']:
            return {'valid': True, 'message': '新股无涨跌停限制',
                    'limit_upper': limits['upper_limit'],
                    'limit_lower': limits['lower_limit'],
                    'is_new_stock': True}

        upper = limits['upper_limit']
        lower = limits['lower_limit']
        eps = 1e-9
        if order_price > upper + eps:
            return {'valid': False,
                    'message': f'委托价 {order_price:.2f} 超过涨停价 {upper:.2f}',
                    'limit_upper': upper, 'limit_lower': lower, 'is_new_stock': False}
        if order_price < lower - eps:
            return {'valid': False,
                    'message': f'委托价 {order_price:.2f} 低于跌停价 {lower:.2f}',
                    'limit_upper': upper, 'limit_lower': lower, 'is_new_stock': False}
        return {'valid': True, 'message': '',
                'limit_upper': upper, 'limit_lower': lower, 'is_new_stock': False}
