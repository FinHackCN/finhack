# -*- coding: utf-8 -*-
"""cn_stock 涨跌停计算器单测（复活自 tests/archive/legacy_test_cn_stock_calculator.py）。

coverage_events.md 缺口：ST/新股/板块涨跌停数值此前仅归档死测试覆盖
（legacy_ 前缀不被 pytest 收集）——本文件为活版本，入 CI。
"""
from datetime import date

import pytest

from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import (
    StockPriceCalculator,
)


def test_calculate_limit_prices():
    C = StockPriceCalculator.calculate_limit_prices
    # 沪主板 ±10%
    assert C("600519.SH", 100.00, date(2024, 1, 15))['upper_limit'] == 110.00
    assert C("600519.SH", 100.00, date(2024, 1, 15))['lower_limit'] == 90.00
    # 科创板 ±20%
    assert C("688981.SH", 50.00, date(2024, 1, 15))['upper_limit'] == 60.00
    assert C("688981.SH", 50.00, date(2024, 1, 15))['lower_limit'] == 40.00
    # ST 主板 5%
    r = C("000004.SZ", 5.00, date(2024, 1, 15), is_st=True)
    assert r['upper_limit'] == 5.25 and r['lower_limit'] == 4.75
    # 创业板日期感知：2019=10%, 2021=20%
    assert C("300750.SZ", 100.00, date(2019, 6, 1))['upper_limit'] == 110.00
    assert C("300750.SZ", 100.00, date(2021, 6, 1))['upper_limit'] == 120.00
    # 北交所 30%
    r = C("830799.BJ", 10.00, date(2022, 1, 1))
    assert r['upper_limit'] == 13.00 and r['lower_limit'] == 7.00
    # 新股无限制
    r = C("688111.SH", 50.00, date(2024, 1, 17), list_date=date(2024, 1, 15))
    assert r['is_new_stock'] is True and r['upper_limit'] == float('inf')
    # 取整：四舍五入（交易所口径；第二轮全面测试用 2024 年真实行情核实——原先注释写的「涨停 floor / 跌停 ceil」不成立，
    # 10.03 这组两种口径结果相同，所以这条断言不用改；有区分度的样本见 tests/test_fulltest_m6_r2_20261220.py）
    r = C("600000.SH", 10.03, date(2024, 1, 15))
    assert r['upper_limit'] == 11.03 and r['lower_limit'] == 9.03


def test_validate_order_price():
    V = StockPriceCalculator.validate_order_price
    d = date(2024, 1, 15)
    assert V("688981.SH", 59.0, "buy", 50.0, d)['valid'] is True
    assert V("688981.SH", 61.0, "buy", 50.0, d)['valid'] is False      # 超涨停
    assert V("688981.SH", 39.0, "sell", 50.0, d)['valid'] is False     # 低于跌停
    assert V("688981.SH", 60.0, "buy", 50.0, d)['valid'] is True       # 贴涨停=合法(封板语义由 adapter 处理)
    assert V("688981.SH", 60.0, "buy", 0.0, d)['valid'] is True        # 无前收盘→放行
