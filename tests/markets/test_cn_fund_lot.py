# -*- coding: utf-8 -*-
"""cn_fund ETF lot 规则单测——588 科创 ETF 申报单位锚定（2026-10-30 修正回归）。

背景：etf_trading_rules_versions LOT_SIZE_VERSIONS 的 star_market 条目原为
200 股起/1 股递增（科创板**股票**规则误抄进 ETF 表），导致 588000.SH 买 100 份
被拒。修正后 ETF（含 588）申报单位 100 份整数倍。本测试锚定新语义防回退。
"""
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from finhack.trader.backtest.markets.cn_fund.etf_calculator import (
    ETFLotSizeCalculator,
)


def test_star_etf_lot_is_100():
    """588 科创 ETF：100 份起买/100 份递增（2026-10-30 修正后语义）。"""
    info = ETFLotSizeCalculator.get_lot_size_info('588000.SH', date(2023, 9, 25))
    assert info['min_buy'] == 100, f"588 ETF min_buy 应为 100 份，实得 {info['min_buy']}"
    assert info['buy_increment'] == 100


def test_main_board_etf_lot_unchanged():
    """主板 ETF 语义不随修正漂移（100 起买）。"""
    info = ETFLotSizeCalculator.get_lot_size_info('510300.SH', date(2023, 9, 25))
    assert info['min_buy'] == 100
    assert info['buy_increment'] == 100


def test_star_etf_buy_100_accepted():
    """100 份买入标准化通过（修正前此处为拒绝理由）。"""
    vol, msg = ETFLotSizeCalculator.normalize_order_volume(
        '588000.SH', 100, 'buy', date(2023, 9, 25))
    assert vol == 100, f"100 份买入应原样通过，实得 {vol} ({msg})"
