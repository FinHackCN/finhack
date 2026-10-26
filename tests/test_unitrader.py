# -*- coding: utf-8 -*-
"""unitrader vendor 测试：PaperChannel 账本语义 + 通道注册表 + stub 行为。"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))))

import pytest

from finhack.trader.unitrader.channels import (
    CHANNELS, BinanceChannel, ChannelNotAvailable, PaperChannel, get_channel)


class TestPaperChannel:
    def test_cash_and_buy_sell_roundtrip(self):
        ch = PaperChannel(cash=10_000)
        ch.connect({})
        ch.on_bar_price('600036.SH', 32.0)
        oid = ch.place_order('600036.SH', 'BUY', 100)
        assert oid is not None
        acct = ch.get_account()
        assert acct['cash'] == pytest.approx(10_000 - 3200)
        pos = ch.get_positions()[0]
        assert pos['volume'] == 100 and pos['cost_price'] == pytest.approx(32.0)
        # 市值随价重估
        ch.on_bar_price('600036.SH', 33.0)
        assert ch.get_account()['market_value'] == pytest.approx(3300)
        assert ch.get_account()['total'] == pytest.approx(6800 + 3300)
        oid2 = ch.place_order('600036.SH', 'SELL', 100)
        assert ch.get_order_status(oid2)['status'] == 'FILLED'
        assert len(ch.fills) == 2
        assert ch.get_account()['cash'] == pytest.approx(10_100)  # 零费用口径

    def test_frontend_checks(self):
        ch = PaperChannel(cash=1_000)
        ch.on_bar_price('X', 100.0)
        # 资金不足 → 拒单
        oid = ch.place_order('X', 'BUY', 100)  # 需 10000 > 1000
        assert ch.get_order_status(oid)['status'] == 'REJECTED'
        # 无行情拒单
        assert ch.place_order('NO_PRICE', 'BUY', 1) is None
        # 卖出无持仓 → 拒单
        ch2 = PaperChannel(cash=1_000)
        ch2.on_bar_price('Y', 10.0)
        oid2 = ch2.place_order('Y', 'SELL', 1)
        assert ch2.get_order_status(oid2)['status'] == 'REJECTED'

    def test_zero_volume_rejected(self):
        ch = PaperChannel()
        assert ch.place_order('X', 'BUY', 0) is None


class TestChannelRegistry:
    def test_registry_has_four_live_channels_and_paper(self):
        assert set(CHANNELS) >= {'paper', 'qmt', 'ctp', 'binance', 'ibkr'}

    def test_stub_channels_raise_until_installed(self):
        ch = get_channel('binance')
        assert isinstance(ch, BinanceChannel)
        with pytest.raises(ChannelNotAvailable):
            ch.connect({})

    def test_unknown_channel(self):
        with pytest.raises(ValueError):
            get_channel('nope')
