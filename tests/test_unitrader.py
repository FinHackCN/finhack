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
        # 无行情拒单：返回订单号且可查到 REJECTED /「无行情快照」——与实盘通道的
        # 「行情未就绪拒单」同语义（拒单要留痕可查，而不是静默返回 None）；零成交量仍返回 None
        oid_np = ch.place_order('NO_PRICE', 'BUY', 1)
        assert oid_np is not None
        st = ch.get_order_status(oid_np)
        assert st['status'] == 'REJECTED'
        assert st['reason'] == '无行情快照'
        assert st['symbol'] == 'NO_PRICE' and st['filled_volume'] == 0.0
        assert ch.fills == []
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


class TestSideMapping:
    """map_side 四规则（2026-10-29 对 /data/code/unitrader 实码比对定案）。

    finhack 四值混合编码 → unitrader Side×PositionEffect 正交分解。
    """

    def test_four_rules(self):
        from finhack.trader.unitrader.channels import map_side
        assert map_side('BUY') == ('BUY', 'OPEN')
        assert map_side('SELL') == ('SELL', 'CLOSE')
        assert map_side('SHORT_OPEN') == ('SELL', 'OPEN')
        assert map_side('SHORT_CLOSE') == ('BUY', 'CLOSE')

    def test_enum_input(self):
        from finhack.trader.unitrader.channels import map_side
        from finhack.trader.backtest.models.enums import Side
        assert map_side(Side.SHORT_OPEN) == ('SELL', 'OPEN')
        assert map_side(Side.SHORT_CLOSE) == ('BUY', 'CLOSE')
        assert map_side(Side.BUY) == ('BUY', 'OPEN')

    def test_invalid_side_raises(self):
        from finhack.trader.unitrader.channels import map_side
        with pytest.raises(ValueError, match='未知 side'):
            map_side('BOGUS')


class TestPlaceOrderNewSignature:
    """place_order 对齐 unitrader 签名后的行为回归（paper 零漂移+新参数）。"""

    def test_paper_backward_compat_unchanged(self):
        """旧式调用（仅 symbol/side/volume/price）行为与改前完全一致。"""
        ch = PaperChannel(cash=10_000)
        ch.on_bar_price('600036.SH', 32.0)
        oid = ch.place_order('600036.SH', 'BUY', 100)
        assert ch.get_order_status(oid)['status'] == 'FILLED'
        assert ch.get_account()['cash'] == pytest.approx(10_000 - 3200)
        oid2 = ch.place_order('600036.SH', 'SELL', 100)
        assert ch.get_order_status(oid2)['status'] == 'FILLED'

    def test_order_type_and_position_effect_recorded(self):
        ch = PaperChannel(cash=100_000)
        ch.on_bar_price('X', 10.0)
        oid = ch.place_order('X', 'BUY', 100, order_type='LIMIT', price=10.0,
                             position_effect='OPEN', client_order_id='cid-001')
        st = ch.get_order_status(oid)
        assert st['status'] == 'FILLED'
        assert st['order_type'] == 'LIMIT' and st['position_effect'] == 'OPEN'
        assert st['client_order_id'] == 'cid-001'

    def test_price_with_market_defaults_to_limit(self):
        """带价未显式 order_type → 默认 LIMIT（与 unitrader 限价单必填价对齐）。"""
        ch = PaperChannel(cash=100_000)
        ch.on_bar_price('X', 10.0)
        oid = ch.place_order('X', 'BUY', 100, price=10.0)
        assert ch.get_order_status(oid)['order_type'] == 'LIMIT'

    def test_short_open_normalized_to_sell_rejected_without_holding(self):
        """SHORT_OPEN 归一为 SELL+OPEN：paper 股票语义无券拒单（与无融券实盘同语义）。"""
        ch = PaperChannel(cash=100_000)
        ch.on_bar_price('Y', 10.0)
        oid = ch.place_order('Y', 'SHORT_OPEN', 1)
        st = ch.get_order_status(oid)
        assert st['status'] == 'REJECTED' and st['reason'] == '持仓不足'
        assert st['position_effect'] == 'OPEN' and st['side'] == 'SELL'

    def test_client_order_id_conflict_falls_back(self):
        """幂等键冲突不覆盖既有单（退自生成 id）。"""
        ch = PaperChannel(cash=100_000)
        ch.on_bar_price('X', 10.0)
        oid1 = ch.place_order('X', 'BUY', 1, client_order_id='dup')
        ch.on_bar_price('X', 11.0)
        oid2 = ch.place_order('X', 'BUY', 1, client_order_id='dup')
        assert oid1 != oid2
        assert ch.get_order_status(oid1)['volume'] == 1


class TestUnitraderHTTPChannel:
    """HTTP 通道（方案 B）——mock requests 层，语义对齐 2026-10-29 binance 实测。"""

    def _mk(self, monkeypatch, responses):
        """responses: {('GET'|'POST', url_suffix): (status, json_body)}"""
        from finhack.trader.unitrader import channels as M
        calls = []

        class _Resp:
            def __init__(self, status, body):
                self.status_code = status
                self._body = body
                self.headers = {'content-type': 'application/json'}
                self.text = str(body)
            def json(self):
                return self._body
            def raise_for_status(self):
                if self.status_code >= 400:
                    raise RuntimeError(f"HTTP {self.status_code}")

        class _Req:
            def get(self, url, timeout=None, params=None):
                calls.append(('GET', url.split('/api/v1/')[-1].split('?')[0], params))
                key = ('GET', url.split('/api/v1/')[-1].split('?')[0])
                if key in responses:
                    s, b = responses[key]
                    return _Resp(s, b)
                return _Resp(200, {})
            def post(self, url, json=None, timeout=None):
                suffix = url.split('/api/v1/')[-1]
                calls.append(('POST', suffix, json))
                key = ('POST', suffix)
                if key in responses:
                    s, b = responses[key]
                    return _Resp(s, b)
                return _Resp(200, {})

        ch = M.UnitraderHTTPChannel(base_url='http://x:1', adapter_id='a1')
        monkeypatch.setattr(ch, '_requests', _Req())
        return ch, calls

    def test_connect_ok(self, monkeypatch):
        ch, _ = self._mk(monkeypatch, {
            ('GET', 'adapters'): (200, {'adapters': [
                {'id': 'a1', 'connected': True}]})})
        ch.connect({})

    def test_connect_unknown_adapter(self, monkeypatch):
        ch, _ = self._mk(monkeypatch, {
            ('GET', 'adapters'): (200, {'adapters': [
                {'id': 'other', 'connected': True}]})})
        from finhack.trader.unitrader.channels import ChannelNotAvailable
        with pytest.raises(ChannelNotAvailable, match='不在 unitrader 服务'):
            ch.connect({})

    def test_place_order_maps_side_and_sends_body(self, monkeypatch):
        ch, calls = self._mk(monkeypatch, {
            ('POST', 'orders'): (200, {'order_id': 'B-1', 'status': 'NEW'})})
        oid = ch.place_order('DOGEUSDT', 'SHORT_OPEN', 17, price=0.06)
        assert oid == 'B-1'
        body = calls[-1][2]
        assert body['side'] == 'SELL' and body['position_effect'] == 'OPEN'
        assert body['order_type'] == 'LIMIT' and body['volume'] == 17.0

    def test_place_order_error_passthrough(self, monkeypatch):
        ch, _ = self._mk(monkeypatch, {
            ('POST', 'orders'): (500, {'error_code': 500,
                                       'error_details': 'NOTIONAL 拒单'})})
        with pytest.raises(RuntimeError, match='NOTIONAL'):
            ch.place_order('X', 'BUY', 1, price=0.5)

    def test_get_order_status_refresh_and_match(self, monkeypatch):
        ch, _ = self._mk(monkeypatch, {
            ('GET', 'accounts/a1/orders'): (200, {'orders': [
                {'order_id': 'B-9', 'status': 'NEW', 'volume': 17,
                 'filled_volume': 0, 'avg_fill_price': 0.0}]})})
        st = ch.get_order_status('B-9')
        assert st['status'] == 'NEW'
        assert ch.get_order_status('nope')['status'] == 'NOT_FOUND'

    def test_account_field_mapping(self, monkeypatch):
        ch, _ = self._mk(monkeypatch, {
            ('GET', 'accounts/a1'): (200, {
                'cash_available': 142.31, 'total_assets': 160.82,
                'market_value': 18.5, 'currency': 'USDT'})})
        a = ch.get_account()
        assert a['cash'] == 142.31 and a['total'] == 160.82
