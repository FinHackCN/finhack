# -*- coding: utf-8 -*-
"""全面测试班 gw（2026-12-20）对赌测试：M9 网关（paper/http 通道 + 执行器）。

每条对应 OUT/bugs.md 里一个已坐实的缺陷；全部假对象，零网络、零磁盘。
未修红 → 修后绿：OUT/logs/40_red.log / 41_green.log。
"""
import json
import math

import pytest

from finhack.trader.unitrader.channels import OrderTimeoutError, PaperChannel, UnitraderHTTPChannel
from finhack.trader.unitrader.executor import ReconcileExecutor

NAN, INF = float('nan'), float('inf')


# ---------------------------------------------------------------- paper 通道
def _paper(mode='legacy', **cfg):
    ch = PaperChannel(cash=1_000_000.0)
    c = {'match_mode': mode}
    c.update(cfg)
    ch.connect(c)
    ch.on_day_start('2026-01-05')
    ch.on_bar_price('600000.SH', 10.0)
    return ch


def _next_day(ch, o=10.0, h=10.2, l=9.9, c=10.1, v=100000.0):
    ch.on_day_start('2026-01-06')
    ch.on_bar('600000.SH', '2026-01-06 09:31:00', o, h, l, c, v)


def _finite(ch):
    vals = [ch.cash, ch.available, ch.market_value] + [p['volume'] for p in ch.positions.values()]
    return all(math.isfinite(v) for v in vals)


@pytest.mark.parametrize('mode', ['legacy', 'bar_replay'])
def test_paper_non_finite_volume_never_enters_ledger(mode):
    """B1：NaN 量下单曾以 FILLED/PARTIALLY_FILLED 入账并把现金、持仓变 NaN。"""
    ch = _paper(mode)
    for bad in (NAN, INF, -INF, 0, 'abc', None):
        assert ch.place_order('600000.SH', 'BUY', bad) is None
    if mode == 'bar_replay':
        _next_day(ch)
    assert ch.orders == {} and ch.fills == []
    assert _finite(ch) and ch.cash == 1_000_000.0


@pytest.mark.parametrize('mode', ['legacy', 'bar_replay'])
def test_paper_non_finite_limit_price_is_dropped(mode):
    """B1：NaN 委托价曾以 FILLED 入账（legacy）；负价/inf 以错误理由留痕。"""
    ch = _paper(mode)
    for bad in (NAN, INF, -5.0, 'abc'):
        assert ch.place_order('600000.SH', 'BUY', 100, price=bad) is None
    if mode == 'bar_replay':
        _next_day(ch)
    assert ch.orders == {} and ch.fills == [] and _finite(ch)


def test_paper_nan_market_snapshot_never_becomes_fill_price():
    """B2：NaN 收盘快照曾覆盖最新价，随后的市价单以 NaN 价成交（账本变 NaN）；
    从未有有效快照时下单须拒单，而非以 NaN 入账。"""
    ch = _paper()
    ch.on_bar_price('600000.SH', NAN)
    oid = ch.place_order('600000.SH', 'BUY', 100)
    assert ch.get_order_status(oid)['status'] == 'FILLED'      # 沿用上一有效快照
    assert ch.fills[-1]['price'] == pytest.approx(10.0) and _finite(ch)
    ch = PaperChannel(cash=1_000_000.0)                         # 从未有有效快照 + NaN 帧
    ch.connect({'match_mode': 'legacy'})
    ch.on_bar_price('600000.SH', NAN)
    oid = ch.place_order('600000.SH', 'BUY', 100)
    assert ch.get_order_status(oid)['status'] == 'REJECTED'
    assert ch.fills == [] and _finite(ch)


@pytest.mark.parametrize('frame', [
    (NAN, 10.2, 9.9, 10.1, 100.0), (10.0, INF, 9.9, 10.1, 100.0), (10.0, 10.2, 9.9, NAN, 100.0),
    (None, 10.2, 9.9, 10.1, 100.0), ('abc', 10.2, 9.9, 10.1, 100.0), (-1.0, 10.2, 9.9, 10.1, 100.0),
    (10.0, 10.2, 9.9, 10.1, None), (10.0, 10.2, 9.9, 10.1, NAN), (10.0, 10.2, 9.9, 10.1, 'abc')])
def test_paper_malformed_bar_frame_never_raises_nor_fills(frame):
    """B2：畸形 bar（宿主回放泵无保护）曾直接抛 TypeError/ValueError 或以 NaN 价撮合。"""
    ch = _paper('bar_replay')
    ch.place_order('600000.SH', 'BUY', 100)
    ch.on_day_start('2026-01-06')
    ch.on_bar('600000.SH', '2026-01-06 09:31:00', *frame)
    assert ch.fills == []                                   # 畸形帧：不撮合
    assert ch.get_order_status('ut-000001')['status'] == 'PENDING'
    assert _finite(ch)


@pytest.mark.parametrize('bad', [NAN, INF, -1.0, 0.0, None, 'abc'])
def test_paper_malformed_close_snapshot_is_ignored(bad):
    ch = _paper()
    ch.on_bar_price('600000.SH', bad)
    oid = ch.place_order('600000.SH', 'BUY', 100)
    assert ch.get_order_status(oid)['status'] == 'FILLED'
    assert ch.fills[-1]['price'] == pytest.approx(10.0) and _finite(ch)


@pytest.mark.parametrize('ratio', [0, -0.15, NAN])
def test_paper_bad_vol_ratio_means_no_liquidity(ratio):
    """B3：vol_ratio=0 时零量成交进 _fill_one → 现金已扣 5 元后 ZeroDivisionError；负值反向成交。"""
    # 第二轮起 connect 对 vol_ratio ≤0/非有限直接 ValueError（r2 测试覆盖）；这里强制写入状态，
    # 验证撮合层的防御仍成立（上游校验被绕过时，零量也不得进账本）。
    ch = _paper('bar_replay')
    ch.vol_ratio = ratio
    ch.positions['600000.SH'] = {'volume': 1000.0, 'available': 1000.0,
                                 'cost_price': 10.0, 'last_price': 10.0}
    ch.cash -= 10000.0
    ch.available = ch.cash
    cash0 = ch.cash
    ch.place_order('600000.SH', 'BUY', 100)
    s = ch.place_order('600000.SH', 'SELL', 100)
    _next_day(ch)
    assert ch.fills == []                                   # 量比非正/非有限 = 该 bar 无可成交流动性
    assert ch.cash == cash0
    assert ch.positions['600000.SH']['volume'] == 1000.0
    assert ch.get_order_status(s)['status'] == 'PENDING'


# ---------------------------------------------------------------- http 通道
class _RequestException(Exception):
    pass


class _ConnErr(_RequestException):
    pass


class _Timeout(_RequestException):
    pass


class _ExcNS:
    ConnectionError = _ConnErr
    Timeout = _Timeout
    ConnectTimeout = type('ConnectTimeout', (_ConnErr, _Timeout), {})
    ReadTimeout = type('ReadTimeout', (_Timeout,), {})


class _Resp:
    def __init__(self, status=200, js=None, text=None):
        self.status_code = status
        self._js = js
        self.headers = {'content-type': 'application/json'}
        self.text = text if text is not None else (json.dumps(js) if js is not None else '')

    def json(self):
        if self._js is None:
            raise ValueError('Invalid JSON body')
        return self._js

    def raise_for_status(self):
        if self.status_code >= 400:
            raise _RequestException(f'HTTP {self.status_code}')


class _Req:
    exceptions = _ExcNS

    def __init__(self, script):
        self.script = list(script)
        self.calls = []
        self.params = []

    def _call(self, method, url, **kw):
        self.calls.append((method, url))
        if method == 'GET':
            self.params.append(kw.get('params'))
        item = self.script.pop(0) if self.script else _Resp(200, {})
        if isinstance(item, BaseException):
            raise item
        return item

    def post(self, url, **kw):
        return self._call('POST', url, **kw)

    def get(self, url, **kw):
        return self._call('GET', url, **kw)


def _http(script, **kw):
    ch = UnitraderHTTPChannel(**kw)
    ch._requests = _Req(script)
    return ch, ch._requests


def test_http_non_finite_order_params_rejected_before_any_network_call():
    """B4：NaN 量/价曾被写进请求体（非严格 JSON）发给服务端。"""
    ch, rq = _http([])
    for bad in (NAN, INF, -INF, 'abc', None):
        with pytest.raises(ValueError):
            ch.place_order('BTCUSDT', 'BUY', bad)              # None 量 = 无效
    for bad in (NAN, INF, -INF, 'abc'):                        # price=None 是合法市价单，不在其列
        with pytest.raises(ValueError):
            ch.place_order('BTCUSDT', 'SELL', 1, price=bad)
    # 【合并整理·P2 裁决 2026-12-20】数量 / 价格「非正」= 本地拒单返回 None、不发服务端（与 PaperChannel 同款，m10）；
    # 「非有限 / 非数值」才抛 ValueError。两家修复各管一段。
    assert ch.place_order('BTCUSDT', 'BUY', 0) is None               # 负数量沿用「按绝对值」的既有语义，不在此列
    for nonpos in (0, -1.0):
        assert ch.place_order('BTCUSDT', 'SELL', 1, price=nonpos) is None
    assert rq.calls == []


@pytest.mark.parametrize('resp', [
    _Resp(200, None, text='{"order_id": "srv-9", "stat'), _Resp(200, {}), _Resp(200, []),
    _Resp(200, {'status': 'NEW'})])
def test_http_accepted_but_unusable_receipt_is_unknown_state(resp):
    """B5：服务端已受理（2xx）但回执不可解析/缺 order_id——曾抛通用异常或返回 None，
    执行器当成「已结」（ERROR/REJECTED）→ 残量 → 下一轮重复下单。"""
    ch, rq = _http([resp])
    with pytest.raises(OrderTimeoutError) as ei:
        ch.place_order('BTCUSDT', 'BUY', 1, client_order_id='k-1')
    assert ei.value.client_order_id == 'k-1'


def test_http_error_envelope_with_200_still_raises_plain_runtime_error():
    ch, rq = _http([_Resp(200, {'error_code': 500, 'error_details': 'boom'})])
    with pytest.raises(RuntimeError) as ei:
        ch.place_order('BTCUSDT', 'BUY', 1)
    assert not isinstance(ei.value, OrderTimeoutError)


def test_http_order_queries_use_server_max_limit():
    """B6：查单/对账写死 limit=200（服务端上限 1000）——超时对账看不到第 200 条之后的单。"""
    ch, rq = _http([_Resp(200, {'orders': []}), _Resp(200, {'orders': []})])
    ch.get_order_status('x')
    ch.refresh_orders(refresh=True)
    assert [p.get('limit') for p in rq.params] == [1000, 1000]
    assert UnitraderHTTPChannel(orders_limit=5000).orders_limit == 1000
    assert UnitraderHTTPChannel(orders_limit=0).orders_limit == 1


# ---------------------------------------------------------------- 执行器
class _Chan:
    name = 'fake'
    adapter_id = 'a'

    def __init__(self, positions=None, status=None, risk=None):
        self.positions = positions or []
        self.status = status or {'status': 'FILLED', 'filled_volume': 100, 'avg_fill_price': 10.0}
        self.risk = risk
        self.placed = []
        self.cancelled = []

    def next_client_order_id(self):
        return f'c-{len(self.placed) + 1}'

    def place_order(self, symbol, side, volume, price=None, order_type='MARKET',
                    client_order_id=None, **kw):
        self.placed.append((symbol, side, volume, price, order_type))
        return f'o{len(self.placed)}'

    def get_order_status(self, oid):
        return dict(self.status)

    def cancel_order(self, oid):
        self.cancelled.append(oid)
        return True

    def get_positions(self):
        return self.positions

    def get_risk_config(self):
        return self.risk


def _ex(ch, **kw):
    kw.setdefault('settle_timeout', 0.02)
    kw.setdefault('poll_interval', 0.0)
    return ReconcileExecutor(ch, log=lambda s: None, **kw)


def test_executor_non_finite_targets_are_skipped_not_crashing():
    """B7：目标持仓含 NaN/inf/非数值（停牌股信号缺失的典型产物）曾在 int() 处整轮崩溃，
    已发单的对账报告连同残量一起丢失。"""
    ch = _Chan()
    r = _ex(ch).reconcile({'A': 500.0, 'B': NAN, 'C': INF, 'D': 'abc', 'E': 300.0, 'F': None}, {})
    assert [p[0] for p in ch.placed] == ['A', 'E']          # 有效目标照常执行
    assert set(r.residual_target) <= {'A', 'E'}
    assert r.every_order_got_outcome()


def test_executor_non_finite_position_row_does_not_crash_or_order():
    ch = _Chan(positions=[{'symbol': 'A', 'volume': NAN, 'available': 1.0}])
    _ex(ch).reconcile({'A': 1000.0}, {})
    assert ch.placed == []                                   # 持仓量不可知：该标的不发单


def test_executor_non_finite_limit_price_falls_back_to_market():
    ch = _Chan()
    _ex(ch).reconcile({'A': 100.0}, {'A': NAN})
    assert ch.placed[0][3] is None and ch.placed[0][4] == 'MARKET'
    ch = _Chan()
    _ex(ch).reconcile({'A': 100.0}, {'A': 'abc'})
    assert ch.placed[0][3] is None and ch.placed[0][4] == 'MARKET'


@pytest.mark.parametrize('bad', [
    {'status': 'FILLED', 'filled_volume': 'abc', 'avg_fill_price': 10.0},
    {'status': 'FILLED', 'filled_volume': 100, 'avg_fill_price': 'abc'},
    {'status': 'PARTIALLY_FILLED', 'filled_volume': NAN, 'avg_fill_price': 10.0},
    {'status': 'FILLED', 'filled_volume': [1], 'avg_fill_price': 10.0}])
def test_executor_malformed_report_fields_are_unknown_state(bad):
    """B8：回报字段非数值曾让 reconcile 在 _classify 处未处理崩溃。"""
    r = _ex(_Chan(status=bad)).reconcile({'A': 100.0}, {})
    assert r.orders[0].outcome == 'TIMEOUT_SUSPECT' and r.orders[0].filled_volume == 0.0
    assert r.every_order_got_outcome()


@pytest.mark.parametrize('st, filled', [('CANCELLING', 50), ('PENDING', 0)])
def test_executor_in_market_status_cancels_and_settles(st, filled):
    """B9：CANCELLING（unitrader「撤单中」仍在场）/PENDING 曾被当归档终态且不撤单。"""
    ch = _Chan(status={'status': st, 'filled_volume': filled, 'avg_fill_price': 10.0})
    r = _ex(ch).reconcile({'A': 100.0}, {})
    assert ch.cancelled == ['o1']
    assert r.orders[0].outcome == ('PARTIAL' if filled else 'CANCELLED')
    assert r.every_order_got_outcome()


@pytest.mark.parametrize('st', ['OTHER', 'SUBMITTED', 'SOMETHING_NEW'])
def test_executor_unknown_status_is_never_archived_as_settled(st):
    ch = _Chan(status={'status': st, 'filled_volume': 0, 'avg_fill_price': 0.0})
    r = _ex(ch).reconcile({'A': 100.0}, {})
    assert r.orders[0].outcome == 'TIMEOUT_SUSPECT'
    assert ch.cancelled == []                                # 状态不明：不轻举妄动撤单
    assert r.every_order_got_outcome()


@pytest.mark.parametrize('risk', [
    {'limits': {'max_order_volume': 'abc'}}, {'limits': ['x']}, {'limits': {'adapters': 'x'}},
    {'limits': {'max_order_notional': None}}, 'not-a-dict'])
def test_executor_malformed_risk_mirror_degrades_to_server_check(risk):
    """B8：风控镜像畸形曾让预校验（双保险）炸掉整轮。"""
    ch = _Chan(risk=risk)
    _ex(ch, precheck=True).reconcile({'A': 100.0}, {})
    assert [p[0] for p in ch.placed] == ['A']                # 预校验降级放行，服务端兜底


def test_executor_valid_risk_mirror_still_blocks():
    ch = _Chan(risk={'limits': {'max_order_volume': 50}})
    r = _ex(ch, precheck=True).reconcile({'A': 100.0}, {})
    assert ch.placed == [] and r.orders[0].outcome == 'RISK_REJECTED'


# ---------------------------------------------------------------- 变异抽查杀手测试（M2 / M3 首轮 SURVIVED）
class _DeadChan(_Chan):
    def place_order(self, symbol, side, volume, price=None, order_type='MARKET',
                    client_order_id=None, **kw):
        self.placed.append((symbol, side, volume, price, order_type))
        raise ConnectionError('服务不可达（重试 3 次后放弃）')


def test_executor_unreachable_halts_remaining_orders_in_cycle():
    """M2：首个订单服务不可达 → 本轮剩余订单不再发（大概率同败），全部进残量。"""
    ch = _DeadChan()
    r = _ex(ch).reconcile({'A': 100.0, 'B': 200.0, 'C': 300.0}, {})
    assert [p[0] for p in ch.placed] == ['A']
    assert r.orders[0].outcome == 'UNREACHABLE'
    assert r.residual_target == {'A': 100.0, 'B': 200.0, 'C': 300.0}


def test_paper_bar_replay_never_fills_same_day_order():
    """M3：T 日下单，T 日回放的 bar 不得撮合（防未来函数），T+1 起才撮合。"""
    ch = _paper('bar_replay')
    ch.place_order('600000.SH', 'BUY', 100)
    ch.on_bar('600000.SH', '2026-01-05 14:00:00', 10.0, 10.2, 9.9, 10.1, 100000.0)
    assert ch.fills == [] and ch.get_order_status('ut-000001')['status'] == 'PENDING'
    _next_day(ch)
    assert len(ch.fills) == 1 and ch.get_order_status('ut-000001')['status'] == 'FILLED'
