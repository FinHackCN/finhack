# -*- coding: utf-8 -*-
"""全面测试班 gw · 第二轮（2026-12-20）对赌测试：复核补漏 + 收尾。

对应 OUT(r2)/bugs.md；全部假对象，零网络、零磁盘。
未修红 → 修后绿：OUT/logs/10_red.log → 11_green.log。
"""
import math

import pandas as pd
import pytest

from finhack.trader.unitrader import channels as chm
from finhack.trader.unitrader.channels import (
    CHANNELS, ChannelNotAvailable, ExecutionChannel, OrderTimeoutError, PaperChannel,
    UnitraderHTTPChannel, get_channel)
from finhack.trader.unitrader.host import UnitraderHost
from test_fulltest_gw_20261220 import (  # noqa: F401  上一班的假对象与夹具
    INF, NAN, _Chan, _ex, _finite, _http, _next_day, _paper, _Req, _Resp)

# 修前不存在该类型：以 RuntimeError 代位，让相关测试逐条变红而不是整文件收集失败
CPE = getattr(chm, 'ChannelProtocolError', RuntimeError)


class _Ctx:
    project_path = '/tmp/ut-none'
    market = 'cn_stock'
    freq = '1d'
    start_time = '2024-01-01'
    end_time = '2024-01-31'
    cash = 100000.0


# ================================================================ N1 宿主策略 API 在非 paper 通道上
def test_host_get_quotes_works_on_channel_without_positions_attr():
    """N1：http 通道没有 positions 属性，host.get_quotes 直接 AttributeError
    （实盘下策略每次取价都炸，异常被回调兜住 → 0 委托、退出码 0）。"""
    h = UnitraderHost()
    h.setup(_Ctx(), UnitraderHTTPChannel(), None)
    q = h.get_quotes(['600000.SH'])
    assert isinstance(q, pd.DataFrame) and q.empty          # 未加载行情：空表而非异常
    assert h.get_quotes(None).empty
    kl = pd.DataFrame({'open': [10.0], 'high': [10.0], 'low': [10.0], 'close': [12.5], 'volume': [1000.0]},
                      index=pd.MultiIndex.from_tuples(
                          [(pd.Timestamp('2024-01-02'), '600000.SH')], names=['time', 'code']))
    h._klines, h._klines_loaded = kl, True
    h._current_dt = pd.Timestamp('2024-01-03')
    assert h.get_quotes('600000.SH')['close'].iloc[0] == pytest.approx(12.5)
    assert h.get_current_price(None, '600000.SH') == pytest.approx(12.5)


def test_host_get_trades_falls_back_to_channel_get_trades():
    """N1：http 通道没有本地 fills，host.get_trades 应从服务端拉（同 build_result），而非 AttributeError。"""
    class _Ch:
        name = 'http'
        orders = {}
        fetched = [{'fill_id': 'f1', 'symbol': 'A', 'price': 1.0, 'volume': 2}]

        def get_trades(self, limit=200):
            return list(self.fetched)

    h = UnitraderHost()
    h.setup(_Ctx(), _Ch(), None)
    tr = h.get_trades()
    assert len(tr) == 1 and tr[0].fill_id == 'f1'


# ================================================================ N2 paper connect 配置校验
@pytest.mark.parametrize('cfg', [
    {'match_mode': 'bar_repalys'}, {'match_mode': 'replay'}, {'slip_type': 'price_related'},
    {'slip_type': 'PRICERELATIVE'}])
def test_paper_connect_rejects_unknown_mode_and_slip_type(cfg):
    """N2：match_mode / slip_type 拼错此前静默接受——撮合落零摩擦 legacy、滑点静默为 0。"""
    ch = PaperChannel(cash=100_000.0)
    with pytest.raises(ValueError):
        ch.connect(cfg)


@pytest.mark.parametrize('cfg', [
    {'vol_ratio': 0}, {'vol_ratio': -0.15}, {'vol_ratio': NAN}, {'vol_ratio': 'abc'},
    {'cash': NAN}, {'cash': -1.0}, {'cash': 'abc'}, {'slip_value': -0.001}, {'slip_value': INF}])
def test_paper_connect_rejects_bad_numbers_atomically(cfg):
    """N2：vol_ratio ≤0 永不成交、cash=NaN 让整本账变 NaN、负滑点变价格改善——须当场报错且不留半更新。"""
    ch = PaperChannel(cash=100_000.0)
    ch.on_bar_price('X', 10.0)
    with pytest.raises(ValueError):
        ch.connect(cfg)
    assert ch.cash == 100_000.0 and ch.vol_ratio == 0.15 and ch.match_mode == 'legacy'


def test_paper_connect_cash_zero_is_literal_and_mode_normalized():
    ch = PaperChannel()
    ch.connect({'cash': 0})
    assert ch.cash == 0.0 and ch.available == 0.0          # 此前 cash=0 被当缺省，沿用 100 万
    ch = PaperChannel()
    ch.connect({'match_mode': ' BAR_REPLAY ', 'cash': 500})
    assert ch.match_mode == 'bar_replay' and ch.cash == 500.0 and ch.slip_type == 'pricerelated'
    ch.connect({'match_mode': 'legacy'})                   # 重连回落 legacy：摩擦参数复位
    assert ch.slip_type == 'none' and ch.slip_value == 0.0


# ================================================================ N3 http：2xx 一律视为已受理
@pytest.mark.parametrize('status', [200, 201, 202])
def test_http_any_2xx_with_order_id_is_accepted(status):
    """N3：此前只认 200，201/202 被当失败 → 执行器记 ERROR → 残量 → 下一轮重复下单。"""
    ch, rq = _http([_Resp(status, {'order_id': 'srv-1', 'status': 'NEW'})])
    assert ch.place_order('BTCUSDT', 'BUY', 1, client_order_id='k') == 'srv-1'
    assert ch.orders['k']['order_id'] == 'srv-1'


def test_http_2xx_without_body_is_unknown_state():
    ch, rq = _http([_Resp(204, None, text='')])
    with pytest.raises(OrderTimeoutError) as ei:
        ch.place_order('BTCUSDT', 'BUY', 1, client_order_id='k2')
    assert ei.value.client_order_id == 'k2'


# ================================================================ N4 symbol 类型守卫
@pytest.mark.parametrize('bad', [5, None, '', '   ', b'BTCUSDT', ['BTCUSDT']])
def test_paper_non_string_symbol_is_dropped(bad):
    """N4：非字符串 symbol 此前走到 .split 才 AttributeError（带价单）或留下 REJECTED 脏单。"""
    ch = _paper()
    assert ch.place_order(bad, 'BUY', 100, price=5.0) is None
    assert ch.orders == {} and _finite(ch)


def test_http_non_string_symbol_rejected_before_network():
    ch, rq = _http([])
    for bad in (5, None, '', '  ', b'X', ['X']):
        with pytest.raises(ValueError):
            ch.place_order(bad, 'BUY', 1)
    assert rq.calls == []


# ================================================================ N5 宿主回放泵
class _NoopStrategy:
    universe = None

    def __init__(self, config=None):
        self.config = config or {}

    def initialize(self, context):
        self.initialized = True


def _bar_host(rows):
    df = pd.DataFrame(rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume'])
    for col in ('open', 'high', 'low', 'close', 'volume'):
        df[col] = df[col].astype(object)                    # 模拟 object 列（parquet 损坏 / 混型）
    df['time'] = pd.to_datetime(df['time'])
    df = df.set_index(['time', 'code']).sort_index()
    ch = PaperChannel(cash=_Ctx.cash)                   # 与 ctx.cash 一致（权益首点用 ctx.cash）
    ch.connect({'match_mode': 'bar_replay', 'slip_type': 'none', 'fees': {'enabled': False}})
    h = UnitraderHost()
    h.setup(_Ctx(), ch, None)
    h._klines, h._klines_loaded = df, True
    h.load_strategy(_NoopStrategy, strategy_config={})
    return h, ch


def test_host_replay_pump_skips_malformed_rows_without_crashing(monkeypatch):
    """N5：object 列里的 None / 字符串 / NaN 此前在宿主 float() 处炸整轮回放（通道侧只挡得住已是 float 的 NaN）。"""
    rows = [('2024-01-02 09:31:00', 'X', 10.0, 10.2, 9.9, 10.1, 1000.0),
            ('2024-01-02 09:32:00', 'X', None, 10.2, 9.9, 10.1, 100.0),     # open=None
            ('2024-01-02 09:33:00', 'X', 'abc', 10.2, 9.9, 10.1, 100.0),   # open='abc'
            ('2024-01-02 09:34:00', 'X', NAN, 10.2, 9.9, 10.1, 100.0),     # open=NaN
            ('2024-01-02 09:35:00', 'X', 10.0, 10.2, 9.9, 10.1, 'oops'),   # volume 不可解析 → 整根丢弃
            ('2024-01-03 09:31:00', 'X', 10.0, 10.2, 9.9, 10.1, NAN),     # volume=NaN → 按 0 送达
            ('2024-01-03 09:32:00', 'X', 10.0, 10.2, 9.9, 10.1, -5.0),    # volume 负 → 按 0 送达
            ('2024-01-03 09:33:00', 'X', 10.0, 10.2, 9.9, 10.1, 1000.0)]
    h, ch = _bar_host(rows)
    seen = []
    monkeypatch.setattr(ch, 'on_bar', lambda *a: seen.append(a))
    res = h.run()
    assert len(seen) == 4                                   # 4 根畸形 bar 被跳过；volume NaN/负数按 0 送达
    assert seen[1][6] == 0.0 and seen[2][6] == 0.0 and seen[3][6] == 1000.0
    assert h._bad_frames == 4
    assert res.summary['orders_submitted'] == 0


def test_host_legacy_pump_skips_bad_closes(monkeypatch):
    h, ch = _bar_host([('2024-01-02 09:31:00', 'X', 10.0, 10.0, 10.0, 10.0, 100.0)])
    h._klines = h._klines.iloc[0:0]
    df = pd.DataFrame({'close': [10.0, 'oops', 11.0]}, index=pd.MultiIndex.from_tuples(
        [(pd.Timestamp('2024-01-02'), 'X'), (pd.Timestamp('2024-01-02'), 'Y'),
         (pd.Timestamp('2024-01-02'), 'Z')], names=['time', 'code']), dtype=object)
    df['open'] = df['high'] = df['low'] = df['close']
    df['volume'] = 100.0
    h._klines = df.sort_index()
    ch.connect({'match_mode': 'legacy'})
    seen = []
    monkeypatch.setattr(ch, 'on_bar_price', lambda *a: seen.append(a))
    h.run()
    assert sorted(s[0] for s in seen) == ['X', 'Z']         # Y（None）跳过，不炸整轮
    assert h._bad_frames == 1


# ================================================================ R7 http 读路径：畸形响应只允许协议错误
_BAD_CELLS = [None, {}, [], 'x', 5, {'orders': None}, {'orders': 'abc'},
              {'orders': [None, 3, {'order_id': 'x'}]}, {'positions': [None, {'symbol': 'A'}]},
              {'positions': 'x'}, {'trades': 7}, {'cash_available': 'abc'}]
_ENTRIES = ('get_order_status', 'refresh_orders', 'get_positions', 'get_account', 'connect',
            'get_trades', 'cancel_order')


@pytest.mark.parametrize('cell', _BAD_CELLS)
@pytest.mark.parametrize('entry', _ENTRIES)
def test_http_read_entries_malformed_response_only_protocol_error(cell, entry):
    """R7：读路径遇畸形响应只允许 ChannelProtocolError（或可解析结果），
    不得逃逸 AttributeError/TypeError/ValueError（上轮实测 553/5000 次逃逸）。"""
    ch, _ = _http([_Resp(200, cell)])
    fn = {'get_order_status': lambda: ch.get_order_status('x'),
          'refresh_orders': lambda: ch.refresh_orders(),
          'get_positions': lambda: ch.get_positions(),
          'get_account': lambda: ch.get_account(),
          'connect': lambda: ch.connect({'adapter_id': 'a'}),
          'get_trades': lambda: ch.get_trades(),
          'cancel_order': lambda: ch.cancel_order('o')}[entry]
    try:
        out = fn()
    except CPE:
        pass
    except ChannelNotAvailable:
        assert entry == 'connect'                           # 适配器不在列表：清晰预期错误
    except Exception as e:                                  # noqa: BLE001
        pytest.fail(f'{entry} 对畸形响应 {cell!r} 逃逸 {type(e).__name__}: {e}')
    else:
        assert isinstance(out, (dict, list, bool))


def test_http_order_lookup_not_found_is_untrustworthy_when_rows_malformed():
    ch, _ = _http([_Resp(200, {'orders': [{'order_id': 'o1'}, 'garbage-row']})])
    with pytest.raises(CPE):
        ch.get_order_status('mine')            # 不得报 NOT_FOUND（执行器会当「已拒」→ 残量 → 重复下单）
    ch, _ = _http([_Resp(200, {'orders': ['garbage-row',
                                          {'order_id': 'mine', 'status': 'NEW', 'filled_volume': 1}]})])
    assert ch.get_order_status('mine')['status'] == 'NEW'   # 目标在可解析行里：照常返回
    ch, _ = _http([_Resp(200, {'orders': [{'order_id': 'o1'}, 42]})])
    with pytest.raises(CPE):
        ch.query_by_client_order_id('k9')      # 不得返回 None（执行器会安全重发 → 双单）
    ch, _ = _http([_Resp(200, {'orders': [{'order_id': 'o2', 'client_order_id': 'k9'}]})])
    assert ch.query_by_client_order_id('k9')['order_id'] == 'o2'


def test_http_refresh_orders_ignores_orderless_rows_and_reports_bad_rows():
    ch, _ = _http([_Resp(200, {'orders': [{'order_id': None, 'status': 'FILLED'}, 'x',
                                          {'order_id': 'o5', 'status': 'NEW', 'filled_volume': 5}]})])
    ch.orders['k'] = {'client_order_id': 'k', 'order_id': None}
    out = ch.refresh_orders()
    assert len(out) == 2 and ch.last_orders_bad_rows == 1
    assert 'status' not in ch.orders['k']      # 缺 order_id 的服务端行不得被回填到任何本地单


def test_http_connect_skips_adapter_rows_without_id():
    ch, _ = _http([_Resp(200, {'adapters': [None, 'x', {'connected': True},
                                           {'id': 'a', 'connected': True}]})])
    ch.connect({'adapter_id': 'a'})           # 此前遇无 id 行即 KeyError / TypeError


def test_http_base_url_must_be_non_empty_string():
    ch, rq = _http([])
    for bad in ('', '   ', 5, None):
        with pytest.raises(ValueError):
            ch.connect({'base_url': bad, 'adapter_id': 'a'})
    assert rq.calls == []


# ================================================================ 占位通道与注册表（上轮未覆盖项）
def test_stub_channels_refuse_every_domain_and_registry_rejects_unknown():
    for name in ('qmt', 'ctp', 'binance', 'ibkr'):
        ch = get_channel(name)
        assert ch.name == name
        for call in (lambda: ch.connect({}), lambda: ch.subscribe_market(['X']),
                     lambda: ch.place_order('X', 'BUY', 1), lambda: ch.cancel_order('o'),
                     lambda: ch.get_order_status('o'), lambda: ch.get_positions(),
                     lambda: ch.get_account()):
            with pytest.raises(ChannelNotAvailable):
                call()
    for bad in ('PAPER', 'http ', '', None, 'binance-spot'):
        with pytest.raises(ValueError):
            get_channel(bad)
    assert issubclass(CHANNELS['paper'], ExecutionChannel)


# ================================================================ 变异抽查杀手测试（M4–M6；既有 43 例零覆盖）
def test_http_read_timeout_is_never_treated_as_not_reached():
    """M4：读超时 = 状态未知，不重试、不得归类为「未达」（未达会让执行器记 UNREACHABLE 留残量 → 下一轮重复下单）。"""
    ch, rq = _http([_Req.exceptions.ReadTimeout('slow')] * 3)
    with pytest.raises(OrderTimeoutError) as ei:
        ch.place_order('BTCUSDT', 'BUY', 1, client_order_id='k-rt')
    assert ei.value.client_order_id == 'k-rt'
    assert len([c for c in rq.calls if c[0] == 'POST']) == 1


def test_executor_sell_is_capped_by_t_plus_one_available():
    """M5：减仓量 = min(目标减量, available)——T+1 只能卖可用部分，冻结量进残量。"""
    ch = _Chan(positions=[{'symbol': 'A', 'volume': 1000.0, 'available': 300.0}])
    r = _ex(ch).reconcile({'A': 0.0}, {})
    assert [(p[1], p[2]) for p in ch.placed] == [('SELL', 300.0)]
    assert r.residual_target == {'A': -700.0}


def test_paper_bar_replay_charges_min_commission_on_small_fills():
    """M6：佣金 = max(金额×费率, 最低 5 元)，小额成交也按最低佣金收（与回测同参）。"""
    ch = PaperChannel(cash=100_000.0)
    ch.connect({'match_mode': 'bar_replay', 'slip_type': 'none'})   # 费用默认开：万3 / 最低 5 元
    ch.on_bar_price('X', 10.0)
    ch.on_day_start('2026-01-05')
    ch.place_order('X', 'BUY', 10)                                  # 金额 100 → 比例佣金 0.03 元
    ch.on_day_start('2026-01-06')
    ch.on_bar('X', '2026-01-06 09:31:00', 10.0, 10.0, 10.0, 10.0, 10000.0)
    assert ch.fills[0]['volume'] == 10.0
    assert ch.fills[0]['commission'] == pytest.approx(5.0)
    assert ch.cash == pytest.approx(100_000.0 - 100.0 - 5.0)


# ================================================================ N7 绩效汇总（host.build_result 调用，vendor_common 共享）
def test_compute_summary_short_span_big_ratio_does_not_overflow():
    """N7：1 日跨度 × 10× 权益 → (last/first)**(1/yrs) 溢出 OverflowError；
    期末为负 → 负底数非整数次幂是复数，round 抛 TypeError。两种都让 build_result 在回放跑完后崩溃。"""
    from finhack.trader.vendor_common.base import compute_summary
    eq = pd.DataFrame({'date': pd.to_datetime(['2024-01-01', '2024-01-02']),
                       'total': [100.0, 1000.0], 'returns': [0.0, 9.0]})
    s = compute_summary(eq, pd.DataFrame())
    assert s['total_return'] == pytest.approx(900.0)
    assert s['annual_return'] is None                     # 年化无意义：给 None，不炸
    eq['total'] = [100.0, -5.0]
    assert compute_summary(eq, pd.DataFrame())['annual_return'] is None
    days = pd.date_range('2024-01-01', periods=253)
    eq2 = pd.DataFrame({'date': days, 'total': [100.0] * 252 + [110.0], 'returns': [0.0] * 253})
    s2 = compute_summary(eq2, pd.DataFrame())
    # 口径不变：实现按自然日年化（days/365.25）——连续 252 个日历日 ≈ 0.69 年 → 1.1^(1/0.69)−1 ≈ 14.8%
    assert s2['annual_return'] == pytest.approx(14.81, abs=0.05)
