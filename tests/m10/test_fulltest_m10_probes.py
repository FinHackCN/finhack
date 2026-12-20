# -*- coding: utf-8 -*-
"""M10 全面测试探针（20261220 fulltest-m10-coder 班）。

目标：找出真实缺陷——对 M10 执行链路与风控的对外入口喂边界/畸形输入，并对关键
判定做随机输入 + 不变量断言。

覆盖面：
  A 执行器入口 ReconcileExecutor.reconcile：畸形 target / prices / 构造参数 / 持仓查询失败
  B 熔断器 DrawdownCircuitBreaker：非有限权益、阈值边界、状态迁移、减仓不变量、损坏状态文件
  C HTTP 通道 UnitraderHTTPChannel：下单入口前端校验、幂等键唯一性、错误响应形态
  D vendor_common.base：compute_summary 边界、bind_strategy_apis 重复绑定
  E 跨模块观察（PaperChannel，M8 范围，只记录不判定）

全部内存态：零网络（HTTP 用 _post_order 桩）、零磁盘（state_json 用 tmp_path）、不起服务。
"""
import json
import math
import os
import random
import types

import pandas as pd
import pytest

from finhack.trader.unitrader.channels import (OrderTimeoutError, PaperChannel,
                                              RiskLimitRejected, UnitraderHTTPChannel)
from finhack.trader.unitrader.executor import ReconcileExecutor, ReconcileReport
from finhack.trader.unitrader.risk_monitor import DrawdownCircuitBreaker
from finhack.trader.vendor_common import base as vbase


class FakeChannel:
    """内存通道：可编程持仓/状态，可注入持仓查询异常。"""
    name = 'fake'
    adapter_id = 'demo_test'

    def __init__(self, positions=None, status='FILLED', raise_positions=None,
                 fail_on_call=None, filled=100.0, avg_price=10.0):
        self._positions = positions or []
        self.status = status
        self.raise_positions = raise_positions
        self.fail_on_call = fail_on_call      # 第 N 次起持仓查询抛异常（None = 不启用）
        self._pos_calls = 0
        self.filled = filled
        self.avg_price = avg_price
        self.raise_account = False
        self.placed = []
        self.cancelled = []
        self.account = {'total': 0.0}

    def place_order(self, symbol, side, volume, price=None, order_type='MARKET',
                    client_order_id=None, **kw):
        self.placed.append((symbol, side, volume))
        return 'o-%d' % len(self.placed)

    def cancel_order(self, order_id):
        self.cancelled.append(order_id)
        return True

    def get_order_status(self, order_id):
        return {'status': self.status, 'filled_volume': self.filled,
                'avg_fill_price': self.avg_price}

    def get_positions(self):
        self._pos_calls += 1
        if self.raise_positions is not None:
            raise self.raise_positions
        if self.fail_on_call is not None and self._pos_calls >= self.fail_on_call:
            raise ConnectionError('positions read failed (injected)')
        return [dict(p) for p in self._positions]

    def get_account(self):
        if self.raise_account:
            raise ConnectionError('account read failed (injected)')
        return dict(self.account)


def _exec(ch, **kw):
    kw.setdefault('settle_timeout', 0.01)
    kw.setdefault('poll_interval', 0.0)
    kw.setdefault('precheck', False)
    kw.setdefault('log', lambda s: None)
    return ReconcileExecutor(ch, **kw)


def test_a0_imported_from_this_tree():
    """可编辑安装陷阱硬闸：finhack 必须从本测试文件所在的源码树导入（线上树 / 别的 worktree 即失败）。"""
    import finhack
    src = os.path.abspath(finhack.__file__)
    root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
    print('\nIMPORT_GATE finhack.__file__ =', src)
    assert src.startswith(root + os.sep), f'finhack 不是从被测树导入：{src}（期望根 {root}）'


# ============================================================
# A 执行器入口
# ============================================================
@pytest.mark.parametrize('bad', [float('nan'), float('inf'), -float('inf'), 'abc', [1], {}])
def test_a1_reconcile_non_numeric_target_skipped_not_crash(bad):
    """非数值/非有限目标股数：该标的跳过（留日志），不得让整轮 reconcile 崩溃，残量须有限。"""
    ch = FakeChannel()
    rep = _exec(ch).reconcile({'A': bad, 'B': 1000}, {'B': 10.0})
    assert [p[0] for p in ch.placed] == ['B']
    assert all(math.isfinite(v) for v in rep.residual_target.values()), rep.residual_target


def test_a2_reconcile_none_prices_treated_as_empty():
    """target=None 已被容忍，prices=None 应同样按空处理（同一入口的一致性）。"""
    ch = FakeChannel()
    _exec(ch).reconcile({'B': 1000}, None)
    assert [p[0] for p in ch.placed] == ['B']


@pytest.mark.parametrize('lot', [0, -100, float('nan'), float('inf')])
def test_a3_executor_rejects_bad_lot_size_at_construction(lot):
    """lot_size 非正/非有限是配置错误：构造时明确 ValueError，而非首轮 reconcile 才 ZeroDivisionError。"""
    with pytest.raises(ValueError):
        ReconcileExecutor(FakeChannel(), lot_size=lot)


def test_a4_reconcile_positions_read_failure_aborts_round():
    """持仓查询失败 = 当前状态不可知：不得按「空仓」继续下单。

    按空仓处理会在已有持仓上把目标股数再买一遍、且该卖的一手不卖（fail-open）。
    期望：本轮不下单，报告显式标记中止及原因。
    """
    ch = FakeChannel(raise_positions=ConnectionError('boom'))
    rep = _exec(ch).reconcile({'A': 1000, 'B': 500}, {'A': 10.0, 'B': 20.0})
    assert ch.placed == [], '持仓未知时不得下单，实际下了 %r' % (ch.placed,)
    assert getattr(rep, 'aborted', None), '报告须显式标记本轮中止及原因'


def test_a5_reconcile_halt_open_blocks_buy_allows_sell():
    """熔断 halt_open：BUY 拒（HALT_OPEN）、SELL 放行，先卖后买顺序不变。"""
    ch = FakeChannel(positions=[{'symbol': 'S', 'volume': 1000, 'available': 1000}])
    ex = _exec(ch, halt_open=True)
    rep = ex.reconcile({'B': 500, 'S': 0}, {})
    assert [p[1] for p in ch.placed] == ['SELL']
    assert [o.risk_code for o in rep.risk_rejected] == ['HALT_OPEN']


def test_a6_reconcile_max_orders_cap_residual():
    """单轮订单数上限：超出的差量原样进 residual_target。"""
    ch = FakeChannel()
    rep = _exec(ch, max_orders_per_cycle=2).reconcile(
        {'A': 100, 'B': 100, 'C': 100, 'D': 100}, {})
    assert len(ch.placed) == 2
    assert sorted(rep.residual_target) == ['C', 'D']


def test_a9_reconcile_sell_orders_precede_buy_orders():
    """先卖后买（释放资金/风控额度）：减仓单必须全部先于加仓单发出，与 target 的键序无关。"""
    ch = FakeChannel(positions=[{'symbol': 'A', 'volume': 1000, 'available': 1000}])
    rep = _exec(ch).reconcile({'B': 1000, 'A': 0}, {})
    assert [(p[0], p[1]) for p in ch.placed] == [('A', 'SELL'), ('B', 'BUY')]
    assert [o.side for o in rep.orders] == ['SELL', 'BUY']


def test_a7_executor_rejects_negative_timeouts_at_construction():
    """settle_timeout/poll_interval 为负是配置错误：应在构造期拒绝。

    否则 poll_interval<0 会在「订单已下、首次轮询未终态」时 time.sleep 负数 ValueError，
    执行器在持仓单在场的情况下崩溃（悬空态）。
    """
    with pytest.raises(ValueError):
        ReconcileExecutor(FakeChannel(), settle_timeout=-1)
    with pytest.raises(ValueError):
        ReconcileExecutor(FakeChannel(), poll_interval=-0.1)


@pytest.mark.parametrize('field', ['volume', 'available'])
def test_a4b_reconcile_nonfinite_position_field_aborts_round(field):
    """持仓某项数量非有限（柜台数据异常）：状态不可知，中止本轮，不得崩溃/下单。"""
    ch = FakeChannel(positions=[{'symbol': 'A', 'volume': 1000.0,
                                 'available': 1000.0, field: float('nan')}])
    rep = _exec(ch).reconcile({'A': 0}, {})
    assert ch.placed == [] and getattr(rep, 'aborted', None)


@pytest.mark.parametrize('bad_px', [float('nan'), float('inf'), 0.0, -5.0, 'abc'])
def test_a8_reconcile_bad_price_falls_back_to_market(bad_px):
    """参考价非有限/非正/非数值视同缺价 → 市价单（规格：缺价的标的用市价单）。"""
    ch = FakeChannel()

    def _place(symbol, side, volume, price=None, order_type='MARKET',
               client_order_id=None, **kw):
        ch.placed.append((symbol, side, volume, price, order_type))
        return 'o-1'

    ch.place_order = _place
    _exec(ch).reconcile({'B': 1000}, {'B': bad_px})
    assert ch.placed == [('B', 'BUY', 1000, None, 'MARKET')]


# ============================================================
# B 熔断器
# ============================================================
class RecExec:
    """记录型执行器：记录 reconcile 目标，返回空报告。"""
    halt_open = False

    def __init__(self):
        self.targets = []

    def reconcile(self, target, prices):
        self.targets.append(dict(target))
        return ReconcileReport()


def _pos(sym, vol, avail=None):
    return {'symbol': sym, 'volume': vol, 'available': vol if avail is None else avail}


@pytest.mark.parametrize('bad', [float('nan'), float('inf'), -float('inf')])
def test_b1_breaker_nonfinite_equity_is_unknown_and_keeps_state(bad, tmp_path):
    """非有限权益 = 状态不可知：分级 unknown；不迁移 last_level、不解除熔断、不改峰值、不落盘。"""
    sj = str(tmp_path / 'br.json')
    ex = RecExec()
    br = DrawdownCircuitBreaker(executor=ex, state_json=sj, log=lambda s: None)
    assert br.check(100.0)['level'] == 'normal'
    assert br.check(85.0)['level'] == 'halt'
    assert br.halted and ex.halt_open
    before = open(sj, encoding='utf-8').read()
    st = br.check(bad)
    assert st['level'] == 'unknown'
    assert br.halted is True and ex.halt_open is True, '非有限权益不得解除熔断'
    assert br.last_level == 'halt'
    assert open(sj, encoding='utf-8').read() == before
    assert br.peak == 100.0


def test_b2_breaker_inf_equity_does_not_poison_peak():
    """inf 读数不得成为峰值——否则回撤恒为 NaN，熔断器永久失效。"""
    ex = RecExec()
    br = DrawdownCircuitBreaker(executor=ex, log=lambda s: None)
    br.check(100.0)
    br.check(float('inf'))
    st = br.check(50.0)
    assert st['level'] == 'halt', 'inf 读数后熔断器失效：peak=%r' % br.peak


def test_b3_breaker_nonfinite_via_channel_account_total():
    """check() 不传权益、从 channel.get_account()['total'] 读到 NaN：同样不得解除熔断。"""
    ch = FakeChannel()
    ex = RecExec()
    br = DrawdownCircuitBreaker(channel=ch, executor=ex, log=lambda s: None)
    br.check(100.0)
    br.check(85.0)
    assert br.halted
    ch.account = {'total': float('nan')}
    st = br.check()
    assert st['level'] == 'unknown' and br.halted and ex.halt_open


_NASTY_PEAKS = [3.0, 7.0, 0.1, 0.3, 123456.789, 99999.99, 1e6, 1.23e5, 29.0,
                57.3, 0.07, 1e-3, 1029993.54, 1002976.52]


@pytest.mark.parametrize('level', ['warn', 'reduce', 'halt'])
def test_b4_breaker_exact_threshold_boundary_is_inclusive(level):
    """规格「回撤 ≥ 阈值」：权益恰为 peak×(1-阈值) 时必须触发该级，与峰值的十进制表示无关。"""
    thr = DrawdownCircuitBreaker.DEFAULT_LEVELS[level]
    rng = random.Random(20261220)
    peaks = list(_NASTY_PEAKS) + [round(rng.uniform(0.01, 1e7), rng.randint(0, 6))
                                  for _ in range(1000)]
    bad = []
    for p in peaks:
        br = DrawdownCircuitBreaker(log=lambda s: None)
        br.classify(p)                      # 先立峰值
        eq = p * (1.0 - thr)
        got = br.classify(eq)['level']
        if got != level:
            bad.append((p, eq, got))
    assert not bad, '恰在阈值未触发 %d/%d 例，样例=%r' % (len(bad), len(peaks), bad[:3])


def test_b5_breaker_state_machine_transitions():
    """状态迁移：halt 后回到 reduce/warn 区间保持 halt；回到 normal 才解除（recover 一次）。"""
    ex = RecExec()
    ev = []
    ch = FakeChannel(positions=[_pos('A', 1000)])
    br = DrawdownCircuitBreaker(channel=ch, executor=ex,
                                on_event=lambda l, i: ev.append(l),
                                log=lambda s: None)
    seq = [(100.0, 'normal', False), (94.0, 'warn', False), (91.0, 'reduce', False),
           (89.0, 'halt', True), (91.0, 'reduce', True), (94.0, 'warn', True),
           (80.0, 'halt', True), (100.5, 'normal', False), (95.0, 'warn', False)]
    for eq, lvl, halted in seq:
        st = br.check(eq)
        assert st['level'] == lvl, (eq, st)
        assert br.halted is halted and ex.halt_open is halted, (eq, br.halted)
    assert ev.count('recover') == 1 and ev.count('reduce') == 1


def test_b6_probe_reduce_rearm_after_single_warn_reading():
    """探针（只记录不判定）：reduce 触发后仅隔一个 warn 读数再回 reduce 区间，是否再次减仓。"""
    ex = RecExec()
    ch = FakeChannel(positions=[_pos('A', 1000)])
    ev = []
    br = DrawdownCircuitBreaker(channel=ch, executor=ex,
                                on_event=lambda l, i: ev.append(l), log=lambda s: None)
    for eq in (100.0, 91.5, 93.0, 91.5, 93.0, 91.5):
        br.check(eq)
    print('\nPROBE reduce_rearm: reconcile 调用次数=%d 目标序列=%r 事件=%r'
          % (len(ex.targets), ex.targets, ev))


@pytest.mark.parametrize('ratio', [-0.5, 0.0, 0.5, 1.0, 1.5, 3.0])
def test_b7_reduce_never_buys_and_target_never_negative(ratio):
    """不变量：减仓动作的目标持仓 ∈ [0, 当前持仓]——reduce_ratio 配置异常（负数 / >1）时也不得加仓 / 负目标。"""
    ex = RecExec()
    ch = FakeChannel(positions=[_pos('A', 1000), _pos('B', 300)])
    br = DrawdownCircuitBreaker(channel=ch, executor=ex, reduce_ratio=ratio,
                                log=lambda s: None)
    br.check(100.0)
    assert br.check(91.0)['level'] == 'reduce'
    assert len(ex.targets) == 1
    t = ex.targets[0]
    for sym, cur in (('A', 1000), ('B', 300)):
        assert 0 <= t[sym] <= cur, (ratio, sym, t)


def test_b8_breaker_corrupt_state_nonfinite_peak_ignored(tmp_path):
    """状态文件 peak 非有限（NaN 字面量）：按无基准处理，熔断器不得失效。"""
    sj = str(tmp_path / 'br.json')
    open(sj, 'w', encoding='utf-8').write(
        '{"peak": NaN, "halted": false, "last_level": "normal"}')
    br = DrawdownCircuitBreaker(log=lambda s: None, state_json=sj)
    br.check(100.0)
    assert br.check(80.0)['level'] == 'halt'


def test_b9_breaker_random_equity_invariants():
    """随机权益序列（含 NaN 注入）共 1600 步：峰值 = 有限读数的 running max、
    分级与回撤一致、halt 只被 normal 解除、非有限读数不改变任何状态。"""
    rng = random.Random(12345)
    steps = 0
    for _ in range(40):
        ex = RecExec()
        br = DrawdownCircuitBreaker(executor=ex, log=lambda s: None)
        eq, peak, expect_halted = 100.0, 0.0, False
        for _ in range(40):
            steps += 1
            if rng.random() < 0.05:
                st = br.check(float('nan'))
                assert st['level'] == 'unknown' and br.peak == peak
            else:
                eq = max(0.01, eq * (1.0 + rng.uniform(-0.12, 0.06)))
                st = br.check(eq)
                peak = max(peak, eq)
                dd = (peak - eq) / peak
                exp = ('halt' if dd >= 0.10 - 1e-12 else
                       'reduce' if dd >= 0.08 - 1e-12 else
                       'warn' if dd >= 0.05 - 1e-12 else 'normal')
                assert st['level'] == exp, (eq, peak, dd, st)
                assert abs(st['peak'] - peak) < 1e-9
                assert math.isfinite(st['drawdown']) and -1e-12 <= st['drawdown'] <= 1.0
                if st['level'] == 'normal':
                    expect_halted = False
                elif st['level'] == 'halt':
                    expect_halted = True
            assert br.halted is expect_halted, (eq, br.halted, expect_halted)
            assert ex.halt_open is expect_halted
    assert steps >= 1000


# ============================================================
# C HTTP 通道
# ============================================================
class _Resp:
    def __init__(self, status=200, body=None, ctype='application/json'):
        self.status_code = status
        self._body = body
        self.headers = {'content-type': ctype}
        self.text = json.dumps(body) if body is not None else ''

    def json(self):
        if self._body is None:
            raise ValueError('no body')
        return self._body


def _http(placed):
    """HTTP 通道 + _post_order 桩：记录请求体，零网络。"""
    ch = UnitraderHTTPChannel(base_url='http://127.0.0.1:1', adapter_id='demo_test')

    def _post(body):
        placed.append(dict(body))
        return _Resp(200, {'order_id': 'O-%d' % len(placed), 'status': 'NEW'})

    ch._post_order = _post
    return ch


@pytest.mark.parametrize('vol', [0, 0.0])
def test_c1_http_place_zero_volume_not_sent(vol):
    """HTTP 通道与 PaperChannel 同款前端校验：数量为 0 不下单、不发网络请求。"""
    placed = []
    ch = _http(placed)
    assert ch.place_order('600519.SH', 'BUY', vol) is None
    assert placed == []


def test_c1b_http_place_negative_volume_normalised_like_paper():
    """负数量按绝对值归一（Paper/HTTP 两通道同语义，既有行为刻画）。"""
    placed = []
    ch = _http(placed)
    assert ch.place_order('600519.SH', 'SELL', -100) == 'O-1'
    assert placed[0]['volume'] == 100.0


@pytest.mark.parametrize('vol', [float('nan'), float('inf'), None, 'abc'])
def test_c2_http_place_nonfinite_or_non_numeric_volume_rejected_locally(vol):
    """数量非有限/非数值：本地明确报错，不得把 NaN/Infinity 字面量发往服务端。"""
    placed = []
    ch = _http(placed)
    with pytest.raises((TypeError, ValueError)):
        ch.place_order('600519.SH', 'BUY', vol)
    assert placed == []


@pytest.mark.parametrize('px,raises', [(float('nan'), True), (float('inf'), True),
                                       (0, False), (-1.0, False)])
def test_c3_http_place_bad_price_not_sent(px, raises):
    """限价单价格非有限 → 本地 ValueError；非正 → 不下单（PaperChannel「px<=0 拒单」同语义）。

    限价 0 的买单在部分柜台是合法挂单，会永久悬挂并冻结资金。
    """
    placed = []
    ch = _http(placed)
    if raises:
        with pytest.raises(ValueError):
            ch.place_order('600519.SH', 'BUY', 100, price=px)
    else:
        assert ch.place_order('600519.SH', 'BUY', 100, price=px) is None
    assert placed == []


@pytest.mark.xfail(strict=True, reason='待裁决：自动幂等键 {prefix}-{YYYYMMDD}-{seq:04d} '
                   '无进程级区分，同日重启即碰撞；改格式涉及超时对账键口径，未擅自改')
def test_c4_http_idempotency_key_unique_across_instances():
    """幂等键是读超时后查单对账的唯一凭据：同日两次进程重启（两个通道实例）不得产出相同键。"""
    a = UnitraderHTTPChannel(base_url='http://127.0.0.1:1',
                             adapter_id='demo_test').next_client_order_id()
    b = UnitraderHTTPChannel(base_url='http://127.0.0.1:1',
                             adapter_id='demo_test').next_client_order_id()
    print('\nPROBE idem keys:', a, b)
    assert a != b


def test_c5_http_place_explicit_key_and_side_mapping():
    """显式幂等键透传；SHORT_OPEN → (SELL, OPEN)；带价即限价。"""
    placed = []
    ch = _http(placed)
    oid = ch.place_order('BTCUSDT', 'SHORT_OPEN', 2, price=30000.0, client_order_id='k1')
    assert oid == 'O-1'
    b = placed[0]
    assert (b['side'], b['position_effect'], b['order_type'], b['price']) == \
        ('SELL', 'OPEN', 'LIMIT', 30000.0)
    assert ch.orders['k1']['order_id'] == 'O-1'


@pytest.mark.parametrize('status,body', [
    (422, {'error_code': 422, 'risk_code': 'RISK_ORDER_NOTIONAL', 'error_message': 'x'}),
    (422, {'detail': [{'loc': ['body', 'volume'], 'msg': 'Input should be greater than 0'}]}),
    (200, {'error_code': 500, 'error_message': 'internal'}),
])
def test_c6_probe_http_place_error_shapes(status, body):
    """探针（只记录不判定）：各种错误响应形态被归类成什么异常。"""
    ch = UnitraderHTTPChannel(base_url='http://127.0.0.1:1', adapter_id='demo_test')
    ch._post_order = lambda b: _Resp(status, body)
    with pytest.raises(RuntimeError) as ei:
        ch.place_order('600519.SH', 'BUY', 100)
    print('\nPROBE place error shape status=%s body=%s -> %s risk_code=%r'
          % (status, body, type(ei.value).__name__, getattr(ei.value, 'risk_code', 'n/a')))


# ============================================================
# D vendor_common.base
# ============================================================
def _eq(totals, start='2026-01-01'):
    dts = pd.date_range(start, periods=len(totals), freq='D')
    return pd.DataFrame({'date': dts, 'total': [float(x) for x in totals]})


def test_d1_compute_summary_reversed_dates_no_crash():
    """日期逆序的 equity_df：跨度取 |Δ|，不得 OverflowError（首末按行序，时序由调用方保证）。"""
    df = _eq([100.0, 101.0]).iloc[::-1].reset_index(drop=True)
    s = vbase.compute_summary(df, pd.DataFrame())
    assert s['span_days'] == 1
    assert s['total_return'] == round((100.0 / 101.0 - 1) * 100, 4)
    assert s.get('annual_return') is None or math.isfinite(s['annual_return'])
    assert math.isfinite(s['max_drawdown'])


def test_d2_compute_summary_nonpositive_start_no_inf():
    """起始权益非正：回撤分母 running max ≤ 0 的行不可计算，不得产出 -inf。"""
    s = vbase.compute_summary(_eq([0.0, -5.0, 10.0, 12.0]), pd.DataFrame())
    assert math.isfinite(s['max_drawdown']) and -100.0 <= s['max_drawdown'] <= 0.0


def test_d3_compute_summary_random_invariants():
    """1000 条随机正权益序列：总收益/回撤口径自洽且有限，年化与总收益同号。"""
    rng = random.Random(777)
    for _ in range(1000):
        k = rng.randint(2, 30)
        tot = [round(rng.uniform(1.0, 1e6), 2)]
        for _ in range(k - 1):
            tot.append(round(max(0.01, tot[-1] * (1 + rng.uniform(-0.2, 0.2))), 2))
        s = vbase.compute_summary(_eq(tot), pd.DataFrame())
        assert abs(s['total_return'] - (tot[-1] / tot[0] - 1) * 100) < 1e-3
        assert -100.0 <= s['max_drawdown'] <= 0.0
        if s.get('annual_return') is not None and s['total_return'] != 0:
            assert (s['annual_return'] > 0) == (s['total_return'] > 0)


def test_d4_bind_strategy_apis_gap_list_has_no_duplicates():
    """重复绑定（同一 host 多次 setup/加载策略）后 capability_gaps 不得出现重复项。"""
    host = types.SimpleNamespace()
    strat = types.SimpleNamespace()
    vbase.bind_strategy_apis(host, strat)
    vbase.bind_strategy_apis(host, strat)
    gaps = host.capability_gaps
    assert len(gaps) == len(set(gaps)), '重复绑定后 capability_gaps 有重复：%d 项' % len(gaps)


def test_d5_probe_strategy_context_with_dict_account():
    """探针（只记录不判定）：host.get_account() 返回 dict（Paper/HTTP 通道同款）时 account 字段取值。"""
    host = types.SimpleNamespace(
        get_account=lambda: {'total': 123.0, 'cash': 100.0, 'available': 100.0},
        get_positions=lambda: [])
    ctx = vbase.strategy_context(host, None)
    print('\nPROBE strategy_context dict account ->', ctx['account'])


# ============================================================
# E 跨模块观察（PaperChannel 属 M8 范围：只记录不判定、不改）
# ============================================================
@pytest.mark.xfail(strict=True, reason='M8 班已在其分支修复（FIX-2 place_order NaN，提交 5f7c6d4）；'
                   '与本分支合并后本例转绿，届时去掉本标记')
def test_e1_paper_channel_nan_volume_order_rejected():
    """PaperChannel（M8 范围）：NaN 数量订单须被前端校验拒掉，不得成交污染账户。"""
    ch = PaperChannel(cash=1_000_000.0)
    ch.on_bar_price('A', 10.0)
    oid = ch.place_order('A', 'BUY', float('nan'), price=10.0)
    st = ch.get_order_status(oid)
    total = ch.get_account()['total']
    assert st['status'] == 'REJECTED', f'NaN 数量订单状态={st["status"]}'
    assert math.isfinite(total), f'账户被污染 total={total!r}'


# ============================================================
# F 第二轮（20261220-2103）：复核上一班修复时找到的同类缺口
# ============================================================
def test_f1_reduce_failure_is_not_latched_and_retries():
    """减仓失败（持仓读失败）不得锁存为「已减仓」：下一次 check 仍在 reduce 区间要重试。"""
    ch = FakeChannel(positions=[_pos('A', 1000)],
                     raise_positions=ConnectionError('boom'))
    ex = RecExec()
    ev = []
    br = DrawdownCircuitBreaker(channel=ch, executor=ex,
                                on_event=lambda l, i: ev.append(l), log=lambda s: None)
    br.check(100.0)
    assert br.check(91.0)['level'] == 'reduce'
    assert 'reduce_error' in ev and 'reduce_done' not in ev
    ch.raise_positions = None                      # 柜台恢复
    br.check(91.0)
    assert len(ex.targets) == 1, '恢复后必须补做减仓（失败被锁存成已完成）'
    assert ev[-1] == 'reduce_done'


def test_f2_reduce_aborted_by_executor_is_not_latched_and_retries():
    """执行器因持仓读失败中止（上一班 F3 修复）时，熔断器不得报 reduce_done 并锁存。"""
    ch = FakeChannel(positions=[_pos('A', 1000)], fail_on_call=2)   # 第 1 次建目标成功，第 2 次（执行器内）失败
    ex = _exec(ch)
    ev = []
    br = DrawdownCircuitBreaker(channel=ch, executor=ex,
                                on_event=lambda l, i: ev.append(l), log=lambda s: None)
    br.check(100.0)
    br.check(91.0)
    assert 'reduce_done' not in ev and 'reduce_error' in ev, ev
    assert br.last_level != 'reduce'
    ch.fail_on_call = None
    br.check(91.0)
    assert 'reduce_done' in ev and [p[1] for p in ch.placed] == ['SELL']


@pytest.mark.parametrize('st', ['PENDING_CANCEL', 'CANCELED', 'SUBMITTED'])
def test_f3_unrecognised_live_status_is_not_settled(st):
    """未识别的非终态订单状态不得当作确定结局归档（订单可能仍在场）→ TIMEOUT_SUSPECT 人工接管。"""
    ch = FakeChannel(status=st, filled=0.0)      # 回执零成交：残量应为全额
    rep = _exec(ch).reconcile({'B': 1000}, {})
    assert [o.outcome for o in rep.orders] == ['TIMEOUT_SUSPECT']
    assert rep.residual_target == {'B': 1000}
    assert rep.every_order_got_outcome()


@pytest.mark.parametrize('field,val', [('filled_volume', 'abc'), ('avg_fill_price', 'x'),
                                       ('filled_volume', float('nan'))])
def test_f4_unparseable_status_receipt_does_not_crash_after_order_placed(field, val):
    """订单已下后状态回执不可解析：不得崩溃（在场订单无人管），归 TIMEOUT_SUSPECT、残量保留。"""
    ch = FakeChannel()

    def _status(order_id):
        return {'status': 'FILLED', 'filled_volume': 100.0, 'avg_fill_price': 10.0,
                field: val}

    ch.get_order_status = _status
    rep = _exec(ch).reconcile({'B': 1000}, {})
    assert len(ch.placed) == 1
    assert [o.outcome for o in rep.orders] == ['TIMEOUT_SUSPECT']
    assert rep.residual_target == {'B': 1000}


def test_f5_non_dict_timeout_query_receipt_does_not_crash_or_resend():
    """读超时后查单回执不是 dict：订单可能已在场 → 不重发、不崩溃，TIMEOUT_SUSPECT。"""
    ch = FakeChannel()
    calls = {'place': 0}

    def _place(symbol, side, volume, price=None, order_type='MARKET',
               client_order_id=None, **kw):
        calls['place'] += 1
        ch.placed.append((symbol, side, volume))
        raise OrderTimeoutError('read timeout', client_order_id=client_order_id)

    ch.place_order = _place
    ch.query_by_client_order_id = lambda coid: True
    rep = _exec(ch).reconcile({'B': 1000}, {})
    assert calls['place'] == 1
    assert [o.outcome for o in rep.orders] == ['TIMEOUT_SUSPECT']


def test_f6_garbled_risk_mirror_degrades_to_server_side_check():
    """风控镜像含非数值限额：预校验降级（服务端兜底），不得让整轮 reconcile 崩溃。"""
    ch = FakeChannel()
    ch.get_risk_config = lambda: {'limits': {'enabled': True, 'max_order_volume': 'abc',
                                             'adapters': {}}}
    rep = ReconcileExecutor(ch, settle_timeout=0.01, poll_interval=0.0, precheck=True,
                            log=lambda s: None).reconcile({'B': 1000}, {'B': 10.0})
    assert [o.outcome for o in rep.orders] == ['FILLED']


def test_f7_breaker_check_account_query_error_is_unknown():
    """check() 拉权益抛异常 = 权益不可得 → unknown，状态不变，异常不冲出 check()。"""
    ch = FakeChannel()
    ex = RecExec()
    br = DrawdownCircuitBreaker(channel=ch, executor=ex, log=lambda s: None)
    br.check(100.0)
    br.check(85.0)
    ch.raise_account = True
    st = br.check()
    assert st['level'] == 'unknown'
    assert br.halted and ex.halt_open and br.last_level == 'halt'


def test_f8_compute_summary_negative_start_return_is_none():
    """起始权益为负：总收益无意义 → None（与 annual_return 的 first > 0 口径一致）。"""
    s = vbase.compute_summary(_eq([-100.0, 50.0]), pd.DataFrame())
    assert s['total_return'] is None and s.get('annual_return') is None
    assert math.isfinite(s['max_drawdown'])


def test_f9_422_without_risk_code_is_not_risk_rejection():
    """不带 risk_code 的 422（请求校验失败）不是风控拒单：抛普通 RuntimeError，不进 risk_rejected。"""
    ch = UnitraderHTTPChannel(base_url='http://127.0.0.1:1', adapter_id='demo_test')
    ch._post_order = lambda b: _Resp(
        422, {'detail': [{'loc': ['body', 'volume'], 'msg': 'Input should be greater than 0'}]})
    with pytest.raises(RuntimeError) as ei:
        ch.place_order('600519.SH', 'BUY', 100)
    assert not isinstance(ei.value, RiskLimitRejected)
    assert 'HTTP 422' in str(ei.value)


def test_f10_cancel_non_json_response_returns_false():
    """撤单收到非 JSON 响应（网关错误页）：返回 False（未获确认），不抛 JSONDecodeError。"""
    ch = UnitraderHTTPChannel(base_url='http://127.0.0.1:1', adapter_id='demo_test')

    class _R:
        def json(self):
            raise ValueError('Expecting value')

    ch._requests = types.SimpleNamespace(post=lambda *a, **kw: _R())
    assert ch.cancel_order('O-1') is False
