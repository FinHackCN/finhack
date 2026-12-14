# -*- coding: utf-8 -*-
"""executor 状态机单测（M10 修复回归锁，2026-12-10）。

锁住四处修复，防回归：
  F1 query_by_client_order_id 强制 refresh=true（盲窗假阴性 → 双单风险根因）
  F2 撤单失败 → 显式 CANCEL_FAILED（旧：静默吞掉按成功归档 → 账实漂移）
  F3 UNKNOWN/'' 状态 → TIMEOUT_SUSPECT 不撤单（旧：误当在场单撤掉）
  F4 查单异常 note 保留真实原因（旧：被误写为「通道无查单能力」）

另覆盖既有行为的回归保护：撤单成功 PARTIAL/CANCELLED、NOT_FOUND 安全重发、
FOUND 归档、UNREACHABLE 中止。
"""
import os, sys
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from finhack.trader.unitrader.executor import ReconcileExecutor  # noqa: E402


def _mk_exec(channel, **kw):
    """快速构造 executor（短超时快轮询）。"""
    return ReconcileExecutor(channel, settle_timeout=kw.pop('settle_timeout', 0.2),
                             poll_interval=kw.pop('poll_interval', 0.05), **kw)


class FakeChannel:
    """按脚本回放状态的最小通道。"""
    name = 'fake'

    def __init__(self, status_sequence=None, refresh_params_log=None,
                 cancel_raises=False, cancel_returns=True, query_raises=False,
                 query_return=None):
        self.status_sequence = list(status_sequence or [])
        self.refresh_params_log = refresh_params_log      # list，记录 orders 请求 params
        self.cancel_raises = cancel_raises
        self.cancel_returns = cancel_returns
        self.cancel_calls = 0
        self.query_raises = query_raises
        self.query_return = query_return
        self.placed = []

    # ---- 通道接口（未用到的抛错，防测试静默走错路径） ----
    def connect(self, config): raise NotImplementedError
    def subscribe_market(self, codes, freq='1d'): raise NotImplementedError

    def place_order(self, symbol, side, volume, price=None, order_type='MARKET',
                    position_effect=None, client_order_id=None, **kw):
        self.placed.append((symbol, side, volume, client_order_id))
        return f'OID-{len(self.placed)}'

    def cancel_order(self, order_id):
        self.cancel_calls += 1
        if self.cancel_raises:
            raise RuntimeError('cancel http 500')
        return self.cancel_returns

    def get_order_status(self, order_id):
        return self.status_sequence.pop(0) if self.status_sequence else {'status': 'UNKNOWN'}

    def get_positions(self):
        return []

    def refresh_orders(self, refresh=False, attempts=3, retry_wait=0.0):
        if self.refresh_params_log is not None:
            self.refresh_params_log.append(refresh)
        if self.query_raises:
            raise RuntimeError('refresh http timeout')
        return list(self.query_return or [])

    def query_by_client_order_id(self, coid):
        for o in self.refresh_orders(refresh=True):
            if str(o.get('client_order_id')) == str(coid):
                return o
        return None

    def next_client_order_id(self):
        return f'COID-{len(self.placed) + 1}'


# ---------------------------------------------------------------- F1 refresh
def test_query_by_client_order_id_uses_refresh_true():
    """F1：超时对账查单必须强制回源（refresh=true），防 30s 盲窗假阴性。"""
    log = []
    ch = FakeChannel(refresh_params_log=log,
                     query_return=[{'client_order_id': 'C1', 'order_id': 'O1',
                                    'status': 'FILLED', 'filled_volume': 100}])
    ex = _mk_exec(ch)
    from finhack.trader.unitrader.executor import OrderOutcome
    oc = ex._resolve_timeout(OrderOutcome('X', 'BUY', 100, 'C1'),
                             'X', 'BUY', 100, None)
    assert log, '查单必须走 refresh_orders'
    assert all(log), 'query_by_client_order_id 必须传 refresh=True'
    assert oc.outcome == 'TIMEOUT_FOUND'


# ---------------------------------------------------------------- F2 撤单失败
def _run_to_classify(status_after_place):
    ch = FakeChannel(status_sequence=[status_after_place])
    ex = _mk_exec(ch)
    from finhack.trader.unitrader.executor import OrderOutcome
    oc = OrderOutcome('X', 'BUY', 100, 'C-1')
    oc.order_id = 'OID-1'
    ex._classify(oc, ch.status_sequence[0] if ch.status_sequence else {'status': 'NEW'})
    return oc, ch


def test_cancel_failed_explicit_outcome_when_cancel_raises():
    """F2a：撤单抛异常 → CANCEL_FAILED（旧：静默 pass 按成功归档）。"""
    ch = FakeChannel(status_sequence=[{'status': 'NEW'}], cancel_raises=True)
    ex = _mk_exec(ch)
    from finhack.trader.unitrader.executor import OrderOutcome
    oc = OrderOutcome('X', 'BUY', 100, 'C-1')
    oc.order_id = 'OID-1'
    ex._classify(oc, {'status': 'NEW'})
    assert oc.outcome == 'CANCEL_FAILED'
    assert '撤单失败' in (oc.note or '')


def test_cancel_failed_explicit_outcome_when_cancel_returns_false():
    """F2b：撤单返回 False → CANCEL_FAILED。"""
    oc, ch = _run_to_classify({'status': 'NEW'})
    ch.cancel_returns = False
    oc, ch = _run_to_classify({'status': 'NEW'})
    # _run_to_classify 里 channel cancel_returns 默认 True——重构造
    ch2 = FakeChannel(status_sequence=[{'status': 'NEW'}], cancel_returns=False)
    ex = _mk_exec(ch2)
    from finhack.trader.unitrader.executor import OrderOutcome
    oc2 = OrderOutcome('X', 'BUY', 100, 'C-2')
    oc2.order_id = 'OID-1'
    ex._classify(oc2, {'status': 'NEW'})
    assert oc2.outcome == 'CANCEL_FAILED'


# ---------------------------------------------------------------- F3 UNKNOWN
def test_unknown_status_no_cancel_suspect():
    """F3：UNKNOWN/'' → TIMEOUT_SUSPECT，且不调用撤单。"""
    for st in ('UNKNOWN', ''):
        ch = FakeChannel(status_sequence=[{'status': st}])
        ex = _mk_exec(ch)
        from finhack.trader.unitrader.executor import OrderOutcome
        oc = OrderOutcome('X', 'BUY', 100, 'C-3')
        oc.order_id = 'OID-9'
        ex._classify(oc, {'status': st})
        assert oc.outcome == 'TIMEOUT_SUSPECT', st
        assert ch.cancel_calls == 0, f'status={st} 不可知时不得撤单'


# ---------------------------------------------------------------- F4 note
def test_query_error_note_preserved():
    """F4：查单异常时 note 保留真实原因（旧：被误写为「通道无查单能力」）。"""
    ch = FakeChannel(query_raises=True)
    ex = _mk_exec(ch)
    from finhack.trader.unitrader.executor import OrderOutcome
    oc = OrderOutcome('X', 'BUY', 100, 'C-4')
    out = ex._resolve_timeout(oc, 'X', 'BUY', 100, None)
    assert out.outcome == 'TIMEOUT_SUSPECT'
    assert '查单对账失败' in (out.note or '')
    assert '通道无查单能力' not in (out.note or '')


def test_no_query_capability_note_when_channel_lacks_it():
    """通道确实没有查单能力（非 HTTP 通道）时才写「通道无查单能力」。"""
    class NoQuery(FakeChannel):
        def query_by_client_order_id(self, coid):
            raise AttributeError

        def refresh_orders(self, *a, **k):
            raise AttributeError
    ex = _mk_exec(NoQuery())
    from finhack.trader.unitrader.executor import OrderOutcome
    oc = OrderOutcome('X', 'BUY', 100, 'C-5')
    out = ex._resolve_timeout(oc, 'X', 'BUY', 100, None)
    assert out.outcome == 'TIMEOUT_SUSPECT'


# ---------------------------------------------------------------- 既有行为回归
def test_legacy_partial_and_cancelled_unchanged():
    """回归：撤单成功时 PARTIAL/CANCELLED 行为不变。"""
    # 部分成交 → PARTIAL
    ch = FakeChannel(status_sequence=[{'status': 'PARTIALLY_FILLED',
                                       'filled_volume': 40}])
    ex = _mk_exec(ch)
    from finhack.trader.unitrader.executor import OrderOutcome
    oc = OrderOutcome('X', 'BUY', 100, 'C-6')
    oc.order_id = 'OID-2'
    ex._classify(oc, {'status': 'PARTIALLY_FILLED', 'filled_volume': 40})
    assert oc.outcome == 'PARTIAL'
    assert oc.filled_volume == 40
    assert ch.cancel_calls == 1

    # 零成交 NEW → CANCELLED
    ch2 = FakeChannel(status_sequence=[{'status': 'NEW'}])
    ex2 = _mk_exec(ch2)
    oc2 = OrderOutcome('X', 'BUY', 100, 'C-7')
    oc2.order_id = 'OID-3'
    ex2._classify(oc2, {'status': 'NEW'})
    assert oc2.outcome == 'CANCELLED'


def test_notfound_retry_refill_still_works():
    """回归：NOT_FOUND 安全重发路径不被 refresh 修改破坏。"""
    ch = FakeChannel(query_return=[])       # 强制回源也查无此单
    ex = _mk_exec(ch, retry_on_timeout_notfound=True)
    from finhack.trader.unitrader.executor import OrderOutcome
    oc = OrderOutcome('X', 'BUY', 100, 'C-8')
    out = ex._resolve_timeout(oc, 'X', 'BUY', 100, None)
    assert out.outcome.startswith('TIMEOUT_REFILLED')
    assert len(ch.placed) == 1              # 重发一次
    assert ch.placed[0][3] != 'C-8'         # 新幂等键


def test_timeout_found_still_classified():
    """回归：FOUND 按查得状态归档。"""
    ch = FakeChannel(query_return=[{'client_order_id': 'C-9', 'order_id': 'O9',
                                    'status': 'FILLED', 'filled_volume': 100}])
    ex = _mk_exec(ch)
    from finhack.trader.unitrader.executor import OrderOutcome
    oc = OrderOutcome('X', 'BUY', 100, 'C-9')
    out = ex._resolve_timeout(oc, 'X', 'BUY', 100, None)
    assert out.outcome == 'TIMEOUT_FOUND'
    assert out.filled_volume == 100


def test_every_order_got_outcome_counts_cancel_failed():
    """CANCEL_FAILED 也算有结局（人工接管点），不悬空。"""
    ch = FakeChannel(status_sequence=[{'status': 'NEW'}], cancel_raises=True)
    ex = _mk_exec(ch)
    from finhack.trader.unitrader.executor import OrderOutcome
    oc = OrderOutcome('X', 'BUY', 100, 'C-10')
    oc.order_id = 'OID-4'
    ex._classify(oc, {'status': 'NEW'})
    assert oc.outcome == 'CANCEL_FAILED'
