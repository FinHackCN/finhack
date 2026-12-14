# -*- coding: utf-8 -*-
"""risk_monitor 重启回填 / equity≤0 安全语义 / run_id 防撞 单测（2026-12-10 修复）。"""
import os, sys
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from finhack.trader.unitrader.risk_monitor import DrawdownCircuitBreaker  # noqa: E402
from finhack.trader.unitrader.paper_ledger import make_run_id  # noqa: E402


class _Exec:
    def __init__(self):
        self.halt_open = False


def test_halted_state_restored_to_executor_on_restart(tmp_path):
    """F5：持久化 halted=True 重启后，executor.halt_open 必须立即回填 True。"""
    state = tmp_path / 'breaker.json'
    exec1 = _Exec()
    br1 = DrawdownCircuitBreaker(channel=None, executor=exec1, state_json=str(state))
    # 制造 halt：权益 100→85（回撤 15% ≥ halt 10%）
    br1.check(100)
    br1.check(85)
    assert br1.halted and exec1.halt_open
    assert state.exists()

    # 模拟进程重启：新 executor + 新 breaker 读同一 state
    exec2 = _Exec()
    assert not exec2.halt_open
    br2 = DrawdownCircuitBreaker(channel=None, executor=exec2, state_json=str(state))
    assert br2.halted, '持久化 halted 应恢复'
    assert exec2.halt_open, '重启后 halt_open 必须立即回填（旧缺陷：失效到下一次 check）'


def test_zero_equity_with_peak_is_halt_not_normal():
    """F6：有峰值基准则时 equity≤0 等价满回撤 → halt（旧：normal 误触发解除熔断）。"""
    br = DrawdownCircuitBreaker(channel=None, executor=None)
    br.check(100)                     # peak=100
    st = br.classify(0)
    assert st['level'] == 'halt'
    assert st['drawdown'] == 1.0


def test_zero_equity_without_peak_is_unknown():
    """无峰值基准则时 equity≤0 → unknown（不判 normal）。"""
    br = DrawdownCircuitBreaker(channel=None, executor=None)
    st = br.classify(0)
    assert st['level'] == 'unknown'


def test_check_zero_equity_does_not_emit_recover_or_unhalt():
    """端到端：halt 态下权益归零 → 不得解除熔断（旧缺陷路径）。"""
    exec1 = _Exec()
    br = DrawdownCircuitBreaker(channel=None, executor=exec1,
                                state_json=None)
    br.check(100)
    br.check(85)                      # halt
    assert exec1.halt_open
    br.check(0)                       # 权益归零
    assert exec1.halt_open, '权益归零不得解除 halt'
    assert br.halted


def test_make_run_id_unique_same_second():
    """F7：同秒并发 make_run_id 不再互撞（微秒+随机后缀）。"""
    ids = {make_run_id('cn_stock', 's', '1d', 'paper') for _ in range(50)}
    assert len(ids) >= 45, f'同秒 50 次 run_id 几乎应全不同，实得 {len(ids)}'


def test_make_run_id_deterministic_with_explicit_ts():
    """显式传 ts（重放/测试）时输出确定，且微秒使同秒不同 ts 不撞。"""
    from datetime import datetime
    a = make_run_id('cn_stock', 's', '1d', 'paper',
                    ts=datetime(2026, 12, 10, 12, 0, 0, 111111))
    b = make_run_id('cn_stock', 's', '1d', 'paper',
                    ts=datetime(2026, 12, 10, 12, 0, 0, 111111))
    c = make_run_id('cn_stock', 's', '1d', 'paper',
                    ts=datetime(2026, 12, 10, 12, 0, 0, 222222))
    assert a == b
    assert a != c
    assert a.startswith('paper_20261210_120000')
