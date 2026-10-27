# -*- coding: utf-8 -*-
"""native 策略类解析单测：pick_strategy_class（__strategy__ 导出优先）。

背景：momentum_topn/donchian_breakout 等类名不带 Strategy 后缀的策略，
旧加载器回退到模块对象 → initialize 永不调用 → 0 笔成交（实测 0 vs bt 17）。
修复后与各 vendor 桥对齐：__strategy__ 导出优先，类名扫描回退。

跑法：pytest tests/test_strategy_loader.py -q
"""
import types

from finhack.trader.backtest.backtest_trader import pick_strategy_class


def _mod(**ns):
    return types.SimpleNamespace(**ns)


class _MomentumTopN:
    def __init__(self, config=None):
        self.config = config


class _MaCrossStrategy:
    def __init__(self, config=None):
        self.config = config


class _Helper:
    """无 Strategy 后缀且未被 __strategy__ 指向 → 不得被选中。"""


def test_export_wins_without_strategy_suffix():
    """__strategy__ 导出的类名无 Strategy 后缀——旧加载器漏掉的场景。"""
    m = _mod(MomentumTopN=_MomentumTopN, Helper=_Helper,
             __strategy__=_MomentumTopN)
    cls, source = pick_strategy_class(m)
    assert cls is _MomentumTopN and source == '__strategy__'


def test_export_wins_over_name_scan():
    """__strategy__ 与 *Strategy 类并存 → 导出优先（与 vendor 桥一致）。"""
    m = _mod(MaCrossStrategy=_MaCrossStrategy, __strategy__=_MomentumTopN)
    cls, source = pick_strategy_class(m)
    assert cls is _MomentumTopN and source == '__strategy__'


def test_fallback_name_scan():
    """无导出 → 回退类名扫描（旧行为保持）。"""
    m = _mod(MaCrossStrategy=_MaCrossStrategy, Helper=_Helper)
    cls, source = pick_strategy_class(m)
    assert cls is _MaCrossStrategy and source == 'name_scan'


def test_no_candidate_returns_none():
    """既无导出也无 *Strategy 类 → (None, None)（调用方回退模块对象）。"""
    m = _mod(Helper=_Helper, x=1)
    cls, source = pick_strategy_class(m)
    assert cls is None and source is None


def test_not_strategy_marker_respected():
    """__not_strategy__ 标记的导出类跳过，回退类名扫描。"""
    class _NonStrategy:
        __not_strategy__ = True
    m = _mod(__strategy__=_NonStrategy, MaCrossStrategy=_MaCrossStrategy)
    cls, source = pick_strategy_class(m)
    assert cls is _MaCrossStrategy and source == 'name_scan'
