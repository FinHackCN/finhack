# -*- coding: utf-8 -*-
"""停牌状态推断单测（生产者补建 2026-10-28，用户拍板 A；滞后判定版）。

核心纪律（用户点名）：停牌识别 = 「最后可见 bar 滞后于市场」的**数据推断**，
非权威公告——必须防数据缺口误报（无相对锚=疑似缺口日整体跳过），
reason 必须携带 no_bar_inferred 标注。

判定语义（滞后判定，已收盘事实）：标的最后 bar < 上一交易日 且
watch 内存在最后 bar == 上一交易日的标的（相对锚）→ suspended。
第一版「当日无 bar」判定已证伪（开盘前当日 bar 本就不可见 → 活跃股
大面积误判、ma_cross 基线漂移），勿回退。
"""
from finhack.trader.backtest.engine.backtest_engine import BacktestEngine

F = BacktestEngine._infer_suspension_changes
P = '2024-01-19'      # 上一交易日（已收盘基准）


def _st(status):
    return {'status': status}


def test_non_trading_day_no_change():
    assert F({'600519'}, {'600519': P}, P, False, {}) == {}


def test_no_anchor_is_data_gap_not_suspension():
    """无相对锚（没有任何标的最后 bar 达到上一交易日）→ 数据缺口嫌疑整体跳过。"""
    r = F({'600519', '000001'}, {'600519': '2024-01-15', '000001': '2024-01-16'},
          P, True, {}, '2026-09-08')
    assert r.get('__DATA_GAP__', (None,))[0] == 'skip'
    assert not any(v[0] == 'suspended' for k, v in r.items() if k != '__DATA_GAP__')


def test_lagging_bar_marks_suspended_with_inference_label():
    """最后 bar 滞后 + 有锚 → 判停牌且 reason 带 no_bar_inferred。"""
    r = F({'600519', '000001'}, {'600519': P, '000001': '2024-01-17'},
          P, True, {}, '2024-01-22')
    assert r.get('000001', (None,))[0] == 'suspended'
    assert 'no_bar_inferred' in r['000001'][1]
    assert '600519' not in r                # 新鲜 bar 的不受影响


def test_fresh_bar_resumes_suspended():
    """已 suspended 且最后 bar 追平 → 复牌 active。"""
    r = F({'600519'}, {'600519': P}, P, True,
          {'600519': _st('suspended')}, '2024-01-29')
    assert r.get('600519', (None,))[0] == 'active'


def test_suspended_stays_when_still_lagging():
    """已 suspended 仍滞后 → 幂等保持（不重复置位）。"""
    r = F({'600519', '000001'}, {'600519': P, '000001': '2024-01-10'},
          P, True, {'000001': _st('suspended')}, '2024-01-23')
    assert '000001' not in r


def test_delisted_is_terminal():
    """delisted 终态：不判停牌、不复产。"""
    r1 = F({'600519', '000001'}, {'000001': P, '600519': '2024-01-01'},
           P, True, {'600519': _st('delisted')}, '2024-04-25')
    assert '600519' not in r1
    r2 = F({'600519'}, {'600519': P}, P, True,
           {'600519': _st('delisted')}, '2024-04-26')
    assert '600519' not in r2


def test_missing_symbol_treated_as_lagging():
    """查询结果缺失的标的（None）按滞后处理（同滞后判定）。"""
    r = F({'600519', '609999'}, {'600519': P}, P, True, {}, '2024-01-22')
    assert r.get('609999', (None,))[0] == 'suspended'
