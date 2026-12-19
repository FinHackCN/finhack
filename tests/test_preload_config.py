# -*- coding: utf-8 -*-
"""1m 预加载的配置开关（对赌回归，2026-12-20）。

背景：`preload_data` / `preload_extra_months` 两个配置（见根目录 PRELOAD_CONFIG_GUIDE.md、
core/context.py 的 DataConfig）在命令行回测里一直是死配置——引擎与 DataCenter 都写成
`hasattr(context, 'data_config')` 再取属性，而命令行路径的 context 是普通 dict，这个属性永远不存在：
配了 `preload_data: false` 照样预加载；引擎日志写「额外预加载前 3 个月」，实际 `ensure_monthly_data_loaded`
内部按 1 个月加载（引擎的 3 从未传下去）。

修复：
- `collect_preload_settings(cmdline_args, merged_config)`（trader 调用）：命令行 > 配置文件，只收用户确实给了的键，
  原样写进 context['settings']。
- `resolve_preload_options(context)`：dict 语境读 context['settings'] 与 context['data_config']（对象或 dict），
  对象语境读 context.data_config——默认（开启、1 个月）与此前的实际行为一致；认不出的值不猜，用默认。
- `ensure_monthly_data_loaded(extra_months=None)`：显式入参 > 配置 > 默认。
- 引擎两处调用改为「解析一次、把月数传下去、日志说真话」（由端到端回测验证，见 CHANGELOG）。
"""
import datetime as dt
import types

import pandas as pd
import pytest

from finhack.trader.backtest.core.data_center import collect_preload_settings, resolve_preload_options

COLS = ['open', 'high', 'low', 'close', 'volume', 'amount']
T0 = dt.datetime(2024, 3, 15, 15, 0)


def _obj(**kw):
    """旧的对象式语境：context.data_config.preload_data = ..."""
    return types.SimpleNamespace(data_config=types.SimpleNamespace(**kw))


def _empty_bars():
    idx = pd.MultiIndex.from_tuples([], names=['time', 'code'])
    return pd.DataFrame({c: pd.Series(dtype='float64') for c in COLS}, index=idx)


# ---------------------------------------------------------------------------
# resolve_preload_options：两种语境、同一个默认
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('context, expected', [
    (None, (True, 1)),
    ({}, (True, 1)),                                                       # dict 语境没配 → 默认（= 此前实际行为）
    ({'settings': {}}, (True, 1)),
    ({'settings': {'preload_data': False}}, (False, 1)),
    ({'settings': {'preload_data': 'false'}}, (False, 1)),
    ({'settings': {'preload_data': '0'}}, (False, 1)),
    ({'settings': {'preload_data': 'NO'}}, (False, 1)),
    ({'settings': {'preload_data': 0}}, (False, 1)),
    ({'settings': {'preload_data': True}}, (True, 1)),
    ({'settings': {'preload_data': 'true'}}, (True, 1)),
    ({'settings': {'preload_data': 1}}, (True, 1)),
    ({'settings': {'preload_data': 'flase'}}, (True, 1)),                  # 认不出的值不猜 → 默认
    ({'settings': {'preload_extra_months': 3}}, (True, 3)),
    ({'settings': {'preload_extra_months': '2'}}, (True, 2)),
    ({'settings': {'preload_extra_months': 0}}, (True, 0)),
    ({'settings': {'preload_extra_months': -1}}, (True, 1)),               # 负数没意义 → 默认
    ({'settings': {'preload_extra_months': 'abc'}}, (True, 1)),
    ({'settings': {'preload_data': False, 'preload_extra_months': 4}}, (False, 4)),
])
def test_resolve_preload_options(context, expected):
    assert resolve_preload_options(context) == expected


def test_resolve_preload_options_legacy_object_context():
    assert resolve_preload_options(_obj(preload_data=False, preload_extra_months=2)) == (False, 2)
    assert resolve_preload_options(_obj()) == (True, 1)
    assert resolve_preload_options(types.SimpleNamespace()) == (True, 1)
    assert resolve_preload_options(types.SimpleNamespace(data_config={'preload_data': False, 'preload_extra_months': 3})) == (False, 3)


def test_resolve_preload_options_data_config_inside_dict_context():
    assert resolve_preload_options({'data_config': types.SimpleNamespace(preload_data=False)}) == (False, 1)
    assert resolve_preload_options({'data_config': {'preload_extra_months': 4}}) == (True, 4)


def test_settings_take_precedence_over_data_config():
    ctx = {'settings': {'preload_extra_months': 2}, 'data_config': {'preload_extra_months': 5}}
    assert resolve_preload_options(ctx) == (True, 2)


# ---------------------------------------------------------------------------
# collect_preload_settings：命令行 > 配置文件；只收确实给了的键
# ---------------------------------------------------------------------------

def test_collect_preload_settings_priority_and_presence():
    assert collect_preload_settings({}, {}) == {}
    assert collect_preload_settings({'preload_data': 'false'}, {}) == {'preload_data': 'false'}
    assert collect_preload_settings({}, {'preload_data': 'false', 'preload_extra_months': '2'}) == \
        {'preload_data': 'false', 'preload_extra_months': '2'}
    assert collect_preload_settings({'preload_extra_months': '0'}, {'preload_extra_months': '3'}) == \
        {'preload_extra_months': '0'}                                       # 命令行赢
    assert collect_preload_settings(None, None) == {}                       # 命令行没给裸参数时为 None 也不要紧


# ---------------------------------------------------------------------------
# ensure_monthly_data_loaded：显式入参 > 配置 > 默认
# ---------------------------------------------------------------------------

def _harness(dc_factory, monkeypatch, settings=None):
    import psutil

    class _Mem:
        available = 200 * 1024 ** 3                                        # 内存充足：不触发「内存不足减月数」的保护
    monkeypatch.setattr(psutil, 'virtual_memory', lambda: _Mem())
    dc, fake = dc_factory(_empty_bars(), market='cn_stock', freq='1m')
    dc.set_context({'settings': dict(settings or {}), 'current_dt': T0})
    calls = []
    monkeypatch.setattr(dc, '_load_year_months',
                        lambda market, year, months, universe, frequency: calls.append(sorted(months)))
    monkeypatch.setattr(dc, '_load_year_daily_data', lambda *a, **k: None)
    monkeypatch.setattr(dc, '_cleanup_old_months', lambda *a, **k: None)
    monkeypatch.setattr(dc, '_log_memory_status', lambda: None)
    return dc, calls


def _months(calls):
    return sorted(m for per_year in calls for m in per_year)


def test_ensure_monthly_default_is_current_plus_previous_month(dc_factory, monkeypatch):
    """对照：默认行为不变——当前月 + 前 1 个月。"""
    dc, calls = _harness(dc_factory, monkeypatch)
    dc.ensure_monthly_data_loaded('cn_stock', T0, None, '1m')
    assert len(calls) == 1 and calls[0] == [(2024, 2), (2024, 3)]


def test_ensure_monthly_explicit_argument_beats_config(dc_factory, monkeypatch):
    dc, calls = _harness(dc_factory, monkeypatch, settings={'preload_extra_months': 2})
    dc.ensure_monthly_data_loaded('cn_stock', T0, None, '1m', extra_months=0)
    assert calls == [[(2024, 3)]]


def test_ensure_monthly_honors_settings_extra_months_across_years(dc_factory, monkeypatch):
    dc, calls = _harness(dc_factory, monkeypatch, settings={'preload_extra_months': 3})
    dc.ensure_monthly_data_loaded('cn_stock', dt.datetime(2024, 2, 15, 15, 0), None, '1m')
    assert len(calls) == 2                                                  # 按年份分两次读：2023 两个月、2024 两个月
    assert _months(calls) == [(2023, 11), (2023, 12), (2024, 1), (2024, 2)]


def test_data_center_sees_the_same_switch_as_the_engine(dc_factory, monkeypatch):
    """开关由引擎判断（关闭时根本不调 ensure_monthly_data_loaded）；DataCenter 的 context 与引擎是同一个 dict。"""
    dc, calls = _harness(dc_factory, monkeypatch, settings={'preload_data': False, 'preload_extra_months': 5})
    assert resolve_preload_options(dc.context) == (False, 5)
