# -*- coding: utf-8 -*-
"""全面测试 finhack-m6 第三轮（2026-12-21）：整份全量在采集器用例处「卡住」的根因与对赌。

现象：全量 pytest 在安静机器上单独跑，也停在 tests/test_v19_data_safety.py::TestCollectorGaps（跑完 2281 例、0 失败之后），
进程 CPU 100%+、124 个线程，几分钟不动。faulthandler 栈：主线程在 SQLite 取连接处等待；其余 85 条线程全是
DataInterface 的缓存清理守护线程，都在 cleanup_expired 里空转。

根因（两件事叠加）：
① DataInterface 每个实例起一条 `while True: time.sleep(60); 清理五个缓存` 的守护线程，没有任何停止手段——
   一场全量测试泄漏 80 多条；
② 采集器用例的夹具把全局 time.sleep 打桩成空操作（monkeypatch.setattr(ap.time, 'sleep', …)，ap.time 就是 time 模块）。
   打桩期间醒来的清理线程 sleep 全成空操作，集体变成死循环抢 CPU；用例越慢、醒来的越多，正反馈到像卡死。
   单独跑该文件时只泄漏三四条线程，所以 9 秒就过。

修复：清理线程改用 Event.wait 计时、并由 shutdown() 置位（可停 + 不依赖 time.sleep）；
测试里的全局打桩换成只替换 sleep 的 time 替身（conftest.TimeProxy）。
"""
import threading
import time

import pytest
from conftest import TimeProxy

from finhack.library.data import DataInterface


@pytest.fixture
def itf(tmp_path):
    interface = DataInterface(project_path=str(tmp_path), cache_config={'cleanup_interval': 0.05})
    yield interface
    interface.shutdown()


def test_cleanup_thread_stops_on_shutdown(itf):
    """shutdown() 之后缓存清理线程必须退出（修前：拿不到线程、也停不掉）。"""
    thread = itf._cleanup_thread
    assert thread.is_alive()
    itf.shutdown()
    thread.join(timeout=5)
    assert not thread.is_alive()


def test_cleanup_thread_does_not_spin_when_time_sleep_is_neutered(itf, monkeypatch):
    """全局 time.sleep 被打成空操作时，清理线程不得空转。

    清理间隔 50ms：正常节奏 0.3 秒内 cleanup_expired 只有几次；修前 time.sleep 成了空操作，同一时间窗里被调用成千上万次。
    """
    calls = []
    orig = itf.reference_cache.cleanup_expired
    monkeypatch.setattr(itf.reference_cache, 'cleanup_expired', lambda: (calls.append(1), orig())[1])
    real_sleep = time.sleep
    monkeypatch.setattr(time, 'sleep', lambda s: None)          # 正是采集器夹具的那种打桩
    threading.Event().wait(0.3)                                  # 用 Event 计时，不受打桩影响
    assert time.sleep is not real_sleep                          # 前提：打桩确实生效着
    assert len(calls) < 100, f'清理线程在空转：0.3 秒内 cleanup_expired 被调用 {len(calls)} 次'


def test_time_proxy_only_replaces_sleep():
    """替身：sleep 可记录 / 可转发，其余属性原样可用；全局 time.sleep 没被动。"""
    real_sleep = time.sleep
    seen = []
    proxy = TimeProxy(sleep=seen.append)
    assert proxy.sleep(5) is None and proxy.calls == [5] and seen == [5]
    assert proxy.time() <= time.time() + 1
    assert proxy.strftime('%Y') == time.strftime('%Y')
    assert time.sleep is real_sleep


def test_collector_no_sleep_reaches_every_submodule_that_imports_time(monkeypatch):
    """patch_tushare_collector_no_sleep 换掉的是采集器包里「每一个」自己 import time 的子模块（清单按包实际内容扫）。

    【2026-12-24 合并时补】原来写死的 10 个漏了 hstock / ustock / fx 等 7 个：用例一旦走到它们就会真等重试（只慢不红）。
    """
    import importlib
    import pkgutil
    from conftest import patch_tushare_collector_no_sleep
    import finhack.collector.tushare as pkg
    import finhack.library.db as db_mod
    import finhack.library.monitor as mon
    real_sleep = time.sleep
    patch_tushare_collector_no_sleep(monkeypatch)
    mods = [db_mod, mon]
    for m in pkgutil.iter_modules(pkg.__path__):
        try:
            mods.append(importlib.import_module(f'{pkg.__name__}.{m.name}'))
        except Exception:                       # 可选依赖缺失的子模块：夹具同样跳过
            continue
    holders = [m for m in mods if 'time' in vars(m)]
    missed = [m.__name__ for m in holders if not isinstance(vars(m)['time'], TimeProxy)]
    assert len(holders) >= 10 and missed == [], missed       # 一个都没扫到也算红
    assert time.sleep is real_sleep                          # 全局 time.sleep 没动


def test_global_time_sleep_is_intact_right_now():
    """整份测试跑到这里时，全局 time.sleep 必须还是原函数（别的夹具打桩过了头就会在这里露馅）。"""
    assert time.sleep.__module__ == 'time'               # 被换成 lambda 时 __module__ 会是那个测试模块


# ---------------------------------------------------------------------------
# B4 / B5（用户裁决「按建议」落地）
#   B4：因子表同码同日重复时，整表版与逐标的版结果必须一致——规格：保留文件中靠后的一条
#       （与仓内 drop_duplicates(keep='last') 的约定一致；不去重 1900 万行，那会让每次回测启动多花十几秒）
#   B5：预加载配置收紧——整数值的浮点写法也认；命令行空值 / None 不覆盖配置文件；月数加上限
# ---------------------------------------------------------------------------
import numpy as np
import pandas as pd

_ADJ_DAYS = pd.bdate_range('2024-01-02', periods=60)


def _dup_factors(keep=None):
    """40 只 × 60 个交易日；每只在自己第 5~54 天中的某一天多一行「因子 = 9.0」的重复行（同码同日、靠后）。"""
    codes = [f'{600000 + i}.SH' for i in range(40)]
    rows = []
    for i, c in enumerate(codes):
        for j, d in enumerate(_ADJ_DAYS):
            rows.append((c, int(d.strftime('%Y%m%d')), round(1.0 + 0.001 * i + 0.01 * j, 6)))
        k = (7 * i) % 50 + 5
        rows.append((c, int(_ADJ_DAYS[k].strftime('%Y%m%d')), 9.0))
    adj = pd.DataFrame(rows, columns=['code', 'date', 'adj_factor'])
    return adj if keep is None else adj.drop_duplicates(subset=['code', 'date'], keep=keep)


def _adjust_both(adj):
    from finhack.library.data import DataInterface
    itf = DataInterface.__new__(DataInterface)
    idx = pd.MultiIndex.from_product([_ADJ_DAYS, [f'{600000 + i}.SH' for i in range(40)]], names=['time', 'code'])
    close = pd.Series(np.linspace(10.0, 50.0, len(idx)), index=idx)
    df = pd.DataFrame({'open': close, 'high': close + 1, 'low': close - 1, 'close': close, 'volume': 1000.0})
    fallbacks = []
    orig_slow = DataInterface._apply_adjustment
    itf._apply_adjustment = (lambda self, x, m, a: (fallbacks.append(1), orig_slow(self, x, m, a))[1]).__get__(itf, DataInterface)
    itf.get_adj_factors = lambda market=None, codes=None, start_date=None, end_date=None, use_cache=True: adj.copy()
    out = {}
    for adj_type in ('front', 'back'):
        out[('slow', adj_type)] = itf._apply_adjustment(df, 'cn_stock', adj_type)
        fallbacks.clear()
        out[('fast', adj_type)] = itf._apply_adjustment_fast(df, 'cn_stock', adj_type)
        assert fallbacks == []
    return out


@pytest.mark.parametrize('adj_type', ['front', 'back'])
def test_adjust_fast_and_slow_agree_on_duplicate_factor_dates(adj_type):
    """同码同日重复：整表版 == 逐标的版 == 「保留靠后一条」的去重表（修前逐标的版用不稳定排序，取到哪一条看数据）。"""
    got = _adjust_both(_dup_factors())
    last = _adjust_both(_dup_factors(keep='last'))
    first = _adjust_both(_dup_factors(keep='first'))
    pd.testing.assert_frame_equal(got[('fast', adj_type)], got[('slow', adj_type)], check_exact=True)
    pd.testing.assert_frame_equal(got[('slow', adj_type)], last[('slow', adj_type)], check_exact=True)
    assert not got[('fast', adj_type)]['close'].equals(first[('fast', adj_type)]['close'])   # 规格确实生效，上面不是空转


@pytest.mark.parametrize('value, expected', [
    (None, 1), (0, 0), ('0', 0), (3, 3), ('3', 3),
    (3.0, 3), ('3.0', 3), (' 3.0 ', 3), ('1e1', 10),                 # 整数值的浮点写法也认
    (2.9, 1), ('2.9', 1), ('abc', 1), (-1, 1), ('-3', 1),            # 非整 / 认不出 / 负数 → 默认
    (36, 36), ('48', 36), (999, 36), ('1_000', 36), (10 ** 9, 36),   # 上限 36 个月
])
def test_preload_extra_months_parsing(value, expected):
    from finhack.trader.backtest.core.data_center import resolve_preload_options
    assert resolve_preload_options({'settings': {'preload_extra_months': value}}) == (True, expected)


@pytest.mark.parametrize('cmdline, config, expected', [
    ({'preload_extra_months': '2'}, {'preload_extra_months': '5'}, {'preload_extra_months': '2'}),   # 命令行赢
    ({'preload_extra_months': ''}, {'preload_extra_months': '5'}, {'preload_extra_months': '5'}),   # 空值 = 没给
    ({'preload_extra_months': None}, {'preload_extra_months': '5'}, {'preload_extra_months': '5'}), # None = 没给
    ({'preload_data': ''}, {'preload_data': 'true'}, {'preload_data': ''}),                         # 开关的空值仍是「关」，原语义不变
    ({}, {'preload_data': 'false'}, {'preload_data': 'false'}),
])
def test_collect_preload_settings_empty_is_not_given(cmdline, config, expected):
    from finhack.trader.backtest.core.data_center import collect_preload_settings
    assert collect_preload_settings(cmdline, config) == expected


def test_settings_none_falls_back_to_data_config():
    """settings 里有这个键但值是 None：当作没配，落到 data_config。"""
    from finhack.trader.backtest.core.data_center import resolve_preload_options
    ctx = {'settings': {'preload_extra_months': None}, 'data_config': {'preload_extra_months': 9}}
    assert resolve_preload_options(ctx) == (True, 9)
