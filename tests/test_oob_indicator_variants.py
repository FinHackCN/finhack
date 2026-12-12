# -*- coding: utf-8 -*-
"""引擎回归测试（2026-12-12，走查 B51 / B50 之后）：同一个函数的多个参数化指标必须各自算、各自落盘。

背景：indicatorEngine 把「同一层里同一个函数」的指标并成一组，computeIndicator 对每组只按组内第一个
指标的参数调一次函数，再把输出列改名成第一个指标——于是 RSI_14_0 / VAR_5_0 / VAR_15_0 / VAR_30_0 /
STDDEV_5_0 … 这些带周期参数的指标一个都落不了盘（生产项目的因子库里带参数指标 0 个；woldy 清单
325 条只有 144 条有产出）。引擎按指标名传参的约定：<函数>_<参数…>_<shift>，最后一段是 shift 位。

这里守四件事：
  1. 分组：同一函数、参数不同的指标不在同一组；参数相同只是 shift 不同的仍在同一组（只算一次）；
  2. 实算：每个参数化指标都作为一列落盘，值与「直接调 TA-Lib、同样的参数」逐值一致，不同参数结果不同；
  3. shift 变体：RSI_14_0 / RSI_14_1 / RSI_14_2 都落盘，RSI_14_1 = RSI_14_0 按标的向后移 1 天；
  4. 回归：单变体组、多输出组（BBANDS / STOCH / MACD / AROON）落盘的列名与值不变。

零网络、不碰生产配置：runtime 用 conftest 的桩；行情是合成面板；指标目录与清单目录指到模板；
加载与落盘换成记录桩（不读写因子库）；进程池换成同步执行（断言在当前进程可见）。
"""
import concurrent.futures
import os

import numpy as np
import pandas as pd
import pytest
import talib as ta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')
IND = os.path.join(TEMPLATE, 'indicators')
LST = os.path.join(TEMPLATE, 'data', 'config', 'factorlist', 'indicatorlist')
CODES = ['000001.SZ', '600000.SH']

import finhack  # noqa: E402 —— 防呆：被测的 finhack 必须是本树（源码树被拷到别处 / venv 里是 editable 安装时容易测错对象）
assert os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__))) == ROOT, finhack.__file__
START, END = '20240101', '20241231'
VIRTUAL_BASE = {'open_0', 'high_0', 'low_0', 'close_0', 'volume_0'}


def _panel(codes=CODES, n=700):
    """合成日线面板：索引 (time, code)，列 open/high/low/close/volume/amount。"""
    days = pd.bdate_range(end='2024-06-28', periods=n)
    blocks = []
    for i, code in enumerate(codes):
        rng = np.random.default_rng(20261212 + i)
        close = 10 * (1 + 0.3 * i) + np.cumsum(rng.normal(0, 0.1, n))
        df = pd.DataFrame({'close': close})
        df['open'] = df['close'] * (1 + rng.normal(0, 0.005, n))
        df['high'] = df[['open', 'close']].max(axis=1) * (1 + abs(rng.normal(0, 0.005, n)))
        df['low'] = df[['open', 'close']].min(axis=1) * (1 - abs(rng.normal(0, 0.005, n)))
        df['volume'] = rng.integers(10_000, 1_000_000, n).astype(float)
        df['amount'] = df['volume'] * df['close']
        df['code'] = code
        df['time'] = days
        blocks.append(df)
    panel = pd.concat(blocks).set_index(['time', 'code']).sort_index()
    return panel


class _InlinePool:
    """ProcessPoolExecutor 的同步替身：submit 立即在当前进程执行，异常放进 Future（与原接口一致）。"""

    def __init__(self, max_workers=None):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def submit(self, fn, *a, **k):
        f = concurrent.futures.Future()
        try:
            f.set_result(fn(*a, **k))
        except Exception as e:  # noqa: BLE001
            f.set_exception(e)
        return f


@pytest.fixture
def env(monkeypatch):
    import finhack.factor.default.indicatorEngine as E
    monkeypatch.setattr(E, 'INDICATORS_DIR', IND + '/')
    monkeypatch.setattr(E, 'CONFIG_DIR', os.path.join(TEMPLATE, 'data', 'config') + '/')
    E.indicatorEngine.getIndicatorInfo.cache_clear()
    panel = _panel()
    state = {'saved': {}, 'loads': [], 'windows': [], 'wins': {}, 'current': None}

    def load(**kw):
        state['loads'].append(tuple(kw.get('matrix_list') or []))
        # 像真的因子库加载一样按 [start_date, end_date] 截取：指标预热的窗口长度才是真的（B54）
        t = panel.index.get_level_values('time')
        sd = pd.to_datetime(str(kw.get('start_date') or '19000101')[:8])
        ed = pd.to_datetime(str(kw.get('end_date') or '29991231')[:8])
        state['windows'].append((kw.get('start_date'), kw.get('end_date')))
        # 引擎是「一组指标加载一次输入」：当前正在算的组由 computeIndicator 开头那次 getIndicatorInfo 记下
        state['wins'].setdefault(state['current'], []).append((sd, ed))
        return iter([panel[(t >= sd) & (t <= ed)].copy()])

    def save(df, factor_list, market, freq, **kw):
        for name in factor_list:
            if name in df.columns:
                state['saved'][name] = df[name].copy()
        return df

    orig_info = E.indicatorEngine.getIndicatorInfo

    def info(name, market, freq):
        if name in VIRTUAL_BASE:      # 虚拟基础字段组走 mix_ohlcv（要连数据库），与本测试无关，按「解析不到」跳过
            return False, False, False, [], []
        state['current'] = name
        return orig_info(name, market, freq)

    monkeypatch.setattr(E.factorManager, 'loadFactorsAuto', load)
    monkeypatch.setattr(E.factorManager, 'saveFactors', save)
    monkeypatch.setattr(E.factorManager, 'inspectFactor', lambda *a, **k: {'exists': False})
    monkeypatch.setattr(E, 'ProcessPoolExecutor', _InlinePool)
    monkeypatch.setattr(E.indicatorEngine, 'getIndicatorInfo', staticmethod(info))
    yield E, panel, state
    # 收尾：先把带缓存的原始函数放回去，再清缓存（替换期间没有缓存可用，也不会残留）
    E.indicatorEngine.getIndicatorInfo = orig_info
    orig_info.cache_clear()


def _one_param_set_per_function(group, graph):
    """一组里每个函数只能对应一个参数组合（多输出函数如 BBANDS 的 UPPER/MIDDLE/LOWER 同函数同参数，正常）；
    同函数不同参数（RSI_0 与 RSI_14_0）不能同组——一组只算一次，另一个就没了。"""
    by_func = {}
    for item in group:
        params = '' if graph[item]['is_base_field'] else '_'.join(item.split('_')[1:-1])
        by_func.setdefault(graph[item]['function'], set()).add(params)
    return all(len(v) == 1 for v in by_func.values())


def _run(E, names):
    E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', list(names), process_num=1,
                                            start_date=START, end_date=END, code_list=[])


def _ref(panel, code, window, fn, *args):
    """直接调 TA-Lib：与引擎拿到同一只股票、同一加载窗口 [start, end] 的 close（递归类指标的值取决于窗口起点）。"""
    s = panel.xs(code, level='code')
    m = (s.index >= window[0]) & (s.index <= window[1])
    return pd.Series(np.asarray(fn(s['close'].values.astype(float)[m], *args), dtype=float), index=s.index[m])


def _assert_matches_talib(saved, panel, state, name, fn, *args):
    assert name in saved, '没有落盘 %s（落盘的：%s）' % (name, sorted(saved))
    got = saved[name]
    assert list(got.index.names) == ['time', 'code']
    wins = state['wins'].get(name) or state['wins'].get(name.rsplit('_', 1)[0] + '_0') or state['wins'].get(name.split('_')[0] + '_0')
    assert wins, '没有记录到 %s 的加载窗口' % name
    for code in CODES:
        ref = _ref(panel, code, wins[-1], fn, *args)
        g = got.xs(code, level='code')
        g.index = pd.DatetimeIndex(g.index)
        g = g[g.index.year == 2024]
        r = ref[ref.index.year == 2024]
        assert len(g) > 100 and len(g) == len(r), (name, code, len(g), len(r))
        assert g.notna().all(), '%s %s 有 %d 个空值' % (name, code, int(g.isna().sum()))
        assert np.allclose(g.values, r.values), '%s %s 与 TA-Lib 直调不一致' % (name, code)


class TestParameterVariants:

    def test_grouping_splits_parameter_variants(self, env):
        E, _panel_, _state = env
        names = ['RSI_0', 'RSI_14_0', 'VAR_5_0', 'VAR_15_0', 'VAR_30_0', 'STDDEV_0', 'STDDEV_5_0', 'STDDEV_30_0',
                 'MAX_0', 'MAX_120_0', 'DEMA_14_0', 'T3_14_0', 'EMA_90_0', 'MA_90_0', 'RSI_14_1']
        rel = E.indicatorEngine.getAllIndicatorRelation(names, 'cn_stock', '1d')
        groups = [g for level in rel['parallel_groups'] for g in level]
        graph = rel['dependency_graph']
        seen = []
        for g in groups:
            assert _one_param_set_per_function(g, graph), g
            seen.extend(g)
        for n in names:
            assert seen.count(n) == 1, '%s 出现了 %d 次' % (n, seen.count(n))
        by_group = {frozenset(g) for g in groups}
        assert frozenset({'RSI_0'}) in by_group
        assert frozenset({'RSI_14_0', 'RSI_14_1'}) in by_group, '同参数、只是 shift 不同的指标应该还在同一组'
        for one in ('VAR_5_0', 'VAR_15_0', 'VAR_30_0', 'STDDEV_5_0', 'MAX_120_0'):
            assert frozenset({one}) in by_group, '%s 应该单独成组' % one

    def test_template_woldy_list_never_lumps_variants(self, env):
        """模板 woldy 清单（341 行，带参数指标 44 条）展开后，任何一组里都不能出现同函数的不同参数。"""
        E, _panel_, _state = env
        with open(os.path.join(LST, 'cn_stock', 'x1d', 'woldy'), encoding='utf-8') as f:
            names = [ln.strip() for ln in f if ln.strip()]
        rel = E.indicatorEngine.getAllIndicatorRelation(names, 'cn_stock', '1d')
        graph = rel['dependency_graph']
        parametrized = 0
        for level in rel['parallel_groups']:
            for g in level:
                assert _one_param_set_per_function(g, graph), '同一组里同一个函数出现了多个参数化指标：%s' % (g,)
                parametrized += sum(1 for item in g if len(item.split('_')) > 2 and not graph[item]['is_base_field'])
        assert parametrized >= 40, '带参数指标数不对：%d' % parametrized

    def test_each_variant_is_computed_and_matches_talib(self, env):
        E, panel, state = env
        names = ['RSI_0', 'RSI_14_0', 'VAR_5_0', 'VAR_15_0', 'VAR_30_0', 'STDDEV_0', 'STDDEV_5_0', 'STDDEV_30_0',
                 'MAX_0', 'MAX_120_0', 'DEMA_14_0', 'T3_14_0', 'EMA_90_0', 'MA_90_0', 'TRIMA_14_0', 'WILLR_14_0', 'ATR_14_0']
        _run(E, names)
        for n in names:
            assert n in state['saved'], '%s 没有落盘（落盘的：%s）' % (n, sorted(state['saved']))
        for n, per in (('RSI_0', 90), ('RSI_14_0', 14)):
            _assert_matches_talib(state['saved'], panel, state, n, ta.RSI, per)
        for n, per in (('VAR_5_0', 5), ('VAR_15_0', 15), ('VAR_30_0', 30), ('VAR_0', 90)):
            if n in state['saved']:
                _assert_matches_talib(state['saved'], panel, state, n, ta.VAR, per, 1)
        for n, per in (('STDDEV_5_0', 5), ('STDDEV_30_0', 30), ('STDDEV_0', 90)):
            _assert_matches_talib(state['saved'], panel, state, n, ta.STDDEV, per, 1)
        for n, per in (('MAX_0', 90), ('MAX_120_0', 120)):
            _assert_matches_talib(state['saved'], panel, state, n, ta.MAX, per)
        for n, per in (('EMA_90_0', 90), ('MA_90_0', 90), ('DEMA_14_0', 14), ('T3_14_0', 14), ('TRIMA_14_0', 14)):
            _assert_matches_talib(state['saved'], panel, state, n, getattr(ta, n.split('_')[0]), per)
        assert not np.allclose(state['saved']['RSI_0'].values, state['saved']['RSI_14_0'].values)
        assert len({tuple(np.round(state['saved'][k].values[:40], 10)) for k in ('VAR_5_0', 'VAR_15_0', 'VAR_30_0')}) == 3
        assert not np.allclose(state['saved']['MAX_0'].values, state['saved']['MAX_120_0'].values)

    def test_shift_variants_share_one_computation(self, env):
        E, panel, state = env
        _run(E, ['RSI_0', 'RSI_14_0', 'RSI_14_1', 'RSI_14_2'])
        for n in ('RSI_14_0', 'RSI_14_1', 'RSI_14_2'):
            assert n in state['saved'], '%s 没有落盘（落盘的：%s）' % (n, sorted(state['saved']))
        for code in CODES:
            s_ = panel.xs(code, level='code')
            full = pd.Series(np.asarray(ta.RSI(s_['close'].values.astype(float), 14), dtype=float), index=s_.index)
            for name, k in (('RSI_14_1', 1), ('RSI_14_2', 2)):
                ref = full.shift(k)
                ref = ref[ref.index.year == 2024]
                got = state['saved'][name].xs(code, level='code')
                got.index = pd.DatetimeIndex(got.index)
                got = got[got.index.year == 2024]
                assert len(got) == len(ref) and got.notna().all(), (name, code)
                # shift 是在「上一年预热数据 + 本年」整段上做的，再按年份过滤：年初第一行有值（来自上一年最后一个交易日）
                assert np.allclose(got.values, ref.values), '%s %s 不是 RSI(14) 向后移 %d 天' % (name, code, k)
                assert got.index[0] == pd.Timestamp('2024-01-01')
        # 两组（RSI_14_*、RSI_0）各加载一次输入：同组只算一次
        assert len(state['loads']) == 2, state['loads']
        _assert_matches_talib(state['saved'], panel, state, 'RSI_14_0', ta.RSI, 14)


    def test_params_come_from_first_indicator_in_every_range(self, env, monkeypatch):
        """直接把两个不同参数的指标塞进同一组（绕过分组）：每个时间区间都必须按组内第一个指标的参数算。

        修复前：区间循环里的「已存在」检查与结果改名都拿同一个循环变量 indicator，循环结束后它变成组内最后一个
        指标——最后一个区间（日增量就是当年这一段）实际按最后一个指标的参数算了、却挂上第一个指标的名字
        （端到端实测：RSI_0 的当年值等于 RSI(14)）。"""
        E, panel, _state = env
        saved = []
        monkeypatch.setattr(E.factorManager, 'saveFactors',
                            lambda df, factor_list, market, freq, **k: saved.append((tuple(factor_list), df.copy())) or df)
        E.indicatorEngine.computeIndicator('cn_stock', '1d', ['RSI_0', 'RSI_14_0'], process_num=1,
                                           start_date='20230101', end_date='20241231', code_list=[])
        years = sorted({int(y) for _, df in saved for y in set(df.index.get_level_values('time').year)})
        assert years == [2023, 2024], years
        wins = _state['wins']['RSI_0']
        assert len(wins) == len(saved) == 2
        for (factors, df), win in zip(saved, wins):
            assert factors == ('RSI_0', 'RSI_14_0') and 'RSI_0' in df.columns
            for code in CODES:
                ref90 = _ref(panel, code, win, ta.RSI, 90)
                got = df.xs(code, level='code')['RSI_0']
                got.index = pd.DatetimeIndex(got.index)
                r = ref90[ref90.index.isin(got.index)]
                y = sorted(set(got.index.year))
                assert len(r) == len(got) > 100, (code, y)
                assert np.allclose(got.values, r.values), ('RSI_0 在 %s 不是按 90 日算的' % y)


class TestLongWarmup:
    """B54：日线引擎按年切区间、只提前一年加载（约 244 根），多重重叠指标的热身更长——T3(90) 要 534 根（整年是空），
    TEMA / ADXR / TRIX 要 267~268 根（每年开头约 25 根是空）。现在按指标声明的 lookback 再往前加载。"""

    def test_extend_start_by_declared_lookback(self, env):
        E, _panel_, _state = env
        ext = E.indicatorEngine.extendStartForLookback
        # 540 根：540×1.6+15=879 天 > 一年，再提前 879-366=513 天
        assert ext('20230101', 540, '1d') == (pd.Timestamp('2023-01-01') - pd.Timedelta(days=513)).strftime('%Y%m%d')
        # 270 根：447 天，再提前 81 天
        assert ext('20230101', 270, '1d') == (pd.Timestamp('2023-01-01') - pd.Timedelta(days=81)).strftime('%Y%m%d')
        # 不超过一年的保持原样；其它频率不做；声明读不出来的不影响
        assert ext('20230101', 90, '1d') == '20230101'
        assert ext('20230101', 200, '1d') == '20230101', '200 根 = 335 天，不超过一年，保持原样'
        assert ext('20230101', 225, '1d') == (pd.Timestamp('2023-01-01') - pd.Timedelta(days=9)).strftime('%Y%m%d')
        for f in ('1m', '5m', '1h', '1w', '1s'):
            assert ext('20230101', 540, f) == '20230101', f

    def test_declared_lookback_of_template_functions(self, env):
        E, _panel_, _state = env
        import importlib.util
        spec = importlib.util.spec_from_file_location('ts_talib_lb', os.path.join(IND, '_common', 'x1d', 'ts_talib.py'))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        dl = E.indicatorEngine._declaredLookback
        assert dl(mod.T3, 'T3_14_0') == 112 and dl(mod.T3, 'T3_0') == 720, 'T3 是六重 EMA 级联：【B58】起按 8×周期预热（原 6×(周期-1) 的残差 1.6e-3）'
        assert dl(mod.BOP, 'BOP_0') is None                                          # 没有声明（不用预热）
        assert dl(lambda df, p: df, 'X_0') is None                                   # 普通函数
        assert dl(mod.T3, 'T3_abc_0') == 720                                        # 周期不像数字 → 模板按默认周期 90 求预热
        # 【B58】递归类指标改按「周期 × 倍数」声明（T3 8×、TEMA 7×、EMA 4×），倍数的依据见 tests/test_oob_recursive_warmup.py
        assert dl(mod.MAXINDEX, 'MAXINDEX_120_0') == 120                             # 索引类按真实热身声明（不额外预热）

    def test_long_warmup_indicators_are_not_blank(self, env):
        E, panel, state = env
        names = ['T3_0', 'TEMA_0', 'ADXR_0', 'TRIX_0', 'T3_14_0']
        _run(E, names)
        for n in names:
            assert n in state['saved'], '%s 没有落盘（落盘的：%s）' % (n, sorted(state['saved']))
            for code in CODES:
                g = state['saved'][n].xs(code, level='code')
                g.index = pd.DatetimeIndex(g.index)
                g = g[g.index.year == 2024]
                assert len(g) > 100 and g.notna().all(), '%s %s 有 %d 个空值（共 %d 行）' % (n, code, int(g.isna().sum()), len(g))
        # T3(90) 的值与「整段面板直调」一致（修复前整年是空，根本比不了）
        for code in CODES:
            s_ = panel.xs(code, level='code')
            ref = pd.Series(np.asarray(ta.T3(s_['close'].values.astype(float), 90)), index=s_.index)
            got = state['saved']['T3_0'].xs(code, level='code')
            got.index = pd.DatetimeIndex(got.index)
            got = got[got.index.year == 2024]
            r = ref[ref.index.year == 2024]
            assert np.allclose(got.values, r.values, rtol=1e-4, atol=1e-6), code
        # T3 的加载窗口被提前到两年多以前；只提前一年的话 2024 年初之前只有 ~310 根，不够 534 根
        wins = [w for w, ld in zip(state['windows'], state['loads']) if ld == ('close',)]
        assert any(w[0] < '20211001' for w in wins), wins


class TestUnchangedBehaviour:
    """回归：组里每个函数只有一个变体时，落盘的列名与值和原来一样。"""

    def test_multi_output_and_single_output_groups(self, env):
        E, panel, state = env
        names = ['UPPER_0', 'MIDDLE_0', 'LOWER_0', 'SLOWK_0', 'SLOWD_0', 'AROONDOWN_0', 'ARRONUP_0',
                 'MACD_0', 'MACDSIGNAL_0', 'MACDHIST_0', 'RSI_0', 'MINIDX_0', 'MAXIDX_0', 'WILLR_0']
        _run(E, names)
        assert sorted(state['saved']) == sorted(names)
        # 直调用「与引擎相同的加载窗口」截取后的输入：递归类指标（MACD / RSI）与「窗口内位置下标」类（MINIDX）的值取决于窗口起点
        plan = [
            ('LOWER_0', {'UPPER_0': 0, 'MIDDLE_0': 1, 'LOWER_0': 2}, lambda x: ta.BBANDS(x['close'].values, 90, 2, 2, 0)),
            ('SLOWD_0', {'SLOWK_0': 0, 'SLOWD_0': 1}, lambda x: ta.STOCH(x['high'].values, x['low'].values, x['close'].values)),   # type: ignore[misc]
            ('AROONDOWN_0', {'AROONDOWN_0': 0, 'ARRONUP_0': 1}, lambda x: ta.AROON(x['high'].values, x['low'].values, 90)),
            ('MACDHIST_0', {'MACD_0': 0, 'MACDSIGNAL_0': 1, 'MACDHIST_0': 2}, lambda x: ta.MACD(x['close'].values, 12, 26, 9)),   # 代表指标是组里字典序第一个
            ('RSI_0', {'RSI_0': 0}, lambda x: (ta.RSI(x['close'].values, 90),)),
            ('MAXIDX_0', {'MINIDX_0': 0, 'MAXIDX_0': 1}, lambda x: ta.MINMAXINDEX(x['close'].values, 90)),
            ('WILLR_0', {'WILLR_0': 0}, lambda x: (ta.WILLR(x['high'].values, x['low'].values, x['close'].values, 90),)),
        ]
        for code in CODES:
            s = panel.xs(code, level='code')
            for rep, cols, call in plan:
                # 组的代表指标 = 组里字典序第一个；窗口按它记。保险起见同组任一指标名记到的窗口都认
                w = next(state['wins'][k][-1] for k in [rep] + list(cols) if k in state['wins'])
                x = s[(s.index >= w[0]) & (s.index <= w[1])]
                outs = call(x)
                y2024 = x.index.year == 2024
                for name, j in cols.items():
                    g = state['saved'][name].xs(code, level='code')
                    g.index = pd.DatetimeIndex(g.index)
                    g = g[g.index.year == 2024]
                    r = np.asarray(outs[j], dtype=float)[y2024]
                    assert len(g) == len(r) > 100, (name, len(g), len(r))
                    assert g.notna().all(), '%s %s 有空值' % (name, code)
                    assert np.allclose(g.values, r), '%s %s 与 TA-Lib 直调不一致' % (name, code)

    def test_result_columns_are_exactly_the_indicators(self, env):
        """落盘给 saveFactors 的表里，除输入列外只有本组指标名对应的列——不残留原始输出列（裸名 RSI / UPPER）、不多出别的列。"""
        E, _panel_, state = env
        cols_seen = []
        import finhack.factor.default.indicatorEngine as E2
        real_save = E2.factorManager.saveFactors

        def spy(df, factor_list, market, freq, **kw):
            cols_seen.append((tuple(factor_list), [c for c in df.columns if c != 'code']))
            return real_save(df, factor_list, market, freq, **kw)

        E2.factorManager.saveFactors = spy
        try:
            _run(E, ['RSI_0', 'RSI_14_0', 'RSI_14_1', 'UPPER_0', 'MIDDLE_0', 'LOWER_0'])
        finally:
            E2.factorManager.saveFactors = real_save
        assert cols_seen, '没有落盘'
        inputs = {'open', 'high', 'low', 'close', 'volume', 'amount'}
        for factors, cols in cols_seen:
            extra = [c for c in cols if c not in factors and c not in inputs]
            assert extra == [], '落盘的表里多出了不该有的列（如原始输出列）：%s；本组指标 %s' % (extra, factors)
            assert all(f in cols for f in factors), (factors, cols)
