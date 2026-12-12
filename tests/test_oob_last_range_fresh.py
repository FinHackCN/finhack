# -*- coding: utf-8 -*-
"""引擎回归测试（2026-12-12，走查 B59）：最后一个时间区间「库里的 pkl 已不旧于输入字段」时才跳过；强制重算开关。

背景：指标引擎与 alpha 引擎都是「非最后区间：已存在就跳过；最后一个区间：不管存不存在都重算」。
日更场景这没问题（最后一个区间可能来了新数据），但同一个项目当天再跑一次，时间全花在最后区间的
重算上（实测纯公式清单第二次运行 60 多秒）；非交易日（行情没有新 bar）的日更任务也要把当年整批重写一遍。

这里守五件事：
  1. factorManager.factorFilesUpToDate 的判定：有输入没产出不算最新；产出落后于输入不算最新；
     缺输入的标的不计入；{名}.pkl / {名}_0.pkl 两种文件名都认；给了 code_list 按它抽；任何读不出都不算最新；
  2. 指标引擎：最后区间已不旧于输入 → 不加载、不落盘；输入多了一天 → 照常重算；
  3. alpha 引擎：同上；
  4. 按需计算（computeIndicator(save=False)）永不跳过；
  5. FINHACK_FACTOR_FORCE=1：两个引擎、两类区间的跳过全部关闭。

零网络、不碰生产配置：runtime 用 conftest 的桩；因子库、指标模块都是临时目录；加载与落盘换成记录桩。
"""
import os

import numpy as np
import pandas as pd
import pytest

CODES = ['000001.SZ', '600000.SH']
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

import finhack  # noqa: E402 —— 防呆：被测的 finhack 必须是本树
assert os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__))) == ROOT, finhack.__file__


def _idx(end, n=60):
    return pd.bdate_range(end=end, periods=n)


def _put(root, year, code, name, last_day, n=60, suffix=''):
    d = root / 'factors' / 'matrix' / 'cn_stock' / '1d' / str(year) / code
    d.mkdir(parents=True, exist_ok=True)
    pd.Series(np.linspace(10, 11, n), index=_idx(last_day, n), name=name).to_pickle(d / f'{name}{suffix}.pkl')


def _panel(end='2024-03-29', n=80):
    days = pd.bdate_range(end=end, periods=n)
    idx = pd.MultiIndex.from_product([days, CODES], names=['time', 'code'])
    return pd.DataFrame({'close': np.linspace(10, 12, len(idx))}, index=idx)


@pytest.fixture
def lib(monkeypatch, tmp_path):
    import finhack.factor.default.factorManager as F
    monkeypatch.setattr(F, 'DATA_DIR', str(tmp_path))
    return F, tmp_path


class TestFactorFilesUpToDate:
    def test_empty_library_is_not_up_to_date(self, lib):
        F, _ = lib
        assert F.factorManager.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '20240101', '20240331') is False

    def test_fresh_when_outputs_reach_the_inputs_last_day(self, lib):
        F, root = lib
        for c in CODES:
            _put(root, 2024, c, 'close', '2024-03-28')
            _put(root, 2024, c, 'high', '2024-03-29')
            _put(root, 2024, c, 'RSI_0', '2024-03-29')
        assert F.factorManager.factorFilesUpToDate(['RSI_0'], ['close', 'high'], 'cn_stock', '1d', '20240101', '20240331') is True

    def test_output_behind_input_is_not_up_to_date(self, lib):
        """每天第一次运行：输入到了 03-29，库里的指标还停在 03-28 → 照常重算。"""
        F, root = lib
        for c in CODES:
            _put(root, 2024, c, 'close', '2024-03-29')
            _put(root, 2024, c, 'RSI_0', '2024-03-28')
        assert F.factorManager.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '20240101', '20240331') is False

    def test_code_with_inputs_but_without_output_is_not_up_to_date(self, lib):
        """上次有一只标的没算出来：不算「已最新」，要补。"""
        F, root = lib
        _put(root, 2024, CODES[0], 'close', '2024-03-29')
        _put(root, 2024, CODES[0], 'RSI_0', '2024-03-29')
        _put(root, 2024, CODES[1], 'close', '2024-03-29')
        assert F.factorManager.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '20240101', '20240331') is False

    def test_code_missing_inputs_is_ignored(self, lib):
        """缺输入字段的标的本来就算不出（如退市早、没有 high），不影响「已最新」的判断。"""
        F, root = lib
        _put(root, 2024, CODES[0], 'close', '2024-03-29')
        _put(root, 2024, CODES[0], 'high', '2024-03-29')
        _put(root, 2024, CODES[0], 'RSI_0', '2024-03-29')
        _put(root, 2024, CODES[1], 'close', '2024-03-29')          # 没有 high，也没有 RSI_0
        assert F.factorManager.factorFilesUpToDate(['RSI_0'], ['close', 'high'], 'cn_stock', '1d', '20240101', '20240331') is True

    def test_zero_suffix_files_are_recognised_for_both_sides(self, lib):
        """基础字段的旧文件名 {字段}_0.pkl、指标的 {名}_0.pkl 都认。"""
        F, root = lib
        for c in CODES:
            _put(root, 2024, c, 'close', '2024-03-29', suffix='_0')
            _put(root, 2024, c, 'RSI_0', '2024-03-29', suffix='_0')
        assert F.factorManager.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '20240101', '20240331') is True

    def test_no_names_no_fields_or_bad_dates(self, lib):
        F, root = lib
        _put(root, 2024, CODES[0], 'close', '2024-03-29')
        _put(root, 2024, CODES[0], 'RSI_0', '2024-03-29')
        fm = F.factorManager
        assert fm.factorFilesUpToDate(['RSI_0'], [], 'cn_stock', '1d', '20240101', '20240331') is False
        assert fm.factorFilesUpToDate([], ['close'], 'cn_stock', '1d', '20240101', '20240331') is False
        assert fm.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '2024-01-01', '20240331') is False
        assert fm.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '20240101', 'now') is False

    def test_year_without_directory_is_not_up_to_date(self, lib):
        F, root = lib
        _put(root, 2024, CODES[0], 'close', '2024-03-29')
        _put(root, 2024, CODES[0], 'RSI_0', '2024-03-29')
        assert F.factorManager.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '20240101', '20250331') is False

    def test_code_list_decides_which_codes_are_sampled(self, lib):
        """给了 code_list 就按它抽：000001 是最新的、600000 落后——只看排序第一只会误判。"""
        F, root = lib
        _put(root, 2024, CODES[0], 'close', '2024-03-29')
        _put(root, 2024, CODES[0], 'RSI_0', '2024-03-29')
        _put(root, 2024, CODES[1], 'close', '2024-03-29')
        _put(root, 2024, CODES[1], 'RSI_0', '2024-03-28')
        fm = F.factorManager
        assert fm.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '20240101', '20240331', sample=1) is True
        assert fm.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '20240101', '20240331',
                                      sample=1, code_list=[CODES[1]]) is False

    def test_unreadable_pkl_is_not_up_to_date(self, lib):
        F, root = lib
        d = root / 'factors' / 'matrix' / 'cn_stock' / '1d' / '2024' / CODES[0]
        d.mkdir(parents=True)
        (d / 'close.pkl').write_bytes(b'not a pickle')
        (d / 'RSI_0.pkl').write_bytes(b'not a pickle either')
        assert F.factorManager.factorFilesUpToDate(['RSI_0'], ['close'], 'cn_stock', '1d', '20240101', '20240331') is False


@pytest.fixture
def ind_env(monkeypatch, tmp_path):
    import finhack.factor.default.indicatorEngine as E
    import finhack.factor.default.factorManager as F
    monkeypatch.setattr(F, 'DATA_DIR', str(tmp_path))
    ind = tmp_path / 'indicators' / '_common' / 'x1d'
    ind.mkdir(parents=True)
    (ind / 'ts_demo.py').write_text(
        "import pandas as pd\n\n\ndef DEMO(df, p):\n    df['DEMO'] = df['close'].rolling(3).mean()\n    return df\n",
        encoding='utf-8')
    monkeypatch.setattr(E, 'INDICATORS_DIR', str(tmp_path / 'indicators') + '/')
    panel = _panel()
    state = {'loads': 0, 'saved': {}}

    def load(*a, **k):
        state['loads'] += 1
        return iter([panel.copy()])

    def save(df, names, market, freq, **k):
        for n in names:
            state['saved'][n] = df[n].copy()
        return df

    monkeypatch.setattr(E.indicatorEngine, '_load_inputs', staticmethod(load))
    monkeypatch.setattr(E.factorManager, 'saveFactors', staticmethod(save))
    return E, tmp_path, state


def _persist_inputs(root, last_day='2024-03-29'):
    for c in CODES:
        _put(root, 2024, c, 'close', last_day, n=80)


def _persist_outputs(root, series):
    for c in CODES:
        s = series.xs(c, level='code')
        d = root / 'factors' / 'matrix' / 'cn_stock' / '1d' / '2024' / c
        d.mkdir(parents=True, exist_ok=True)
        s.name = 'DEMO_14_0'
        s.to_pickle(d / 'DEMO_14_0.pkl')


class TestIndicatorLastRange:
    def _run(self, E, save=True, start_date='20240101'):
        return E.indicatorEngine.computeIndicator('cn_stock', '1d', ['DEMO_14_0'], 1, start_date, '20241231', CODES, save)

    def test_second_run_skips_when_outputs_are_not_older_than_inputs(self, ind_env):
        E, root, state = ind_env
        self._run(E)
        assert state['loads'] == 1 and 'DEMO_14_0' in state['saved']
        _persist_inputs(root, '2024-03-29')
        _persist_outputs(root, state['saved']['DEMO_14_0'])
        self._run(E)
        assert state['loads'] == 1, '已不旧于输入字段：不该再加载'

    def test_recomputes_when_inputs_are_newer(self, ind_env):
        E, root, state = ind_env
        self._run(E)
        _persist_inputs(root, '2024-04-01')                 # 行情多了一天
        _persist_outputs(root, state['saved']['DEMO_14_0'])
        self._run(E)
        assert state['loads'] == 2

    def test_ondemand_never_skips(self, ind_env):
        E, root, state = ind_env
        self._run(E)
        _persist_inputs(root, '2024-03-29')
        _persist_outputs(root, state['saved']['DEMO_14_0'])
        out = self._run(E, save=False)
        assert state['loads'] == 2 and out is not None and 'DEMO_14_0' in out.columns

    def test_force_recomputes_even_when_fresh(self, ind_env, monkeypatch):
        E, root, state = ind_env
        self._run(E)
        _persist_inputs(root, '2024-03-29')
        _persist_outputs(root, state['saved']['DEMO_14_0'])
        monkeypatch.setenv('FINHACK_FACTOR_FORCE', '1')
        self._run(E)
        assert state['loads'] == 2

    def test_force_also_recomputes_earlier_ranges_that_exist(self, ind_env, monkeypatch):
        """非最后区间原来的「已存在就跳过」也受开关控制：改了算法后不删文件也能全量重算。"""
        E, root, state = ind_env
        import finhack.factor.default.factorManager as F
        monkeypatch.setattr(F.factorManager, 'inspectFactor', staticmethod(lambda *a, **k: {'exists': True}))
        self._run(E, start_date='20230101')                 # 2023 已存在、2024 是最后区间：两个都不算
        assert state['loads'] == 1
        monkeypatch.setenv('FINHACK_FACTOR_FORCE', '1')
        self._run(E, start_date='20230101')
        assert state['loads'] == 3, '两个区间都要算'


@pytest.fixture
def alpha_env(monkeypatch, tmp_path):
    import finhack.factor.default.alphaEngine as A
    import finhack.factor.default.factorManager as F
    monkeypatch.setattr(F, 'DATA_DIR', str(tmp_path))
    state = {'loads': 0, 'proc': 0}

    def load(**kw):
        state['loads'] += 1
        yield pd.DataFrame({'close': [1.0]}, index=pd.MultiIndex.from_arrays(
            [[pd.Timestamp('2024-03-29')], [CODES[0]]], names=['time', 'code']))

    def proc(*a, **k):
        state['proc'] += 1
        return None

    monkeypatch.setattr(F.factorManager, 'loadFactorsAuto', staticmethod(load))
    monkeypatch.setattr(A.alphaEngine, '_process_alpha_df', staticmethod(proc))
    monkeypatch.setattr(F.factorManager, 'inspectFactor', staticmethod(lambda *a, **k: {'exists': True}))
    return A, tmp_path, state


def _run_alpha(A, **kw):
    return A.alphaEngine.computeAlpha({'name': 'demo_001', 'formula': '$close * 2'}, 'cn_stock', '1d',
                                      '20240101', '20241231', CODES, **kw)


class TestAlphaLastRange:
    def test_skips_when_not_older_than_dependencies(self, alpha_env):
        A, root, state = alpha_env
        _persist_inputs(root, '2024-03-29')
        for c in CODES:
            _put(root, 2024, c, 'demo_001', '2024-03-29')
        _run_alpha(A)
        assert state['loads'] == 0, '公式已不旧于依赖字段：不该再加载'

    def test_recomputes_when_dependencies_are_newer(self, alpha_env):
        A, root, state = alpha_env
        _persist_inputs(root, '2024-04-01')
        for c in CODES:
            _put(root, 2024, c, 'demo_001', '2024-03-29')
        _run_alpha(A)
        assert state['loads'] == 1

    def test_missing_output_for_one_code_recomputes(self, alpha_env):
        A, root, state = alpha_env
        _persist_inputs(root, '2024-03-29')
        _put(root, 2024, CODES[0], 'demo_001', '2024-03-29')
        _run_alpha(A)
        assert state['loads'] == 1

    def test_force_recomputes(self, alpha_env, monkeypatch):
        A, root, state = alpha_env
        _persist_inputs(root, '2024-03-29')
        for c in CODES:
            _put(root, 2024, c, 'demo_001', '2024-03-29')
        monkeypatch.setenv('FINHACK_FACTOR_FORCE', 'true')
        _run_alpha(A)
        assert state['loads'] == 1
