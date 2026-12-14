# -*- coding: utf-8 -*-
"""引擎回归测试（2026-12-14，走查 B106）：喂给时序指标的行情带缺失值（NaN / ±inf）时怎么办。

背景：TA-Lib 0.8 起输入里有 NaN 之后，递归类函数不再「之后全 NaN」，而是给出像正常值的常数——
RSI 从缺失那一根起恒为 50、ADX 冻结在最后一个值、STOCHRSI 100 → 0、CMO 恒为 0；EMA / ATR / MFI 仍是之后全 NaN。
不管哪一种，直接喂进去落库的都是坏值，而且 50 这种看不出来。旧版 0.6.x 是之后全 NaN（能看出来，但同样是坏值）。

用户裁决的规则（12-14）：看缺失率——低于 30% 正常入库，高于 30% 告警后拒绝。落地为：
  · 缺失率 = 输出区间内「本指标用到的输入列」任一为 NaN / ±inf 的 bar 占比；
  · ≤ 30%：把缺失的 bar 剔除后再算（等价于那几根没行情），结果照常落库——缺失的那几根不落值；
  · > 30%：记 WARNING（告警）并且不算、不落库（拒绝）；同一组里其它股票照常；
  · 门槛可用环境变量 FINHACK_INDICATOR_NAN_RATE_MAX 改（默认 0.30）；
  · 没有缺失值时行为与原来逐位相同。

零网络、不碰生产配置：runtime 用 conftest 的桩；行情是 3 年合成面板；指标目录指到模板；加载与落盘换成记录桩。
"""
import concurrent.futures
import os

import numpy as np
import pandas as pd
import pytest
import talib as ta
from loguru import logger

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')
IND = os.path.join(TEMPLATE, 'indicators')
CODE_A, CODE_B = '000001.SZ', '600000.SH'
START, END = '20240101', '20241231'
VIRTUAL_BASE = {'open_0', 'high_0', 'low_0', 'close_0', 'volume_0'}
KEY_WARN = '拒绝入库'      # 拒绝时 WARNING 里必须有的关键字
KEY_DROP = '剔除'          # 低缺失率剔除 bar 时 INFO 里必须有的关键字

import finhack  # noqa: E402 —— 防呆：被测的 finhack 必须是本树
assert os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__))) == ROOT, finhack.__file__


def _panel(codes=(CODE_A, CODE_B), n=800):
    """3 年合成日线面板：索引 (time, code)，列 open/high/low/close/volume/amount。"""
    days = pd.bdate_range(end='2024-12-31', periods=n)
    blocks = []
    for i, code in enumerate(codes):
        rng = np.random.default_rng(20261214 + i)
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
    return pd.concat(blocks).set_index(['time', 'code']).sort_index()


class _InlinePool:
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
    state = {'saved': {}, 'calls': [], 'current': None, 'panel': _panel()}
    records = []
    hid = logger.add(lambda m: records.append(m.record), level='INFO')

    def load(**kw):
        t = state['panel'].index.get_level_values('time')
        sd = pd.to_datetime(str(kw.get('start_date') or '19000101')[:8])
        ed = pd.to_datetime(str(kw.get('end_date') or '29991231')[:8])
        return iter([state['panel'][(t >= sd) & (t <= ed)].copy()])

    def save(df, factor_list, market, freq, **kw):
        state['calls'].append(('save', df.copy()))
        for name in factor_list:
            if name in df.columns:
                state['saved'][name] = df[name].copy()
        return df

    orig_info = E.indicatorEngine.getIndicatorInfo

    def info(name, market, freq):
        if name in VIRTUAL_BASE:
            return False, False, False, [], []
        state['current'] = name
        return orig_info(name, market, freq)

    monkeypatch.setattr(E.factorManager, 'loadFactorsAuto', load)
    monkeypatch.setattr(E.factorManager, 'saveFactors', save)
    monkeypatch.setattr(E.factorManager, 'inspectFactor', lambda *a, **k: {'exists': False})
    monkeypatch.setattr(E.factorManager, 'factorFilesUpToDate', staticmethod(lambda *a, **k: False), raising=False)
    monkeypatch.setattr(E, 'ProcessPoolExecutor', _InlinePool)
    monkeypatch.setattr(E.indicatorEngine, 'getIndicatorInfo', staticmethod(info))
    yield E, state, records
    logger.remove(hid)
    E.indicatorEngine.getIndicatorInfo = orig_info
    orig_info.cache_clear()


def _run(E, names):
    E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', list(names), process_num=1,
                                            start_date=START, end_date=END, code_list=[])


def _days_2024(panel, code):
    return panel.xs(code, level='code').loc['2024'].index


def _set_nan(panel, code, days, col='close', value=np.nan):
    p = panel.copy()
    p.loc[(pd.DatetimeIndex(days), code), col] = value
    return p


def _msgs(records, level=None, key=None):
    out = [r for r in records if (level is None or r['level'].name == level) and (key is None or key in r['message'])]
    return out


def _expected(panel, code, fn, cols, period, drop_days=()):
    """参照值：整段面板（去掉缺失 bar）直调 TA-Lib，再截到输出区间。"""
    d = panel.xs(code, level='code')
    d = d[~d.index.isin(pd.DatetimeIndex(list(drop_days)))]
    out = fn(*[d[c].to_numpy(dtype=float) for c in cols], period)
    return pd.Series(np.asarray(out, dtype=float), index=d.index).loc['2024']


class TestLibBehaviour:
    def test_talib_gives_constant_after_nan(self):
        """B106 的前提：0.8.4 下输入带一个 NaN，RSI 从那一根起恒为 50（看着像正常值）。"""
        rng = np.random.default_rng(1)
        close = 10 * np.exp(np.cumsum(rng.normal(0, 0.01, 300)))
        close[150] = np.nan
        out = ta.RSI(close, 14)
        assert np.isnan(out[:14]).all()
        assert (out[150:] == 50).all()


class TestNoMissing:
    def test_clean_data_bitwise_unchanged(self, env):
        """没有缺失值：落库的值 = 整段面板直调 TA-Lib（与修复前一致），日志里没有剔除 / 拒绝。"""
        E, state, records = env
        _run(E, ['RSI_0', 'MFI_0', 'MA_0'])
        for name, fn, cols in (('RSI_0', ta.RSI, ['close']), ('MFI_0', ta.MFI, ['high', 'low', 'close', 'volume']),
                               ('MA_0', ta.MA, ['close'])):
            assert name in state['saved'], '%s 没有落盘（落盘的：%s）' % (name, sorted(state['saved']))
            for code in (CODE_A, CODE_B):
                got = state['saved'][name].xs(code, level='code')
                exp = _expected(state['panel'], code, fn, cols, 90)
                assert got.index.equals(exp.index), code
                # RSI 声明的预热把加载起点推到面板之前，与参照值同起点 → 逐位相同；
                # MFI / MA 的加载起点晚于面板起点，TA-Lib 的滚动求和是递推的，起点不同末位会差 → 只要求相对一致
                gotv, expv = got.to_numpy(dtype=float), exp.to_numpy(dtype=float)
                if name == 'RSI_0':
                    assert np.array_equal(gotv, expv), (name, code)
                else:
                    assert np.allclose(gotv, expv, rtol=1e-9, atol=0), (name, code)
        assert not _msgs(records, key=KEY_DROP) and not _msgs(records, key=KEY_WARN)


class TestLowRate:
    def test_missing_bars_are_dropped_and_rest_is_correct(self, env):
        """缺失率 2%（5 / 261）：剔除后计算——有效日全部有值、与去掉那几天后直调一致、缺失日不落值、不是常数 50。"""
        E, state, records = env
        bad = _days_2024(state['panel'], CODE_A)[40:45]
        state['panel'] = _set_nan(state['panel'], CODE_A, bad)
        _run(E, ['RSI_0'])
        got = state['saved']['RSI_0'].xs(CODE_A, level='code')
        assert not got.index.isin(bad).any(), '缺失的 bar 不该落值'
        exp = _expected(state['panel'], CODE_A, ta.RSI, ['close'], 90, drop_days=bad)
        assert got.index.equals(exp.index) and got.notna().all()
        assert np.allclose(got.to_numpy(), exp.to_numpy(), rtol=1e-12, atol=0)
        assert not (got == 50).all()
        assert _msgs(records, level='INFO', key=KEY_DROP), '剔除时要有 INFO 说明'
        assert not _msgs(records, level='WARNING', key=KEY_WARN)
        # 同一组里没缺失的那只不受影响
        b = state['saved']['RSI_0'].xs(CODE_B, level='code')
        exp_b = _expected(state['panel'], CODE_B, ta.RSI, ['close'], 90)
        assert np.array_equal(b.to_numpy(), exp_b.to_numpy())

    def test_only_referenced_columns_count(self, env):
        """RSI 只用 close：volume 里的 NaN 不算缺失、不剔除；MFI 用到 volume：同样的 NaN 要剔除。"""
        E, state, records = env
        bad = _days_2024(state['panel'], CODE_A)[60:63]
        state['panel'] = _set_nan(state['panel'], CODE_A, bad, col='volume')
        _run(E, ['RSI_0'])
        got = state['saved']['RSI_0'].xs(CODE_A, level='code')
        assert bad.isin(got.index).all() and got.notna().all()      # volume 的缺失与 RSI 无关：那三天照常落值
        assert not _msgs(records, key=KEY_DROP)
        _run(E, ['MFI_0'])
        got = state['saved']['MFI_0'].xs(CODE_A, level='code')
        assert not got.index.isin(bad).any()
        exp = _expected(state['panel'], CODE_A, ta.MFI, ['high', 'low', 'close', 'volume'], 90, drop_days=bad)
        assert got.index.equals(exp.index) and got.notna().all()
        assert np.allclose(got.to_numpy(), exp.to_numpy(), rtol=1e-12, atol=0)

    def test_inf_counts_as_missing(self, env):
        """±inf 与 NaN 同样处理（TA-Lib 把 inf 当 NaN：RSI 同样恒为 50）。"""
        E, state, records = env
        bad = _days_2024(state['panel'], CODE_A)[30:32]
        state['panel'] = _set_nan(state['panel'], CODE_A, bad, value=np.inf)
        _run(E, ['RSI_0'])
        got = state['saved']['RSI_0'].xs(CODE_A, level='code')
        assert not got.index.isin(bad).any() and got.notna().all() and not (got == 50).all()

    def test_missing_before_output_window_does_not_count(self, env):
        """输出区间之前的缺失（预热段）不计入缺失率，也不影响输出区间内的值。"""
        E, state, records = env
        early = state['panel'].xs(CODE_A, level='code').loc['2023'].index[:5]
        state['panel'] = _set_nan(state['panel'], CODE_A, early)
        _run(E, ['RSI_0'])
        got = state['saved']['RSI_0'].xs(CODE_A, level='code')
        exp = _expected(state['panel'], CODE_A, ta.RSI, ['close'], 90, drop_days=early)
        assert got.index.equals(_days_2024(state['panel'], CODE_A)) and got.notna().all()
        assert np.allclose(got.to_numpy(), exp.to_numpy(), rtol=1e-9, atol=0)
        assert not _msgs(records, level='WARNING', key=KEY_WARN)


class TestHighRate:
    def test_over_30_percent_is_rejected_with_warning(self, env):
        """缺失率 40%：这只股票不算、不落库，记 WARNING（告警）；同组另一只照常。"""
        E, state, records = env
        days = _days_2024(state['panel'], CODE_A)
        bad = days[:int(len(days) * 0.4)]
        state['panel'] = _set_nan(state['panel'], CODE_A, bad)
        _run(E, ['RSI_0'])
        saved = state['saved']['RSI_0']
        assert CODE_B in saved.index.get_level_values('code')
        assert CODE_A not in saved.index.get_level_values('code'), '超过 30% 的那只不该落库'
        warns = _msgs(records, level='WARNING', key=KEY_WARN)
        assert warns and any(CODE_A in w['message'] for w in warns)
        # 落库的那只与直调逐位相同
        b = saved.xs(CODE_B, level='code')
        exp_b = _expected(state['panel'], CODE_B, ta.RSI, ['close'], 90)
        assert np.array_equal(b.to_numpy(), exp_b.to_numpy())

    def test_boundary_78_of_262_accepted(self, env):
        """262 个交易日缺 78 个（29.8%）：不超过 30%，正常入库（剔除后有效日全部有值）。"""
        E, state, records = env
        days = _days_2024(state['panel'], CODE_A)
        assert len(days) == 262, len(days)
        state['panel'] = _set_nan(state['panel'], CODE_A, days[:78])
        _run(E, ['RSI_0'])
        got = state['saved']['RSI_0'].xs(CODE_A, level='code')
        assert len(got) == 262 - 78 and got.notna().all()
        assert not _msgs(records, level='WARNING', key=KEY_WARN)

    def test_boundary_79_of_262_rejected(self, env):
        """262 个交易日缺 79 个（30.2%）：超过 30%，告警后拒绝。"""
        E, state, records = env
        days = _days_2024(state['panel'], CODE_A)
        state['panel'] = _set_nan(state['panel'], CODE_A, days[:79])
        _run(E, ['RSI_0'])
        assert CODE_A not in state['saved']['RSI_0'].index.get_level_values('code')
        assert _msgs(records, level='WARNING', key=KEY_WARN)

    def test_env_var_zero_rejects_any_missing(self, env, monkeypatch):
        E, state, records = env
        bad = _days_2024(state['panel'], CODE_A)[:3]
        state['panel'] = _set_nan(state['panel'], CODE_A, bad)
        monkeypatch.setenv('FINHACK_INDICATOR_NAN_RATE_MAX', '0')
        _run(E, ['RSI_0'])
        assert CODE_A not in state['saved']['RSI_0'].index.get_level_values('code')
        assert _msgs(records, level='WARNING', key=KEY_WARN)

    def test_env_var_one_accepts_58_percent(self, env, monkeypatch):
        E, state, records = env
        monkeypatch.setenv('FINHACK_INDICATOR_NAN_RATE_MAX', '1')
        days = _days_2024(state['panel'], CODE_A)
        state['panel'] = _set_nan(state['panel'], CODE_A, days[:150])     # 58%
        _run(E, ['RSI_0'])
        got = state['saved']['RSI_0'].xs(CODE_A, level='code')
        assert len(got) == len(days) - 150 and got.notna().all()
        assert not _msgs(records, level='WARNING', key=KEY_WARN)

    def test_group_summary_line(self, env):
        """一组指标算完要有一行汇总：拒绝了几只（告警）。"""
        E, state, records = env
        days = _days_2024(state['panel'], CODE_A)
        state['panel'] = _set_nan(state['panel'], CODE_A, days[:150])
        _run(E, ['RSI_0'])
        line = [r for r in records if KEY_WARN in r['message'] and 'RSI_0' in r['message'] and '1' in r['message']]
        assert line, [r['message'] for r in records if KEY_WARN in r['message']]


class TestHelper:
    def test_rate_counts_only_window_and_need_columns(self):
        import finhack.factor.default.indicatorEngine as E
        idx = pd.bdate_range('2024-01-02', periods=10).append(pd.bdate_range('2023-12-25', periods=3))
        df = pd.DataFrame({'close': np.arange(13.0), 'volume': np.ones(13)}, index=idx.sort_values()).sort_index()
        df.loc[pd.Timestamp('2023-12-27'), 'close'] = np.nan      # 窗口外
        df.loc[pd.Timestamp('2024-01-02'), 'close'] = np.nan      # 窗口内
        df.loc[pd.Timestamp('2024-01-08'), 'volume'] = np.inf     # 窗口内，只在 volume
        rate, n_bad, n_win = E.indicatorEngine._nanRate(df, ['close'], '20240101', '20241231')
        assert (n_win, n_bad) == (10, 1) and abs(rate - 0.1) < 1e-12
        rate, n_bad, n_win = E.indicatorEngine._nanRate(df, ['close', 'volume'], '20240101', '20241231')
        assert (n_bad, n_win) == (2, 10) and abs(rate - 0.2) < 1e-12
        out = E.indicatorEngine._dropMissing(df, ['close'])
        assert len(out) == 11 and out.index.min() == pd.Timestamp('2023-12-25')
        assert not out.index.isin([pd.Timestamp('2023-12-27'), pd.Timestamp('2024-01-02')]).any()
        assert E.indicatorEngine.nanRateMax() == pytest.approx(0.30)

    def test_threshold_env_parsing(self, monkeypatch):
        import finhack.factor.default.indicatorEngine as E
        monkeypatch.setenv('FINHACK_INDICATOR_NAN_RATE_MAX', '0.5')
        assert E.indicatorEngine.nanRateMax() == pytest.approx(0.5)
        monkeypatch.setenv('FINHACK_INDICATOR_NAN_RATE_MAX', 'abc')
        assert E.indicatorEngine.nanRateMax() == pytest.approx(0.30)
        monkeypatch.setenv('FINHACK_INDICATOR_NAN_RATE_MAX', '1.5')
        assert E.indicatorEngine.nanRateMax() == pytest.approx(1.0)
