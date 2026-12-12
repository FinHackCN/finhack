# -*- coding: utf-8 -*-
"""引擎回归测试（2026-12-12，走查 B58）：递归类指标（RSI / ATR / ADX 家族 / EMA 家族 / TRIX）的预热要够长。

背景：日线引擎按年切区间，每个区间从加载起点开始递归。TA-Lib 的 EMA / Wilder 平滑从首个值起算，递归到
区间首日时还残留初值的影响：单层 Wilder 平滑残差约 e^(-根数/周期)，级联的（ADX：平滑的 ±DI → DX → 再平滑）
按 多项式×指数 衰减，慢得多。模板里原来写死「预热 270 根」，默认周期 90 时相当于 3×周期——
work/r4_warmup_experiment.py 的数值实验：区间首日与全历史递归的最大相对差 TRIX 220%、ADXR 64%、ADX 37%、
DX 19%、RSI 1.0%。现在模板按周期 × 倍数声明（单层 Wilder 8×、DX / TRIX 10×、ADX / ADXR 12×、EMA 4×……），
引擎据此把加载起点再往前挪。

这里守三件事：
  1. 区间里的值与「整段面板直调 TA-Lib」（相当于全历史递归）一致——按指标典型量级的相对差 ≤ 1e-3；
  2. 加载窗口确实按倍数提前（RSI_0 提前到 2021 年以前、ADX_0 提前到 2019 年）；
  3. 模板声明的倍数是对的，窗口类指标（SMA 等）的声明没被连带改动。

零网络、不碰生产配置：runtime 用 conftest 的桩；行情是 7 年合成面板；指标目录指到模板；加载与落盘换成记录桩。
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
CODES = ['000001.SZ', '600000.SH']
START, END = '20240101', '20241231'
VIRTUAL_BASE = {'open_0', 'high_0', 'low_0', 'close_0', 'volume_0'}

import finhack  # noqa: E402 —— 防呆：被测的 finhack 必须是本树
assert os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__))) == ROOT, finhack.__file__


def _panel(codes=CODES, n=1800):
    """7 年合成日线面板：索引 (time, code)，列 open/high/low/close/volume/amount。"""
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
    panel = _panel()
    state = {'saved': {}, 'wins': {}, 'current': None}

    def load(**kw):
        t = panel.index.get_level_values('time')
        sd = pd.to_datetime(str(kw.get('start_date') or '19000101')[:8])
        ed = pd.to_datetime(str(kw.get('end_date') or '29991231')[:8])
        state['wins'].setdefault(state['current'], []).append((sd, ed))
        return iter([panel[(t >= sd) & (t <= ed)].copy()])

    def save(df, factor_list, market, freq, **kw):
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
    yield E, panel, state
    E.indicatorEngine.getIndicatorInfo = orig_info
    orig_info.cache_clear()


def _run(E, names):
    E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', list(names), process_num=1,
                                            start_date=START, end_date=END, code_list=[])


HLC = ['high', 'low', 'close']
RECURSIVE = {  # 指标名: (TA-Lib 函数, 输入列, 周期)——参考值 = 整段面板直调（相当于全历史递归）
    'RSI_0': (ta.RSI, ['close'], 90), 'RSI_14_0': (ta.RSI, ['close'], 14),
    'ATR_0': (ta.ATR, HLC, 90), 'NATR_0': (ta.NATR, HLC, 90),
    'DX_0': (ta.DX, HLC, 90), 'ADX_0': (ta.ADX, HLC, 90), 'ADXR_0': (ta.ADXR, HLC, 90), 'ADX_14_0': (ta.ADX, HLC, 14),
    'PLUSDI_0': (ta.PLUS_DI, HLC, 90), 'MINUSDI_0': (ta.MINUS_DI, HLC, 90),
    'EMA_0': (ta.EMA, ['close'], 90), 'DEMA_0': (ta.DEMA, ['close'], 90), 'TEMA_0': (ta.TEMA, ['close'], 90),
    'TRIX_0': (ta.TRIX, ['close'], 90), 'T3_0': (ta.T3, ['close'], 90),
}


class TestRecursiveWarmup:
    def test_values_match_full_history_recursion(self, env):
        E, panel, state = env
        _run(E, list(RECURSIVE))
        worst = {}
        for name, (fn, cols, period) in RECURSIVE.items():
            assert name in state['saved'], '%s 没有落盘（落盘的：%s）' % (name, sorted(state['saved']))
            got = state['saved'][name]
            for code in CODES:
                s = panel.xs(code, level='code')
                ref = pd.Series(np.asarray(fn(*[s[c].to_numpy(dtype=float) for c in cols], period), dtype=float), index=s.index)
                g = got.xs(code, level='code')
                g.index = pd.DatetimeIndex(g.index)
                g, r = g[g.index.year == 2024], ref[ref.index.year == 2024]
                assert len(g) > 100 and len(g) == len(r) and g.notna().all(), (name, code, len(g), int(g.isna().sum()))
                scale = max(float(np.nanmedian(np.abs(r.values))), 1e-12)
                rel = float(np.max(np.abs(g.values - r.values))) / scale
                worst[(name, code)] = rel
                assert rel <= 1e-3, '%s %s 区间里的值与全历史递归的相对差 %.1e（预热不够）' % (name, code, rel)

    def test_load_window_is_extended_by_the_declared_multiple(self, env):
        E, _panel_, state = env
        _run(E, ['RSI_0', 'ADX_0', 'TRIX_0', 'EMA_0', 'SMA_0'])
        start = {n: min(w[0] for w in state['wins'][n]) for n in ('RSI_0', 'ADX_0', 'TRIX_0', 'EMA_0', 'SMA_0') if n in state['wins']}
        assert start['RSI_0'] < pd.Timestamp('2021-01-01'), start      # 8×90=720 根：约 2.2 年
        assert start['ADX_0'] < pd.Timestamp('2019-06-01'), start      # 12×90=1080 根：约 3.8 年
        assert start['TRIX_0'] < pd.Timestamp('2020-03-01'), start     # 10×90=900 根：约 3 年（2020-01-19）
        assert start['SMA_0'] == pd.Timestamp('2022-10-12'), start     # 窗口类没动：仍是 270 根 → 提前 81 天

    def test_declared_lookback_of_recursive_functions(self, env):
        import importlib.util
        E, _panel_, _state = env
        spec = importlib.util.spec_from_file_location('ts_talib_b58', os.path.join(IND, '_common', 'x1d', 'ts_talib.py'))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        dl = E.indicatorEngine._declaredLookback
        for fn, k in ((mod.RSI, 8), (mod.ATR, 8), (mod.NATR, 8), (mod.PLUS_DI, 8), (mod.MINUS_DI, 8), (mod.STOCHRSI, 8),
                      (mod.DX, 10), (mod.TRIX, 10), (mod.ADX, 12), (mod.ADXR, 12),
                      (mod.EMA, 4), (mod.DEMA, 6), (mod.TEMA, 7), (mod.T3, 8)):
            fam = {'PLUS_DI': 'PLUSDI', 'MINUS_DI': 'MINUSDI'}.get(fn.__name__, fn.__name__)   # 指标名里的写法
            assert dl(fn, '%s_0' % fam) == 90 * k and dl(fn, '%s_14_0' % fam) == 14 * k and dl(fn, '%s_abc_0' % fam) == 90 * k, fam
        assert dl(mod.SMA, 'SMA_0') == 270 and dl(mod.MAX, 'MAX_0') == 270 and dl(mod.MACD, 'MACD_0') == 270, '窗口类 / MACD 家族不变'
