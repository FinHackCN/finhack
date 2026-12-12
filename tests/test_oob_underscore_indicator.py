# -*- coding: utf-8 -*-
"""引擎回归测试（2026-12-12 晚，走查 B63）：输出列名自己带下划线的指标要解析到对的函数、能算、能落盘。

背景：指标名的约定是 <输出列>_<参数…>_<shift>，引擎一律按第一个下划线切开取「输出列」。输出列名自己带下划线时
（模板 all 清单里的 adj_factor_0）切出来是 adj：
  · 改名那步在计算结果里找不到 adj，记一句「计算结果中未找到预期的列: adj」后整组结果丢弃——adj_factor_0.pkl 一个都没有，
    而基础字段组每晚照旧把全市场算一遍（生产 nightly 日志里每晚都有这一条）；
  · 传给时序 / 横截面函数的参数表 p 按同一个切法拼（约定 p[0] 是输出列名、p[1] 起是参数）；
  · 解析函数时按文本找「哪个函数给 df['字段'] 赋值」：别的模块里先出现一个只产出 adj 列的函数，adj_factor_0 就被它接走。

这里守五件事：
  1. 输出列的判定：函数写出的字段里，等于指标名、或者是指标名按下划线切开的前缀的最长一个；
  2. 解析：对得上更长的输出列名时取长的；对不上时与原来的行为一致（模板两张 all 清单逐条对照原来的找法）；
  3. 实算落盘：mix 组（adj_factor_0、shift 变体）、ts 组（带下划线的输出列 + 周期参数）都作为一列落盘，值与直接计算一致；
  4. 模板基础字段组（真实的 mix_ohlcv.ohlcv）：adj_factor_0 落盘的值就是复权因子表按交易日对齐后的值；
  5. 没有指标再报「计算结果中未找到预期的列」。

零网络、不碰生产配置：runtime 用 conftest 的桩；行情接口、复权因子是记录桩；进程池换成同步执行。
"""
import concurrent.futures
import os
import re

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')
IND = os.path.join(TEMPLATE, 'indicators')
LST = os.path.join(TEMPLATE, 'data', 'config', 'factorlist', 'indicatorlist')
CODES = ['000001.SZ', '600000.SH']
START, END = '20240101', '20241231'

import finhack  # noqa: E402 —— 防呆：被测的 finhack 必须是本树
assert os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__))) == ROOT, finhack.__file__


def _panel(codes=CODES, n=300):
    """合成日线面板：索引 (time, code)，列 open/high/low/close/volume/amount；600000.SH 在第 150 天除权（收盘价砍半）。"""
    days = pd.bdate_range('2024-01-02', periods=n)
    blocks = []
    for i, code in enumerate(codes):
        rng = np.random.default_rng(20261212 + i)
        close = 20 * (1 + i) + np.cumsum(rng.normal(0, 0.1, n))
        if code.endswith('SH'):
            close[150:] = close[150:] / 2
        df = pd.DataFrame({'close': close})
        df['open'] = df['close'] * (1 + rng.normal(0, 0.005, n))
        df['high'] = df[['open', 'close']].max(axis=1) * (1 + abs(rng.normal(0, 0.01, n)))
        df['low'] = df[['open', 'close']].min(axis=1) * (1 - abs(rng.normal(0, 0.01, n)))
        df['volume'] = rng.integers(10_000, 1_000_000, n).astype(float)
        df['amount'] = df['volume'] * df['close']
        df['code'] = code
        df['time'] = days
        blocks.append(df)
    return pd.concat(blocks).set_index(['time', 'code']).sort_index()


def _adj_factors(codes=CODES, n=300):
    """复权因子表：每个交易日一行；600000.SH 从第 150 天起因子 ×2（1 股变 2 股）。"""
    days = pd.bdate_range('2024-01-02', periods=n)
    rows = []
    for code in codes:
        for k, d in enumerate(days):
            rows.append((code, int(d.strftime('%Y%m%d')), 2.0 if (code.endswith('SH') and k >= 150) else 1.0))
    return pd.DataFrame(rows, columns=['code', 'date', 'adj_factor'])


class _FakeDI:
    """数据接口的替身：行情按标的、区间从面板里切；复权因子原样给；复权 = 价格 × 当日因子 ÷ 最后一天的因子（前复权）。"""

    def __init__(self, panel, factors):
        self.panel, self.factors = panel, factors

    def get_stock_list(self, market=None, use_cache=False):
        return pd.DataFrame({'code': sorted(self.panel.index.get_level_values('code').unique())})

    def get_klines(self, codes=None, market=None, freq=None, start_date=None, end_date=None, use_cache=False, **kw):
        codes = [codes] if isinstance(codes, str) else list(codes or [])
        t = self.panel.index.get_level_values('time')
        out = self.panel[(t >= pd.to_datetime(str(start_date)[:8])) & (t <= pd.to_datetime(str(end_date)[:8]))]
        out = out[out.index.get_level_values('code').isin(codes)]
        return out.reset_index().set_index(['time', 'code'])

    def get_adj_factors(self, market=None, codes=None, start_date=None, end_date=None, use_cache=True):
        f = self.factors
        if codes:
            f = f[f['code'].isin(list(codes))]
        return f.reset_index(drop=True)

    def _apply_adjustment(self, df, market, adj_type):
        out = df.copy()
        cols = [c for c in ('open', 'high', 'low', 'close', 'vwap') if c in out.columns]
        for code, grp in out.groupby(level='code'):
            fc = self.factors[self.factors['code'] == code].copy()
            fc['time'] = pd.to_datetime(fc['date'].astype(str), format='%Y%m%d')
            fc = fc.set_index('time')['adj_factor'].sort_index()
            g = grp.reset_index()
            g['time'] = pd.to_datetime(g['time']).dt.normalize()
            m = pd.merge_asof(g.sort_values('time'), fc.rename('factor').reset_index().sort_values('time'),
                              on='time', direction='backward')
            ratio = m['factor'].to_numpy() / float(fc.iloc[-1] if adj_type == 'front' else fc.iloc[0])
            for c in cols:
                out.loc[grp.index, c] = grp[c].to_numpy() * ratio
        return out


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


class _Log:
    def __init__(self):
        self.lines = []

    def _w(self, level, msg):
        self.lines.append((level, str(msg)))

    def info(self, msg, *a, **k):
        self._w('INFO', msg)

    def debug(self, msg, *a, **k):
        self._w('DEBUG', msg)

    def warning(self, msg, *a, **k):
        self._w('WARNING', msg)

    def error(self, msg, *a, **k):
        self._w('ERROR', msg)


MIX_AMBIG = '''def adj_only(df, p):
    """只产出 adj 一列的组。"""
    src = df.reset_index()
    df = src[['time', 'code']].copy()
    df['adj'] = 1.0
    return df
'''

MIX_US = '''def base_us(df, p):
    """基础组：输出列名带下划线的两列。"""
    src = df.reset_index()
    df = src[['time', 'code']].copy()
    df['adj_factor'] = src['close'].values / 10.0
    df['turnover_rate'] = src['volume'].values / 1000000.0
    return df
'''

TS_US = '''def gap_ratio(df, p):
    """(high - low) 的 n 日均值 / close：输出列名带下划线、带周期参数。"""
    n = 5
    if len(p) > 1 and str(p[1]).isdigit():
        n = int(p[1])
    df['gap_ratio'] = (df['high'] - df['low']).rolling(n).mean() / df['close']
    return df
'''


@pytest.fixture
def env(monkeypatch, tmp_path):
    """指标目录 = 临时目录里的三个测试模块；行情与落盘是记录桩。state['ind'] 可切换成模板指标目录。"""
    import finhack.factor.default.indicatorEngine as E
    ind = tmp_path / 'ind'
    for sub, name, text in (('cn_stock/x1d', 'mix_adj.py', MIX_AMBIG), ('cn_stock/x1d', 'mix_us.py', MIX_US),
                            ('cn_stock/x1d', 'ts_us.py', TS_US)):
        d = ind / sub
        d.mkdir(parents=True, exist_ok=True)
        (d / name).write_text(text, encoding='utf-8')
    (tmp_path / 'config').mkdir()
    monkeypatch.setattr(E, 'CONFIG_DIR', str(tmp_path / 'config') + '/')
    monkeypatch.setattr(E, 'INDICATORS_DIR', str(ind) + '/')
    monkeypatch.setattr(E, 'ProcessPoolExecutor', _InlinePool)
    log = _Log()
    monkeypatch.setattr(E.Log, 'logger', log)
    panel = _panel()
    state = {'saved': {}, 'ind': str(ind) + '/', 'log': log}

    def load(load_fields, module_type, code_list, market, freq, start_date, end_date):
        return iter([panel.copy()])

    def save(df, factor_list, market, freq, **kw):
        for name in factor_list:
            if name in df.columns:
                state['saved'][name] = df[name].copy()
        return df

    monkeypatch.setattr(E.indicatorEngine, '_load_inputs', staticmethod(load))
    monkeypatch.setattr(E.factorManager, 'saveFactors', save)
    monkeypatch.setattr(E.factorManager, 'inspectFactor', lambda *a, **k: {'exists': False})
    monkeypatch.setattr(E.factorManager, 'factorFilesUpToDate', lambda *a, **k: False)
    monkeypatch.setattr(E.factorManager, 'baseFieldsUpToDate', lambda *a, **k: False)
    E.indicatorEngine.getIndicatorInfo.cache_clear()
    yield E, panel, state
    E.indicatorEngine.getIndicatorInfo.cache_clear()


def _use(monkeypatch, E, ind_dir):
    """切换指标目录并清掉解析缓存。"""
    monkeypatch.setattr(E, 'INDICATORS_DIR', ind_dir)
    E.indicatorEngine.getIndicatorInfo.cache_clear()


def _no_rename_warning(state):
    return [m for lv, m in state['log'].lines if '未找到预期的列' in m]


class TestOutputColumn:

    def test_longest_prefix_among_returned_fields(self, env):
        E, _panel_, _state = env
        col = E.indicatorEngine.outputColumn
        base_cols = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount', 'adj_factor']
        assert col('adj_factor_0', base_cols) == 'adj_factor'
        assert col('adj_factor', base_cols) == 'adj_factor'
        assert col('RSI_14_0', ['RSI']) == 'RSI'
        assert col('UPPER_5_2', ['UPPER', 'MIDDLE', 'LOWER']) == 'UPPER'
        assert col('A_B_0', ['A', 'A_B']) == 'A_B', '两个字段都是前缀时取长的'
        assert col('AB_0', ['A']) is None, '前缀必须落在下划线上'
        assert col('X_0', ['tmp_x', 'Y']) is None
        assert col('X_0', []) is None and col('X_0', None) is None

    def test_name_parts_for_ts_and_cs_functions(self, env):
        E, _panel_, _state = env
        parts = E.indicatorEngine._nameParts
        assert parts('RSI_14_0', ['RSI']) == ('RSI', ['RSI', '14'], '0')
        assert parts('RSI_0', ['RSI']) == ('RSI', ['RSI'], '0')
        assert parts('RSI_2', ['RSI']) == ('RSI', ['RSI'], '2')
        assert parts('close', ['close']) == ('close', ['close'], '0')
        assert parts('adj_factor_0', ['adj_factor']) == ('adj_factor', ['adj_factor'], '0')
        assert parts('my_gap_14_1', ['my_gap']) == ('my_gap', ['my_gap', '14'], '1')
        # 对不上任何输出列：与原来一样按第一个下划线切（之后照旧报「未找到预期的列」）
        assert parts('RSI_14_0', []) == ('RSI', ['RSI', '14'], '0')


class TestResolution:

    def test_template_adj_factor_resolves_to_base_group(self, env, monkeypatch):
        E, _panel_, state = env
        _use(monkeypatch, E, IND + '/')
        module, func, _code, returned, referenced = E.indicatorEngine.getIndicatorInfo('adj_factor_0', 'cn_stock', '1d')
        assert (module, func) == ('mix_ohlcv', 'ohlcv')
        assert 'adj_factor' in returned and referenced == []

    def test_longer_column_wins_over_earlier_short_prefix(self, env):
        """mix_adj.py（按文件名先扫到）只产出 adj；adj_factor_0 必须解析到产出 adj_factor 的那个函数。"""
        E, _panel_, _state = env
        info = E.indicatorEngine.getIndicatorInfo
        assert info('adj_factor_0', 'cn_stock', '1d')[:2] == ('mix_us', 'base_us')
        assert 'adj_factor' in info('adj_factor_0', 'cn_stock', '1d')[3]
        assert 'turnover_rate' in info('turnover_rate_0', 'cn_stock', '1d')[3]
        # 只产出 adj 的那个指标照旧解析到它；带参数时也一样
        assert info('adj_0', 'cn_stock', '1d')[:2] == ('mix_adj', 'adj_only')
        assert info('adj_5_0', 'cn_stock', '1d')[:2] == ('mix_adj', 'adj_only')
        assert info('gap_ratio_5_0', 'cn_stock', '1d')[:2] == ('ts_us', 'gap_ratio')
        assert info('nothing_here_0', 'cn_stock', '1d')[:2] == (False, False)

    def test_template_lists_resolve_exactly_as_before(self, env, monkeypatch):
        """回归：模板两张 all 清单（cn_stock / _common）与 woldy 清单里的每个指标，解析到的模块、函数与「原来的找法」逐条相同
        （原来的找法 = 按文件顺序找第一个给 df['首段_…'] 或 df['首段'] 赋值的函数）——模板里没有「别的函数先产出 adj 列」的模块，
        所以逐条相同；输出列带下划线时的差别在「改名落盘」那一步（见 TestComputedAndSaved）与歧义模块（见上一条）。"""
        E, _panel_, _state = env
        _use(monkeypatch, E, IND + '/')

        def legacy(name, market='cn_stock'):
            first = name.split('_')[0]
            dirs = [IND + f'/{market}/x1d/', IND + '/_common/x1d/']
            seen, files = set(), []
            for d in dirs:
                for f in sorted(os.listdir(d)):
                    if '__' not in f and f.endswith('.py') and f not in seen:
                        seen.add(f)
                        files.append((d, f))
            for d, f in files:
                func, found = '', False
                for line in open(os.path.join(d, f), encoding='utf-8', errors='replace'):
                    if 'def ' in line:
                        func = line.split('def ')[1].split('(')[0].strip()
                    left = line.split('=')[0]
                    if ("df['" + first + "_") in left or ("df['" + first + "']") in left:
                        found = True
                    if 'return ' in line:
                        if found:
                            return f[:-3], func
                        found = False
            return False, False

        names = []
        for rel in (('cn_stock', 'x1d', 'all'), ('_common', 'x1d', 'all'), ('cn_stock', 'x1d', 'woldy')):
            with open(os.path.join(LST, *rel), encoding='utf-8') as f:
                names += [ln.strip() for ln in f if ln.strip()]
        names = sorted(set(names))
        assert len(names) > 300
        changed = []
        for name in names:
            got = E.indicatorEngine.getIndicatorInfo(name, 'cn_stock', '1d')[:2]
            old = legacy(name)
            if tuple(got) != old:
                changed.append((name, old, got))
        assert changed == [], changed


class TestComputedAndSaved:

    def test_mix_group_with_underscore_column_is_saved(self, env):
        E, panel, state = env
        E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', ['adj_factor_0', 'turnover_rate_0'], process_num=1,
                                                start_date=START, end_date=END, code_list=[])
        assert _no_rename_warning(state) == []
        assert 'adj_factor_0' in state['saved'] and 'turnover_rate_0' in state['saved'], sorted(state['saved'])
        t = panel.index.get_level_values('time')
        in_range = panel[(t >= pd.Timestamp('2024-01-01')) & (t <= pd.Timestamp('2024-12-31 23:59:59'))]
        got = state['saved']['adj_factor_0']
        assert list(got.index.names) == ['time', 'code'] and len(got) == len(in_range)
        assert np.allclose(got.sort_index().to_numpy(), (in_range['close'] / 10.0).sort_index().to_numpy())
        assert np.allclose(state['saved']['turnover_rate_0'].sort_index().to_numpy(),
                           (in_range['volume'] / 1e6).sort_index().to_numpy())

    def test_shift_variant_of_underscore_column(self, env):
        E, panel, state = env
        E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', ['adj_factor_0', 'adj_factor_1'], process_num=1,
                                                start_date=START, end_date=END, code_list=[])
        assert _no_rename_warning(state) == []
        base, lag = state['saved']['adj_factor_0'].sort_index(), state['saved']['adj_factor_1'].sort_index()
        t = panel.index.get_level_values('time')
        in_range = panel[(t >= pd.Timestamp('2024-01-01')) & (t <= pd.Timestamp('2024-12-31 23:59:59'))]
        # 先比到值：解析到错的函数时（别的模块只产出 adj 列），那一列改名后照样「落盘」，但值不对
        assert np.allclose(base.to_numpy(), (in_range['close'] / 10.0).sort_index().to_numpy())
        for code in CODES:
            b, l = base.xs(code, level='code'), lag.xs(code, level='code')
            assert len(b) == len(l) > 200
            assert l.iloc[1:].to_numpy().tolist() == b.iloc[:-1].to_numpy().tolist(), code
            assert np.isnan(l.iloc[0])

    def test_ts_group_with_underscore_column_and_parameter(self, env):
        E, panel, state = env
        E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', ['gap_ratio_5_0', 'gap_ratio_20_0'], process_num=1,
                                                start_date=START, end_date=END, code_list=[])
        assert _no_rename_warning(state) == []
        for name, n in (('gap_ratio_5_0', 5), ('gap_ratio_20_0', 20)):
            assert name in state['saved'], '%s 没有落盘（落盘的：%s）' % (name, sorted(state['saved']))
            got = state['saved'][name]
            for code in CODES:
                s = panel.xs(code, level='code')
                ref = ((s['high'] - s['low']).rolling(n).mean() / s['close'])
                ref = ref[ref.index.year == 2024]      # 引擎按区间落盘：只存 2024 年那一段
                g = got.xs(code, level='code')
                g.index = pd.DatetimeIndex(g.index)
                assert len(g) == len(ref)
                assert np.allclose(g.to_numpy(), ref.to_numpy(), equal_nan=True), (name, code)
        assert not np.allclose(state['saved']['gap_ratio_5_0'].sort_index().to_numpy(),
                               state['saved']['gap_ratio_20_0'].sort_index().to_numpy(), equal_nan=True)

    def test_real_template_base_group_saves_adj_factor(self, env, monkeypatch):
        """模板 mix_ohlcv.ohlcv（就是生产每晚白算一遍的那个组）：adj_factor_0 落盘 = 复权因子表按交易日对齐。"""
        E, panel, state = env
        _use(monkeypatch, E, IND + '/')
        factors = _adj_factors()
        import finhack.library.data as D
        fake = _FakeDI(panel, factors)
        monkeypatch.setattr(D, 'get_data_interface', lambda *a, **k: fake)
        import finhack.factor.default.baseFields as B
        E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', ['adj_factor_0'], process_num=1,
                                                start_date=START, end_date=END, code_list=[])
        assert _no_rename_warning(state) == []
        assert 'adj_factor_0' in state['saved'], sorted(state['saved'])
        got = state['saved']['adj_factor_0'].sort_index()
        exp = factors.copy()
        exp['time'] = pd.to_datetime(exp['date'].astype(str), format='%Y%m%d')
        exp = exp[exp['time'] <= pd.Timestamp('2024-12-31')].set_index(['time', 'code'])['adj_factor'].sort_index()
        assert len(got) == len(exp) > 400
        assert np.allclose(got.to_numpy(), exp.to_numpy())
        # 000001 因子全程是 1、600000 第 150 天起是 2：两只是各自的因子，不是同一列
        assert got.xs('000001.SZ', level='code').nunique() == 1 and got.xs('600000.SH', level='code').nunique() == 2
