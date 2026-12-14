# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，走查 B46 遗留）：新项目模板的指标库要与生产项目验证过的那套一致。

背景：12-12 早上只把模板里 4 个指标模块改了名（让引擎认得出类型），内容还是旧版——
`ts_ta_lib.py` 671 行（生产 954 行），也没有 `_common/x1d/` 通用库、`basics`（vwap / returns）与 `all` 清单。
同步生产那一套时还查出两处真实的指标缺陷：新版 `ts_talib.py` 里 SMA 读的是 `df['TEMA']`、T3 读的是 `df['SMA']`
（都是从 TEMA 复制出来没改输入列），单独算哪个都是 KeyError。

这里守三件事：
  1. 结构：通用库在 `_common/x1d/`，市场目录与通用库的同名模块不漂移，旧命名文件不再出现，模块都能编译，
     指标库与清单里不出现作者机器上的路径 / 口令，清单里没有重复条目；
  2. 引擎口径：模板里引擎读得到的每一份清单，展开后每一条都能被 indicatorEngine.getIndicatorInfo 解析到实现；
  3. 实算：对清单里的每一条时序指标，按引擎的调用方式（指标名去掉末尾 _0 后按 _ 切开作参数）在样例行情上真的算一遍，
     结果里必须有引擎会落盘的那一列（指标名的第一段），且不能冒出带 _0 后缀的列。
     （整帧对齐类指标 financial / volumeprice / member / mix_* 要连数据库，这里不算。）

零网络、不碰生产配置：runtime 用 conftest 的桩，指标目录与清单目录指到模板。
"""
import importlib.util
import os

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')
IND = os.path.join(TEMPLATE, 'indicators')
LST = os.path.join(TEMPLATE, 'data', 'config', 'factorlist', 'indicatorlist')
MARKETS = ['cn_stock', 'cn_fund', 'cn_future', 'global_cryptospot', 'hk_stock']
OTHER_MARKETS = ['cn_fund', 'cn_future', 'global_cryptospot', 'hk_stock']
COMMON_MODULES = ('basics.py', 'extend.py', 'mix_ohlcv.py', 'ts_talib.py')
AUTHOR_PATHS = ('/mnt/ssd2', '/data/ssd2', '/root/anaconda3', '/home/woldy', 'passw', 'api_key', 'token')
TS_MODULES = {'basics', 'extend'}          # 除 ts_ 前缀之外，引擎按 ts 类型处理的模块


def _rel(path):
    return os.path.relpath(path, TEMPLATE).replace(os.sep, '/')


def _engine(monkeypatch):
    import finhack.factor.default.indicatorEngine as E
    monkeypatch.setattr(E, 'INDICATORS_DIR', IND + '/')
    monkeypatch.setattr(E, 'CONFIG_DIR', os.path.join(TEMPLATE, 'data', 'config') + '/')
    E.indicatorEngine.getIndicatorInfo.cache_clear()
    yield E
    E.indicatorEngine.getIndicatorInfo.cache_clear()


_engine = pytest.fixture(_engine)        # type: ignore


def _module_file(E, market, freq, module):
    """与引擎 computeIndicatorBatch 相同的定位规则：市场专属优先，缺失回退 _common/x{freq}、再回退 _common/x1d。"""
    p = '%s/%s/x%s/%s.py' % (E.INDICATORS_DIR, market, freq, module)
    for fb in ('%s/_common/x%s/%s.py' % (E.INDICATORS_DIR, freq, module),
               '%s/_common/x1d/%s.py' % (E.INDICATORS_DIR, module)):
        if not os.path.exists(p) and os.path.exists(fb):
            p = fb
    return p.replace(os.sep, '/')


def _lists(E):
    """引擎 getIndicatorList 读得到的清单：(market, freq, 文件名)。顶层的 all / test / rim 引擎读不到，不计。"""
    out = []
    for d, _, fs in os.walk(E.CONFIG_DIR + 'factorlist/indicatorlist/'):
        for f in fs:
            if f == '__init__.py' or f.endswith('.py'):
                continue
            parts = os.path.relpath(os.path.join(d, f), E.CONFIG_DIR + 'factorlist/indicatorlist').split(os.sep)
            if len(parts) != 3:
                continue
            if parts[0] == '_common' and parts[1].startswith('x'):
                out += [(m, parts[1][1:], f) for m in MARKETS]
            elif parts[1].startswith('x'):
                out.append((parts[0], parts[1][1:], f))
    return sorted(set(out))


def _sample_df(n=420):
    rng = np.random.default_rng(20261212)
    close = 10 + np.cumsum(rng.normal(0, 0.1, n))
    df = pd.DataFrame({'close': close})
    df['open'] = df['close'] * (1 + rng.normal(0, 0.005, n))
    df['high'] = df[['open', 'close']].max(axis=1) * (1 + abs(rng.normal(0, 0.005, n)))
    df['low'] = df[['open', 'close']].min(axis=1) * (1 - abs(rng.normal(0, 0.005, n)))
    df['volume'] = rng.integers(10_000, 1_000_000, n).astype(float)
    df['amount'] = df['volume'] * df['close']
    return df


# ---------------------------------------------------------------- 1. 结构

class TestTemplateIndicatorLibrary:
    def test_common_library_and_market_copy_do_not_drift(self):
        for f in COMMON_MODULES:
            c = os.path.join(IND, '_common', 'x1d', f)
            s = os.path.join(IND, 'cn_stock', 'x1d', f)
            assert os.path.isfile(c), '通用库里没有 _common/x1d/%s' % f
            assert os.path.isfile(s), 'cn_stock/x1d 里没有 %s' % f
            assert open(c, 'rb').read() == open(s, 'rb').read(), '%s 在 _common/x1d 与 cn_stock/x1d 两处内容不同（会各自漂移）' % f

    def test_legacy_named_modules_are_gone(self):
        """12-12 早上为救急改出的 ts_ta_lib.py 是 671 行的旧版，按文件名排序会先于 ts_talib.py 被引擎命中，必须删掉。"""
        x1d = os.path.join(IND, 'cn_stock', 'x1d')
        assert not os.path.exists(os.path.join(x1d, 'ts_ta_lib.py'))
        assert not os.path.exists(os.path.join(x1d, 'ts_QIML365.py'))
        assert sorted(f for f in os.listdir(x1d) if f.endswith('.py') and os.path.getsize(os.path.join(x1d, f)) == 0) == [
            '__init__.py', 'cs_demo.py', 'mix_demo.py', 'ts_demo.py']           # 三种前缀的命名示例

    @pytest.mark.parametrize('market', MARKETS)
    def test_basics_list_ships_for_every_market(self, market):
        p = os.path.join(LST, market, 'x1d', 'basics')
        assert os.path.isfile(p), '缺少 %s 的 basics 清单' % market
        assert [l.strip() for l in open(p, encoding='utf-8') if l.strip()] == ['vwap_0', 'returns_0']

    def test_modules_compile_and_have_no_author_machine_paths(self):
        bad = []
        for root, dirs, files in os.walk(IND):
            if os.sep + 'old' + os.sep in root + os.sep or '__pycache__' in root:
                continue
            for f in files:
                p = os.path.join(root, f)
                text = open(p, encoding='utf-8').read()          # 引擎按 UTF-8 读
                if f.endswith('.py') and f != '__init__.py':
                    try:
                        compile(text, p, 'exec')
                    except SyntaxError as e:
                        bad.append('%s 编译失败：%s' % (_rel(p), e))
                bad += ['%s 出现 %s' % (_rel(p), a) for a in AUTHOR_PATHS if a in text.lower()]
        for d, dirs, fs in os.walk(LST):
            dirs[:] = [x for x in dirs if x != '__pycache__']      # 包被 import 过就会有 pyc，不是清单
            for f in fs:
                text = open(os.path.join(d, f), encoding='utf-8').read().lower()
                bad += ['%s 出现 %s' % (_rel(os.path.join(d, f)), a) for a in AUTHOR_PATHS if a in text]
        assert bad == [], bad

    @pytest.mark.parametrize('rel', ['cn_stock/x1d/woldy', 'cn_stock/x1d/all', '_common/x1d/all'])
    def test_lists_have_no_duplicates(self, rel):
        names = [l.strip() for l in open(os.path.join(LST, rel), encoding='utf-8') if l.strip()]
        dup = sorted({n for n in names if names.count(n) > 1})
        assert dup == [], '清单 %s 里有重复条目（引擎会白算一遍）：%s' % (rel, dup)

    def test_unimplementable_entries_are_not_shipped(self):
        """index：生产清单里有、指标库里没有实现（生产也算不出来）；模板不带。"""
        for d, dirs, fs in os.walk(LST):
            dirs[:] = [x for x in dirs if x != '__pycache__']      # 包被 import 过就会有 pyc，不是清单
            for f in fs:
                if f.endswith('.py') or f.endswith('.pyc'):
                    continue
                names = {l.strip() for l in open(os.path.join(d, f), encoding='utf-8')}
                assert 'index' not in names, _rel(os.path.join(d, f))


# ---------------------------------------------------------------- 2. 引擎口径

class TestEngineResolvesEveryEntry:
    def test_required_lists_exist(self):
        for rel in ('_common/x1d/all', 'cn_stock/x1d/all', 'cn_stock/x1d/woldy'):
            assert os.path.isfile(os.path.join(LST, rel)), '缺少清单 %s' % rel
            assert sum(1 for l in open(os.path.join(LST, rel), encoding='utf-8') if l.strip()) > 150

    def test_every_entry_of_every_list_resolves(self, _engine):
        E = _engine
        unresolved = []
        checked = 0
        for market, freq, name in _lists(E):
            for item in E.indicatorEngine.getIndicatorList(market, freq, name):
                checked += 1
                r = E.indicatorEngine.getIndicatorInfo(item, market, freq)
                if not r or not r[0]:
                    unresolved.append('%s/%s/%s → %s' % (market, freq, name, item))
        assert checked > 1000, '清单展开出来的条目太少：%d' % checked
        assert unresolved == [], '这些清单条目在模板里找不到实现：%s' % unresolved[:20]

    def test_other_markets_fall_back_to_the_common_library(self, _engine):
        E = _engine
        for market in OTHER_MARKETS:
            assert E.indicatorEngine.getIndicatorInfo('vwap_0', market, '1d')[:2] == ('basics', 'vwap'), market
            assert _module_file(E, market, '1d', 'basics').endswith('/_common/x1d/basics.py')
            assert E.indicatorEngine.getIndicatorInfo('EMA_90_0', market, '1d')[0] == 'ts_talib', market
            assert E.indicatorEngine.getIndicatorInfo('pe_0', market, '1d')[0] is False, market   # cn 特有的基本面指标不外溢
        assert _module_file(E, 'cn_stock', '1d', 'basics').endswith('/cn_stock/x1d/basics.py')    # cn_stock 用自己的


# ---------------------------------------------------------------- 3. 实算

class TestEveryTimeseriesEntryComputes:
    def test_each_one_produces_the_column_the_engine_saves(self, _engine):
        E = _engine
        loaded = {}

        def load(market, freq, module):
            if (market, module) not in loaded:
                spec = importlib.util.spec_from_file_location(module, _module_file(E, market, freq, module))
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                loaded[(market, module)] = mod
            return loaded[(market, module)]

        failures, computed = [], 0
        for market, freq, name in _lists(E):
            for item in E.indicatorEngine.getIndicatorList(market, freq, name):
                module, func_name = E.indicatorEngine.getIndicatorInfo(item, market, freq)[:2]
                if not (module.split('_')[0] == 'ts' or module in TS_MODULES):
                    continue                                        # 整帧对齐类要连数据库，这里不算
                expected = item.split('_')[0]                       # 引擎落盘取的是指标名的第一段（EMA_90_0 → EMA）
                try:
                    res = load(market, freq, module).__dict__[func_name](_sample_df(), item.split('_')[:-1])
                    computed += 1
                    if expected not in res.columns:
                        failures.append('%s（%s.%s）：结果里没有 %s 这一列' % (item, module, func_name, expected))
                        continue
                    stray = [c for c in res.columns if c.endswith('_0')]
                    if stray:
                        failures.append('%s（%s.%s）：写出了带 _0 后缀的列 %s（引擎约定是不带后缀，落盘时再加）' % (
                            item, module, func_name, stray[:3]))
                except Exception as e:
                    failures.append('%s（%s.%s）：%s: %s' % (item, module, func_name, type(e).__name__, str(e)[:80]))
        assert computed > 400, '实际算过的指标太少：%d' % computed
        assert failures == [], '%d 条时序指标在样例行情上算不出自己的列：\n%s' % (len(failures), '\n'.join(failures[:25]))

    def _load(self, i, rel):
        spec = importlib.util.spec_from_file_location('ts_talib_copy%d' % i, os.path.join(IND, rel))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod

    def test_sma_and_t3_read_close(self):
        """生产版 ts_talib.py 里 SMA 读 df['TEMA']、T3 读 df['SMA']（从 TEMA 复制出来没改输入列）——模板里已改回 close。
        （不带周期参数时这两个函数与其它 TA-Lib 指标一样用 90 日，见下面 B50 的用例。）"""
        import talib as ta
        for i, rel in enumerate(('_common/x1d/ts_talib.py', 'cn_stock/x1d/ts_talib.py')):
            mod = self._load(i, rel)
            df = _sample_df()
            out = mod.SMA(df.copy(), ['SMA'])
            assert 'SMA' in out.columns and out['SMA'].notna().sum() > 0
            np.testing.assert_allclose(out['SMA'].dropna().values, ta.SMA(df['close'], 90).dropna().values)
            # T3 是 6 层 EMA 级联：90 日周期要 6×89=534 行历史才出得了值，样例得给长一点
            df = _sample_df(1200)
            out = mod.T3(df.copy(), ['T3'])
            assert 'T3' in out.columns and out['T3'].notna().sum() > 0
            np.testing.assert_allclose(out['T3'].dropna().values, ta.T3(df['close'], 90).dropna().values)

    # ---- B50：指标名里的周期参数要生效（修复前 ts_talib.py 的 `if len(p)<=2: p=[p,90]` 一律换成 90 日）----

    def test_period_in_the_indicator_name_is_honoured(self):
        """指标名里的周期参数应当生效：RSI_14_0 是 14 日，STDDEV_5_0 与 STDDEV_30_0 不该一样。"""
        for i, rel in enumerate(('_common/x1d/ts_talib.py', 'cn_stock/x1d/ts_talib.py')):
            mod = self._load(i, rel)
            df = _sample_df(1200)
            same = []
            for name in ('EMA', 'RSI', 'STDDEV', 'VAR', 'ATR', 'ADX', 'WILLR', 'MAX', 'CCI', 'MOM', 'ROCR', 'BBANDS', 'MACD', 'APO'):
                a = getattr(mod, name)(df.copy(), [name, '5'] + (['34', '7'] if name == 'MACD' else ['34'] if name == 'APO' else []))
                b = getattr(mod, name)(df.copy(), [name, '30'] + (['50', '9'] if name == 'MACD' else ['50'] if name == 'APO' else []))
                col = 'UPPER' if name == 'BBANDS' else name            # BBANDS 的输出列是 UPPER / MIDDLE / LOWER
                if a[col].equals(b[col]):
                    same.append(name)
            assert same == [], '%s：这些指标换周期后结果完全相同：%s' % (rel, same)

    def test_without_a_period_the_default_is_still_90(self):
        """不带参数的指标名（EMA_0、MACD_0 …）与修复前一样用 90 日（生产一直就是这个口径）。"""
        import talib as ta
        mod = self._load(0, '_common/x1d/ts_talib.py')
        df = _sample_df(1200)
        close, high, low = df['close'].values, df['high'].values, df['low'].values
        checks = [('EMA', ta.EMA(close, 90)), ('RSI', ta.RSI(close, 90)), ('STDDEV', ta.STDDEV(close, 90)),
                  ('ATR', ta.ATR(high, low, close, 90)), ('ADX', ta.ADX(high, low, close, 90))]
        for name, ref in checks:
            out = getattr(mod, name)(df.copy(), [name])[name].values
            ref = np.asarray(ref, dtype=float)
            m = ~np.isnan(ref)
            assert m.sum() > 100 and np.allclose(out[m], ref[m]), name
        out = mod.MACD(df.copy(), ['MACD'])
        ref = ta.MACD(close, 12, 26, 9)
        m = ~np.isnan(ref[0])
        assert np.allclose(out['MACD'].values[m], np.asarray(ref[0])[m])

    def test_period_and_multi_parameter_values_match_talib(self):
        """带参数时与直接调 TA-Lib、同样的参数逐值一致（含多参数函数 MACD / APO / SAR）。"""
        import talib as ta
        mod = self._load(0, '_common/x1d/ts_talib.py')
        df = _sample_df(1200)
        close, high, low = df['close'].values, df['high'].values, df['low'].values
        out = mod.RSI(df.copy(), ['RSI', '14'])['RSI'].values
        ref = np.asarray(ta.RSI(close, 14), dtype=float)
        m = ~np.isnan(ref)
        assert np.allclose(out[m], ref[m])
        out = mod.MACD(df.copy(), ['MACD', '5', '30', '7'])
        for col, r in zip(('MACD', 'MACDSIGNAL', 'MACDHIST'), ta.MACD(close, 5, 30, 7)):
            r = np.asarray(r, dtype=float)
            m = ~np.isnan(r)
            assert np.allclose(out[col].values[m], r[m]), col
        # APO / PPO 的 matype：模板显式用 0（SMA）——TA-Lib 0.8 起库默认值是 1（EMA），不显式写的话换个库版本算法就变了
        out = mod.APO(df.copy(), ['APO', '5', '30'])['APO'].values
        ref = np.asarray(ta.APO(close, 5, 30, matype=0), dtype=float)
        m = ~np.isnan(ref)
        assert np.allclose(out[m], ref[m])
        out = mod.PPO(df.copy(), ['PPO', '5', '30'])['PPO'].values
        ref = np.asarray(ta.PPO(close, 5, 30, matype=0), dtype=float)
        m = ~np.isnan(ref)
        assert np.allclose(out[m], ref[m])
        out = mod.APO(df.copy(), ['APO', '5', '30', '1'])['APO'].values            # 名字里第四个参数指定 matype
        ref = np.asarray(ta.APO(close, 5, 30, matype=1), dtype=float)
        m = ~np.isnan(ref)
        assert np.allclose(out[m], ref[m])
        out = mod.SAR(df.copy(), ['SAR', '0.02', '0.2'])['SAR'].values
        ref = np.asarray(ta.SAR(high, low, 0.02, 0.2), dtype=float)
        m = ~np.isnan(ref)
        assert m.sum() > 100 and np.allclose(out[m], ref[m])
        # 参数写得不像数字：退回默认值而不是抛异常
        assert mod.EMA(df.copy(), ['EMA', 'abc'])['EMA'].notna().sum() > 0

    def test_variants_of_one_function_are_not_lumped_into_one_group(self, _engine):
        """清单里同一个函数的多个参数化指标（RSI_0 / RSI_14_0）不能被塞进同一组：一组只算一次，另一个就没了。

        2026-12-12 引擎侧已修（indicatorEngine 的分组键带上参数段）：同函数、同参数的指标——包括 BBANDS 的
        UPPER_0 / MIDDLE_0 / LOWER_0 这类多输出列——仍在同一组只算一次；参数不同的各自成组。
        """
        E = _engine
        names = E.indicatorEngine.getIndicatorList('cn_stock', '1d', 'woldy')
        rel = E.indicatorEngine.getAllIndicatorRelation(names, 'cn_stock', '1d')
        graph = rel['dependency_graph']
        lumped = []
        for level in rel['parallel_groups']:
            for group in level:
                by_func = {}
                for item in group:
                    params = '' if graph[item]['is_base_field'] else '_'.join(item.split('_')[1:-1])
                    by_func.setdefault(graph[item]['function'], set()).add(params)
                if any(len(v) > 1 for v in by_func.values()):
                    lumped.append(group)
        assert lumped == [], '这些组里同一个函数出现了多个参数化指标：%s' % lumped
