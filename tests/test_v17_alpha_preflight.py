# -*- coding: utf-8 -*-
"""B132 / B137 / B138 / B139（2026-12-15）：公式清单里每晚「恒失败」的那批——先判死再加载，能算的让它算出来。

生产 alpha 清单（alpha101 + alpha191）12-15 夜 293 条里 29 条每晚都失败，合计 1509 CPU 秒，全花在
「先把全年全市场依赖数据加载完，才在求值那一步失败」。按原因分四类，这里各守一件事：

  B132 加载数据前的静态预检（alphaEngine._preflight_formula）：语法错误、算子表之外的名字
       （indneutralize / cap / self / filter 等没实现的算子）、算子实参与定义不符、sum(x) 单参——
       这 21 条只看公式文本就能判死，computeAlpha 不再去加载数据，直接 status=error 并写明原因。
       看数据才知道的失败（字段缺失、窗口值非法…）照旧进加载与求值。
  B137 三元公式的比较重写一直没生效：ternary_trans 的产出以空格开头（语句节点被塞进表达式树，
       ast.unparse 把它当行首输出换行，再被换成空格），_prep_formula / _assert_factor_domain 里
       exec 模式的 ast.parse 报 unexpected indent 被吞掉——比较运算符没换成 _cmp_*，求值时
       「Can only compare identically-labeled Series objects」（alpha101_007/023、alpha191_038/180
       每晚失败）；同一处被吞掉的还有负数期的防泄漏静态扫描。
  B138 sumif(x, N, cond)：cond 是 (time, code) 两级索引，原来按 code 取 .loc[code] 必 KeyError
       （alpha191_144/190 每晚失败）；改成按 group 的行标签对齐。
  B139 $字段 替换成 df['字段'] 的顺序：原来按无序 set，短名在前时 $close 会把 $close_x 吃成
       df['close']_x（语法错误，且每次运行的顺序不同）；改成长名先替换。
  B140 summarize_alpha 的失败归类只认「以异常类型名开头」的报错，而运行期的报错是
       「公式求值失败 [名字] NameError: …」——每条公式自成一个类别；改成在整句里找异常类型。
"""
import numpy as np
import pandas as pd
import pytest

from finhack.factor.default import alphaEngine as A

E = A.alphaEngine


def _panel(codes=('000001.SZ', '000002.SZ'), days=8, seed=7):
    """(time, code) 面板，行序按时间——ts_* 算子按 code 分块输出，行序与列的行序不同，比较必须先对齐。"""
    rng = np.random.RandomState(seed)
    times = pd.to_datetime(pd.bdate_range('2024-01-02', periods=days))
    idx = pd.MultiIndex.from_product([times, list(codes)], names=['time', 'code'])
    vol = np.round(100 + rng.rand(len(idx)) * 50, 6)
    return pd.DataFrame({'close': np.round(10 + rng.rand(len(idx)) * 5, 6), 'volume': vol,
                         'close_x': np.round(vol / 7, 6)}, index=idx)


# ---------------------------------------------------------------- B132
class TestPreflight:
    VALID = [
        '($close - delay($close, 1)) / delay($close, 1)',
        'rank($close) * ts_rank($volume, 5)',
        'sum($close, 5) / mean($close, 5)',
        'ts_min(delta($close, 1), 5)',
        'stddev($close, 10)',
        'decaylinear($close, 10)',
        'sumif($close, 5, $close < delay($close, 1))',
        'regbeta($close, $volume, 10)',
        'where($close > 5, 1, -1)',
        '($close / delay($close, 1) - 1) ^ 2',
        'ts_rank($close, window=5)',
        '-1 * 1',
        '$tr',
        'sumif($close, 5, _cmp_lt($close, delay($close, 1)))',
        'scale($close)', 'sequence(5)', 'ts_argmin($close, 5)', 'wma($close, 10)', 'lowday($close, 10)',
        'covariance($close, $volume, 10)', 'std($close, 10)', 'product($close, 5)',
    ]

    @pytest.mark.parametrize('f', VALID)
    def test_valid_formulas_pass(self, f):
        assert A._preflight_formula(E._prep_formula(f)) is None

    def test_unknown_names(self):
        why = A._preflight_formula(E._prep_formula('rank(indneutralize((($close * 0.6) + ($open * 0.4)), indclass.sector))'))
        assert why.startswith("NameError: name 'indclass' is not defined")
        assert 'indneutralize' in why and '未加载数据' not in why
        # 裸写的字段名（没加 $）同样是一个未定义的名字
        why = A._preflight_formula(E._prep_formula('rank(close)'))
        assert why.startswith("NameError: name 'close' is not defined")

    def test_syntax_error(self):
        # alpha101_079 的原样笔误：mean($volume,15)0,9.18637)
        why = A._preflight_formula(E._prep_formula('rank(ts_mean(mean($volume,15)0,9.18637))'))
        assert why.startswith('SyntaxError:') and 'invalid syntax' in why

    def test_operator_arity(self):
        why = A._preflight_formula(E._prep_formula('delay()'))
        assert why.startswith('TypeError: 算子 delay 的实参与定义不符')
        why = A._preflight_formula(E._prep_formula('ts_rank($close, win=5)'))
        assert why.startswith('TypeError: 算子 ts_rank 的实参与定义不符') and 'win' in why

    def test_window_must_be_a_constant(self):
        """alpha191_064 的形状：窗口位置写了一个会算出序列的表达式——各算子都直接 int(window)，必 TypeError。"""
        why = A._preflight_formula(E._prep_formula('ts_max(rank(decaylinear(corr(rank($vwap), rank($volume), 4), 4)), rank($close))'))
        assert why.startswith('TypeError: 算子 ts_max 的窗口参数 window 必须是常数')
        why = A._preflight_formula(E._prep_formula('sum($close, rank($close))'))
        assert why.startswith('TypeError: 算子 sum 的窗口参数 y 必须是常数')
        why = A._preflight_formula(E._prep_formula('ts_rank($close, $n)'))
        assert why.startswith('TypeError: 算子 ts_rank 的窗口参数 window 必须是常数')

    @pytest.mark.parametrize('f', ['mean($volume, 5*3)', 'delta($close, 2+1)', 'delay($close, -1 + 2)',
                                   'ts_rank($close, 3.60973)', 'ts_rank($close, window=5)', 'count($close > 1, 4)',
                                   'sma($close, 10, 2)', 'regbeta($close, $volume)'])
    def test_constant_expression_windows_pass(self, f):
        assert A._preflight_formula(E._prep_formula(f)) is None

    def test_sum_single_argument(self):
        why = A._preflight_formula(E._prep_formula('sum(($close - delay($close, 1)) ^ 3)'))
        assert why.startswith('FormulaEvalError: sum(x, N) 必须带滚动窗口')

    def test_data_dependent_failures_are_not_judged(self):
        """要看数据的失败不在静态预检里判（缺字段、窗口值非法、比较索引…）。"""
        assert A._preflight_formula(E._prep_formula('delta($close, 7.5)')) is None
        assert A._preflight_formula(E._prep_formula('(mean($volume, 3) < $volume) ? 1 : -1')) is None


@pytest.fixture
def lib(tmp_path, monkeypatch):
    """临时因子库：DATA_DIR 指到 tmp_path，强制重算开关关着。"""
    from finhack.factor.default import factorManager as FM
    monkeypatch.setattr(FM, 'DATA_DIR', str(tmp_path))
    monkeypatch.setenv('FINHACK_FACTOR_FORCE', '')
    return tmp_path


def _boom(*a, **k):
    raise AssertionError('静态检查没通过的公式不应去加载数据')


class TestComputeAlphaPreflight:
    def test_unknown_operator_never_loads(self, lib, monkeypatch):
        from finhack.factor.default import factorManager as FM
        monkeypatch.setattr(FM.factorManager, 'loadFactorsAuto', staticmethod(_boom))
        monkeypatch.setattr(FM.factorManager, 'inspectFactor', staticmethod(_boom))
        r = E.computeAlpha({'name': 'a_001', 'formula': 'rank(indneutralize($close, indclass.sector))'},
                           market='cn_stock', freq='1d', start_date='20230101', end_date='20231231')
        assert r['status'] == 'error' and r['result'].empty
        assert r['error'].startswith('公式静态检查未通过（未加载数据）: NameError: ')
        assert 'indclass' in r['error'] and 'indneutralize' in r['error']

    def test_syntax_error_never_loads(self, lib, monkeypatch):
        from finhack.factor.default import factorManager as FM
        monkeypatch.setattr(FM.factorManager, 'loadFactorsAuto', staticmethod(_boom))
        r = E.computeAlpha({'name': 'a_079', 'formula': '(rank(delta(indneutralize($close, indclass.sector), 1.2)) < rank(correlation(ts_rank($vwap, 3.6), ts_rank(mean($volume,15)0,9.18637), 14.6)))'},
                           market='cn_stock', freq='1d', start_date='20230101', end_date='20231231')
        assert r['status'] == 'error'
        assert r['error'].startswith('公式静态检查未通过（未加载数据）: SyntaxError: invalid syntax')

    def test_valid_formula_still_computes(self, lib, monkeypatch):
        """静态检查通过的公式照旧进区间循环（这里让它真的去算：加载被替换成一小块数据）。"""
        from finhack.factor.default import factorManager as FM
        monkeypatch.setenv('FINHACK_FACTOR_FORCE', '1')
        seen = []

        def fake_process(chunk, prep, name, rs, re, market, freq):
            seen.append((name, prep))
            return None
        monkeypatch.setattr(FM.factorManager, 'loadFactorsAuto',
                            staticmethod(lambda *a, **k: iter([pd.DataFrame({'close': [1.0, 2.0]})])))
        monkeypatch.setattr(E, '_process_alpha_df', staticmethod(fake_process))
        r = E.computeAlpha({'name': 'a_001', 'formula': '($close - delay($close, 1))'},
                           market='cn_stock', freq='1d', start_date='20230101', end_date='20231231')
        assert [s[0] for s in seen] == ['a_001'] and r['status'] == 'empty'

    def test_calc_unknown_name_fails_before_loading(self, monkeypatch):
        def boom(*a, **k):
            raise AssertionError('不应去加载数据')
        from finhack.factor.default import factorManager as FM
        monkeypatch.setattr(E, 'get_df', staticmethod(boom))
        monkeypatch.setattr(FM.factorManager, 'loadFactors', staticmethod(boom))
        with pytest.raises(A.FormulaEvalError) as ei:
            E.calc('rank(nosuchop($close))', name='x')
        assert '未加载数据' in str(ei.value) and 'nosuchop' in str(ei.value)


# ---------------------------------------------------------------- B137
def _squash(s):
    return ''.join(s.split())


class TestTernaryPrep:
    NESTED = ('((0 < ts_min(delta($close, 1), 5)) ? delta($close, 1) : '
              '((ts_max(delta($close, 1), 5) < 0) ? delta($close, 1) : (-1 * delta($close, 1))))')

    def test_ternary_trans_output_is_clean_and_fully_rewritten(self):
        out = A.ternary_trans(self.NESTED)
        assert out == out.strip() and '\n' not in out and '  ' not in out
        assert out.count('where(') == 2 and '?' not in out and ' if ' not in out and ' else ' not in out
        assert _squash(out) == _squash('where(0 < ts_min(delta($close, 1), 5), delta($close, 1), '
                                      'where(ts_max(delta($close, 1), 5) < 0, delta($close, 1), -1 * delta($close, 1)))')

    def test_compare_rewrite_covers_ternary(self):
        prep = E._prep_formula('(mean($volume,20) < $volume) ? 1 : -1')
        assert prep == prep.strip()
        assert '_cmp_lt(mean($volume, 20), $volume)' in prep and prep.startswith('where(')
        prep = E._prep_formula(self.NESTED)
        assert prep.count('_cmp_lt(') == 2 and '  ' not in prep

    def test_negative_shift_inside_ternary_rejected_statically(self):
        """同一处被吞掉的还有防泄漏的负数期扫描。"""
        with pytest.raises(A.FormulaEvalError):
            E._prep_formula('($close > delay($close,1)) ? shift($close,-1) : 0')

    def test_ternary_with_series_comparison_computes(self):
        """alpha101_007 的形状：滚动均值（code 分块行序）与列（time 行序）比较，按标签对齐后算对。"""
        df = _panel(days=8)
        ref_vol = df['volume'].copy()
        res = E.calc('(mean($volume,3) < $volume) ? 1 : -1', df=df)
        roll = ref_vol.groupby('code', sort=False).transform(lambda s: s.rolling(3).mean())
        expected = pd.Series(np.where(ref_vol > roll, 1, -1), index=df.index)
        assert list(res.reindex(df.index).to_numpy()) == list(expected.to_numpy())
        assert set(res.to_numpy()) == {-1, 1}          # 两种取值都有，不是被 NaN 比较糊成一边

    def test_ternary_scalar_comparison_unchanged(self):
        df = _panel(days=8)
        res = E.calc('(0 < $close) ? $close : -1', df=df)
        assert np.allclose(res.reindex(df.index).to_numpy(), df['close'].to_numpy())


# ---------------------------------------------------------------- B138
class TestSumif:
    def test_condition_is_aligned_by_label(self):
        df = _panel(days=9)
        x = df['close']
        cond = A._cmp_lt(A.delay(x, 1), x).iloc[::-1]   # 行序故意与 x 不同：必须按标签对齐
        assert not cond.index.equals(x.index)
        res = A.sumif(x, 3, cond)
        exp = pd.Series(np.nan, index=x.index)
        for code, g in x.groupby('code', sort=False):
            xs = g.to_numpy()
            cs = np.nan_to_num(cond.reindex(g.index).to_numpy(dtype=float))
            w, n = 3, len(xs)
            out = np.zeros(n)
            for k in range(n - w + 1):
                out[w - 1 + k] = (cs[k:k + w] * xs[k:k + w]).sum()
            exp.loc[g.index] = out
        assert np.allclose(res.reindex(x.index).to_numpy(), exp.to_numpy())
        # 窗口内条件全假 → 0；条件全真 → 普通滚动和
        assert np.allclose(A.sumif(x, 3, pd.Series(False, index=x.index)).to_numpy(), 0)
        assert np.allclose(A.sumif(x, 3, pd.Series(True, index=x.index)).reindex(x.index).to_numpy(),
                           x.groupby('code', sort=False).transform(lambda s: s.rolling(3).sum()).fillna(0).to_numpy())

    def test_full_formula_shape_alpha191_144(self):
        df = _panel(days=9)
        df['amount'] = df['volume'] * 10
        res = E.calc('sumif(abs($close/delay($close,1)-1)/$amount,3,$close<delay($close,1)) / count($close<delay($close, 1),3)', df=df)
        assert len(res) == len(df) and res.notna().any()


# ---------------------------------------------------------------- B139
class TestColumnReplaceOrder:
    @pytest.fixture(autouse=True)
    def shortest_first(self, monkeypatch):
        """让 get_col_list 返回「短的在前」——修复前按这个顺序替换，$close 会把 $close_x 吃成 df['close']_x。"""
        orig = E.get_col_list
        monkeypatch.setattr(E, 'get_col_list', staticmethod(lambda f: sorted(orig(f), key=len)))

    def test_calc(self):
        df = _panel(days=5)
        res = E.calc('($close_x - $close)', df=df.copy())
        assert np.allclose(res.to_numpy(), (df['close_x'] - df['close']).to_numpy())

    def test_process_alpha_df(self, monkeypatch):
        from finhack.factor.default import factorManager as FM
        saved = []
        monkeypatch.setattr(FM.factorManager, 'saveFactors', staticmethod(lambda r, n, m, f: saved.append(n)))
        df = _panel(days=5)
        out = E._process_alpha_df(df.copy(), '($close_x + $close)', 't_001', '20240102', '20240109', 'cn_stock', '1d')
        assert out is not None and np.allclose(out['t_001'].to_numpy(), (df['close_x'] + df['close']).to_numpy())


# ---------------------------------------------------------------- B140
class TestClassify:
    def test_wrapped_runtime_messages(self):
        from finhack.factor.default.taskRunner import classify_alpha_error as c
        assert c("公式求值失败 [a_143] NameError: name 'self' is not defined | 公式: x") == '公式里引用了 self'
        assert c("公式求值失败 [a_144] KeyError: '000001.SZ' | 公式: x") == '缺输入列'      # 与 B16 的归类一致
        assert c("公式求值失败 [a_007] ValueError: Can only compare identically-labeled Series objects | 公式: x") \
            == '带索引的 Series 直接比较（公式里要用 .values）'
        assert c("公式求值失败 [a_064] TypeError: cannot convert the series to <class 'int'> | 公式: x") == 'TypeError'

    def test_static_messages(self):
        from finhack.factor.default.taskRunner import classify_alpha_error as c
        assert c("NameError: name 'indclass' is not defined（未定义的名字：indclass, indneutralize）") == '未实现算子/未知函数(indclass)'
        assert c('SyntaxError: invalid syntax（公式第 1 行第 20 列附近）') == '公式语法错误'
        assert c("TypeError: 算子 delay 的实参与定义不符：delay() missing 1 required positional argument: 'df'") \
            == '算子参数与定义不符(TypeError)'
        assert c('FormulaEvalError: sum(x, N) 必须带滚动窗口 N（WorldQuant 滚动 N 期和语义）；单参 sum 不受支持') \
            == 'sum 单参（要写成 sum(x, N)）'
        assert c('TypeError: 算子 ts_max 的窗口参数 window 必须是常数（如 5 或 2+3），现在是会算出序列的表达式') \
            == '窗口参数不是常数(TypeError)'
        assert c('公式求值失败 [a_064] TypeError: cannot convert the series to <class \'int\'> | 公式: x') == 'TypeError'

    def test_summarize_groups_static_failures_by_reason(self, lib, capsys):
        from finhack.factor.default.taskRunner import summarize_alpha
        res = [{'name': 'a_001', 'status': 'error', 'result': pd.DataFrame(),
                'error': "公式静态检查未通过（未加载数据）: NameError: name 'cap' is not defined（未定义的名字：cap）"},
               {'name': 'a_002', 'status': 'error', 'result': pd.DataFrame(),
                'error': '公式静态检查未通过（未加载数据）: SyntaxError: invalid syntax（公式第 1 行第 9 列附近）'},
               {'name': 'a_003', 'status': 'error', 'result': pd.DataFrame(),
                'error': "公式求值失败 [a_003] NameError: name 'indneutralize' is not defined | 公式: x"}]
        code, bad = summarize_alpha(res, ['a_001', 'a_002', 'a_003'])
        assert code == 3
        assert sorted(b[1] for b in bad) == ['公式语法错误', '未实现算子/未知函数(cap)', '未实现算子/未知函数(indneutralize)']
        err = capsys.readouterr().err
        assert err.count('\n  - ') == 3          # cap / indneutralize / 语法错误各一类；不再是「一条公式一类」


# ---------------------------------------------------------------- B126
class TestAvailableMemory:
    @pytest.fixture(autouse=True)
    def no_global_os_patch(self):
        yield

    def test_memavailable_is_preferred(self, tmp_path, monkeypatch):
        import sys, types
        from finhack.factor.default import baseFields as B
        f = tmp_path / 'meminfo'
        f.write_text('MemTotal:       131803596 kB\nMemFree:         14336000 kB\nBuffers:          1 kB\n'
                     'MemAvailable:   82313216 kB\n', encoding='utf-8')
        monkeypatch.setitem(sys.modules, 'psutil', None)             # psutil 不可用也不影响 Linux 的读数
        # B 模块里的 os 换成桩：只在这里生效，不动全局 os（pytest 自己也要用 os.sysconf）
        monkeypatch.setattr(B, 'os', types.SimpleNamespace(
            name='posix', sysconf=lambda name: pytest.fail('有 MemAvailable 时不该退到 sysconf')))
        assert B.available_memory_gb(str(f)) == 82313216 / 2 ** 20

    def test_psutil_then_sysconf_fallback(self, tmp_path, monkeypatch):
        import sys, types
        from finhack.factor.default import baseFields as B
        missing = str(tmp_path / 'nope')
        fake = types.ModuleType('psutil')
        fake.virtual_memory = lambda: types.SimpleNamespace(available=12 * 2 ** 30)
        monkeypatch.setitem(sys.modules, 'psutil', fake)
        assert B.available_memory_gb(missing) == 12.0
        monkeypatch.setitem(sys.modules, 'psutil', None)             # psutil 没装 → 退到 sysconf（旧行为）
        monkeypatch.setattr(B, 'os', types.SimpleNamespace(
            name='posix', sysconf=lambda name: {'SC_AVPHYS_PAGES': 262144, 'SC_PAGE_SIZE': 4096}[name]))
        assert B.available_memory_gb(missing) == 1.0

    def test_nothing_readable_returns_none(self, tmp_path, monkeypatch):
        import sys, types
        from finhack.factor.default import baseFields as B
        monkeypatch.setitem(sys.modules, 'psutil', None)
        monkeypatch.setattr(B, 'os', types.SimpleNamespace(name='nt', sysconf=None))   # 没有 sysconf（Windows）
        assert B.available_memory_gb(str(tmp_path / 'nope')) is None

    def test_auto_process_num_uses_memavailable(self, tmp_path, monkeypatch):
        from finhack.factor.default import baseFields as B
        orig = B.available_memory_gb
        f = tmp_path / 'meminfo'
        f.write_text('MemFree:         14336000 kB\nMemAvailable:   82313216 kB\n', encoding='utf-8')
        monkeypatch.setattr(B, 'available_memory_gb', lambda: orig(str(f)))
        # MemFree 13.7 GiB 会压到 6 个；MemAvailable 78 GiB 不封顶 → 与「内存无限」时相同
        assert B.auto_process_num() == B.auto_process_num(per_proc_gb=10 ** -9)
        f.write_text('MemFree:         14336000 kB\nMemAvailable:   3000000 kB\n', encoding='utf-8')
        assert B.auto_process_num() == 1                                # 真的只剩 3 GiB：至少 1 个

# ---------------------------------------------------------------- B125
class TestDefaultBenchmark:
    def test_crypto_default_benchmark_is_a_tradable_pair_code(self):
        from finhack.library.market_context import benchmark_code
        assert benchmark_code('global_cryptospot') == 'BTCUSDT'
        assert benchmark_code('global_cryptoswap') == 'BTCUSDT'

    def test_engine_resolves_crypto_default_without_explicit_market(self):
        """不传 benchmark_market 时，默认基准要能推断回加密市场（原来 BTC 推断到了、但库里没有叫 BTC 的交易对）。"""
        from finhack.library.market_context import benchmark_code
        from finhack.trader.backtest.engine.backtest_engine import BacktestEngine as E
        eng = E.__new__(E)
        eng.context = {'settings': {'market': 'global_cryptoswap'}}
        assert eng._infer_benchmark_market(benchmark_code('global_cryptoswap')) == 'global_cryptospot'
        # 指数代码带后缀的仍按后缀走 hk_index / us_index；A 股不变
        eng.context = {'settings': {'market': 'hk_stock'}}
        assert eng._infer_benchmark_market('HSI.HK') == 'hk_index'
        assert eng._infer_benchmark_market('000300.SH') == 'cn_index'
