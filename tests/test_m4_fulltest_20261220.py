# -*- coding: utf-8 -*-
"""全面测试班 2026-12-20（finhack-m4，代码负责会话自测）回归——因子公式入口 alphaEngine.calc()。

四组对赌（修前红、修后绿）+ 一组找回的防泄漏守卫：
  1. eval 沙箱：公式里的属性访问（.x / .__class__ / .__globals__）必须在静态预检被拒，含 lambda 的公式
     同样要查——「空内建」挡不住 `df.__init__.__globals__['__builtins__']['__import__']`。
  2. 跳过名单整词匹配：$capex / $market_cap / $capacity 不是 cap，不能被静默算成空 Series；
     $cap / cap / indneutralize(...) / filter 仍按原契约跳过。
  3. 契约：calc() 对坏输入只抛 FormulaEvalError（含 ? 的坏语法 / 只写算子名 / 字符串字面量 /
     非字符串入参 / 十万项长链），不冒裸 SyntaxError / TypeError / ValueError / RecursionError。
  4. delay/shift 用守卫解析出的整数期：delay(x, 3.0) 与 delta(x, 3.0) 同样能算。
  5. 防泄漏守卫：2026-12-12 leak-guard-fix 的对赌测试当时只进了 versions/ 快照、没进 tests/，这里补回
     （静态 8 / 运行期 4 / 线程局部 1 / 进程池 worker 1 / label 域放行 1）。
纯内存人造 df，零落盘、零 DB。
"""
import multiprocessing as mp
import threading

import numpy as np
import pandas as pd
import pytest

import finhack.factor.default.alphaEngine as ae
from finhack.factor.default.alphaEngine import FormulaEvalError, alphaEngine as E

_IDX = pd.MultiIndex.from_product([pd.date_range('2024-01-01', periods=8), ['A', 'B']], names=['time', 'code'])


def _mk(extra=()):
    close = np.tile(np.arange(10, 18, dtype=float), 2)
    df = pd.DataFrame({'close': close, 'open': close - 1, 'vwap': close + 0.1}, index=_IDX)
    for c in extra:
        df[c] = 1.0
    return df


def _verdict(formula, **kw):
    """('OK', 结果) 或 ('FEE', None)；其它异常类型直接冒出去让测试红。"""
    try:
        r = E.calc(formula=formula, name='t', save=False, df=_mk(kw.pop('extra', ())), **kw)
        return 'OK', r
    except FormulaEvalError:
        return 'FEE', None


# ---------------------------------------------------------------- 1. eval 沙箱
SANDBOX = [
    "df.__init__.__globals__['__builtins__']['__import__']('os').getpid()",
    "df.__init__.__globals__['__builtins__']['__import__']('os').environ",
    "delay.__globals__['_EVAL_GLOBALS']",
    "(lambda: 0, df.__class__.__name__)[1]",
    "df.__class__",
    "df.shape[0]",
    "rank($close) + df.columns.size",
]


@pytest.mark.parametrize('formula', SANDBOX)
def test_sandbox_attribute_access_rejected(formula):
    """公式里出现属性访问就在加载数据前拒绝（/factor/trial 未鉴权、server 默认绑 0.0.0.0）。"""
    with pytest.raises(FormulaEvalError, match='属性访问'):
        E.calc(formula, df=_mk())


def test_preflight_report_path_rejects_attribute_too():
    """批量链 computeAlpha 走的 _preflight_formula 同口径。"""
    assert '属性访问' in ae._preflight_formula("delta($close,1) + df.__class__.__name__")


# ---------------------------------------------------------------- 正常公式不被误杀
@pytest.mark.parametrize('formula', [
    'rank($close)', 'delta($close,1)', 'delay($close,3)', 'mean($close,3)', 'where($close>$open,1,-1)',
    'ts_rank($close,3)*1.5', 'scale($close)', "($close>$open) ? delta($close,1) : 0",
    'decaylinear($close,3)', 'covariance($close,$open,3)', 'regbeta($close,$open,3)', 'wma($close,3)',
])
def test_legit_formulas_still_compute(formula):
    r = E.calc(formula, df=_mk())
    assert len(r) == len(_IDX)
    assert np.isfinite(float(r.iloc[-1]))


# ---------------------------------------------------------------- 2. 跳过名单整词匹配
@pytest.mark.parametrize('col', ['capex', 'market_cap', 'capacity', 'escape_ratio', 'cap_x', 'selfchng'])
def test_subword_field_is_not_skipped(col):
    r = E.calc('delta($%s,1)' % col, df=_mk([col]))
    assert len(r) == len(_IDX) and int(r.notna().sum()) > 0


@pytest.mark.parametrize('formula', ['rank($cap)', 'rank(cap)', 'indneutralize($close,$industry)',
                                     'filter($close)', 'rank($banchmarkindex)'])
def test_unsupported_whole_word_still_skipped(formula):
    assert len(E.calc(formula, df=_mk(['industry']))) == 0      # 既定跳过契约：空 Series，不抛


# ---------------------------------------------------------------- 3. calc() 的异常契约
BAD = [
    '?-1 ,',                 # 含 ? 的坏语法：原来在三元转换里冒裸 SyntaxError / IndentationError
    '^$a-b?',
    'delta<||<=?',
    '$close?',
    'shift',                 # 只写算子名：结果是函数对象，原来 pd.Series() 冒裸 TypeError
    '\nshift\n',
    '"s"',                   # 字符串 / bytes 字面量：原来冒裸 ValueError
    "b'x'",
    None, 123, [], {}, b'$close', float('nan'),   # 非字符串入参：原来冒裸 TypeError / AttributeError
    '1+' * 100000 + '$close',                      # 十万项长链：原来冒裸 RecursionError
]


@pytest.mark.parametrize('formula', BAD, ids=['bad%02d' % i for i in range(len(BAD))])
def test_calc_only_raises_formula_eval_error(formula):
    with pytest.raises(FormulaEvalError):
        E.calc(formula, df=_mk())


# ---------------------------------------------------------------- 4. delay/shift 的整数期
@pytest.mark.parametrize('formula', ['delay($close,3.0)', 'shift($close,3e0)', 'delay($close,2.5+0.5)',
                                     'delta($close,3.0)'])
def test_float_spelled_integer_period_accepted(formula):
    r = E.calc(formula, df=_mk())
    assert np.isfinite(float(r.iloc[-1]))


def test_fractional_period_truncates_like_delta():
    """小数期与 delta 同口径：向零截断（alpha101 存在 delta(x, 1.06) 这类写法）；截到 0 期不引用未来价。"""
    a = E.calc('delay($close,3.5)', df=_mk())
    b = E.calc('delay($close,3)', df=_mk())
    assert np.allclose(a.to_numpy(), b.to_numpy(), equal_nan=True)
    z = E.calc('delta($close,1.8-2.8)', df=_mk())          # -0.9999999999999998 → 0 期
    assert float(z.abs().sum()) == 0.0


@pytest.mark.parametrize('formula', ['shift($close,"x")', 'delta($close,[1])'])
def test_non_integer_period_rejected_clearly(formula):
    with pytest.raises(FormulaEvalError):
        E.calc(formula, df=_mk())


# ---------------------------------------------------------------- 5. 防泄漏守卫（补回 2026-12-12 的对赌）
STATIC_NEG = ['shift($close,-1)', 'delay($close,-2)', 'delta($close,-1)', 'delta($vwap,-1.0)',
              '-delay($close,-3)', 'shift($close, -1) * 0', 'fwd($close)', 'rank(delta($open,-1))']
RUNTIME_NEG = ['delta($close,1-2)', 'delta($close,period=-1)', 'delay($close,2-3)', 'shift($close,1*-(5-4))',
               'delay($close,0-1.9)', 'delta($close,-(1+1))']


@pytest.mark.parametrize('formula', STATIC_NEG + RUNTIME_NEG)
def test_negative_period_rejected_in_factor_domain(formula):
    assert _verdict(formula)[0] == 'FEE'


@pytest.mark.parametrize('formula', ['shift($close,-1)', 'delay($close,-2)', 'delta($close,-1)',
                                     'delta($vwap,-1.0)', 'rank(delta($open,-1))'])
def test_static_layer_rejects_before_loading_data(formula):
    """白盒：负常数期必须在**解析期**被拒（报错带「负数期」），不能只剩运行期守卫兜底。
    2026-12-11 审计的 P0 就是静态层对含 $ 的公式 ast.parse 必 SyntaxError 后静默 return。"""
    with pytest.raises(FormulaEvalError, match='负数期'):
        ae._assert_factor_domain(E._prep_formula(formula))


def test_negative_period_never_reads_future_price():
    """对赌方向：若被放行，首行必然用到「明日价」而出现非空值。"""
    df = _mk()
    for f in ('delta($close,-1)', 'delay($close,-1)', 'shift($close,-1)'):
        leaked = E.calc(f, df=df.copy(), _domain='label')     # label 域把负期真的算出来
        assert np.isfinite(float(leaked.iloc[0]))             # 对照组：确实用到了明日价
        assert _verdict(f)[0] == 'FEE'                        # 因子域：同一公式必须被拒


def test_label_domain_allows_negative_period():
    assert _verdict('delta($close,-1)', _domain='label')[0] == 'OK'


def test_domain_is_thread_local():
    """另一线程切到 label 域期间，本线程的因子求值不得被放行。"""
    inside, release = threading.Event(), threading.Event()
    got = {}

    def label_thread():
        with ae._domain_scope('label'):
            inside.set()
            release.wait(5)
            got['t'] = ae._current_domain()

    t = threading.Thread(target=label_thread)
    t.start()
    assert inside.wait(5)
    try:
        assert ae._current_domain() == 'factor'
        assert _verdict('delta($close,1-2)')[0] == 'FEE'
    finally:
        release.set()
        t.join(5)
    assert got['t'] == 'label'
    assert ae._current_domain() == 'factor'


def _mp_worker(formula):
    try:
        E.calc(formula, df=_mk(), name='t', save=False)
        return 'OK'
    except FormulaEvalError:
        return 'FEE'


def test_mp_worker_defaults_to_factor_domain():
    """建池线程在默认（factor）域：worker 继承的也是 factor 域，运行期负期必须被拒。"""
    ctx = mp.get_context('fork')
    with ctx.Pool(1) as pool:
        assert pool.apply(_mp_worker, ('delta($close,1-2)',)) == 'FEE'
