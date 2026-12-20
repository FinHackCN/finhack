# -*- coding: utf-8 -*-
"""带窗口算子的 0 / 负窗口口径（全面测试第二轮 finhack-m4-r2，2026-12-20 做完、2026-12-25 收尾并入 main）。

regbeta 的默认窗口 0 原表示「全样本回归」：对早期行做全样本回归 = 用到未来数据（前缀不变性对拍实测截断前后最大差 0.93），
而默认值恰是 0——两参写法 regbeta($close,$open) 就是一个前视因子，且不经任何防泄漏守卫。sma / smean 的 N<1 原除零得 ±inf、
负 N 照算；covariance / correlation 窗口 0 原静默全 NaN。现在一律在求值前拒绝（FormulaEvalError，窗口必须 ≥1）。
全部用人造 df，零生产读写。"""
import os

import numpy as np
import pandas as pd
import pytest

from finhack.factor.default.alphaEngine import FormulaEvalError
from finhack.factor.default.alphaEngine import alphaEngine as E

_IDX = pd.MultiIndex.from_product([pd.date_range('2024-01-01', periods=8), ['A', 'B']], names=['time', 'code'])


def _mk():
    close = np.tile(np.arange(10, 18, dtype=float), 2)
    return pd.DataFrame({'close': close, 'open': close - 1}, index=_IDX)


# ============================================================ 〇 被测对象必须是本树
def test_module_under_test_is_this_tree():
    import finhack
    root = os.path.realpath(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    assert os.path.realpath(finhack.__file__).startswith(root), finhack.__file__
    import finhack.factor.default.alphaEngine as ae
    assert os.path.realpath(ae.__file__).startswith(root), ae.__file__


# ============================================================ 六、带窗口算子的 0 / 负窗口口径（BUG-5 同类对拍）
@pytest.mark.parametrize('formula', ['regbeta($close,$open)', 'regbeta($close,$open,0)', 'regbeta($close,$open,-3)',
                                     'sma($close,0,2)', 'smean($close,-1,2)', 'correlation($close,$open,0)',
                                     'covariance($close,$open,0)', 'coviance($close,$open,0)', 'corr($close,$open,0)'])
def test_zero_or_negative_window_rejected_for_regbeta_sma_cov(formula):
    with pytest.raises(FormulaEvalError, match='≥1'):
        E.calc(formula, df=_mk())


def test_regbeta_default_window_is_lookahead_and_must_be_rejected():
    """对赌方向：regbeta 默认窗口 0 = 全样本回归 → 早期行用到未来数据（前缀不变性不成立）。"""
    rng = np.random.RandomState(7)
    idx = pd.MultiIndex.from_product([pd.date_range('2024-01-01', periods=40), ['A']], names=['time', 'code'])
    df = pd.DataFrame({'close': np.cumsum(rng.randn(40)) + 50, 'open': np.cumsum(rng.randn(40)) + 49}, index=idx)
    cut = df.index.get_level_values('time') < pd.Timestamp('2024-01-25')
    full = E.calc('regbeta($close,$open,3)', df=df.copy()).reindex(df.index).to_numpy()[:24]
    tr = E.calc('regbeta($close,$open,3)', df=df[cut].copy()).reindex(df[cut].index).to_numpy()
    assert np.allclose(full, tr)                        # 对照组：显式窗口 ≥1 时因果
    with pytest.raises(FormulaEvalError, match='≥1'):   # 默认窗口 0：全样本回归 → 必须在求值前被拒
        E.calc('regbeta($close,$open)', df=df.copy())


@pytest.mark.parametrize('formula', ['regbeta($close,$open,3)', 'sma($close,3,2)', 'smean($close,5,2)',
                                     'covariance($close,$open,3)', 'corr($close,$open,3)', 'sma($close,3.5,2)'])
def test_windowed_ops_still_compute_with_valid_window(formula):
    assert len(E.calc(formula, df=_mk())) == len(_IDX)
