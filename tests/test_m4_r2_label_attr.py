# -*- coding: utf-8 -*-
"""label 引擎：公式里的属性访问一律拒绝（全面测试第二轮 finhack-m4-r2，2026-12-20 做完、2026-12-25 收尾并入 main）。

label 的 formula 用 `eval(formula, {'__builtins__': {}}, ns)` 求值——空内建挡不住 `rank.__globals__['__builtins__']['print'](…)`
这类属性链；label 规格来自项目内 factorlist/labellist/*.json，能写这个文件的人等于能在 server 进程里执行任意代码。
因子域的 _preflight_formula 早就拒绝属性访问（含 lambda 的公式同样生效），这里与它同口径：DSL 只用算子与 $字段。
全部用人造 df，零生产读写。"""
import numpy as np
import pandas as pd
import pytest

from finhack.factor.default import labelEngine as LE


def _df():
    idx = pd.MultiIndex.from_product([pd.date_range('2024-01-01', periods=8), ['A']], names=['time', 'code'])
    return pd.DataFrame({'close': np.arange(8, dtype=float) + 10, 'open': np.arange(8, dtype=float) + 9}, index=idx)


def _spec(formula):
    return {'name': 't', 'decision_t': 'T', 'entry_t': 'T+1', 'exit_t': 'T+shift', 'formula': formula}


def test_label_engine_rejects_attribute_access(capsys):
    with pytest.raises(LE.LabelSpecError, match='属性访问'):
        LE._compute(_spec("rank.__globals__['__builtins__']['print']('ESCAPED')"), _df(), {'shift': 2})
    assert 'ESCAPED' not in capsys.readouterr().out


def test_other_attribute_chains_are_rejected_too():
    for f in ("(1).__class__.__mro__", "$close.attrs", "rank.__name__"):
        with pytest.raises(LE.LabelSpecError, match='属性访问'):
            LE._compute(_spec(f), _df(), {'shift': 2})


def test_ordinary_formula_still_computes():
    """守卫（修前修后都应绿）：正常公式（算子 + $字段）照常出结果。"""
    res = LE._compute(_spec('rank($close)/$open'), _df(), {'shift': 2})
    assert isinstance(res, pd.Series) and len(res) == 8


def test_label_offset_expression_cannot_reach_attributes():
    """fwd($close, <偏移>) 的偏移表达式字符集只有名字 / 数字 / + - * /，属性访问写不进去（负向确认）。"""
    assert not LE._FWD_RE.search('fwd($close, (1).__class__)')
    assert LE._resolve_k('shift-1', {'shift': 5}, 'x') == 4
