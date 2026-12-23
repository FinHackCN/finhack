# -*- coding: utf-8 -*-
"""classify_alpha_error 的「公式里引用了 self」只认 self 本身（B127，2026-12-24）。

12-15 记 B127 时这个分支确实不可达（NameError 分支先命中）；同日 B140 把它提到最前，分支已可达
（tests/test_v17_alpha_preflight.py 有断言）。剩下的毛病是匹配太宽：`'self' in e and 'not defined' in e`
会把 name 'myself' / name 'self_close' 未定义也归成「公式里引用了 self」——汇总里的原因指错方向。
修之后：只认 name 'self' is not defined（带不带引号都行），其它名字照旧走 NameError 分支。"""
from finhack.factor.default.taskRunner import classify_alpha_error as c


def test_self_itself():
    assert c("公式求值失败 [a_143] NameError: name 'self' is not defined | 公式: x") == '公式里引用了 self'
    assert c('NameError: name "self" is not defined') == '公式里引用了 self'


def test_names_that_merely_contain_self():
    assert c("NameError: name 'myself' is not defined") == '未实现算子/未知函数(myself)'
    assert c("NameError: name 'self_close' is not defined") == '未实现算子/未知函数(self_close)'
    assert c("公式求值失败 [a_001] NameError: name 'Close_1' is not defined | 公式: x") == '未实现算子/未知函数(Close_1)'
