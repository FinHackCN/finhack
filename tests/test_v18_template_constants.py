# -*- coding: utf-8 -*-
"""v18（2026-12-15）：项目模板的 constant.conf 必须定义代码里 `from runtime.constant import X` 用到的每个名字。

  B152  模板 constant.conf 没有 KLINE_DIR（生产项目有），新项目里 dashboard 的 /api/data_coverage、
        /api/data_sources 与数据统计直接 ImportError → 500。现在模板补上 KLINE_DIR / STRATEGIES_DIR，
        dashboard 三处导入也加了兜底（旧项目不重新建也能用）。
"""
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONF = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project', 'data', 'config', 'constant.conf')


def _template_keys():
    return {m.group(1) for m in re.finditer(r'(?m)^([A-Z][A-Z0-9_]*)=', open(CONF, encoding='utf-8').read())}


def _imported_names():
    names = set()
    pkg = os.path.join(ROOT, 'finhack')
    for dp, dn, fn in os.walk(pkg):
        dn[:] = [d for d in dn if d not in ('__pycache__', 'static', 'templates')]
        for f in fn:
            if not f.endswith('.py'):
                continue
            src = open(os.path.join(dp, f), encoding='utf-8', errors='replace').read()
            for m in re.finditer(r'from runtime\.constant import ([A-Za-z0-9_, ]+)', src):
                for n in m.group(1).split(','):
                    n = n.strip()
                    if n and n != '*':
                        names.add(n.split(' as ')[0].strip())
    return names


class TestB152TemplateConstants:
    def test_every_imported_constant_is_defined_by_the_template(self):
        missing = _imported_names() - _template_keys()
        assert not missing, f'代码从 runtime.constant 导入、模板 constant.conf 却没定义：{sorted(missing)}'

    def test_template_defines_kline_and_strategies_dirs(self):
        keys = _template_keys()
        assert {'KLINE_DIR', 'STRATEGIES_DIR'} <= keys                      # 修前：两个都没有

    def test_template_constants_evaluate_consistently(self):
        ns = {}
        src = open(CONF, encoding='utf-8').read().replace('{FRAMEWORK_DIR}', "'/fw'").replace('{BASE_DIR}', "'/proj'")
        exec(src, ns)                                                     # 与 project create 的字符串替换同口径
        norm = lambda p: os.path.normpath(p)                             # DATA_DIR 自带结尾斜杠，拼接出现 "//" 与生产 constant.conf 一致
        assert norm(ns['KLINE_DIR']) == '/proj/data/market/kline'
        assert norm(ns['STRATEGIES_DIR']) == '/proj/strategies'
        assert norm(ns['DATA_DIR']) == '/proj/data' and norm(ns['CONFIG_DIR']).endswith('/data/config')
