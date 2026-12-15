# -*- coding: utf-8 -*-
"""v18（2026-12-15）：SQL 不许写死库名 `finhack`.`表`。

  B153  factorAnalyzer / default_trader / preCheck / default_server 的 SQL 带库前缀——项目 db.conf 把 [finhack] 的 db
        配成别的名字时，因子分析、回测记录会写进同机 MySQL 里叫 finhack 的那个库，dashboard 读自己的库一片空白
        （演示项目实测：85 条分析记录全进了 finhack.factors_analysis，fhdocs.factors_analysis 为 0）。
        表名不带库前缀，按连接的默认库解析（生产 db=finhack，行为不变）。
"""
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _offenders():
    out = []
    for dp, dn, fn in os.walk(os.path.join(ROOT, 'finhack')):
        dn[:] = [d for d in dn if d not in ('__pycache__', 'static', 'templates')]
        for f in fn:
            if not f.endswith('.py'):
                continue
            p = os.path.join(dp, f)
            for i, line in enumerate(open(p, encoding='utf-8', errors='replace'), 1):
                if '`finhack`.`' in line and not line.strip().startswith('#'):
                    out.append(f'{os.path.relpath(p, ROOT)}:{i}')
    return out


class TestB153NoHardcodedSchema:
    def test_no_sql_hardcodes_the_finhack_schema(self):
        offenders = _offenders()
        assert not offenders, f'SQL 写死了库名（db.conf 配别的库名时记录会写进别的库）：{offenders}'

    def test_analysis_insert_uses_unqualified_table(self):
        src = open(os.path.join(ROOT, 'finhack', 'factor', 'default', 'factorAnalyzer.py'), encoding='utf-8').read()
        m = re.search(r'INSERT INTO `(\{table\}|[A-Za-z_]+)`\(`factor_name`', src)
        assert m and 'finhack' not in m.group(1)                     # 修前：INSERT INTO `finhack`.`{table}`
