# -*- coding: utf-8 -*-
"""P1 回滚脚本 v2：strip 指标模块中的全部 @factor_node 声明块（括号配平状态机，可靠）。
用法：python strip_factor_node.py [--dry]"""
import sys

FILES = [
    '/data/ssd2/finhack-dev/demo_project/indicators/_common/x1d/ts_talib.py',
    '/data/ssd2/finhack-dev/demo_project/indicators/cn_stock/x1d/ts_talib.py',
    '/data/ssd2/finhack-dev/demo_project/indicators/_common/x1d/basics.py',
    '/data/ssd2/finhack-dev/demo_project/indicators/cn_stock/x1d/basics.py',
    '/data/ssd2/finhack-dev/demo_project/indicators/_common/x1d/extend.py',
    '/data/ssd2/finhack-dev/demo_project/indicators/cn_stock/x1d/extend.py',
]
IMPORT_LINE = 'from finhack.factor.default.nodeRegistry import factor_node'

dry = '--dry' in sys.argv
for p in FILES:
    lines = open(p).readlines()
    out, depth, n = [], 0, 0
    for ln in lines:
        if depth == 0 and ln.startswith('@factor_node('):
            depth = ln.count('(') - ln.count(')')
            n += 1
            continue
        if depth > 0:                       # 声明块续行
            depth += ln.count('(') - ln.count(')')
            continue
        if ln.strip() == IMPORT_LINE:
            continue
        out.append(ln)
    print(f'{p}: strip {n} 处声明 + import' + ('（dry）' if dry else ''))
    if not dry and n:
        open(p, 'w').writelines(out)
print('done' if not dry else 'dry-run only')
