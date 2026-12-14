# -*- coding: utf-8 -*-
"""模板 args.conf 的覆盖面（2026-12-14 示例配置审计后补的守护）。

新项目的 data/config/args.conf 是用户认识「这个模块有哪些参数能配」的唯一入口。审计发现代码在读的参数里有 29 个
模板完全没提（kline 的 market / freq / year / force / append、akshare 的 limit / overwrite / backfill / output …、
trainer 的 freq / market / matrix_list / vector_list、unitrader 的 channel / paper_match …），用户只能翻源码；
另有 2 个死键（globalarg、features）和 1 个死段（[backtest]，没有这个命令行模块）。
这里守两件事：
  1. 框架代码按模块读取的每个参数键，模板 args.conf 里都要出现（启用着，或以「# key=value」注释示例的形式给出）；
  2. 模板里启用着的每个键都有代码在读（不让死键回来），每个段名对应一个真实存在的命令行模块。
不联网、不碰生产。"""
import ast
import collections
import os
import re

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONF = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project', 'data', 'config', 'args.conf')
MODULES = ('project', 'collector', 'check', 'kline', 'factor', 'trader', 'trainer', 'server', 'helper', 'testmodule')
# 命令行框架自己的参数（不是模块配置）与框架内部用的键
CORE_KEYS = {'module', 'action', 'background', 'project_path', 'vendor', 'section', 'version', 'log_level', '_cmdline_args',
             'background_pid', 'task_id', 'p'}
# 独立脚本（自带 argparse，参数不来自 args.conf）
STANDALONE = ('paper_replay.py', 'paper_reconcile.py')


def _conf(path):
    """-> (启用的键 {module: {key}}, 注释示例的键 {module: {key}}, 段名列表)。[global] 对所有模块生效。"""
    active, commented, sections, cur = collections.defaultdict(set), collections.defaultdict(set), [], None
    for raw in open(path, encoding='utf-8'):
        s = raw.strip()
        if s.startswith('[') and s.endswith(']'):
            cur = s[1:-1].strip(); sections.append(cur); continue
        if cur is None:
            continue
        m = re.match(r'^#+\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$', s)
        if m:
            commented[cur.split('-')[0]].add(m.group(1)); continue
        if not s or s.startswith('#'):
            continue
        if '=' in s:
            active[cur.split('-')[0]].add(s.split('=', 1)[0].strip())
    for d in (active, commented):
        g = set(d.get('global', ()))
        for k in d:
            d[k] |= g
    return active, commented, sections


def _is_args(node):
    if isinstance(node, ast.Name) and node.id == 'args':
        return True
    return isinstance(node, ast.Attribute) and node.attr == 'args' and not (isinstance(node.value, ast.Name) and node.value.id == 'request')


def _reads():
    """模块 -> {键}（框架代码里对参数对象的读取：args.k / self.args.k / getattr(args, 'k') / hasattr / args['k']）。"""
    out = collections.defaultdict(set)

    class V(ast.NodeVisitor):
        def __init__(self, mod):
            self.mod = mod

        def visit_Attribute(self, node):
            # args.get('k', …) 读的是键 k，不是名为 get 的参数（父节点 visit_Call 已把它标记）
            if isinstance(node.ctx, ast.Load) and _is_args(node.value) and not getattr(node, '_call_func', False):
                out[self.mod].add(node.attr)
            self.generic_visit(node)

        def visit_Subscript(self, node):
            if isinstance(node.ctx, ast.Load) and _is_args(node.value) and isinstance(node.slice, ast.Constant) \
                    and isinstance(node.slice.value, str):
                out[self.mod].add(node.slice.value)
            self.generic_visit(node)

        def visit_Call(self, node):
            f = node.func
            if isinstance(f, ast.Attribute) and f.attr == 'get' and _is_args(f.value):
                f._call_func = True                      # dict 形式的参数对象：args.get('k', default)
                if node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
                    out[self.mod].add(node.args[0].value)
            if isinstance(f, ast.Name) and f.id in ('getattr', 'hasattr') and len(node.args) >= 2 and _is_args(node.args[0]) \
                    and isinstance(node.args[1], ast.Constant) and isinstance(node.args[1].value, str) \
                    and node.args[1].value != 'get':             # hasattr(args, 'get')：探的是 dict 接口，不是参数 get
                out[self.mod].add(node.args[1].value)
            self.generic_visit(node)

    pkg = os.path.join(ROOT, 'finhack')
    for dp, dn, fn in os.walk(pkg):
        dn[:] = [d for d in dn if d not in ('__pycache__', 'dashboard', 'static')]
        for f in fn:
            if not f.endswith('.py') or f in STANDALONE:
                continue
            p = os.path.join(dp, f)
            try:
                tree = ast.parse(open(p, encoding='utf-8', errors='replace').read())
            except SyntaxError:
                continue
            rel = os.path.relpath(p, pkg).replace(os.sep, '/')
            parts = rel.split('/')
            if rel.startswith('widgets/templates/empty_project/') and len(parts) > 3:
                mod = parts[3] if parts[3] in MODULES else None          # 模板里项目自己的模块（testmodule / trader …）
            else:
                mod = next((x for x in parts if x in MODULES), None)
            if mod is None:
                continue
            if any(isinstance(n, ast.Call) and (getattr(n.func, 'attr', None) == 'ArgumentParser' or getattr(n.func, 'id', None) == 'ArgumentParser')
                   for n in ast.walk(tree)):
                continue                                               # 自带 argparse 的独立脚本
            V(mod).visit(tree)
    return out


@pytest.fixture(scope='module')
def scanned():
    return _conf(CONF), _reads()


class TestEveryReadKeyIsDocumented:
    def test_keys_read_by_code_appear_in_the_template(self, scanned):
        (active, commented, _sections), reads = scanned
        missing = collections.defaultdict(set)
        for mod, keys in reads.items():
            for k in keys:
                if k in CORE_KEYS or k.startswith('_') or not k.isidentifier():
                    continue
                if k not in active.get(mod, ()) and k not in commented.get(mod, ()):
                    missing[mod].add(k)
        assert not missing, ('框架代码在读、模板 args.conf 却没提的参数键（启用或写成「# key=value」示例都算提了）：%s'
                             % {m: sorted(v) for m, v in missing.items()})


class TestNothingDeadInTheTemplate:
    def test_active_keys_are_all_read_somewhere(self, scanned):
        (active, _commented, _sections), reads = scanned
        read_all = set().union(*reads.values()) if reads else set()
        dead = sorted(k for mod, ks in active.items() for k in ks if k not in read_all and k not in CORE_KEYS)
        assert dead == [], '模板 args.conf 里启用着、却没有任何代码读的键：%s（删掉或改成注释示例）' % dead

    def test_every_section_belongs_to_a_real_module(self, scanned):
        (_active, _commented, sections), _reads_ = scanned
        bad = [s for s in sections if s.split('-')[0] != 'global' and s.split('-')[0] not in MODULES]
        assert bad == [], 'args.conf 里有对应命令行模块并不存在的段：%s' % bad

    def test_sections_are_valid_config_and_numbers_parse(self, scanned):
        import configparser
        cp = configparser.ConfigParser()
        cp.read(CONF, encoding='utf-8')
        assert cp.has_section('trader') and cp.has_section('trainer') and cp.has_section('server') and cp.has_section('kline')
        for key in ('open_tax', 'close_tax', 'open_commission', 'close_commission', 'close_today_commission',
                    'min_commission', 'slip', 'cash', 'order_volume_ratio'):
            float(cp['trader'][key])                                    # 带引号 / 尾随逗号的数值在这里就会炸（B04）
        assert cp['trader']['sliptype'] in ('pricerelated', 'fixed')
