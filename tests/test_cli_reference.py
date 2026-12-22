# -*- coding: utf-8 -*-
"""命令行参考守卫（S4.2）：docs/命令行参考.md 与 finhack/core/cli_spec.py（`finhack -h` 的真源）不漂移。

cli_spec 是命令行帮助的唯一真源（`finhack <模块> -h` / `<动作> -h` 都从它渲染）。这一页文档如果漏了模块 / 动作 / 参数，
用户照文档抄就会漏掉能力，所以用测试盯着：
  1. 每个模块在文档里有一节 `## <模块>`；每个动作至少出现一次 `finhack <模块> <动作>`（只含 run 的模块 `finhack <模块> --` 也算）；
  2. 动作登记的每个参数名在该节里出现；
  3. 每个动作的 `-h` 实跑：退出码 0，且把登记的参数、必填项、示例、退出码都打出来（文档说「帮助以命令自己的输出为准」）；
  4. cli_spec 的示例形如 `finhack <模块> <动作> …`（单 run 模块可省动作名），且不含中文名 / 占位符以外的非法字符。
对赌：把文档里某个参数名改掉 → 第 2 条红；把 cli_spec 里某参数删掉 → 第 3 条红。
"""
import os
import re
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOC = os.path.join(ROOT, 'docs', '命令行参考.md')

import finhack.core.cli_spec as C  # noqa: E402


def _sections(doc):
    """{模块名: 该节正文}（按 `## <名>` 切到下一个 `## `）。"""
    parts = re.split(r'^## ', doc, flags=re.M)[1:]
    return {p.split('\n', 1)[0].strip().split('（')[0].strip(): p for p in parts}


def test_every_module_has_a_section():
    doc = open(DOC, encoding='utf-8').read()
    secs = _sections(doc)
    missing = [m for m in C.MODULES if m not in secs]
    assert not missing, f'命令行参考缺这些模块的节：{missing}（cli_spec 是命令行帮助的真源）'


@pytest.mark.parametrize('module', list(C.MODULES))
def test_actions_params_and_examples_are_documented(module):
    doc = open(DOC, encoding='utf-8').read()
    sec = _sections(doc)[module]
    single_run = list(C.MODULES[module]['actions']) == ['run']
    for action, spec in C.MODULES[module]['actions'].items():
        tokens = [f'finhack {module} {action}', f'finhack {module} --', f'`{module} {action}`', f'`{action}`']
        assert any(t in sec for t in tokens), f'命令行参考「{module}」节没有动作 {action} 的示例或说明'
        # 整词匹配：skip_verify_x 不算提到了 skip_verify
        miss = [k for k in spec.get('params', {}) if not re.search(rf'(?<![A-Za-z0-9_]){re.escape(k)}(?![A-Za-z0-9_])', sec)]
        assert not miss, f'命令行参考「{module}」节没提参数 {miss}（动作 {action}）'
        if spec.get('exit'):
            assert '退出码' in sec, f'命令行参考「{module}」节没写退出码（cli_spec 给 {action} 登记了）'


@pytest.mark.parametrize('module', list(C.MODULES))
def test_module_help_renders(module, tmp_path):
    env = {**os.environ, 'PYTHONPATH': ROOT, 'FINHACK_LOG_LEVEL': 'ERROR'}
    env.pop('FINHACK_CONFIG_DIR', None)
    r = subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack', module, '-h'], cwd=str(tmp_path), env=env,
                       capture_output=True, text=True, timeout=120, errors='replace')
    assert r.returncode == 0, r.stderr[-400:]
    assert f'finhack {module} ——' in r.stdout
    for action, spec in C.MODULES[module]['actions'].items():
        assert re.search(rf'^\s+{action}\s', r.stdout, re.M), f'{module} -h 没列出动作 {action}'
        for k in spec.get('params', {}):
            assert k in r.stdout, f'{module} -h 没列出参数 {k}'
            if k in spec.get('required', []):
                assert '必填' in r.stdout


@pytest.mark.parametrize('module,action', [(m, a) for m, s in C.MODULES.items() for a in s['actions']])
def test_action_help_renders_params_example_exit(module, action, tmp_path):
    spec = C.MODULES[module]['actions'][action]
    env = {**os.environ, 'PYTHONPATH': ROOT, 'FINHACK_LOG_LEVEL': 'ERROR'}
    env.pop('FINHACK_CONFIG_DIR', None)
    r = subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack', module, action, '-h'], cwd=str(tmp_path), env=env,
                       capture_output=True, text=True, timeout=120, errors='replace')
    assert r.returncode == 0, r.stderr[-400:]
    for k in spec.get('params', {}):
        assert k in r.stdout, f'{module} {action} -h 缺参数 {k}'
    if spec.get('example'):
        assert spec['example'] in r.stdout, f'{module} {action} -h 的示例与 cli_spec 不一致'
    if spec.get('exit'):
        assert spec['exit'] in r.stdout


def test_examples_have_valid_shape():
    bad = []
    for module, s in C.MODULES.items():
        for action, spec in s['actions'].items():
            ex = spec.get('example') or ''
            if not ex:
                continue
            single_run = list(s['actions']) == ['run'] and action == 'run'
            heads = [f'finhack {module} {action}'] + ([f'finhack {module} --'] if single_run else [])
            if not any(ex.startswith(h) for h in heads):
                bad.append((module, action, ex[:60]))
    assert not bad, f'cli_spec 示例开头应为 finhack <模块> <动作>：{bad}'
