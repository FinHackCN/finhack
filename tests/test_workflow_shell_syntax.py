# -*- coding: utf-8 -*-
"""所有 GitHub Actions 工作流里 `run:` 脚本的 bash 语法检查（2026-12-24）。

release.yml 首跑时最后一条输出语句嵌套引号没配平：Release 和附件其实都已经建好，bash 解析到那一行却报
「unexpected EOF while looking for matching quote」、退出码 2，工作流红。这类问题 `bash -n` 在提交前就能拦住。
逐个 step 单独检查；`${{ … }}` 表达式换成占位符再查（它们在运行前就被替换，不是 bash 语法）。零网络。"""
import glob
import os
import re
import subprocess

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF = os.path.join(ROOT, '.github', 'workflows')
EXPR = re.compile(r'\$\{\{.*?\}\}', re.S)


def _scripts():
    yaml = pytest.importorskip('yaml')
    out = []
    for f in sorted(glob.glob(os.path.join(WF, '*.yml'))):
        d = yaml.safe_load(open(f, encoding='utf-8'))
        for job, j in (d.get('jobs') or {}).items():
            shell_default = ((j.get('defaults') or {}).get('run') or {}).get('shell') or 'bash'
            for i, s in enumerate(j.get('steps') or []):
                if not s.get('run'):
                    continue
                out.append((os.path.basename(f), job, i, s.get('shell') or shell_default, s['run']))
    return out


def test_found_enough_scripts():
    assert len(_scripts()) >= 20, '没找到足够多的 run 脚本，检查方式可能失效了'


def test_every_run_script_passes_bash_n():
    bad = []
    for wf, job, i, shell, run in _scripts():
        assert shell.split()[0] in ('bash', 'sh'), (wf, job, i, shell)      # 别的 shell 这个守卫不认，要单独写
        r = subprocess.run(['bash', '-n'], input=EXPR.sub('GHA_EXPR', run), capture_output=True, text=True, timeout=30)
        if r.returncode != 0:
            bad.append('%s / %s / step %d: %s' % (wf, job, i, r.stderr.strip().splitlines()[-1][:160]))
    assert not bad, 'run 脚本有 bash 语法错误：\n' + '\n'.join(bad)
