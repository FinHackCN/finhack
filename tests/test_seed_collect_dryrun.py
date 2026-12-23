# -*- coding: utf-8 -*-
"""seed-collect 工作流三步脚本的本机干跑（2026-12-24，首跑失败后加）：不联网，用假的 finhack 模拟采集的三种结局，
实跑工作流里的「采集」「校验」「打包」脚本。静态核对（test_seed_collect_workflow.py）看不出这些毛病——首跑时它们都在：
  - 采集：`if cmd; then …; fi; rc=$?` 取到的是 if 语句的退出码（恒 0）→ 三次都失败却当成功；
         退出码靠 PIPESTATUS 取时必须显式开 pipefail；每轮要重置 rc（否则「先失败后续采成功」被判成失败）；
         「一只都采不了」重试没有用，必须立刻停（不要白等 10 分钟）；
  - 校验：一个 K 线文件都没有曾报「错误 0」并退出 0；
  - 打包：`cp -r data/market "$NAME/data"` 把 market 复制成了 data（包内少了 market 一层，finhack demo init 用不了）。"""
import hashlib
import os
import shutil
import subprocess
import sys
import tarfile
import textwrap
import time

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF = os.path.join(ROOT, '.github', 'workflows', 'seed-collect.yml')
SCRIPT = os.path.join(ROOT, 'script', 'validate_market_data.py')


@pytest.fixture(scope='module')
def steps():
    yaml = pytest.importorskip('yaml')
    d = yaml.safe_load(open(WF, encoding='utf-8'))
    job = d['jobs']['collect']['steps']
    return (next(s for s in job if s.get('name', '').startswith('新建项目并采集'))['run'],
            next(s for s in job if s.get('name', '').startswith('打包'))['run'])


def _fake_finhack(home, mode):
    bindir = os.path.join(home, 'bin')
    os.makedirs(bindir)
    lines = ['#!/bin/bash', 'case "$1" in', '  project) mkdir -p "$4" ;;', '  check) exit 0 ;;', '  collector)',
             '    n=$(cat "$HOME/.n" 2>/dev/null || echo 0); n=$((n+1)); echo $n > "$HOME/.n"',
             '    if [ "%s" = ok ]; then echo "采集完成：ok=30"; exit 0; fi' % mode,
             '    if [ "%s" = ratelimit ] && [ "$n" -ge 2 ]; then echo "采集完成：ok=30"; exit 0; fi' % mode]
    if mode == 'ratelimit':
        lines.append('    echo "连续失败触发熔断，后面的标的没有采（重跑会从断点续抓）"; exit 3')
    else:
        lines.append('    echo "【finhack】采集中止：股票列表获取失败（JSONDecodeError: Expecting value: line 1 column 1 (char 0)）'
                     '——一只都采不了，本次没有写入任何行情。" >&2; exit 3')
    lines += ['    ;;', 'esac']
    open(os.path.join(bindir, 'finhack'), 'w', encoding='utf-8').write('\n'.join(lines) + '\n')
    os.chmod(os.path.join(bindir, 'finhack'), 0o755)
    return bindir


@pytest.mark.parametrize('mode, want_rc, want_calls, want_sleep, want_annotation', [
    ('ok', 0, 1, False, False),                  # 一次成功
    ('ratelimit', 0, 2, True, False),            # 第一次熔断（已采到一部分）→ 等 5 分钟续采 → 成功
    ('blocked', 3, 1, False, True),              # 一只都采不了 → 立刻停、退出码 3、不睡、写注释
])
def test_collect_step(steps, mode, want_rc, want_calls, want_sleep, want_annotation):
    collect, _ = steps
    home = tempfile_mk()
    try:
        bindir = _fake_finhack(home, mode)
        sleep_log = os.path.join(home, 'slept')
        env = dict(os.environ, HOME=home, PATH=bindir + ':/usr/bin:/bin', LIMIT='30', START='20190101', SLEEP_LOG=sleep_log, BASH_ENV='/dev/null')
        # 不带 -o pipefail 跑：工作流脚本必须自己开 pipefail（GitHub 的 bash 默认开着，别的环境未必）
        t0 = time.time()
        r = subprocess.run(['bash', '-c', collect.replace('sleep 300', 'echo 300 >> "$SLEEP_LOG"')], env=env,
                           capture_output=True, text=True, timeout=120)
        calls = int(open(os.path.join(home, '.n')).read()) if os.path.exists(os.path.join(home, '.n')) else 0
        assert r.returncode == want_rc, (mode, r.returncode, r.stdout[-300:], r.stderr[-300:])
        assert calls == want_calls and os.path.exists(sleep_log) == want_sleep, (mode, calls)
        assert ('::error title=采集没有开始' in r.stdout) == want_annotation
        assert time.time() - t0 < 20
    finally:
        shutil.rmtree(home, ignore_errors=True)


def test_validator_step_fails_when_no_kline_file(tmp_path):
    (tmp_path / 'data' / 'market').mkdir(parents=True)
    r = subprocess.run([sys.executable, SCRIPT, str(tmp_path)], capture_output=True, text=True,
                       env=dict(os.environ, PYTHONPATH=ROOT, FINHACK_LOG_LEVEL='ERROR'), timeout=120)
    assert r.returncode == 1 and '没有任何 K 线文件' in r.stdout, (r.returncode, r.stdout[-300:])


def test_package_step_layout_and_sha256(steps, tmp_path):
    _, package = steps
    proj = tmp_path / 'seed_proj'
    k = proj / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024'
    k.mkdir(parents=True)
    (k / '600036.SH.csv').write_text('x\n', encoding='utf-8')
    ws = tmp_path / 'ws'
    ws.mkdir()
    env = dict(os.environ, HOME=str(proj), LIMIT='30', START='20190101', GITHUB_WORKSPACE=str(ws))
    r = subprocess.run(['bash', '-c', textwrap.dedent(package)], cwd=str(proj), env=env, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-400:]
    tgz = [f for f in os.listdir(str(ws)) if f.endswith('.tar.gz')]
    assert len(tgz) == 1
    names = tarfile.open(str(ws / tgz[0])).getnames()
    top = names[0].split('/')[0]
    assert top.startswith('finhack-demo-akshare30-')
    assert any(n.startswith(top + '/data/market/kline/') for n in names), names[:5]      # finhack demo init 认的布局
    assert not any(n.startswith(top + '/data/kline/') for n in names)
    digest = hashlib.sha256((ws / tgz[0]).read_bytes()).hexdigest()
    assert (ws / (tgz[0] + '.sha256')).read_text().split()[0] == digest
    assert (ws / (top + '.sha256.txt')).is_file()


def tempfile_mk():
    import tempfile
    return tempfile.mkdtemp(prefix='seedb_')
