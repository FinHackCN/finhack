# -*- coding: utf-8 -*-
"""examples/ 三个脚本必须真的能跑（README 说它们是「可运行示例」）：在放了演示数据包的全新项目里各跑一次。"""
import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EX = os.path.join(ROOT, 'examples')


def _run(argv, cwd, timeout=600):
    env = {**os.environ, 'PYTHONPATH': ROOT, 'FINHACK_LOG_LEVEL': 'ERROR'}
    env.pop('FINHACK_CONFIG_DIR', None)
    return subprocess.run(argv, cwd=str(cwd), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                          errors='replace', timeout=timeout)


def _cli(argv, cwd, timeout=600):
    return _run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd, timeout)


@pytest.fixture(scope='module')
def seeded(tmp_path_factory):
    p = tmp_path_factory.mktemp('ex') / 'proj'
    assert _cli(['project', 'create', '-p', str(p)], tmp_path_factory.mktemp('exb')).returncode == 0
    assert _cli(['demo', 'init', '-p', str(p)], p).returncode == 0
    assert _cli(['factor', 'init', 'codes=600036.SH,000001.SZ'], p).returncode == 0
    return p


def test_write_db_from_free_source_tmp_mode(tmp_path):
    r = _run([sys.executable, os.path.join(EX, 'write_db_from_free_source.py')], tmp_path)
    assert r.returncode == 0, r.stderr[-600:]
    assert 'Traceback' not in r.stderr


def test_data_interface_examples(seeded, tmp_path):
    r = _run([sys.executable, os.path.join(EX, 'data_interface_examples.py'), '-p', str(seeded)], tmp_path)
    assert r.returncode == 0, r.stderr[-600:]
    assert '[1] 股票列表 100 只' in r.stdout and '[5] 2024-01 交易日历' in r.stdout and 'Traceback' not in r.stderr


def test_run_backtest_example(seeded, tmp_path):
    r = _run([sys.executable, os.path.join(EX, 'run_backtest.py'), '-p', str(seeded), '--start', '2025-01-02', '--end', '2025-03-31', '--show'], tmp_path)
    assert r.returncode == 0, r.stderr[-600:]
    assert '回测绩效 - 总收益' in r.stdout + r.stderr and '最近一次回测结果：data/backtest/' in r.stdout
    assert '总收益:' in r.stdout and 'Traceback' not in r.stderr


def test_examples_dir_has_no_2023_leftovers():
    assert not os.path.exists(os.path.join(EX, 'demo-project'))
    names = sorted(f for f in os.listdir(EX) if f.endswith('.py') and f != '__init__.py')
    assert names == ['data_interface_examples.py', 'run_backtest.py', 'write_db_from_free_source.py']
