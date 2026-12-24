# -*- coding: utf-8 -*-
"""新项目里并存的两个策略目录要写清楚各管什么（B173，2026-12-16）。

修之前：模板里 `strategy/`（旧版实盘宿主读 strategy/<名称>.py）与 `strategies/`（回测 / 模拟盘读 strategies/{市场}/）
并存，没有任何说明；新用户不知道该往哪放、为什么有两个。修之后：模板 `strategy/README.md` 讲清两个目录各被谁读、
策略写法有何不同，建项目后的提示也指过去；README 里提到的每个路径在模板里都得真实存在（防止说明与模板漂移）。

旧宿主目录按决定保留（删掉会断还在用旧版宿主的项目）。模板 `trader/rqalpha` 这份旧副本会遮蔽框架自带的新版
rqalpha 宿主一事（B176）在 v24 已按用户决定处理：模板里的副本删掉，新项目的 `--vendor=rqalpha` 直接用框架自带的新版；
这里锁住「说明改成了历史说明」（旧项目自带的副本仍然优先，删掉即可）。"""
import os
import re
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')


def _readme():
    return open(os.path.join(TEMPLATE, 'strategy', 'README.md'), encoding='utf-8').read()


class TestTemplateReadme:
    def test_readme_exists_and_explains_both_directories(self):
        text = _readme()
        assert 'strategies/{市场}/{策略名}.py' in text and 'strategy/{策略名}.py' in text
        assert '--vendor=backtest' in text and '--vendor=unitrader' in text and '__strategy__' in text
        assert '旧版实盘宿主' in text and '不能互相搬' in text                 # 两套接口不同，要说清

    def test_every_path_the_readme_mentions_exists_in_the_template(self):
        text = _readme()
        paths = set(re.findall(r'`((?:strategies|strategy|trader)/[^`*{]+)`', text))
        assert paths, 'README 里应当用反引号标出路径'
        missing = [p for p in sorted(paths) if not os.path.exists(os.path.join(TEMPLATE, p))]
        assert not missing, missing

    def test_readme_states_that_old_projects_may_still_carry_the_rqalpha_copy(self):
        """v24（B176）：模板里的旧副本已删；说明改成历史说明——旧项目自带的副本仍然优先，删掉即可。"""
        text = _readme()
        assert 'trader/rqalpha' in text and '项目里的副本优先' in text
        assert '删掉那个目录即可' in text and '--vendor=rqalpha' in text

    def test_legacy_host_dirs_are_kept(self):
        """按决定保留：qmt / miniqmt / sim 框架里没有，删了这些 --vendor 就没了；rqalpha 框架自带新版，模板副本已删（B176）。"""
        for d in ('trader/qmt', 'trader/miniqmt', 'trader/sim', 'strategy', 'strategies/cn_stock'):
            assert os.path.isdir(os.path.join(TEMPLATE, d)), d
        assert not os.path.exists(os.path.join(TEMPLATE, 'trader', 'rqalpha'))


class TestProjectCreate:
    def test_next_steps_mention_both_directories(self):
        from finhack.core.core import project_next_steps
        text = project_next_steps('/p')
        assert 'strategies/{市场}/{策略名}.py' in text and 'strategy/' in text and 'strategy/README.md' in text

    @pytest.fixture(scope='class')
    def created(self, tmp_path_factory):
        p = tmp_path_factory.mktemp('v20s') / 'proj'
        env = dict(os.environ)
        env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
        r = subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack', 'project', 'create', '-p', str(p)],
                           cwd=str(tmp_path_factory.mktemp('v20sb')), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           text=True, timeout=120)
        assert r.returncode == 0, r.stderr[-600:]
        return p, r.stdout

    def test_readme_is_copied_into_new_project(self, created):
        p, out = created
        assert os.path.exists(os.path.join(p, 'strategy', 'README.md'))
        assert 'strategies/{市场}/{策略名}.py' in out and 'strategy/README.md' in out

    def test_trader_run_without_vendor_still_points_to_the_new_hosts(self, created):
        """v19 的守护：旧版宿主的提示要写明该用哪个 --vendor、策略该放哪。"""
        p, _out = created
        env = dict(os.environ)
        env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
        env['FINHACK_LOG_LEVEL'] = 'ERROR'
        r = subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack', 'trader', 'run'], cwd=p, env=env,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=120)
        assert r.returncode == 2 and 'Traceback' not in r.stderr
        assert 'strategy/<策略名>.py' in r.stderr and '--vendor=backtest' in r.stderr


class TestDocs:
    def test_strategy_doc_explains_the_legacy_directory(self):
        text = open(os.path.join(ROOT, 'docs', '回测与策略.md'), encoding='utf-8').read()
        assert 'strategy/README.md' in text and '旧版实盘宿主' in text
