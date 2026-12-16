# -*- coding: utf-8 -*-
"""v19（2026-12-16 全面复核）坐实的「命令行入口」缺陷——修前红、修后绿。

  CLI-1  8 个模块的 `-h` 打印的是同一份全局帮助（`finhack factor -h` 里找不到 factor 的参数）。
  CLI-2  模块 / 动作 / 供给侧写错：ModuleNotFoundError / AttributeError 的 traceback。
  CLI-3  `finhack trader`（没写 --vendor = 旧版实盘宿主）在新项目里 KeyError: 'benchmark'。
  CLI-4  必填参数缺失（factor show / analys 的 factor、trader show 的 id、factor mining 的 method / stock25 / stock300）
         是 AttributeError；README 承诺「三种写法等价」，但没进配置的键不认 `--key value`（空格写法）。
  CLI-5  script/docker.sh 把 root/finhack 的 MySQL 绑到 0.0.0.0（云主机上就是公网），数据目录未被 .gitignore 忽略。
  CLI-6  帮助文案泄露内部编号（B10）且已过期；测试的跳过提示指向仓库里不存在的 work/r8_infra.sh。
全部零网络、不碰生产；子进程用例用临时项目。"""
import os
import re
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _core(monkeypatch, argv):
    from finhack.core.core import Core
    core = Core.__new__(Core)
    core.project_path = ''
    core.usage = 'FULL_HELP_PLACEHOLDER'
    monkeypatch.setattr(sys, 'argv', ['finhack'] + argv)
    return core


def _run(argv, cwd, env_extra=None):
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    env.update(env_extra or {})
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=120)


@pytest.fixture(scope='module')
def project(tmp_path_factory):
    """一个按模板新建的真实项目（子进程用例都在它里面跑）。"""
    p = tmp_path_factory.mktemp('cli') / 'proj'
    r = _run(['project', 'create', '-p', str(p)], tmp_path_factory.mktemp('cli'))
    assert r.returncode == 0, r.stderr[-800:]
    return p


# --------------------------------------------------------------------------- cli_spec
class TestCliSpec:
    def test_every_module_help_is_distinct_and_complete(self):
        from finhack.core import cli_spec
        seen = set()
        for m, spec in cli_spec.MODULES.items():
            text = cli_spec.render_module_help(m)
            assert text.startswith(f'finhack {m} —— {spec["summary"]}')
            for a in spec['actions']:
                assert re.search(rf'^  {a:<12}', text, re.M), (m, a)
            for a, aspec in spec['actions'].items():
                for k in aspec.get('params', {}):
                    assert k in text, (m, a, k)
                ex = aspec.get('example')
                if ex:
                    assert ex.startswith(f'finhack {m} '), (m, a, ex)      # 有的动作可省略（如 finhack check --target=data）
            seen.add(text)
        assert len(seen) == len(cli_spec.MODULES)                # 每个模块的帮助各不相同

    def test_action_help_lists_required_params(self):
        from finhack.core import cli_spec
        text = cli_spec.render_action_help('factor', 'mining')
        assert '【必填】' in text and 'stock25' in text and 'stock300' in text and 'method' in text
        assert cli_spec.render_action_help('factor', 'nope') == ''

    def test_builtin_vendors_follow_the_package_layout(self):
        from finhack.core import cli_spec
        assert 'tushare' in cli_spec.builtin_vendors('collector') and 'akshare' in cli_spec.builtin_vendors('collector')
        assert 'backtest' in cli_spec.builtin_vendors('trader') and 'unitrader' in cli_spec.builtin_vendors('trader')
        assert 'lightgbm' in cli_spec.builtin_vendors('trainer')
        assert 'default' not in cli_spec.builtin_vendors('collector')      # 没有 default 实现 → `finhack collector` 要提示
        assert cli_spec.builtin_vendors('nope') == []

    def test_unknown_messages(self):
        from finhack.core import cli_spec
        m = cli_spec.unknown_module_message('fator')
        assert "'fator'" in m and "'factor'" in m and 'project' in m
        v = cli_spec.unknown_vendor_message('collector', 'default', '/p')
        assert "collector" in v and 'default' in v and 'akshare' in v and 'tushare' in v and 'finhack collector run --vendor=tushare' in v
        assert 'collector/default/default_collector.py' in v and '/p' in v


# --------------------------------------------------------------------------- 帮助
class TestScopedHelp:
    @pytest.mark.parametrize('argv, must, must_not', [
        (['factor', '-h'], ['finhack factor ——', 'task_list', 'finhack factor <action> -h'], ['trader run --vendor=backtest']),
        (['factor', 'run', '-h'], ['finhack factor run ——', 'task_list', '【必填】', '退出码'], ['analys_all ——']),
        (['collector', 'fix', '-h'], ['collector fix', '--vendor=tushare', '退出码'], ['factor init']),
        (['factor', 'show', '--factor', 'pe_0', '-h'], ['finhack factor show ——', 'factor'], ['factor run ——']),
        (['trader', '-h'], ['--vendor=backtest', '--vendor=unitrader', 'strategies/{市场}/{策略名}.py'], ['B10', 'B0']),
    ])
    def test_scoped_help(self, monkeypatch, capsys, argv, must, must_not):
        core = _core(monkeypatch, argv)
        with pytest.raises(SystemExit) as ei:
            core.generate_args()
        out = capsys.readouterr().out
        assert ei.value.code == 0
        for k in must:
            assert k in out, (argv, k, out[:300])
        for k in must_not:
            assert k not in out, (argv, k)

    def test_unregistered_module_still_gets_full_help(self, monkeypatch, capsys):
        core = _core(monkeypatch, ['testmodule', '-h'])
        with pytest.raises(SystemExit) as ei:
            core.generate_args()
        assert ei.value.code == 0
        assert 'FinHack 量化框架 - 完整命令帮助' in capsys.readouterr().out

    def test_full_help_has_no_internal_ids_or_stale_notes(self, monkeypatch, capsys):
        core = _core(monkeypatch, [])
        core._show_full_help()
        out = capsys.readouterr().out
        assert not re.search(r'\bB\d{2,3}\b', out)                           # 不再泄露内部编号
        assert 'B10' not in out and '当前版本参数解析报错' not in out
        assert 'finhack factor -h' in out


# --------------------------------------------------------------------------- 参数写法 / 必填 / 动作 / 供给侧
class TestDispatch:
    def test_space_form_for_registered_param(self, monkeypatch):
        from finhack.core.core import build_namespace
        import argparse
        parser = argparse.ArgumentParser(add_help=False)
        parser.add_argument('module')
        parser.add_argument('action', nargs='?', default='run')
        parser.add_argument('--vendor')
        args, cmd = build_namespace(parser, ['factor', 'show', '--factor', 'pe_0'], [], extra_value_keys={'factor'})
        assert args.module == 'factor' and args.action == 'show' and args.factor == 'pe_0' and cmd == {'factor': 'pe_0'}
        # 没登记的键仍不成对吞 token（B12 的约定不变）
        parser2 = argparse.ArgumentParser(add_help=False)
        parser2.add_argument('module')
        parser2.add_argument('action', nargs='?', default='run')
        parser2.add_argument('--vendor')
        args2, cmd2 = build_namespace(parser2, ['factor', 'show', '--factor', 'pe_0'], [])
        assert not hasattr(args2, 'factor') and cmd2 == {}

    def test_unknown_module_exits_2_with_list(self, monkeypatch, tmp_path, capsys):
        monkeypatch.chdir(tmp_path)
        core = _core(monkeypatch, ['bogus'])
        core.generate_args()
        with pytest.raises(SystemExit) as ei:
            core.check_env()
        err = capsys.readouterr().err
        assert ei.value.code == 2 and "'bogus'" in err and 'project / collector' in err

    def test_user_module_name_is_not_rejected(self, monkeypatch, tmp_path, capsys):
        (tmp_path / 'loader').mkdir()
        (tmp_path / 'loader' / 'mymod_loader.py').write_text('')
        monkeypatch.chdir(tmp_path)
        core = _core(monkeypatch, ['mymod'])
        core.generate_args()
        with pytest.raises(SystemExit) as ei:                # 走到原来的「当前目录非项目目录」
            core.check_env()
        assert ei.value.code == 1

    def _dispatch(self, monkeypatch, argv, loader_obj, klass):
        from finhack.core.core import Core
        core = Core.__new__(Core)
        core.args = __import__('types').SimpleNamespace(**{'module': argv[0], 'action': argv[1], 'vendor': None})
        core.action = argv[1]
        core.project_path = ''
        core.module = type('M', (), {})
        core.class_name = 'L'
        monkeypatch.setattr(core.module, 'L', lambda a: loader_obj, raising=False)
        loader_obj.klass = klass
        return core

    def test_unknown_action_exits_2_with_available_actions(self, monkeypatch, capsys):
        class Loader:
            klass = None
        loader = Loader()
        loader.klass = type('K', (), {'list': staticmethod(lambda: 0)})
        core = self._dispatch(monkeypatch, ['factor', 'lst'], loader, loader.klass)
        with pytest.raises(SystemExit) as ei:
            core.do_action()
        err = capsys.readouterr().err
        assert ei.value.code == 2 and "'lst'" in err and "'list'" in err and '可用动作' in err

    def test_missing_required_param_exits_2_with_howto(self, monkeypatch, capsys):
        class Loader:
            klass = None
        loader = Loader()
        called = []
        loader.klass = type('K', (), {'show': staticmethod(lambda: called.append(1) or 0)})
        core = self._dispatch(monkeypatch, ['factor', 'show'], loader, loader.klass)
        with pytest.raises(SystemExit) as ei:
            core.do_action()
        err = capsys.readouterr().err
        assert ei.value.code == 2 and '需要参数 factor' in err and '--factor=值' in err and called == []

    def test_required_param_given_in_any_form_dispatches(self, monkeypatch):
        class Loader:
            klass = None
        got = []
        loader = Loader()
        loader.klass = type('K', (), {'show': staticmethod(lambda: got.append(1) or 0)})
        core = self._dispatch(monkeypatch, ['factor', 'show'], loader, loader.klass)
        core.args.factor = 'pe_0'
        core.do_action()
        assert got == [1]

    def test_user_facing_error_becomes_exit_4_without_traceback(self, monkeypatch, capsys):
        from finhack.library.user_error import UserFacingError
        class Loader:
            klass = None
        loader = Loader()

        def boom():
            raise UserFacingError('回测区间内没有任何行情：先 finhack collector run --vendor=akshare limit=50')
        loader.klass = type('K', (), {'run': staticmethod(boom)})
        core = self._dispatch(monkeypatch, ['trader', 'run'], loader, loader.klass)
        with pytest.raises(SystemExit) as ei:
            core.do_action()
        err = capsys.readouterr().err
        assert ei.value.code == 4 and '先 finhack collector run' in err and 'Traceback' not in err

    def test_module_import_failed_splits_vendor_and_dependency(self, monkeypatch, capsys):
        from finhack.core.core import Core
        core = Core.__new__(Core)
        core.args = __import__('types').SimpleNamespace(module='collector', vendor=None)
        core.project_path = '/p'
        with pytest.raises(SystemExit) as ei:
            core._module_import_failed(ModuleNotFoundError("No module named 'finhack.collector.default'", name='finhack.collector.default'))
        err = capsys.readouterr().err
        assert ei.value.code == 2 and "collector" in err and 'akshare' in err
        with pytest.raises(SystemExit) as ei2:
            core._module_import_failed(ModuleNotFoundError("No module named 'akshare'", name='akshare'))
        assert ei2.value.code == 2 and "pip install akshare" in capsys.readouterr().err
        # finhack 内部其他模块缺失：这里不接管（调用方原样抛出）
        assert core._module_import_failed(ModuleNotFoundError("x", name='finhack.library.nope')) is None


# --------------------------------------------------------------------------- 端到端（子进程）
class TestEndToEnd:
    def test_module_help_is_scoped(self, tmp_path):
        r = _run(['factor', '-h'], tmp_path)
        assert r.returncode == 0
        assert 'finhack factor ——' in r.stdout and 'task_list' in r.stdout and 'finhack trader run' not in r.stdout

    def test_unknown_module_outside_project(self, tmp_path):
        r = _run(['bogus'], tmp_path)
        assert r.returncode == 2 and 'Traceback' not in r.stderr and "'bogus'" in r.stderr

    def test_trader_without_vendor_points_to_backtest(self, project):
        r = _run(['trader'], project)
        assert r.returncode == 2 and 'Traceback' not in r.stderr
        assert '--vendor=backtest' in r.stderr and '--vendor=unitrader' in r.stderr

    def test_collector_without_vendor_lists_vendors(self, project):
        r = _run(['collector'], project)
        assert r.returncode == 2 and 'Traceback' not in r.stderr
        assert 'akshare' in r.stderr and 'tushare' in r.stderr

    def test_bad_vendor_and_bad_action(self, project):
        r = _run(['trader', 'run', '--vendor=nope'], project)
        assert r.returncode == 2 and 'Traceback' not in r.stderr and '--vendor=backtest' in r.stderr
        r = _run(['factor', 'lst'], project)
        assert r.returncode == 2 and 'Traceback' not in r.stderr and "'list'" in r.stderr

    def test_required_param_and_space_form(self, project):
        r = _run(['factor', 'show'], project)
        assert r.returncode == 2 and 'Traceback' not in r.stderr and '需要参数 factor' in r.stderr
        r = _run(['factor', 'show', '--factor', 'pe_0'], project)
        assert r.returncode == 0 and 'Traceback' not in r.stderr, r.stderr[-600:]
        assert "matrix_list: ['pe_0']" in r.stdout
        r = _run(['trader', 'show', '--id', 'nope'], project)
        assert r.returncode == 2 and 'Traceback' not in r.stderr and '未找到回测结果' in r.stdout + r.stderr


# --------------------------------------------------------------------------- docker.sh / 文案
class TestRepoHygiene:
    def test_docker_sh_binds_loopback_and_ignores_data_dirs(self):
        sh = open(os.path.join(ROOT, 'script', 'docker.sh'), encoding='utf-8').read()
        ports = re.findall(r'-p\s+([^:\s]+):([^:\s]+):(\d+)', sh)
        assert ports and all(host == '127.0.0.1' for host, _p, _q in ports), ports      # 修前：3307:3306（0.0.0.0）
        assert 'mysql:latest' in sh and 'redis:latest' in sh
        gi = open(os.path.join(ROOT, '.gitignore'), encoding='utf-8').read()
        assert 'database/mysql-data/' in gi and 'database/redis-data/' in gi

    def test_tests_do_not_point_to_missing_scripts(self):
        missing = []
        for name in os.listdir(os.path.join(ROOT, 'tests')):
            if not name.endswith('.py'):
                continue
            text = open(os.path.join(ROOT, 'tests', name), encoding='utf-8').read()
            for m in re.finditer(r'(?:bash|sh)\s+(work/[\w./-]+\.sh)', text):
                if not os.path.exists(os.path.join(ROOT, m.group(1))):
                    missing.append((name, m.group(1)))
        assert missing == []
