# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，走查 H1 / H2 / H3）：写死的作者机器路径。

原来 dashboard API（finhack/server/default/api.py）与函数式 API（finhack/api/functional.py）里写死了
作者机器上的目录：生产源码树 /mnt/ssd2/finhack-dev/finhack、生产项目 /mnt/ssd2/finhack-dev/demo_project、
它的 data/cache、pkl 写锁 /data/ssd2/finhack-dev/demo_project/data/cache/runtime/update_all.lock、
外部引擎解释器 /root/anaconda3/envs/<env>/bin/python、调度器配置 /data/ssd2/finhack-dc/scheduler/tasks.yaml。
后果：作者机器上别的项目的 dashboard / 函数式 API 被带到生产项目上（B07 同类）；别的机器上这些目录都不存在，
写库接口 500、函数式 API import 不上 runtime、外部引擎子进程 FileNotFoundError。

原则：路径取自「已安装的 finhack 包」「当前项目」「当前解释器」；在原作者机器上以原项目启动时，
得到的路径与原来写死的逐个相同；确定不了就给出中文指引，不落到任何别的项目上。

全部零网络、不碰生产配置：需要 runtime 的地方用桩或临时目录；需要进程级隔离的用例在子进程里 import。
"""
import builtins
import json
import os
import subprocess
import sys
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AUTHOR_PATH_PREFIXES = ('/mnt/ssd2/finhack-dev', '/data/ssd2/finhack-dev', '/root/anaconda3', '/data/ssd2/finhack-dc')
EDITED = ['finhack/server/default/api.py', 'finhack/api/functional.py', 'finhack/trader/freqtrade/freqtrade_trader.py']


def _code_lines(path):
    """去掉行内注释后的代码行（写死的路径只允许出现在「原来写死的是…」这类说明里）。"""
    with open(path, encoding='utf-8') as f:
        for line in f:
            code = line.split('#', 1)[0]
            if code.strip():
                yield code


def _stub_runtime(monkeypatch, base_dir):
    """把 runtime.constant 换成只带 BASE_DIR 的桩（conftest 的桩里 BASE_DIR 是 /tmp/dummy）。"""
    mod = types.ModuleType('runtime.constant')
    mod.BASE_DIR = base_dir
    mod.DATA_DIR = (base_dir or '') + '/data/'
    monkeypatch.setitem(sys.modules, 'runtime.constant', mod)


def _no_runtime(monkeypatch):
    for name in list(sys.modules):
        if name == 'runtime' or name.startswith('runtime.'):
            monkeypatch.delitem(sys.modules, name)

    real_import = builtins.__import__

    def _no_import(name, *a, **k):
        if name == 'runtime' or name.startswith('runtime.'):
            raise ImportError('runtime 不可导入（模拟：没在项目里启动过）')
        return real_import(name, *a, **k)
    monkeypatch.setattr(builtins, '__import__', _no_import)


def _make_project(path):
    path.mkdir(parents=True, exist_ok=True)
    (path / 'data' / 'cache').mkdir(parents=True, exist_ok=True)
    (path / '.proj').write_text('', encoding='utf-8')
    return str(path)


# ---------------------------------------------------------------- 源码里不再写死作者机器上的路径

class TestNoAuthorMachinePathsInCode:
    @pytest.mark.parametrize('rel', EDITED)
    def test_no_hardcoded_paths_outside_comments(self, rel):
        hits = [l.strip()[:120] for l in _code_lines(os.path.join(ROOT, rel))
                if any(p in l for p in AUTHOR_PATH_PREFIXES)]
        assert hits == [], '代码里还写死着作者机器上的路径：%s' % hits

    def test_runtime_paths_module_has_no_import_side_effects(self):
        before_path = list(sys.path)
        before_modules = {k for k in sys.modules if k == 'runtime' or k.startswith('runtime.')}
        import finhack.library.runtime_paths as rp
        assert sys.path == before_path
        assert {k for k in sys.modules if k == 'runtime' or k.startswith('runtime.')} == before_modules
        for name in ('project_dir', 'package_dir', 'import_dirs', 'ensure_importable', 'data_dir',
                     'pkl_lock_path', 'vendor_python', 'dc_tasks_yaml', 'looks_like_project'):
            assert callable(getattr(rp, name))


# ---------------------------------------------------------------- 解析规则

class TestProjectDir:
    def test_runtime_base_dir_wins(self, monkeypatch, tmp_path):
        from finhack.library import runtime_paths as rp
        _stub_runtime(monkeypatch, str(tmp_path))
        assert rp.project_dir() == str(tmp_path)

    def test_env_var_then_cwd_then_none(self, monkeypatch, tmp_path):
        from finhack.library import runtime_paths as rp
        _no_runtime(monkeypatch)
        monkeypatch.chdir(tmp_path)                               # 当前目录不像 finhack 项目
        monkeypatch.delenv('FINHACK_PROJECT_PATH', raising=False)
        assert rp.project_dir() is None
        (tmp_path / 'data' / 'config').mkdir(parents=True)
        (tmp_path / 'data' / 'config' / 'constant.conf').write_text('BASE_DIR=1\n', encoding='utf-8')
        assert rp.project_dir() == str(tmp_path)                  # 当前目录像个项目
        other = _make_project(tmp_path / 'other')
        monkeypatch.setenv('FINHACK_PROJECT_PATH', other)
        assert rp.project_dir() == other                          # 环境变量优先于当前目录
        monkeypatch.setenv('FINHACK_PROJECT_PATH', str(tmp_path / 'not_a_project'))
        assert rp.project_dir() == str(tmp_path)                  # 环境变量指的目录不像项目 → 不用

    def test_data_dir_and_lock_follow_the_project(self, monkeypatch, tmp_path):
        from finhack.library import runtime_paths as rp
        _stub_runtime(monkeypatch, str(tmp_path))
        assert rp.data_dir() == os.path.join(str(tmp_path), 'data')
        assert rp.pkl_lock_path() == os.path.join(str(tmp_path), 'data', 'cache', 'runtime', 'update_all.lock')
        _no_runtime(monkeypatch)
        monkeypatch.delenv('FINHACK_PROJECT_PATH', raising=False)
        monkeypatch.chdir(tmp_path.parent)
        assert rp.data_dir() is None and rp.pkl_lock_path() is None


class TestImportDirs:
    def test_only_existing_dirs_added_in_the_original_order(self, monkeypatch, tmp_path):
        from finhack.library import runtime_paths as rp
        proj = _make_project(tmp_path / 'proj')
        _stub_runtime(monkeypatch, proj)
        pkg = rp.package_dir()
        monkeypatch.setattr(sys, 'path', [p for p in sys.path if not p.startswith(proj) and p != pkg])
        before = list(sys.path)
        added = rp.ensure_importable()
        assert added == [rp.package_dir(), proj, os.path.join(proj, 'data', 'cache')]
        assert sys.path[:3] == [os.path.join(proj, 'data', 'cache'), proj, rp.package_dir()]
        assert sys.path[3:] == before
        assert rp.ensure_importable() == []                       # 已在的不重复加

    def test_missing_dirs_are_not_added(self, monkeypatch, tmp_path):
        from finhack.library import runtime_paths as rp
        _stub_runtime(monkeypatch, str(tmp_path / 'does_not_exist'))
        added = rp.ensure_importable()
        assert set(added) <= {rp.package_dir()}
        assert not any('does_not_exist' in p for p in sys.path)


class TestVendorPython:
    def test_priority_env_vendor_then_env_then_author_default_then_current(self, monkeypatch, tmp_path):
        from finhack.library import runtime_paths as rp
        monkeypatch.delenv('FINHACK_VENDOR_PY', raising=False)
        monkeypatch.delenv('FINHACK_VENDOR_PY_RQALPHA', raising=False)
        # 模拟「别的机器」：两个 env 原来的路径都不存在（本机就是作者机器，真路径都在，所以两个都要替换）→ 当前解释器
        gone = str(tmp_path / 'no_such_env' / 'bin' / 'python')
        monkeypatch.setitem(rp._VENDOR_DEFAULT_PY, 'finhack', gone)
        monkeypatch.setitem(rp._VENDOR_DEFAULT_PY, 'finhack-dev', gone)
        assert rp.vendor_python('finhack', 'rqalpha') == sys.executable
        assert rp.vendor_python('finhack-dev', 'lean') == sys.executable
        # 原路径存在 → 沿用（作者机器上行为不变）
        fake = tmp_path / 'anaconda3' / 'envs' / 'finhack' / 'bin' / 'python'
        fake.parent.mkdir(parents=True)
        fake.write_text('', encoding='utf-8')
        monkeypatch.setitem(rp._VENDOR_DEFAULT_PY, 'finhack', str(fake))
        assert rp.vendor_python('finhack', 'rqalpha') == str(fake)
        assert rp.vendor_python('finhack-dev', 'lean') == sys.executable        # 另一个 env 的原路径仍不存在
        # 环境变量优先
        monkeypatch.setenv('FINHACK_VENDOR_PY', '/opt/all/python')
        assert rp.vendor_python('finhack', 'rqalpha') == '/opt/all/python'
        monkeypatch.setenv('FINHACK_VENDOR_PY_RQALPHA', '/opt/rqalpha/python')
        assert rp.vendor_python('finhack', 'rqalpha') == '/opt/rqalpha/python'
        assert rp.vendor_python('finhack', 'backtrader') == '/opt/all/python'

    def test_on_the_author_machine_the_original_interpreters_are_kept(self):
        """作者机器上原来的解释器路径存在时原样沿用——生产 dashboard 用到的值不变。"""
        from finhack.library import runtime_paths as rp
        originals = {'finhack': '/root/anaconda3/envs/finhack/bin/python',
                     'finhack-dev': '/root/anaconda3/envs/finhack-dev/bin/python'}
        assert rp._VENDOR_DEFAULT_PY == originals
        checked = 0
        for env_name, original in originals.items():
            if os.path.isfile(original):
                assert rp.vendor_python(env_name, 'rqalpha') == original
                checked += 1
        if not checked:
            pytest.skip('这台机器上没有作者原来的 conda 环境（非作者机器）')

    def test_dc_tasks_yaml_default_and_override(self, monkeypatch, tmp_path):
        from finhack.library import runtime_paths as rp
        monkeypatch.delenv('FINHACK_DC_TASKS_YAML', raising=False)
        assert rp.dc_tasks_yaml() == '/data/ssd2/finhack-dc/scheduler/tasks.yaml'      # finhack-dc 的约定位置，不变
        monkeypatch.setenv('FINHACK_DC_TASKS_YAML', str(tmp_path / 'tasks.yaml'))
        assert rp.dc_tasks_yaml() == str(tmp_path / 'tasks.yaml')


# ---------------------------------------------------------------- dashboard API

_API_IMPORT_SMOKE = r'''
import json, os, sys, types
sys.path.insert(0, {root!r})
# 基线快照：取在「测试自己插入 root 之后、import 被测模块之前」——差集只反映被测模块 import
# 对 sys.path 的影响。解释器标准库/site-packages（作者机器装在 /root/anaconda3 下）与 egg-link
# 开发安装注入的包自身路径都在基线里，不算被测模块的账。
_before = list(sys.path)
rt = types.ModuleType('runtime.constant'); rt.BASE_DIR = {proj!r}; rt.DATA_DIR = {proj!r} + '/data/'
pkg = types.ModuleType('runtime'); pkg.__path__ = []
sys.modules['runtime'] = pkg; sys.modules['runtime.constant'] = rt
import finhack.server.default.api as api
import finhack.api.functional as F
_added = [p for p in sys.path if p not in _before]
print(json.dumps({{'path': sys.path, 'added': _added,
                  'vendors': {{v: m['py'] for v, m in F.VENDOR_ENV.items()}},
                  'has_old_names': [hasattr(api, '_PKG'), hasattr(api, '_PROJ'), hasattr(api, '_PKL_LOCK_PATH'),
                                    hasattr(F, '_FINHACK_PKG'), hasattr(F, '_PROJECT')]}}))
'''


def _api_smoke(proj, cwd):
    r = subprocess.run([sys.executable, '-c', _API_IMPORT_SMOKE.format(root=ROOT, proj=proj)],
                       cwd=cwd, capture_output=True, text=True, timeout=180,
                       env=dict(os.environ, PYTHONDONTWRITEBYTECODE='1'))
    assert r.returncode == 0, '子进程 import dashboard API 失败：\n%s' % r.stderr[-1500:]
    return json.loads(r.stdout.strip().splitlines()[-1])


class TestDashboardApi:
    def test_import_no_longer_puts_author_paths_on_sys_path(self, tmp_path):
        """在「不是项目」的目录里 import dashboard API：不能再把作者机器上的三个目录插到 sys.path 最前。

        【2026-12-19 差集断言】原断言检查 sys.path **全量**不含作者前缀——在作者本机恒假：
        裸解释器启动即带 5 个命中项（/root/anaconda3 下的标准库与 site-packages 4 个 +
        egg-link 开发安装注入的包自身路径 1 个），import 前后零新增。守护的本意是「被测模块
        的 import 不要再往 sys.path 插作者目录」，所以改为只看 import **新增项**（差集）——
        解释器前缀与包自身路径天然落在基线里，不误报，也不放松对被测模块的要求。
        """
        out = _api_smoke(proj='/no/such/project', cwd=str(tmp_path))
        assert out['added'] == [], 'import dashboard API 不应再改动 sys.path，实际新增: %r' % (out['added'],)
        assert [p for p in out['added'] if p.startswith(AUTHOR_PATH_PREFIXES)] == []
        assert out['has_old_names'] == [False] * 5

    def test_import_puts_the_current_project_on_sys_path(self, tmp_path):
        proj = _make_project(tmp_path / 'proj')
        out = _api_smoke(proj=proj, cwd=str(tmp_path))
        from finhack.library.runtime_paths import package_dir
        assert out['path'][:3] == [os.path.join(proj, 'data', 'cache'), proj, package_dir()]
        for v, py in out['vendors'].items():
            assert os.path.isfile(py), '%s 的解释器 %s 不存在' % (v, py)

    def test_lock_file_is_the_current_projects_and_same_file_as_before_on_the_author_machine(self, monkeypatch, tmp_path):
        import finhack.server.default.api as api
        _stub_runtime(monkeypatch, str(tmp_path))
        assert api._pkl_lock_path() == os.path.join(str(tmp_path), 'data', 'cache', 'runtime', 'update_all.lock')
        old = '/data/ssd2/finhack-dev/demo_project/data/cache/runtime/update_all.lock'
        if not os.path.exists(old):
            pytest.skip('这台机器上没有作者原来的锁文件（非作者机器），等价性无从核对')
        _stub_runtime(monkeypatch, '/mnt/ssd2/finhack-dev/demo_project')
        assert os.path.realpath(api._pkl_lock_path()) == os.path.realpath(old)

    def test_lock_is_taken_in_the_current_project(self, monkeypatch, tmp_path):
        pytest.importorskip('fcntl')
        import finhack.server.default.api as api
        _stub_runtime(monkeypatch, str(tmp_path))
        fd, holder = api._try_pkl_lock()
        try:
            assert fd is not None and holder == ''
            assert os.path.isfile(os.path.join(str(tmp_path), 'data', 'cache', 'runtime', 'update_all.lock'))
            fd2, holder2 = api._try_pkl_lock(wait_s=0.2)           # 同一把锁再拿一次：拿不到
            assert fd2 is None and 'dashboard pid=' in holder2
        finally:
            api._release_pkl_lock(fd)
        fd3, _ = api._try_pkl_lock()
        assert fd3 is not None
        api._release_pkl_lock(fd3)

    def test_lock_without_a_project_raises_with_a_hint(self, monkeypatch, tmp_path):
        import finhack.server.default.api as api
        _no_runtime(monkeypatch)
        monkeypatch.delenv('FINHACK_PROJECT_PATH', raising=False)
        monkeypatch.chdir(tmp_path)
        with pytest.raises(RuntimeError) as e:
            api._pkl_lock_path()
        assert '无法确定当前项目目录' in str(e.value)

    def _client(self):
        from flask import Flask
        import finhack.server.default.api as api
        app = Flask(__name__)
        app.register_blueprint(api.api_bp)
        return app.test_client(), api

    def test_model_delete_refuses_when_project_is_unknown(self, monkeypatch, tmp_path):
        """拿不到项目数据目录：原来兜底到作者机器上的生产目录去删文件；现在报错，数据库与文件都不动。"""
        import finhack.library.runtime_paths as rp
        calls = []
        fake_db = types.ModuleType('finhack.library.db')
        fake_db.DB = types.SimpleNamespace(
            select_to_df=lambda *a, **k: calls.append(('select',)) or __import__('pandas').DataFrame(),
            delete=lambda *a, **k: calls.append(('delete',)))
        monkeypatch.setitem(sys.modules, 'finhack.library.db', fake_db)
        monkeypatch.setattr(rp, 'project_dir', lambda: None)
        client, _ = self._client()
        victim = tmp_path / 'lgb_model_abc123.txt'
        victim.write_text('x', encoding='utf-8')
        r = client.post('/api/model/delete', json={'model_id': 'abc123'})
        assert r.status_code == 500
        assert '没有删除任何东西' in r.get_json()['error']
        assert calls == [] and victim.exists()

    def test_model_delete_removes_files_of_the_current_project(self, monkeypatch, tmp_path):
        import pandas as pd
        import finhack.library.runtime_paths as rp
        calls = []
        fake_db = types.ModuleType('finhack.library.db')
        fake_db.DB = types.SimpleNamespace(
            select_to_df=lambda *a, **k: calls.append(('select',)) or pd.DataFrame(),
            delete=lambda *a, **k: calls.append(('delete',)))
        monkeypatch.setitem(sys.modules, 'finhack.library.db', fake_db)
        proj = tmp_path / 'proj'
        (proj / 'data' / 'models').mkdir(parents=True)
        (proj / 'data' / 'preds').mkdir()
        monkeypatch.setattr(rp, 'project_dir', lambda: str(proj))
        mine = proj / 'data' / 'models' / 'lgb_model_abc123.txt'
        mine.write_text('x', encoding='utf-8')
        pred = proj / 'data' / 'preds' / 'lgb_model_abc123_pred.pkl'
        pred.write_text('x', encoding='utf-8')
        keep = proj / 'data' / 'models' / 'lgb_model_other99.txt'
        keep.write_text('x', encoding='utf-8')
        client, _ = self._client()
        r = client.post('/api/model/delete', json={'model_id': 'abc123'})
        assert r.status_code == 200 and r.get_json() == {'ok': True, 'removed': 2}
        assert not mine.exists() and not pred.exists() and keep.exists()
        assert ('select',) in calls and ('delete',) in calls

    def test_sched_token_from_env_override(self, monkeypatch, tmp_path):
        """调度器 api_token：环境变量 FINHACK_DC_TASKS_YAML 指得到文件就用它（测试里绝不读真实的 tasks.yaml）。"""
        import finhack.server.default.api as api
        import yaml
        f = tmp_path / 'tasks.yaml'
        f.write_text(yaml.safe_dump({'server': {'api_token': 'from-env-file'}, 'tasks': []}), encoding='utf-8')
        monkeypatch.setenv('FINHACK_DC_TASKS_YAML', str(f))
        monkeypatch.setattr(api, '_SCHED_TOKEN', None)
        tok = api._sched_token()
        # 这里的比较故意不用 assert 语句：pytest 失败时会把表达式两边的值回显进日志，
        # 而修复前的代码读到的是真实的调度器令牌——只能让它出现在「长度」里。
        if tok != 'from-env-file':
            pytest.fail('没有读到环境变量指定文件里的 token（读到的是 %d 个字符）' % len(tok or ''))
        monkeypatch.setattr(api, '_SCHED_TOKEN', None)
        monkeypatch.setenv('FINHACK_DC_TASKS_YAML', str(tmp_path / 'missing.yaml'))
        tok2 = api._sched_token()
        if tok2 != '':
            pytest.fail('配置文件不存在时应当返回空串（返回了 %d 个字符）' % len(tok2))


# ---------------------------------------------------------------- 函数式 API

class TestFunctionalApi:
    def test_project_path_comes_from_runtime(self, monkeypatch, tmp_path):
        import finhack.api.functional as F
        _stub_runtime(monkeypatch, str(tmp_path))
        assert F._project_path() == str(tmp_path)

    def test_project_path_refuses_to_fall_back_to_the_authors_project(self, monkeypatch, tmp_path):
        import finhack.api.functional as F
        _no_runtime(monkeypatch)
        monkeypatch.delenv('FINHACK_PROJECT_PATH', raising=False)
        monkeypatch.chdir(tmp_path)                               # 不像项目的目录
        with pytest.raises(RuntimeError) as e:
            F._project_path()
        msg = str(e.value)
        assert 'finhack project create' in msg and 'FINHACK_PROJECT_PATH' in msg
        assert not any(p in msg for p in AUTHOR_PATH_PREFIXES)

    def test_project_path_uses_cwd_when_it_is_a_project(self, monkeypatch, tmp_path):
        import finhack.api.functional as F
        _no_runtime(monkeypatch)
        monkeypatch.delenv('FINHACK_PROJECT_PATH', raising=False)
        proj = _make_project(tmp_path / 'proj')
        monkeypatch.chdir(proj)
        assert F._project_path() == proj

    def test_vendor_table_kept_and_python_resolves_to_an_existing_file(self):
        from finhack.library import runtime_paths as rp
        import finhack.api.functional as F
        assert list(F.VENDOR_ENV) == ['backtest', 'nautilus', 'lean', 'unitrader', 'rqalpha', 'backtrader',
                                       'zipline', 'veighna', 'freqtrade']
        for v, meta in F.VENDOR_ENV.items():
            assert meta['py'] == rp.vendor_python(meta['env'], v) == F.vendor_python(v)
            assert os.path.isfile(meta['py']), '%s 的解释器不存在：%s' % (v, meta['py'])
        with pytest.raises(KeyError):
            F.vendor_python('no_such_vendor')

    def test_vendor_subprocess_uses_resolved_python_and_installed_package(self, monkeypatch, tmp_path):
        import finhack.api.functional as F
        from finhack.library import runtime_paths as rp
        captured = {}

        class _P:
            pid = 1

            def __init__(self, argv, **kw):
                captured['argv'] = argv
                captured['kw'] = kw

            def wait(self, timeout=None):
                return 0

            def poll(self):
                return 0
            stdout = []
        import subprocess
        monkeypatch.setattr(subprocess, 'Popen', _P)
        monkeypatch.setenv('FINHACK_VENDOR_PY_RQALPHA', sys.executable)
        proj = _make_project(tmp_path / 'proj')
        with pytest.raises(Exception):                            # 假子进程没有产出结果文件，函数在收尾处报错
            F.backtest_vendor_subprocess('ma_cross', project_path=proj, vendor='rqalpha')
        assert captured['argv'][0] == sys.executable
        assert captured['argv'][1] == '-c'
        runner = captured['argv'][2]
        assert ("sys.path.insert(0, %r)" % rp.package_dir()) in runner
        assert ("sys.path.insert(0, %r)" % proj) in runner
        # 【2026-12-19】package_dir() 是运行时动态解析的包位置（上一行刚断言它必须在场），在作者
        # 机器上恰好落在作者前缀下——扫「硬编码」时把它当已知动态值剔除，否则本断言与上一条在
        # 作者机器上自相矛盾（渲染后的文本必然含它）。模板里的字面量作者路径仍会被抓到。
        scrubbed = runner.replace(rp.package_dir(), '<package_dir>')
        assert not any(p in scrubbed for p in AUTHOR_PATH_PREFIXES)
        assert captured['kw']['cwd'] == proj


# ---------------------------------------------------------------- freqtrade vendor（H3）

class TestFreqtradeInterpreter:
    def test_run_backtest_uses_resolved_python(self, monkeypatch, tmp_path):
        import finhack.trader.freqtrade.freqtrade_trader as ft
        captured = {}

        def _run(argv, **kw):
            captured['argv'] = argv
            return types.SimpleNamespace(returncode=0, stdout='', stderr='')
        monkeypatch.setattr(ft.subprocess, 'run', _run)
        monkeypatch.setenv('FINHACK_VENDOR_PY_FREQTRADE', sys.executable)
        t = ft.FreqtradeTrader(types.SimpleNamespace())
        t._config_path = tmp_path / 'config.json'
        (tmp_path / 'backtest.out').unlink(missing_ok=True)
        assert t._run_backtest(tmp_path) == 0
        assert captured['argv'][0] == sys.executable and captured['argv'][1].endswith('offline_launcher.py')

    def test_run_backtest_explains_a_missing_interpreter(self, monkeypatch, tmp_path):
        import finhack.trader.freqtrade.freqtrade_trader as ft
        monkeypatch.setenv('FINHACK_VENDOR_PY', str(tmp_path / 'nope' / 'python'))
        monkeypatch.delenv('FINHACK_VENDOR_PY_FREQTRADE', raising=False)

        def _must_not_start(*a, **k):
            pytest.fail('解释器不存在时不应该去启动子进程')
        monkeypatch.setattr(ft.subprocess, 'run', _must_not_start)      # 修复前的代码会拿写死的解释器真的去跑
        t = ft.FreqtradeTrader(types.SimpleNamespace())
        t._config_path = tmp_path / 'config.json'
        with pytest.raises(RuntimeError) as e:
            t._run_backtest(tmp_path)
        assert '找不到解释器' in str(e.value) and 'FINHACK_VENDOR_PY' in str(e.value)

