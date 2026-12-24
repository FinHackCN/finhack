# -*- coding: utf-8 -*-
"""全新环境「开箱即用」修复的回归测试（2026-12-09）。

覆盖一次「干净机器上从源码安装 → 建项目 → 跑起来」会踩到的坑：

  - setup.py：安装不得改写源码树；依赖声明与 Python 版本要求
  - 命令行：-p 简写、project create 的已存在/模板 pycache/下一步指引
  - 缓存：无 Redis 时自动降级；FileCache 的过期与损坏容错
  - 配置目录：不再兜底到任何具体目录（B07）
  - factor run：缺基础字段时给出指引并非零退出（B06）；`factor init` 的单标的计算
  - 模板 db.conf 与 script/docker.sh 的端口/口令不漂移

全部零网络、零生产配置；需要 runtime 的地方用 conftest 的桩或临时目录。
"""
import configparser
import os
import re
import runpy
import shutil
import subprocess
import sys
import time
import types

import pandas as pd
import pytest

from conftest import TimeProxy

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TPL_CONF = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project', 'data', 'config')


def _read(path):
    with open(path, encoding='utf-8') as f:
        return f.read()


# ---------------------------------------------------------------------------
# setup.py / requirements
# ---------------------------------------------------------------------------

class TestSetup:
    def test_setup_metadata_and_no_side_effects(self, monkeypatch, tmp_path):
        """安装只读不写：版本号从 finhack/__init__.py 读；不补 __init__.py、不重写版本文件。"""
        # Python 3.12+ 的 venv 不自带 setuptools（构建时由 pip 的隔离环境提供）：没装就跳过这条
        setuptools = pytest.importorskip('setuptools', reason='当前解释器未安装 setuptools')
        captured = {}
        monkeypatch.setattr(setuptools, 'setup', lambda **kw: captured.update(kw))

        init = os.path.join(ROOT, 'finhack', '__init__.py')
        before_text = _read(init)
        before_inits = {dp + '/' + f for dp, _d, fs in os.walk(os.path.join(ROOT, 'finhack'))
                        for f in fs if f == '__init__.py'}

        runpy.run_path(os.path.join(ROOT, 'setup.py'), run_name='__main__')

        assert captured['name'] == 'finhack'
        assert captured['version'] == re.search(r"__version__\s*=\s*['\"]([^'\"]+)", before_text).group(1)
        assert captured['python_requires'] == '>=3.11.5,<3.14'   # 上限：锁文件在 3.14 上没有预编译 wheel；下限：安全修复版依赖要求 3.11.5+
        reqs = captured['install_requires']
        assert 'lightgbm==4.6.0' in reqs                      # 训练路径的硬依赖（此前未声明）
        assert not [r for r in reqs if 'mysql-connector' in r]  # 三个无人 import 的旧驱动
        assert all(not r.startswith('#') and r.strip() for r in reqs)   # 注释行不进依赖
        assert {'dev', 'xgboost', 'optuna'} <= set(captured['extras_require'])
        assert 'pytest' in captured['extras_require']['dev'] and 'setuptools' in captured['extras_require']['dev']
        assert not any('tests' == p or p.startswith('tests.') for p in captured['packages'])

        assert _read(init) == before_text
        after_inits = {dp + '/' + f for dp, _d, fs in os.walk(os.path.join(ROOT, 'finhack'))
                       for f in fs if f == '__init__.py'}
        assert after_inits == before_inits

    def test_requirements_files_consistent(self):
        txt = _read(os.path.join(ROOT, 'requirements.txt'))
        names = {re.match(r'^([A-Za-z0-9._-]+)', l.strip()).group(1).lower()
                 for l in txt.splitlines() if l.strip() and not l.strip().startswith('#')}
        assert 'lightgbm' in names
        assert not (names & {'mysql-connector', 'mysql-connector-python', 'mysql-connector-repackaged'})
        assert 'pymysql' in names                         # MySQL 访问真正用的是它
        pin = re.search(r'^lightgbm==4\.6\.0\s*$', txt, re.M)
        assert pin, 'lightgbm 必须钉版本（与生产一致）'

    def test_hand_added_dependencies_are_pinned_to_production(self, monkeypatch):
        """锁文件里手工追加过的条目必须钉版本、与生产一致（B102，2026-12-13）。

        duckdb 这一行是 2025-04-01 手工加在文件末尾的，没走 pip-compile、也没钉版本：新用户装到 2.0.1，
        生产是 1.3.2，而 2.x 写的库 1.x 打不开。同一批手工追加的 quantstats / yfinance 是裸区间——
        新用户装到 0.0.86 + yfinance 1.x（大版本跳跃），生产是 0.0.76 + 0.2.65。setup.py 的
        install_requires 读的就是这个文件，所以三个环境装出来的东西和生产不一样。
        """
        setuptools = pytest.importorskip('setuptools', reason='当前解释器未安装 setuptools')
        captured = {}
        monkeypatch.setattr(setuptools, 'setup', lambda **kw: captured.update(kw))
        runpy.run_path(os.path.join(ROOT, 'setup.py'), run_name='__main__')
        reqs = {r.lower() for r in captured['install_requires']}
        assert {'duckdb==1.3.2', 'quantstats==0.0.76', 'yfinance==0.2.65', 'ta-lib==0.8.4'} <= reqs
        left = sorted(r for r in reqs if '==' not in r)
        # install_requires 里没有区间依赖了（ta-lib 2026-12-14 钉到 0.8.4）；唯一的例外是 typing-extensions
        # （2026-12-17 起留区间 >=4.12.2,<5，给外部回测引擎让路，见 tests/test_v27_dependencies.py）
        assert left == ['typing-extensions>=4.12.2,<5'], left
        req_in = _read(os.path.join(ROOT, 'requirements.in'))
        for pin in ('QuantStats==0.0.76', 'yfinance==0.2.65', 'duckdb==1.3.2', 'TA-Lib==0.8.4'):
            assert re.search(rf'^{re.escape(pin)}\s*$', req_in, re.M), pin     # 源头也钉住，下次 pip-compile 不会丢


# ---------------------------------------------------------------------------
# 命令行：-p / project create
# ---------------------------------------------------------------------------

def _core_parser(argv):
    """用真实的 Core.generate_args 建 parser（与命令行入口逐字一致）。"""
    from finhack.core.core import Core
    core = Core.__new__(Core)
    core.project_path = ''
    core.usage = ''
    old, sys.argv = sys.argv, ['finhack'] + list(argv)
    try:
        core.generate_args()
    finally:
        sys.argv = old
    return core.parser


class TestCliProject:
    def test_p_short_option_and_bare_form(self):
        from finhack.core.core import build_namespace
        for argv in (['-p', '/x/y', 'trader', 'run'],
                     ['--project_path=/x/y', 'trader', 'run'],
                     ['project_path=/x/y', 'trader', 'run'],
                     ['--project_path', '/x/y', 'trader', 'run']):
            args, _ = build_namespace(_core_parser(argv), argv, [])
            assert args.project_path == '/x/y', argv
            assert (args.module, args.action) == ('trader', 'run')

    def _core_for_create(self, monkeypatch, argv):
        from finhack.core.core import Core
        core = Core.__new__(Core)
        core.project_path = ''
        core.usage = ''
        monkeypatch.setattr(sys, 'argv', ['finhack'] + argv)
        core.generate_args()
        return core

    def test_create_refuses_existing_dir(self, monkeypatch, tmp_path, capsys):
        target = tmp_path / 'proj'
        target.mkdir()
        (target / 'keep.txt').write_text('x')
        core = self._core_for_create(monkeypatch, ['project', 'create', '-p', str(target)])
        with pytest.raises(SystemExit) as ei:
            core.check_project()
        assert ei.value.code == 1
        assert '已存在' in capsys.readouterr().out
        assert (target / 'keep.txt').read_text() == 'x'

    def test_create_skips_pycache_and_prints_next_steps(self, monkeypatch, tmp_path, capsys):
        from finhack.library.utils import Utils
        tmpl = tmp_path / 'template'
        (tmpl / 'data' / 'config').mkdir(parents=True)
        (tmpl / '.proj').write_text('')
        (tmpl / 'data' / 'config' / 'args.conf').write_text('[trader]\nstrategy=buyhold\n')
        (tmpl / '__pycache__').mkdir()
        (tmpl / '__pycache__' / 'x.cpython-313.pyc').write_bytes(b'\x00')
        (tmpl / 'data' / '__pycache__').mkdir()
        (tmpl / 'data' / '__pycache__' / 'y.pyc').write_bytes(b'\x00')
        monkeypatch.setattr(Utils, 'get_template_path', staticmethod(lambda: str(tmpl)))

        target = tmp_path / 'proj' / 'new'
        core = self._core_for_create(monkeypatch, ['project', 'create', '-p', str(target)])
        with pytest.raises(SystemExit) as ei:
            core.check_project()
        assert ei.value.code == 0
        out = capsys.readouterr().out
        assert str(target).replace('//', '/') in out
        assert os.path.exists(target / '.proj')
        assert os.path.exists(target / 'data' / 'config' / 'args.conf')
        assert not list(target.rglob('__pycache__'))
        assert not list(target.rglob('*.pyc'))
        for kw in ('docker.sh', 'ts.conf', 'factor init', 'factor run', 'trader run', 'finhack -h'):
            assert kw in out, kw

    def test_next_steps_text_mentions_key_steps(self):
        """指引里两条采集路径都要有（B90：原来只写了要 tushare token 的那条，没 token 的新用户照着走会卡在第 3 步），
        全量采集要说明量级（B91），采集库的默认值要和模板一致。"""
        from finhack.core.core import project_next_steps
        text = project_next_steps('/p')
        assert text.lstrip().startswith('接下来')
        assert '/p' in text and '3307' in text and '6380' in text
        assert '--vendor=akshare limit=50' in text and 'pip install -e ".[akshare]"' in text
        assert '--vendor=tushare' in text and 'ts.conf' in text and '2000-01-04' in text
        assert 'data/db/tushare.sqlite' in text and 'trainer run' in text and 'server run' in text

    def test_full_help_lists_the_free_data_source(self):
        from finhack.core.core import Core
        source = __import__('inspect').getsource(Core._show_full_help)
        assert 'collector run --vendor=akshare limit=50' in source
        assert 'collector run --vendor=tushare' in source

    def test_version_flag(self, capsys):
        """原来 finhack --version 报的是「缺少 module 参数」。"""
        import finhack
        with pytest.raises(SystemExit) as ei:
            _core_parser(['--version'])
        assert ei.value.code == 0
        assert capsys.readouterr().out.strip() == f"finhack {finhack.__version__}"

    def test_docs_show_the_real_version(self):
        """README / 安装页里 `finhack --version` 的示例输出必须等于真实版本号——发版只改 finhack/__init__.py 一处，
        文档跟着变（2026-12-24 发 0.1.0 时加：之前两处都写死着 0.0.3.dev2）。"""
        import finhack
        for rel in ('README.md', os.path.join('docs', '安装.md')):
            text = open(os.path.join(ROOT, rel), encoding='utf-8').read()
            shown = re.findall(r'# finhack (\S+)', text)
            assert shown == [finhack.__version__], (rel, shown, finhack.__version__)


# ---------------------------------------------------------------------------
# 类加载器：缺依赖时别说成「模块不存在」
# ---------------------------------------------------------------------------

class TestClassLoaderHint:
    def _get(self, monkeypatch, exc):
        import finhack.core.loader.class_loader as cl
        logged = []
        import finhack.library.log as log_mod
        monkeypatch.setattr(log_mod, 'logger', types.SimpleNamespace(
            critical=lambda m: logged.append(m), error=lambda m: logged.append(m),
            warning=lambda *a: None, debug=lambda *a: None))
        monkeypatch.setattr(cl.importlib, 'import_module', lambda name: (_ for _ in ()).throw(exc))
        with pytest.raises(ModuleNotFoundError):
            cl.ClassLoader.get_module(module_path='finhack.trainer.lightgbm.lightgbm_trainer')
        return logged

    def test_missing_dependency_is_named(self, monkeypatch):
        """基线实测：没装 lightgbm 时提示的是「模块不存在」，把用户引向错误方向。"""
        logged = self._get(monkeypatch, ModuleNotFoundError("No module named 'lightgbm'", name='lightgbm'))
        assert any("依赖的包 'lightgbm' 没有安装" in m and 'pip install lightgbm' in m for m in logged)

    def test_really_missing_module(self, monkeypatch):
        logged = self._get(monkeypatch, ModuleNotFoundError(
            "No module named 'finhack.trader.nope'", name='finhack.trader.nope'))
        assert any('模块不存在' in m for m in logged)
        assert not any('依赖的包' in m for m in logged)


# ---------------------------------------------------------------------------
# 缓存
# ---------------------------------------------------------------------------

class TestCache:
    @pytest.fixture(autouse=True)
    def _reset_warned(self, monkeypatch):
        """告警「只发一次」是按模块去重的；import mycache 时（无 redis 配置）可能已经发过一次，
        每个用例从干净的去重集合开始。"""
        import finhack.library.mycache as mc
        monkeypatch.setattr(mc, '_warned', set())

    def test_file_cache_roundtrip_with_expire(self, tmp_path):
        from finhack.library.mycache import FileCache
        c = FileCache(str(tmp_path))
        assert c.set('k', {'a': 1}, expire=0.3) is True       # 原实现这里 NameError（time 未 import）
        assert c.get('k') == {'a': 1}
        c.set('forever', [1, 2])
        time.sleep(0.4)
        assert c.get('k') is None                            # 过期即删
        assert c.get('forever') == [1, 2]
        assert c.get('nope') is None
        assert not [p for p in tmp_path.iterdir() if '.tmp.' in p.name]   # 不留临时文件

    def test_file_cache_tolerates_corrupt_file(self, tmp_path):
        from finhack.library.mycache import FileCache
        c = FileCache(str(tmp_path))
        (tmp_path / 'bad').write_bytes(b'\x80\x03garbage-not-pickle')
        assert c.get('bad') is None

    class _Backend:
        def __init__(self, fail=False):
            self.fail, self.calls = fail, 0

        def get(self, key):
            self.calls += 1
            if self.fail:
                import redis.exceptions as re_
                raise re_.ConnectionError('Error 111 connecting to 127.0.0.1:6380. Connection refused.')
            return b'from-redis'

        def set(self, key, value, expire=0):
            self.calls += 1
            if self.fail:
                import redis.exceptions as re_
                raise re_.TimeoutError('timed out')
            return True

    def test_degrades_to_file_when_redis_down(self, tmp_path, capsys):
        from finhack.library.mycache import FileCache, ResilientCache
        fb = FileCache(str(tmp_path))
        r = ResilientCache(backend=self._Backend(fail=True), fallback=fb)
        assert r.set('k', 'v') is True
        assert r.get('k') == 'v'
        assert r._backend.calls == 1                         # 降级后不再打 Redis
        assert 'Redis 不可用' in capsys.readouterr().err
        assert fb.get('k') == 'v'

    def test_uses_redis_when_available(self, tmp_path):
        from finhack.library.mycache import FileCache, ResilientCache
        be = self._Backend(fail=False)
        fb = FileCache(str(tmp_path / 'fb'))
        r = ResilientCache(backend=be, fallback=fb)
        r.set('k', 'v')
        assert r.get('k') == b'from-redis'
        assert be.calls == 2 and not r._degraded
        assert list((tmp_path / 'fb').iterdir()) == []       # 没往文件缓存写

    def test_missing_redis_config_degrades_instead_of_crashing(self, monkeypatch, tmp_path, capsys):
        import finhack.library.mycache as mc
        monkeypatch.setattr(mc.Config, 'get_config', lambda *a, **k: {})   # db.conf 没有 [redis]
        fb = mc.FileCache(str(tmp_path))
        r = mc.ResilientCache(fallback=fb)
        assert r._degraded and r.set('k', 1) and r.get('k') == 1

    def test_password_mismatch_also_degrades(self, tmp_path):
        """本机真实现象：6379 上是带口令的别的 Redis，空口令连上去得到 NOAUTH（AuthenticationError）。"""
        import redis.exceptions as re_
        from finhack.library.mycache import FileCache, ResilientCache

        class NoAuth:
            def get(self, key):
                raise re_.AuthenticationError('Authentication required.')

            def set(self, key, value, expire=0):
                raise re_.AuthenticationError('Authentication required.')

        r = ResilientCache(backend=NoAuth(), fallback=FileCache(str(tmp_path)))
        assert r.set('k', 'v') is True and r.get('k') == 'v' and r._degraded

    def test_cache_type_priority(self, monkeypatch, capsys):
        import finhack.library.mycache as mc
        monkeypatch.setattr(mc, '_warned', set())
        monkeypatch.setattr(mc.Config, 'get_config', lambda *a, **k: {'type': 'file'})
        assert mc.cache_type() == 'file'
        monkeypatch.setenv('FINHACK_CACHE_TYPE', 'redis')
        assert mc.cache_type() == 'redis'                    # 环境变量优先
        monkeypatch.delenv('FINHACK_CACHE_TYPE')
        monkeypatch.setattr(mc.Config, 'get_config', lambda *a, **k: {'type': 'weird'})
        assert mc.cache_type() == 'redis'                    # 未知取值按 redis（与原实现一致）并提示
        assert '无法识别' in capsys.readouterr().err
        monkeypatch.setattr(mc.Config, 'get_config', lambda *a, **k: {'type': 'file'})

        def boom(*a, **k):
            raise RuntimeError('conf broken')

        monkeypatch.setattr(mc.Config, 'get_config', boom)
        assert mc.cache_type() == 'redis'

    def test_build_cache(self, tmp_path, monkeypatch):
        import finhack.library.mycache as mc
        monkeypatch.setenv('FINHACK_CACHE_TYPE', 'file')
        monkeypatch.setattr(mc, 'KV_CACHE_DIR', str(tmp_path))
        assert isinstance(mc.build_cache(), mc.FileCache)
        monkeypatch.setattr(mc.Config, 'get_config', lambda *a, **k: {})
        r = mc.build_cache('redis')
        assert isinstance(r, mc.ResilientCache) and r._degraded


# ---------------------------------------------------------------------------
# 配置目录（B07）
# ---------------------------------------------------------------------------

@pytest.fixture
def no_runtime(monkeypatch):
    """让 `from runtime.constant import CONFIG_DIR` 失败（模拟不在项目目录下）。"""
    saved = {k: sys.modules.get(k) for k in ('runtime', 'runtime.constant')}
    monkeypatch.setitem(sys.modules, 'runtime', None)
    monkeypatch.setitem(sys.modules, 'runtime.constant', None)
    monkeypatch.delenv('FINHACK_CONFIG_DIR', raising=False)
    yield
    for k, v in saved.items():
        if v is None:
            sys.modules.pop(k, None)
        else:
            sys.modules[k] = v


class TestConfigDir:
    def test_env_var_wins(self, monkeypatch, tmp_path):
        import finhack.library.config as cfgmod
        (tmp_path / 'args.conf').write_text('[trader]\nstrategy=buyhold\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(tmp_path))          # 无尾斜杠也行
        assert cfgmod.Config.get_config('args', 'trader') == {'strategy': 'buyhold'}
        assert cfgmod.Config.get_section_list('args') == ['trader']

    def test_runtime_constant_used_when_no_env(self, monkeypatch, tmp_path):
        import finhack.library.config as cfgmod
        monkeypatch.delenv('FINHACK_CONFIG_DIR', raising=False)
        (tmp_path / 'core.conf').write_text('[cache]\ntype=file\n', encoding='utf-8')
        monkeypatch.setattr(sys.modules['runtime.constant'], 'CONFIG_DIR', str(tmp_path) + '/')
        assert cfgmod.Config.get_config('core', 'cache') == {'type': 'file'}

    def test_no_runtime_warns_once_and_reads_nothing(self, no_runtime, monkeypatch, capsys, tmp_path):
        import finhack.library.config as cfgmod
        monkeypatch.setattr(cfgmod, '_warned', False)
        path_before = list(sys.path)
        assert cfgmod.config_dir() == ''
        assert cfgmod.Config.get_config('args', 'trader') == {}
        assert cfgmod.Config.get_section_list('args') == []
        err = capsys.readouterr().err
        assert '未找到项目配置目录' in err and 'FINHACK_CONFIG_DIR' in err
        cfgmod.Config.get_config('args', 'trader')             # 第二次不再重复告警
        assert capsys.readouterr().err == ''
        assert sys.path == path_before                         # 不再往 sys.path 里塞任何目录
        assert not any('demo_project' in p for p in sys.path)

    def test_finds_runtime_added_later(self, no_runtime, monkeypatch, tmp_path):
        """先 import 了 config、之后才切到项目目录：也能读到（原来 import 时兜底后永不更新）。"""
        import finhack.library.config as cfgmod
        monkeypatch.setattr(cfgmod, '_warned', False)
        assert cfgmod.Config.get_config('args', 'a') == {}
        rt = types.ModuleType('runtime.constant')
        rt.CONFIG_DIR = str(tmp_path)
        sys.modules['runtime'] = types.ModuleType('runtime')
        sys.modules['runtime.constant'] = rt
        (tmp_path / 'args.conf').write_text('[a]\nk=v\n', encoding='utf-8')
        assert cfgmod.Config.get_config('args', 'a') == {'k': 'v'}


# ---------------------------------------------------------------------------
# MySQL 连接失败的中文指引
# ---------------------------------------------------------------------------

class TestMysqlConnectHint:
    CFG = {'host': '127.0.0.1', 'port': '3307', 'db': 'finhack', 'user': 'root',
           'password': 'S3cret-PW-xyz', 'charset': 'utf8mb4'}

    def test_message_has_hint_and_no_password(self):
        import pymysql
        from finhack.library.db_adpter.mysql_adapter import connect_hint, describe_connect_error
        e = pymysql.err.OperationalError(2003, "Can't connect to MySQL server on '127.0.0.1'")
        msg = describe_connect_error(self.CFG, e)
        assert 'MySQL 服务不可达' in msg and '[127.0.0.1:3307/finhack]' in msg
        assert 'S3cret-PW-xyz' not in msg and 'root' not in msg.split('失败')[0]
        for code, kw in ((1045, 'user/password'), (1049, 'finhack_structure.sql'), (1040, 'max_connections')):
            assert kw in connect_hint(code)
        assert connect_hint(9999) is None
        assert '——' not in describe_connect_error(self.CFG, pymysql.err.OperationalError(9999, 'x'))

    def test_get_connection_logs_hint_when_refused(self, monkeypatch):
        import pymysql
        import finhack.library.db_adpter.mysql_adapter as ma
        import finhack.library.monitor as mon
        monkeypatch.setattr(mon, 'time', TimeProxy())                    # 重试不等待；不动全局 time.sleep
        calls, logged = [], []
        monkeypatch.setattr(ma.Log, 'logger', types.SimpleNamespace(
            error=lambda msg: logged.append(msg), warning=lambda *a: None, info=lambda *a: None))

        def refused(**kw):
            calls.append(kw)
            raise pymysql.err.OperationalError(2003, "Can't connect to MySQL server on '127.0.0.1'")

        monkeypatch.setattr(ma.pymysql, 'connect', refused)
        try:
            ma.MySQLAdapter(dict(self.CFG)).get_connection()             # dbMonitor 重试后给默认值或抛出都行
        except Exception:  # noqa: BLE001
            pass
        assert len(calls) >= 2                                          # 确实经过重试
        # dbMonitor（同一个 Log.logger）也会记它自己的错误行；这里只要求出现带指引的那一行
        assert any('MySQL 服务不可达' in m and '[127.0.0.1:3307/finhack]' in m for m in logged)
        assert not any('S3cret-PW-xyz' in m for m in logged)


# ---------------------------------------------------------------------------
# 训练数据为空时的指引
# ---------------------------------------------------------------------------

class TestTrainerEmptyData:
    def _trainer(self, monkeypatch, x_train, x_valid):
        import pandas as pd
        import finhack.trainer.lightgbm.lightgbm_trainer as lt
        trainer = lt.LightgbmTrainer.__new__(lt.LightgbmTrainer)          # 不经 __init__
        monkeypatch.setattr(lt.LightgbmTrainer, 'getTrainData',
                            lambda self, *a, **k: (x_train, pd.Series(dtype=float), x_valid,
                                                   pd.Series(dtype=float), None, None))
        return lt, trainer

    def test_empty_feature_table_is_treated_as_no_data(self, monkeypatch):
        """走查实测：训练区间没有数据时，空表漏到 lightgbm 里报英文 \"Input data must be 2 dimensional…\"。"""
        import pandas as pd
        lt, trainer = self._trainer(monkeypatch, pd.DataFrame(columns=['f1', 'f2']), pd.DataFrame(columns=['f1', 'f2']))
        assert trainer.getLGBTrainData() == (None, None, None, None)
        lt, trainer = self._trainer(monkeypatch, pd.DataFrame({'f1': [1.0, 2.0]}), pd.DataFrame(columns=['f1']))
        assert trainer.getLGBTrainData() == (None, None, None, None)    # 验证集为空同样不行

    def test_start_train_raises_with_hint(self, monkeypatch):
        """【v24 B181】「训练数据为空」是缺前置数据、不是程序 bug：抛 UserFacingError（命令行退出码 4、不出 traceback），
        消息不变（写清依次检查什么）。原来是 ValueError（traceback + 退出码 1）。"""
        import pandas as pd
        from finhack.library.user_error import UserFacingError
        import finhack.trainer.recorder as rec
        lt, trainer = self._trainer(monkeypatch, pd.DataFrame(), pd.DataFrame())
        monkeypatch.setattr(lt.DB, 'select_to_df', lambda *a, **k: pd.DataFrame())
        for name in ('ensure_tables', 'finish_run', 'sync_model_row', 'code_version'):
            monkeypatch.setattr(rec, name, lambda *a, **k: 'run-1')
        monkeypatch.setattr(rec, 'new_run', lambda *a, **k: 'run-1')
        with pytest.raises(UserFacingError, match=r"训练数据为空.*finhack factor init market=cn_stock freq=1d.*finhack factor run") as ei:
            trainer.start_train(market='cn_stock', freq='1d', start_date='20230101', valid_date='20230701',
                                end_date='20240331')
        assert ei.value.exit_code == 4 and not isinstance(ei.value, ValueError)


# ---------------------------------------------------------------------------
# factor run 的前置检查（B06）与 factor init 的单标的计算
# ---------------------------------------------------------------------------

class TestFactorPrecheck:
    def test_missing_base_fields(self, monkeypatch):
        import finhack.factor.default.taskRunner as tr
        seen = []

        def fake_inspect(name, **kw):
            seen.append((name, kw.get('start_date'), kw.get('end_date')))
            return {'exists': name == 'close'}

        monkeypatch.setattr(tr.factorManager, 'inspectFactor', fake_inspect)
        assert tr.missing_base_fields('cn_stock', '1d', '2024-01-02', '2024-03-29') == \
            ['open', 'high', 'low', 'volume']
        assert seen[0] == ('open', '2024', '2024')            # 只按年份目录找
        monkeypatch.setattr(tr.factorManager, 'inspectFactor', lambda name, **kw: {'exists': False})
        assert tr.missing_base_fields('cn_stock', '1d') == list(tr.BASE_FIELDS)
        for sd, ed in (('', ''), ('2024-01-02', 'now'), ('2024-01-02', '')):
            seen2 = []
            monkeypatch.setattr(tr.factorManager, 'inspectFactor',
                                lambda name, **kw: seen2.append((kw.get('start_date'), kw.get('end_date')))
                                or {'exists': True})
            assert tr.missing_base_fields('cn_stock', '1d', sd, ed) == []
            assert seen2[0] == (None, None)                   # 缺一边就看全部年份

    def test_hint_text(self):
        from finhack.factor.default.taskRunner import base_fields_hint
        text = base_fields_hint('cn_stock', '1d', ['open', 'close'])
        assert '退出码 2' in text and 'finhack factor init market=cn_stock freq=1d' in text

    def test_normalize_date_arg(self):
        """基线实测：factor run 收到 '2024-01-01' 报 "time data ... does not match format '%Y%m%d'"。"""
        from finhack.factor.default.taskRunner import normalize_date_arg
        assert normalize_date_arg('2024-01-01') == '20240101'
        assert normalize_date_arg('2024-1-5 09:30:00') == '20240105'
        assert normalize_date_arg('20240101') == '20240101'
        for same in ('now', '', None, 'abc'):
            assert normalize_date_arg(same) == same

    def test_run_task_normalizes_dates_for_engines(self, monkeypatch):
        import finhack.factor.default.taskRunner as tr
        monkeypatch.setattr(tr, 'task_lists_found', lambda *a, **k: ['mini'])
        monkeypatch.setattr(tr.factorTiming, 'install', lambda *a, **k: None)
        monkeypatch.setattr(tr.indicatorEngine, 'getIndicatorList', lambda *a, **k: [])
        seen = {}
        monkeypatch.setattr(tr.indicatorEngine, 'computeIndicatorBatch',
                            lambda *a, **k: seen.update(ind=k.get('start_date')))
        monkeypatch.setattr(tr.alphaEngine, 'get_alpha_list', lambda *a, **k: [])
        monkeypatch.setattr(tr.alphaEngine, 'computeAlphaBatch',
                            lambda *a, **k: seen.update(alpha_start=k.get('start_date'), alpha_end=k.get('end_date')))
        args = types.SimpleNamespace(market='cn_stock', freq='1d', task_list='mini',
                                     start_date='2024-01-01', end_date='2024-03-31', process_num=1)
        tr.taskRunner.runTask(args)
        assert seen == {'ind': '20240101', 'alpha_start': '20240101', 'alpha_end': '20240331'}

    def _run(self, monkeypatch, alpha_list, missing, capsys):
        import finhack.factor.default.taskRunner as tr
        calls = {'alpha': 0, 'inspect': 0}
        monkeypatch.setattr(tr, 'task_lists_found', lambda *a, **k: ['alpha101'])
        monkeypatch.setattr(tr.factorTiming, 'install', lambda *a, **k: None)
        monkeypatch.setattr(tr.indicatorEngine, 'getIndicatorList', lambda *a, **k: [])
        monkeypatch.setattr(tr.indicatorEngine, 'computeIndicatorBatch', lambda *a, **k: None)

        def _inspect(*a, **k):
            calls['inspect'] += 1
            return missing

        monkeypatch.setattr(tr, 'missing_base_fields', _inspect)
        monkeypatch.setattr(tr.alphaEngine, 'get_alpha_list', lambda *a, **k: alpha_list)

        def _batch(*a, **k):
            calls['alpha'] += 1

        monkeypatch.setattr(tr.alphaEngine, 'computeAlphaBatch', _batch)
        args = types.SimpleNamespace(market='cn_stock', freq='1d', task_list='alpha101',
                                     start_date='2024-01-01', end_date='2024-03-31', process_num=1)
        code = None
        try:
            tr.taskRunner.runTask(args)
        except SystemExit as e:
            code = e.code
        return code, calls, capsys.readouterr().err

    def test_run_aborts_when_no_base_fields(self, monkeypatch, capsys):
        code, calls, err = self._run(monkeypatch, [{'name': 'a', 'formula': '$close'}],
                                     list(__import__('finhack.factor.default.taskRunner',
                                                     fromlist=['BASE_FIELDS']).BASE_FIELDS), capsys)
        assert code == 2 and calls == {'alpha': 0, 'inspect': 1}
        assert '因子计算中止' in err and 'finhack factor init market=cn_stock freq=1d' in err

    def test_run_continues_when_partially_missing(self, monkeypatch, capsys):
        code, calls, err = self._run(monkeypatch, [{'name': 'a', 'formula': '$close'}], ['volume'], capsys)
        assert code is None and calls == {'alpha': 1, 'inspect': 1}
        assert '基础字段缺少 volume' in err and '中止' not in err

    def test_no_alpha_list_skips_check(self, monkeypatch, capsys):
        code, calls, err = self._run(monkeypatch, [], ['open'], capsys)
        assert code is None and calls == {'alpha': 1, 'inspect': 0}

    def test_task_list_checks(self, monkeypatch, tmp_path, capsys):
        """走查实测：清单名写错（或新建项目后忘了建清单）→ 什么都不算、exit 0；不带 task_list → AttributeError。"""
        import finhack.factor.default.taskRunner as tr
        # 真实目录：alphalist/cn_stock/x1d/alpha101 + indicatorlist/cn_stock/x1d/basics + 杂项文件
        fl = tmp_path / 'factorlist'
        (fl / 'alphalist' / 'cn_stock' / 'x1d').mkdir(parents=True)
        (fl / 'alphalist' / 'cn_stock' / 'x1d' / 'alpha101').write_text('($close - $open) / $open\n')
        (fl / 'indicatorlist' / 'cn_stock' / 'x1d').mkdir(parents=True)
        (fl / 'indicatorlist' / 'cn_stock' / 'x1d' / 'basics').write_text('close_0\n')
        (fl / 'indicatorlist' / 'cn_stock' / 'x1d' / '__init__.py').write_text('')
        monkeypatch.setattr(tr, 'CONFIG_DIR', str(tmp_path))
        assert tr.task_lists_found('cn_stock', '1d', 'alpha101,basics,mini5,') == ['alpha101', 'basics']
        assert tr.task_lists_found('cn_stock', '1d', 'mini5') == []
        hint = tr.task_list_hint('cn_stock', '1d', 'mini5')
        assert "找不到清单 'mini5'" in hint and 'alpha101, basics' in hint and 'factorlist' in hint

        never = lambda *a, **k: (_ for _ in ()).throw(AssertionError('不该走到计算'))  # noqa: E731
        monkeypatch.setattr(tr.indicatorEngine, 'computeIndicatorBatch', never)
        monkeypatch.setattr(tr.factorTiming, 'install', lambda *a, **k: None)
        for tl, kw in (('mini5', '找不到清单'), (None, '没有指定 task_list')):
            args = types.SimpleNamespace(market='cn_stock', freq='1d', start_date='', end_date='')
            if tl is not None:
                args.task_list = tl
            with pytest.raises(SystemExit) as ei:
                tr.taskRunner.runTask(args)
            assert ei.value.code == 2
            assert kw in capsys.readouterr().err


class _RecDI:
    """baseFields 用的最小数据接口替身：给一段行情、记录 save_factors 的入参。"""

    def __init__(self, bars=None, raise_=None):
        self.bars, self.raise_, self.saved = bars, raise_, []
        self.project_path = '/tmp/dummy'
        self.data_dir = self.market_data_dir = self.factors_data_dir = '/tmp/dummy/data'

    def get_klines(self, codes, market='cn_stock', freq='1d', start_date=None, end_date=None, **kw):
        if self.raise_:
            raise self.raise_
        df = self.bars
        if df.empty:
            return df
        return df[df.index.get_level_values('code').isin([codes] if isinstance(codes, str) else codes)].copy()

    def _apply_adjustment(self, df, market, adj_type):
        if market not in ('cn_stock', 'cn_fund'):
            return df
        k = 10.0 if adj_type == 'back' else 0.1
        out = df.copy()
        for c in ('open', 'high', 'low', 'close', 'vwap'):
            if c in out.columns:
                out[c] = out[c] * k
        return out

    def save_factors(self, df, factor_list, market, freq, factor_type='matrix', **kw):
        self.saved.append((df.copy(), list(factor_list), market, freq, factor_type))
        return True


def _bars(code='600036.SH', closes=(10.0, 11.0, 12.0)):
    rows = [(pd.Timestamp(f'2024-01-0{i + 1}'), code, c, c, c, c, 100.0, c * 1000.0)
            for i, c in enumerate(closes)]
    return pd.DataFrame(rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']) \
        .set_index(['time', 'code']).sort_index()


class TestBaseFields:
    def test_cn_stock_fields(self):
        from finhack.factor.default.baseFields import FIELDS, HFQ_FIELDS, build_base_fields
        di = _RecDI(_bars())
        code, st, n = build_base_fields(di, '600036.SH', 'cn_stock', '1d', None, None)
        assert (code, st, n) == ('600036.SH', 'ok', 3)
        df, cols, market, freq, ftype = di.saved[0]
        assert cols == FIELDS + HFQ_FIELDS and (market, freq, ftype) == ('cn_stock', '1d', 'matrix')
        assert list(df.columns) == cols
        assert df['close'].tolist() == pytest.approx([1.0, 1.1, 1.2])       # 前复权（×0.1）
        assert df['close_hfq'].tolist() == pytest.approx([100.0, 110.0, 120.0])   # 后复权（×10）
        # 行情 amount/volume ×10（A股口径，与仓外脚本一致）= 原始价的 100 倍，再随前复权 ×0.1
        assert df['vwap'].tolist() == pytest.approx([100.0, 110.0, 120.0])
        assert pd.isna(df['returns'].iloc[0])
        assert df['returns'].iloc[1] == pytest.approx(0.1)

    def test_crypto_no_adjustment(self):
        from finhack.factor.default.baseFields import FIELDS, build_base_fields
        di = _RecDI(_bars('BTCUSDT', (100.0, 101.0, 102.0)))
        code, st, n = build_base_fields(di, 'BTCUSDT', 'global_cryptospot', '1d', None, None)
        assert (code, st, n) == ('BTCUSDT', 'ok', 3)
        df, cols, *_ = di.saved[0]
        assert cols == FIELDS                                   # 没有行情的数据集不硬凑 *_hfq 以外的列
        assert 'close_hfq' not in df.columns
        assert df['close'].tolist() == [100.0, 101.0, 102.0]    # 不复权
        assert df['vwap'].tolist() == pytest.approx([1000.0, 1010.0, 1020.0])   # amount/volume，无缩放

    def test_empty_and_error_status(self):
        from finhack.factor.default.baseFields import build_base_fields
        assert build_base_fields(_RecDI(_bars().iloc[0:0]), 'X', 'cn_stock', '1d', None, None)[1] == 'empty'
        r = build_base_fields(_RecDI(raise_=ValueError('boom')), 'X', 'cn_stock', '1d', None, None)
        assert r[1].startswith('err:ValueError:boom')

    def test_process_num(self, monkeypatch):
        from finhack.factor.default import baseFields as bf
        monkeypatch.setattr(bf.os, 'cpu_count', lambda: 32)
        assert bf.default_process_num('auto') == 8              # 不再按「核数-1」打满 31 个进程
        monkeypatch.setattr(bf.os, 'cpu_count', lambda: 4)
        assert bf.default_process_num('auto') == 2
        assert bf.default_process_num('4') == 4 and bf.default_process_num(3) == 3
        with pytest.raises(ValueError):
            bf.default_process_num('abc')

    def test_init_requires_project_outside_project_dir(self, monkeypatch):
        from finhack.factor.default import baseFields as bf
        monkeypatch.setattr(bf, 'BASE_DIR', None)
        with pytest.raises(ValueError, match='project_path'):
            bf.init_base_fields('cn_stock')


# ---------------------------------------------------------------------------
# kline cache 缺省 all（B10）
# ---------------------------------------------------------------------------

class TestKlineCacheAll:
    def _kline(self, monkeypatch, tmp_path, **kw):
        import finhack.kline.default.default_kline as dk
        monkeypatch.setattr(dk, 'DATA_DIR', str(tmp_path))
        monkeypatch.setattr(dk.DefaultKline, '_setup_signal_handlers', lambda self: None)   # 不动进程的信号处理器
        args = types.SimpleNamespace(**{'market': 'all', 'freq': 'all', **kw})
        return dk.DefaultKline(args)

    def _layout(self, tmp_path, *pairs):
        for market, freq, *years in pairs:
            for y in years or [2024]:
                (tmp_path / 'market' / 'kline' / 'codebased' / market / freq / str(y)).mkdir(parents=True)

    def test_all_enumerates_only_what_exists(self, monkeypatch, tmp_path):
        from finhack.library.market_context import MARKET_CONFIG
        self._layout(tmp_path, ('cn_stock', '1d'), ('global_cryptospot', '1d'), ('global_cryptospot', '1m'),
                     ('mymarket', '1d'), ('cn_future', '1d'))      # 1m 没数据 / mymarket 未登记
        (tmp_path / 'market' / 'kline' / 'codebased' / 'global_cryptospot' / 'README.txt').write_text('x')
        k = self._kline(monkeypatch, tmp_path)
        markets = k._available_markets()
        assert set(markets) == {'cn_stock', 'global_cryptospot', 'cn_future', 'mymarket'}
        assert markets.index('cn_stock') < markets.index('global_cryptospot')    # 按框架配置顺序
        assert markets[-1] == 'mymarket'                                        # 未登记的排最后
        assert k._available_freqs('cn_stock') == ['1d']                         # 配置支持 1d/1m，磁盘只有 1d
        assert k._available_freqs('global_cryptospot') == ['1d', '1m']
        assert k._available_freqs('nothing_here') == []
        assert 'mymarket' not in MARKET_CONFIG

    def test_cache_with_defaults_does_not_crash(self, monkeypatch, tmp_path):
        """原实现在 market=all 时读不存在的 MarketConfig.MARKET_FREQ_SUPPORT → AttributeError。"""
        self._layout(tmp_path, ('cn_stock', '1d', 2023, 2024), ('global_cryptospot', '1d', 2024))
        k = self._kline(monkeypatch, tmp_path)
        calls = []
        monkeypatch.setattr(k, '_process_year', lambda m, f, y: calls.append((m, f, y)) or True)
        k.cache()                                   # 不抛异常即通过
        assert calls == [('cn_stock', '1d', 2023), ('cn_stock', '1d', 2024), ('global_cryptospot', '1d', 2024)]

    def test_cache_with_defaults_on_empty_project_only_warns(self, monkeypatch, tmp_path):
        k = self._kline(monkeypatch, tmp_path)
        monkeypatch.setattr(k, '_process_year', lambda *a: (_ for _ in ()).throw(AssertionError('不该被调用')))
        k.cache()                                   # 空项目：只告警，不崩


# ---------------------------------------------------------------------------
# 模板配置与 docker.sh 不漂移
# ---------------------------------------------------------------------------

class TestTemplateMatchesDockerSh:
    def test_db_conf_defaults_equal_docker_sh(self):
        c = configparser.ConfigParser()
        c.read(os.path.join(TPL_CONF, 'db.conf'), encoding='utf-8')
        sh = _read(os.path.join(ROOT, 'script', 'docker.sh'))

        def var(name):
            m = re.search(rf'^\s*{name}="?([^"\n]+)"?\s*$', sh, re.M)
            assert m, f'docker.sh 里找不到 {name}'
            return m.group(1)
        mysql_port, redis_port = var('MYSQL_PORT'), var('REDIS_PORT')
        mysql_pw = var('MYSQL_ROOT_PASSWORD')
        redis_pw = var('REDIS_PASSWORD')
        assert var('MYSQL_DATABASE2') == c['finhack']['db']     # 表结构导入的就是这个库
        for sec in ('finhack', 'finhackcn'):
            assert c[sec]['type'] == 'mysql'
            assert (c[sec]['host'], c[sec]['port'], c[sec]['user'], c[sec]['password']) == \
                ('127.0.0.1', mysql_port, 'root', mysql_pw), sec
        assert (c['redis']['port'], c['redis']['password']) == (redis_port, redis_pw)
        assert (c['tushare']['type'], c['tushare']['path']) == ('sqlite', 'data/db/tushare.sqlite')   # 默认采集库与生产一致
        assert 'woldycvm' not in c.sections()                    # 作者私网连接不进模板
        # 不带引号/行内注释（configparser 会把它们当成取值的一部分）
        for sec in c.sections():
            for k, v in c[sec].items():
                assert v == v.strip() and not v.startswith(('"', "'")), (sec, k, v)

    def test_core_conf_cache_section_exists(self):
        c = configparser.ConfigParser()
        c.read(os.path.join(TPL_CONF, 'core.conf'), encoding='utf-8')
        assert c.get('cache', 'type') in ('file', 'redis')

    def test_template_has_smoke_strategy_for_every_market_in_help(self):
        """帮助里回测示例用 cn_stock/buyhold、模拟盘示例用 global_cryptospot/buyhold：两个市场都要有冒烟策略
        （走查实测：crypto 的 buyhold 不存在，模拟盘示例直接 FileNotFoundError）。"""
        import finhack
        tpl = os.path.join(os.path.dirname(finhack.__file__), 'widgets', 'templates', 'empty_project')
        for market in ('cn_stock', 'global_cryptospot'):
            p = os.path.join(tpl, 'strategies', market, 'buyhold.py')
            assert os.path.isfile(p), p
            src = _read(p)
            assert '__strategy__' in src and 'BuyHoldStrategy' in src

    def test_dashboard_bundled_with_framework(self):
        """走查实测：新建项目打开 /dashboard 是 404——页面只在生产项目的 data/reports 里。
        框架现在内置一份：页面在，且它引用的 /static/ 资源也都在。"""
        import finhack
        web = os.path.join(os.path.dirname(finhack.__file__), 'widgets', 'dashboard')
        html = _read(os.path.join(web, 'dashboard.html'))
        self_included = {'echarts.min.js', 'lucide.min.js', 'tailwind.play.js', 'vue.global.js'}
        for name in self_included:
            assert f'/static/{name}' in html and os.path.isfile(os.path.join(web, 'static', name)), name
        assert os.path.isfile(os.path.join(web, 'static', 'monaco', 'vs', 'loader.js'))
        assert not re.search(r'(?i)password|api_token|secret', html)            # 页面里不带任何凭据字样

    def test_docker_sh_syntax(self):
        assert subprocess.run(['bash', '-n', os.path.join(ROOT, 'script', 'docker.sh')],
                              capture_output=True).returncode == 0
        assert subprocess.run(['bash', '-n', os.path.join(ROOT, 'script', 'conda.sh')],
                              capture_output=True).returncode == 0

    def test_python_version_consistent_everywhere(self):
        """文档/脚本推荐的 Python 版本必须满足锁文件的硬下限。"""
        reqs = _read(os.path.join(ROOT, 'requirements.txt'))
        assert 'numpy==2.2' in reqs                              # numpy 2.2 要求 Python >= 3.10（下限另由安全修复版依赖决定）
        assert "python_requires='>=3.11.5,<3.14'" in _read(os.path.join(ROOT, 'setup.py'))
        # 锁文件里不再有为 3.10 留的旧版分支（pillow / soupsieve / filelock 的安全修复版本要求 3.11+）
        assert 'python_version < "3.11"' not in reqs and 'pillow==13.0.0' in reqs and 'soupsieve==4.0.0' in reqs
        assert '暂不支持 Python 3.14' in _read(os.path.join(ROOT, 'README.md'))   # 与 setup.py 的上限对齐
        conda = _read(os.path.join(ROOT, 'script', 'conda.sh'))
        m = re.search(r'^conda create .*python=(\d+\.\d+)', conda, re.M)
        assert m and tuple(map(int, m.group(1).split('.'))) >= (3, 11)   # 看命令行，不看注释
        dockerfile = _read(os.path.join(ROOT, 'Dockerfile'))
        m = re.search(r'^ARG BASE_IMAGE=.*python:(\d+\.\d+)', dockerfile, re.M)
        assert m and tuple(map(int, m.group(1).split('.'))) >= (3, 11)
        assert not re.search(r'^\s*RUN\s+.*pip install finhack\s*$', dockerfile, re.M)   # PyPI 是旧包
        assert 'finhack/' not in _read(os.path.join(ROOT, '.dockerignore')).split()   # 源码要进镜像

    def test_install_step_upgrades_pip_first(self):
        """README 的安装步骤要先升级 pip 再装依赖：旧一点的 Python（如系统的 3.10）新建的 venv 自带 2022 年的 pip 22.0.2，
        有已知漏洞（12-12 依赖漏洞复核时在 3.10 的干净环境里实测到）。CI 工作流里同样先升级。"""
        readme = _read(os.path.join(ROOT, 'README.md'))
        m = re.search(r'^(?P<up>python -m pip install --upgrade pip)\s*#\s*[^\n]*\n(?P<inst>pip install -e \.)', readme, re.M)
        assert m, 'README 的安装代码块里没有「python -m pip install --upgrade pip」紧跟在「pip install -e .」之前'
        ci = _read(os.path.join(ROOT, '.github', 'workflows', 'ci.yml'))
        assert ci.index('python -m pip install --upgrade pip') < ci.index('python -m pip install -e ".[dev]"')


# ---------------------------------------------------------------------------
# finhack server 的 /dashboard、/static 回退（2026-12-09 23:23 重启 dashboard 前预检发现）
# ---------------------------------------------------------------------------

class TestServerWebFallback:
    """/dashboard 与 /static/<file> 按「项目 data/reports → 框架内置 finhack/widgets/dashboard」查找。

    预检实测：生产项目自己的静态文件（/static/vue.global.js）全部 500——「项目优先」分支当时去调
    app.view_functions['static']，而 Flask 3.1 里那是个只收关键字参数的 lambda，按位置传参就 TypeError。
    全新环境走查时新建项目没有 static 目录，这条分支从没被触发；这里是它的回归。
    """

    @pytest.fixture
    def web(self, monkeypatch, tmp_path):
        import flask
        import finhack.library.utils as U
        import finhack.server.default.default_server as ds
        proj = tmp_path / 'proj' / 'data' / 'reports'
        fw_web = tmp_path / 'framework' / 'widgets' / 'dashboard'
        for base in (proj, fw_web):
            (base / 'static').mkdir(parents=True)
        (proj / 'dashboard.html').write_text('<html>project dashboard</html>', encoding='utf-8')
        (fw_web / 'dashboard.html').write_text('<html>framework dashboard</html>', encoding='utf-8')
        (proj / 'static' / 'both.js').write_text('project', encoding='utf-8')
        (proj / 'static' / 'proj_only.js').write_text('project-only', encoding='utf-8')
        (fw_web / 'static' / 'both.js').write_text('framework', encoding='utf-8')
        (fw_web / 'static' / 'fw_only.js').write_text('framework-only', encoding='utf-8')
        # 不 import 真实 api 模块（会连数据库）；拦住 Flask.run 只留下 app 对象
        fake_api = types.ModuleType('finhack.server.default.api')
        fake_api.api_bp = flask.Blueprint('api', 'finhack')
        monkeypatch.setitem(sys.modules, 'finhack.server.default.api', fake_api)
        monkeypatch.setattr(ds, 'REPORTS_DIR', str(proj) + '/', raising=False)
        monkeypatch.setattr(U.Utils, 'get_framework_path', lambda: str(tmp_path / 'framework'))
        seen = {}
        monkeypatch.setattr(flask.Flask, 'run', lambda self, *a, **k: seen.setdefault('app', self))
        ds.DefaultServer(types.SimpleNamespace(host='127.0.0.1', port=5057)).run()
        return seen['app'].test_client(), proj, fw_web

    def test_static_project_first(self, web):
        """项目里有的静态文件必须 200 且是项目的版本（预检时这里是 500）。"""
        client, proj, fw_web = web
        r = client.get('/static/both.js')
        assert r.status_code == 200 and r.get_data() == b'project'
        r = client.get('/static/proj_only.js')
        assert r.status_code == 200 and r.get_data() == b'project-only'

    def test_static_falls_back_to_framework(self, web):
        client, proj, fw_web = web
        r = client.get('/static/fw_only.js')
        assert r.status_code == 200 and r.get_data() == b'framework-only'

    def test_static_subdirectory_fallback(self, web):
        """带子目录的路径（如 monaco/vs/loader.js）也走同一条回退。"""
        client, proj, fw_web = web
        (fw_web / 'static' / 'monaco' / 'vs').mkdir(parents=True)
        (fw_web / 'static' / 'monaco' / 'vs' / 'loader.js').write_text('loader', encoding='utf-8')
        r = client.get('/static/monaco/vs/loader.js')
        assert r.status_code == 200 and r.get_data() == b'loader'

    def test_static_missing_everywhere_is_404(self, web):
        """两边都没有的文件给 404（预检时这里是 500）。"""
        client, proj, fw_web = web
        assert client.get('/static/__nope__.js').status_code == 404

    def test_dashboard_project_first_then_framework(self, web):
        client, proj, fw_web = web
        r = client.get('/dashboard')
        assert r.status_code == 200 and b'project dashboard' in r.data
        assert r.headers['Cache-Control'] == 'no-cache, must-revalidate'
        (proj / 'dashboard.html').unlink()
        r = client.get('/dashboard')
        assert r.status_code == 200 and b'framework dashboard' in r.data

    def test_dashboard_missing_everywhere_is_404_with_hint(self, web):
        client, proj, fw_web = web
        (proj / 'dashboard.html').unlink()
        (fw_web / 'dashboard.html').unlink()
        r = client.get('/dashboard')
        assert r.status_code == 404 and 'finhack/widgets/dashboard' in r.get_data(as_text=True)
