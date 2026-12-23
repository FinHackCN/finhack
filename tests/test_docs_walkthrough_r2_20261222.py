# -*- coding: utf-8 -*-
"""文档净室走查·第二轮（2026-12-22）对赌：按文档逐条实跑抓到的问题，修前红、修后绿。

  B8   模板示例模块 `finhack testmodule run` 崩溃（2023 遗留：import 已删除的 indicatorCompute）
  F12  `finhack testmodule -h` 打印整份全局帮助；「Loader 可选」不成立（没有 loader 文件就 ModuleNotFoundError）
  B9   preCheck 顶层 import 已删除的 indicatorCompute + 指标库扁平遍历 → /api/indicator_precheck 恒「预检不可用」
  B10  `--log_level=WARNING` 把「回测绩效 / 基准收益率 / 超额收益 / 回测结果已保存」四行一起掐掉
  B11  `factor compute` 未实现却是一段 traceback、退出码 1
  S1.2 script/docker.sh 端口 / 口令 / 容器名写死且有交互 read：加环境变量与 FINHACK_DOCKER_YES
每条都在全新模板项目（project create）里用命令行子进程实跑，不看「自称完成」。
"""
import os
import re
import stat
import subprocess
import sys
import textwrap

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TPL = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')
CODE = '600036.SH'


def _cli(argv, cwd, env_extra=None, timeout=240):
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    env.pop('FINHACK_TEST_MYSQL', None)
    # conftest 的 M11 闸把 FINHACK_CONFIG_DIR 强制指向空目录（防测试读到开发者的真实配置）；这里跑的是全新模板项目，
    # 要验证的恰恰是「项目自己的 data/config/args.conf 被读到」，所以子进程里去掉它——配置只来自这个临时项目。
    env.pop('FINHACK_CONFIG_DIR', None)
    env.update(env_extra or {})
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout)


@pytest.fixture(scope='module')
def proj(tmp_path_factory):
    p = tmp_path_factory.mktemp('r2') / 'proj'
    r = _cli(['project', 'create', '-p', str(p)], tmp_path_factory.mktemp('r2b'))
    assert r.returncode == 0, r.stderr[-600:]
    return p


# --------------------------------------------------------------------------- B8 / F12 模板示例模块
class TestTemplateDemoModule:
    def test_template_has_no_2023_leftovers(self):
        assert not os.path.exists(os.path.join(TPL, 'loader', '1testmodule_loader.py'))
        assert not os.path.exists(os.path.join(TPL, 'testmodule', 'default', 'testmodule.py'))
        src = open(os.path.join(TPL, 'testmodule', 'default', 'default_testmodule.py'), encoding='utf-8').read()
        assert 'preCheck' not in src and 'indicatorCompute' not in src
        assert 'def run(self' in src and 'def __init__(self, args)' in src          # 与 docs/架构与扩展.md 第 7 节一致

    def test_run_prints_args_without_traceback(self, proj):
        r = _cli(['testmodule', 'run', 'testarg1=hello'], proj)
        assert r.returncode == 0, r.stderr[-800:]
        assert 'testarg1 = hello' in r.stdout and 'testarg2 = this is also a test key' in r.stdout
        assert 'Traceback' not in r.stderr and 'ModuleNotFoundError' not in r.stderr
        assert '[TestmoduleLoader] 动作 run 开始' in r.stdout                       # 模板 Loader 的动作级前后处理

    def test_module_help_is_scoped_not_global(self, proj):
        r = _cli(['testmodule', '-h'], proj)
        assert r.returncode == 0
        assert 'finhack testmodule —— 项目自定义模块' in r.stdout
        assert 'run' in r.stdout and 'testarg1' in r.stdout and 'loader/testmodule_loader.py' in r.stdout
        assert 'FinHack 量化框架 - 完整命令帮助' not in r.stdout

    def test_loader_is_optional(self, proj, tmp_path):
        """docs/架构与扩展.md：Loader「可选，不加就用框架的 BaseLoader」——修前是 ModuleNotFoundError 的 traceback。"""
        loader = os.path.join(str(proj), 'loader', 'testmodule_loader.py')
        backup = tmp_path / 'loader.py'
        backup.write_bytes(open(loader, 'rb').read())
        os.remove(loader)
        try:
            r = _cli(['testmodule', 'run', 'testarg1=hello'], proj)
            assert r.returncode == 0, r.stderr[-800:]
            assert 'testarg1 = hello' in r.stdout and 'Traceback' not in r.stderr
            h = _cli(['testmodule', '-h'], proj)
            assert '项目自定义模块' in h.stdout and 'default_testmodule.py' in h.stdout
        finally:
            open(loader, 'wb').write(backup.read_bytes())

    def test_unknown_action_lists_available_ones(self, proj):
        r = _cli(['testmodule', 'nosuch'], proj)
        assert r.returncode == 2
        assert "没有动作 'nosuch'" in r.stderr and 'run' in r.stderr

    def test_unknown_module_still_rejected(self, proj):
        r = _cli(['nosuchmod', 'run'], proj)
        assert r.returncode == 2 and '没有模块' in r.stderr

    def test_project_path_flag_works_from_outside(self, proj, tmp_path):
        r = _cli(['testmodule', 'run', 'testarg1=outside', '-p', str(proj)], tmp_path)
        assert r.returncode == 0, r.stderr[-800:]
        assert 'testarg1 = outside' in r.stdout


# --------------------------------------------------------------------------- B11 factor compute
class TestFactorCompute:
    def test_compute_exits_2_with_hint_no_traceback(self, proj):
        r = _cli(['factor', 'compute', 'factor=alpha101_001'], proj)
        assert r.returncode == 2, (r.returncode, r.stderr[-600:])
        assert '没有实现' in r.stderr and 'finhack factor run' in r.stderr
        assert 'Traceback' not in r.stderr


# --------------------------------------------------------------------------- B10 --log_level=WARNING 仍能看到结果
def _csv(rows, code=CODE):
    return ''.join(f"{d} 09:30:00+08:00,{code},{c},{c},{c},{c},100,1000\n" for d, c in rows)


def _write(root, market, freq, year, code, text):
    d = root / 'data' / 'market' / 'kline' / 'codebased' / market / freq / str(year)
    d.mkdir(parents=True, exist_ok=True)
    (d / f'{code}.csv').write_text(text, encoding='utf-8')


class TestQuietBacktestStillPrintsResults:
    @pytest.fixture(scope='class')
    def with_data(self, proj):
        import pandas as pd
        days = [d.strftime('%Y-%m-%d') for d in pd.bdate_range('2024-01-02', '2024-06-28')]
        _write(proj, 'cn_stock', '1d', 2024, CODE, _csv([(d, 10.0 + i * 0.01) for i, d in enumerate(days)]))
        return proj

    def test_warning_level_keeps_result_lines(self, with_data):
        r = _cli(['trader', 'run', '--vendor=backtest', 'start_time=2024-01-02', 'end_time=2024-06-28', '--log_level=WARNING'],
                 with_data)
        assert r.returncode == 0, r.stderr[-800:]
        out = r.stdout + r.stderr
        for key in ('回测绩效 - 总收益', '回测结果已保存'):               # 合成项目没有指数行情：基准两行按设计不打印（见下一条）
            assert key in out, (key, out[-600:])
        assert '无法获取基准数据' in out                                  # 基准缺失的提醒是 WARNING 级，仍要看到
        assert ' - INFO - ' not in out                                   # 日志确实被掐到 WARNING 了

    def test_result_lines_appear_exactly_once_at_info(self, with_data):
        r = _cli(['trader', 'run', '--vendor=backtest', 'start_time=2024-01-02', 'end_time=2024-06-28'], with_data)
        assert r.returncode == 0, r.stderr[-800:]
        out = r.stdout + r.stderr
        assert out.count('回测绩效 - 总收益') == 1 and out.count('回测结果已保存') == 1


# --------------------------------------------------------------------------- B9 preCheck 可用
class TestPreCheck:
    def test_module_imports_and_walks_nested_indicator_dirs(self, proj):
        code = textwrap.dedent('''
            from finhack.factor.default import preCheck
            from finhack.factor.default.factorManager import factorManager
            files = factorManager.iter_indicator_files()
            names = factorManager.getIndicatorsList()
            print('FILES', len(files), any('cn_stock/x1d' in f[0] for f in files))
            print('NAMES', len(names), 'vwap' in names)
            changed = preCheck.preCheck.checkIndicatorsChange()
            print('CHANGED', type(changed).__name__, len(changed))
        ''')
        # 先跑一条最便宜的命令：runtime 包（data/cache/runtime）是命令启动时按 constant.conf 生成的，单跑本用例时还没有
        assert _cli(['factor', 'list'], proj).returncode == 0
        # 框架库指到一个连不上的端口：既不碰任何真库，也覆盖「库不可用 → 一句说明、返回空清单」的路径
        conf = proj / 'data' / 'config' / 'db.conf'
        original = conf.read_text(encoding='utf-8')
        conf.write_text(original.replace('port=3307', 'port=1'), encoding='utf-8')
        env = {'PYTHONPATH': ROOT + os.pathsep + str(proj / 'data' / 'cache')}
        try:
            r = subprocess.run([sys.executable, "-c", code], cwd=str(proj), env={**dict(os.environ), **env,
                                  'FINHACK_LOG_LEVEL': 'ERROR'},
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=240, errors='replace')
        finally:
            conf.write_text(original, encoding='utf-8')      # 还原：后面的用例还要用这个项目
        assert r.returncode == 0, r.stderr[-1200:]
        assert re.search(r'FILES \d+ True', r.stdout) and re.search(r'NAMES \d+ True', r.stdout)      # 递归到 cn_stock/x1d，且读到 vwap
        assert 'CHANGED list 0' in r.stdout and '框架库（db.conf [finhack]）不可用' in r.stdout        # 库不可用：一句说明、空清单、不抛
        assert 'IsADirectoryError' not in r.stderr and 'indicatorCompute' not in r.stderr

    def test_lazy_indicator_compute_gives_plain_message(self):
        from finhack.factor.default import preCheck
        with pytest.raises(ModuleNotFoundError, match='indicatorEngine'):
            preCheck.preCheck._indicator_compute()

    def test_second_call_with_existing_records_does_not_crash(self, proj):
        """dashboard 保存前每次都调预检：第一次写入 factors_list，第二次 uncheck 查到 DataFrame——
        修后曾在这里 `not uncheck` 上抛「truth value of a DataFrame is ambiguous」（干净环境 server 第二次调用实测）。
        用假的 DB 桩走两遍。【2026-12-23 更正】桩的返回值契约必须与真 DB 一致：DB.exec 恒返回 None、成败看 exec_ok——
        原来的桩让 exec 返回 1，于是「写了库却不报」的回归（DB.exec 恒 None）在这里永远是绿的。真库的对照在
        tests/test_precheck_reports_changes.py。"""
        code = textwrap.dedent('''
            import re
            import pandas as pd
            from finhack.factor.default import preCheck
            class FakeDB:                                  # 返回值契约同真 DB：exec 恒 None；exec_ok 才报成败
                calls = []
                def select_to_df(self, sql, tag):
                    FakeDB.calls.append(sql)
                    if sql.strip() == 'select 1':
                        return pd.DataFrame({'1': [1]})
                    m = re.search(r"factor_name='([^']*)'", sql)
                    if m and ' md5' in sql and m.group(1) == 'MA_5_0':
                        return pd.DataFrame({'factor_name': ['MA_5_0'], 'md5': ['old']})      # 已有记录、md5 不同 → 走 update
                    if 'check_type=0' in sql:
                        return pd.DataFrame({'factor_name': ['MA_5_0']})   # 第二次：非空 DataFrame
                    return pd.DataFrame()
                def exec(self, sql, tag):
                    FakeDB.calls.append(sql)
                    return None
                def exec_ok(self, sql, tag):
                    FakeDB.calls.append(sql)
                    return True
            preCheck.DB = FakeDB()
            import finhack.library.schema as _schema
            _schema.ensure_structure_tables = lambda only=None: True    # 这条用例只测假桩下的两遍调用：别去真库补建表
            r1 = preCheck.preCheck.checkIndicatorsChange()               # （CI 的 pytest 没有 MySQL，原来在这里空等 5 分钟后超时）
            r2 = preCheck.preCheck.checkIndicatorsChange()
            print('R1', len(r1), 'R2', len(r2), 'MA_5_0' in r2)
        ''')
        assert _cli(['factor', 'list'], proj).returncode == 0
        env = {**dict(os.environ), 'PYTHONPATH': ROOT + os.pathsep + str(proj / 'data' / 'cache'), 'FINHACK_LOG_LEVEL': 'ERROR',
               'FINHACK_DB_FALLBACK_SQLITE': '1'}                 # 框架库不可用时回退内存库：这里只用假的 DB 桩，别把时间花在连库重试上
        env.pop('FINHACK_CONFIG_DIR', None)
        r = subprocess.run([sys.executable, '-c', code], cwd=str(proj), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                           text=True, timeout=300, errors='replace')
        assert r.returncode == 0, r.stderr[-1500:]
        out = r.stdout + r.stderr                  # 框架把 stdout 重定向到日志（stderr），两边合起来看
        assert 'ambiguous' not in out
        assert re.search(r'R1 [1-9]\d* ', out), out[-600:]        # 写成功的因子要报出来（修前那次回归在这里是 R1 0）
        assert 'R2' in out and 'True' in out

    def test_no_top_level_import_of_removed_module(self):
        src = open(os.path.join(ROOT, 'finhack', 'factor', 'default', 'preCheck.py'), encoding='utf-8').read()
        assert not re.search(r'^from finhack\.factor\.default\.indicatorCompute import', src, re.M)


# --------------------------------------------------------------------------- S1.2 docker.sh 环境变量
class TestDockerSh:
    @pytest.fixture
    def fake_docker(self, tmp_path):
        """假的 docker：记录收到的参数；ps -q 回空（=容器不存在）、mysqladmin ping 回 0、数表回 6。"""
        log = tmp_path / 'docker_calls.log'
        shim = tmp_path / 'docker'
        shim.write_text(textwrap.dedent(f'''\
            #!/bin/bash
            echo "$@" >> "{log}"
            case "$1 $2" in
              "ps -q"*) exit 0 ;;
              "ps -aq"*) exit 0 ;;
              "exec -i") shift 2; case "$*" in *mysqladmin*) exit 0 ;; *"SELECT COUNT(*)"*) echo 6 ;; *mysql*) exit 0 ;; esac ;;
            esac
            case "$1" in run) echo "fake-container-id" ;; esac
            exit 0
        '''), encoding='utf-8')
        shim.chmod(shim.stat().st_mode | stat.S_IEXEC)
        return shim, log

    def _run(self, fake_docker, tmp_path, env_extra):
        shim, log = fake_docker
        env = dict(os.environ)
        env['PATH'] = str(tmp_path) + os.pathsep + '/usr/bin:/bin'
        env['FINHACK_DOCKER_DATA_DIR'] = str(tmp_path / 'dk')
        env.update(env_extra)
        r = subprocess.run(['bash', os.path.join(ROOT, 'script', 'docker.sh')], env=env, cwd=str(tmp_path),
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=120)
        return r, log.read_text(encoding='utf-8')

    def test_defaults_equal_template_db_conf(self):
        import configparser
        c = configparser.ConfigParser()
        c.read(os.path.join(TPL, 'data', 'config', 'db.conf'), encoding='utf-8')
        sh = open(os.path.join(ROOT, 'script', 'docker.sh'), encoding='utf-8').read()

        def var(name):
            m = re.search(rf'^\s*{name}="?([^"\n]+)"?\s*$', sh, re.M)
            assert m, name
            return m.group(1)
        assert (var('MYSQL_PORT'), var('REDIS_PORT'), var('MYSQL_ROOT_PASSWORD'), var('REDIS_PASSWORD')) == \
            ('3307', '6380', 'finhack', 'finhack')
        assert c['finhack']['port'] == '3307' and c['redis']['port'] == '6380'

    def test_yes_mode_with_custom_ports_and_names(self, fake_docker, tmp_path):
        r, calls = self._run(fake_docker, tmp_path, {'FINHACK_DOCKER_YES': '1', 'FINHACK_DOCKER_PREFIX': 'cr',
                                                     'FINHACK_DOCKER_MYSQL_PORT': '13311', 'FINHACK_DOCKER_REDIS_PORT': '16383'})
        assert r.returncode == 0, r.stderr[-800:]
        assert '6 张表' in r.stdout                                       # 假 docker 数出 6 张：已有 → 跳过导入（幂等）
        assert any('run --name cr-mysql' in l and '127.0.0.1:13311:3306' in l for l in calls.splitlines()), calls
        assert any('run --name cr-redis' in l and '127.0.0.1:16383:6379' in l for l in calls.splitlines())
        assert 'port=13311' in r.stdout and 'port=16383' in r.stdout            # 非默认值时提示改 db.conf
        sh = open(os.path.join(ROOT, 'script', 'docker.sh'), encoding='utf-8').read()
        assert 'ask "是否继续创建 Docker 容器？(y/n) "' in sh                     # 交互点都走 ask()：YES 模式免询问
        assert len(re.findall(r'^\s*read -p ', sh, re.M)) == 1                   # 只有 ask() 里一处 read

    def test_default_ports_say_no_need_to_edit_db_conf(self, fake_docker, tmp_path):
        r, calls = self._run(fake_docker, tmp_path, {'FINHACK_DOCKER_YES': '1', 'FINHACK_DOCKER_PREFIX': 'cr2'})
        assert r.returncode == 0, r.stderr[-800:]
        assert any('127.0.0.1:3307:3306' in l for l in calls.splitlines())
        assert '无需修改' in r.stdout

    def test_without_yes_and_no_tty_it_cancels(self, fake_docker, tmp_path):
        """交互模式在没有 stdin 时不该卡死：read 读到 EOF → 当作「否」。"""
        shim, log = fake_docker
        env = dict(os.environ)
        env['PATH'] = str(tmp_path) + os.pathsep + '/usr/bin:/bin'
        env['FINHACK_DOCKER_DATA_DIR'] = str(tmp_path / 'dk2')
        r = subprocess.run(['bash', os.path.join(ROOT, 'script', 'docker.sh')], env=env, cwd=str(tmp_path),
                           stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=60)
        assert r.returncode == 0 and '操作已取消' in r.stdout
        assert not log.exists() or 'run --name' not in log.read_text(encoding='utf-8')   # 取消了就不该碰 docker


# =========================================================================== 第二批（S1.4 其余步骤集 + S1.5 Web 走查）
#  B12  `finhack trainer auto` 是 while True 无限随机训练、永不退出；文档却写「按 trainlist/ 批量训练」且没有代码读 trainlist
#  F13  dashboard 训练后提示「新模型已自动评估（RankIC=?）」——evaluate 接口返回平铺的 rank_ic，页面读的是 r.summary.rank_ic
#  F14  dashboard 没有 favicon：每次打开控制台多一条「GET /favicon.ico 404」
#  F15  回测记录的 server 列写死作者机器名 'woldy-PC'；模板带死目录 factorlist/trainlist/
class TestTrainerAutoBounded:
    def test_auto_ends_after_max_models_and_summarises(self, monkeypatch, capsys):
        import types
        import finhack.trainer.lightgbm.lightgbm_trainer as LT
        import pandas as pd

        def fake_list_factors(market=None, freq=None):
            return [f'f{i}' for i in range(20)]

        def fake_loadFactors(matrix_list=None, market=None, freq=None):
            cols = {c: [float(i) for i in range(len(matrix_list))][:30] for c in matrix_list}
            for i, c in enumerate(matrix_list):           # 彼此不相关：都能进特征
                cols[c] = [((i + 1) * (j % 7)) + (j % 3) * 0.1 for j in range(30)]
            return pd.DataFrame(cols)

        def fake_wrapper(market, freq, s, v, e, matrix_list, vector_list, label, shift, param, loss, filter_name, replace, result_q=None):
            if result_q is not None:
                result_q.put('ok')

        monkeypatch.setattr(LT.factorManager, 'list_factors', fake_list_factors)
        monkeypatch.setattr(LT.factorManager, 'loadFactors', fake_loadFactors)
        monkeypatch.setattr(LT, '_start_train_wrapper', fake_wrapper)
        import multiprocessing
        class FakeProc:                                   # 同步「子进程」：start() 里直接跑 target，把结果放进队列
            def __init__(self, target=None, args=()):
                self.target, self.args = target, args
            def start(self):
                self.target(*self.args)
            def is_alive(self):
                return False
            def join(self, timeout=None):
                pass
        import queue
        monkeypatch.setattr(multiprocessing, 'Process', FakeProc)
        monkeypatch.setattr(multiprocessing, 'Queue', queue.Queue)       # 同进程里 get_nowait 立刻可见（mp.Queue 有异步 feeder）
        monkeypatch.setattr(LT.global_var, 'args', types.SimpleNamespace(
            process=1, max_models=3, market='cn_stock', freq='1d', min_f=4, max_f=6, start_date='20200101', valid_date='20220101',
            end_date='20231231', label='abs', shift=5, param='', loss='mse', filter_name='', replace=False))
        rc = LT.LightgbmTrainer().auto()
        out = capsys.readouterr().out
        assert rc == 0 and '自动训练结束：启动 3 个模型' in out and '新训练 3' in out

    def test_zero_means_unlimited_is_documented(self):
        import finhack.core.cli_spec as C
        spec = C.MODULES['trainer']['actions']['auto']
        assert 'max_models' in spec['params'] and '0 = 不限' in spec['params']['max_models']
        conf = open(os.path.join(TPL, 'data', 'config', 'args.conf'), encoding='utf-8').read()
        assert '\nmax_models=10\n' in conf
        assert not os.path.exists(os.path.join(TPL, 'data', 'config', 'factorlist', 'trainlist'))     # 没有代码读它


class TestDashboardSmallFixes:
    def test_evaluate_toast_reads_flat_rank_ic(self):
        html = open(os.path.join(ROOT, 'finhack', 'widgets', 'dashboard', 'dashboard.html'), encoding='utf-8').read()
        assert "r.rank_ic!=null?r.rank_ic.toFixed(4)" in html and 'r.summary?.rank_ic' not in html

    def test_favicon_declared(self):
        html = open(os.path.join(ROOT, 'finhack', 'widgets', 'dashboard', 'dashboard.html'), encoding='utf-8').read()
        assert '<link rel="icon" href="data:,">' in html

    def test_no_author_machine_name_in_backtest_record(self):
        src = open(os.path.join(ROOT, 'finhack', 'trader', 'default', 'default_trader.py'), encoding='utf-8').read()
        assert "'woldy-PC'" not in src and 'gethostname()' in src
