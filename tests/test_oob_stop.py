# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，走查 B47）：`finhack <module> stop` 会杀自己、不看项目路径。

原来的三个问题：
  1. 会杀自己：按命令行做子串匹配，stop 命令自己的命令行同样满足 → 自己把自己 terminate（退出码 143）；
  2. 不看项目路径：同一台机器上别的项目的同类任务会被一起杀掉；
  3. .pids 文件里的 PID 被系统回收再分给别的进程后，会把那个无关进程杀掉。
另外：`finhack <module> stop --background` 会把 stop 自己的 PID 记进 .pids。

安全纪律：测试里所有「被 stop 的进程」都是测试自己起的子进程；用的模块名全机唯一
（zz_oob_stop_test），任何真实任务的命令行里都不可能出现——所以把这份测试放到修复前的代码上跑，
也不会碰到本机上任何真实的 finhack 任务（生产机上的 finhack server / 模拟盘进程是安全的）。
Windows 没有 shebang，依赖真进程的用例在 Windows 上跳过；解析与判定的用例跨平台。

全部零网络、不碰生产配置：需要 runtime 的地方用 conftest 的桩，项目目录用临时目录。
"""
import os
import subprocess
import sys
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MOD = 'zz_oob_stop_test'            # 全机唯一：真实环境里没有这个模块
POSIX_ONLY = pytest.mark.skipif(sys.platform == 'win32', reason='真进程用例依赖 shebang，Windows 上没有')


def _sleep_process(cwd=None):
    """与 finhack 无关的普通进程（PID 文件防复用用例里的「受害者」）。"""
    return subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)'], cwd=cwd,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _wait_cmdline(pid, needle, timeout=15):
    import psutil
    import time
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if needle in ' '.join(psutil.Process(pid).cmdline()):
                return True
        except psutil.Error:
            return False
        time.sleep(0.05)
    return False


class _Log:
    def __init__(self):
        self.lines = []

    def info(self, m):
        self.lines.append(('info', str(m)))

    def warning(self, m):
        self.lines.append(('warning', str(m)))

    def error(self, m):
        self.lines.append(('error', str(m)))

    def text(self):
        return '\n'.join(m for _, m in self.lines)


@pytest.fixture
def procs():
    """测试里起的子进程都登记在这里，用例结束（无论成败）一律清掉。"""
    started = []

    def start(argv, cwd=None):
        p = subprocess.Popen(argv, cwd=cwd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        started.append(p)
        return p

    yield start
    for p in started:
        try:
            p.kill()
            p.wait(timeout=10)
        except Exception:
            pass


@pytest.fixture
def finhack_exe(tmp_path):
    """一个名字叫 finhack 的可执行脚本（shebang 指向当前解释器），起来后只是 sleep。

    这样子进程的真实命令行就是 `<...>/bin/finhack zz_oob_stop_test <action> --vendor=…`，
    与用户敲 `finhack zz_oob_stop_test <action>` 起出来的进程命令行同形。"""
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    exe = bin_dir / 'finhack'
    exe.write_text('#!%s\nimport time\ntime.sleep(120)\n' % sys.executable, encoding='utf-8')
    exe.chmod(0o755)
    return str(exe)


def _task(exe, action='run', vendor='demo', tail=()):
    return [exe, MOD, action, '--vendor=%s' % vendor] + list(tail)


# ---------------------------------------------------------------- 解析命令行

class TestParseTask:
    def test_module_form(self):
        from finhack.core.loader.stop_helper import parse_task
        t = parse_task(['/root/anaconda3/envs/finhack-dev/bin/python3.13', '-m', 'finhack.core.command.finhack',
                        'trader', 'run', '--vendor=backtest', '--project_path=/mnt/ssd2/finhack-dev/demo_project'])
        assert t == {'module': 'trader', 'action': 'run', 'vendor': 'backtest',
                     'project_path': '/mnt/ssd2/finhack-dev/demo_project'}

    @pytest.mark.parametrize('argv0', ['/root/anaconda3/envs/finhack-dev/bin/finhack', 'finhack'])
    def test_console_script_form(self, argv0):
        from finhack.core.loader.stop_helper import parse_task
        t = parse_task([argv0, 'server', 'run', '--project_path=/mnt/ssd2/finhack-dev/demo_project'])
        assert t == {'module': 'server', 'action': 'run', 'vendor': 'default',
                     'project_path': '/mnt/ssd2/finhack-dev/demo_project'}

    def test_python_runs_the_finhack_script(self):
        from finhack.core.loader.stop_helper import parse_task
        t = parse_task(['/usr/bin/python3', '/usr/local/bin/finhack', 'factor', 'init', 'market=cn_stock'])
        assert (t['module'], t['action'], t['vendor']) == ('factor', 'init', 'default')

    @pytest.mark.parametrize('tail', [
        ['-p', '/p/proj'], ['-p/p/proj'], ['--project_path', '/p/proj'], ['--project_path=/p/proj'],
        ['project_path=/p/proj']])
    def test_project_path_spellings(self, tail):
        from finhack.core.loader.stop_helper import parse_task
        t = parse_task(['finhack', 'trader', 'run'] + tail + ['cash=100', '--background'])
        assert t['project_path'] == '/p/proj' and (t['module'], t['action']) == ('trader', 'run')

    @pytest.mark.parametrize('tail,expected', [
        (['--vendor=backtest'], 'backtest'), (['--vendor', 'backtest'], 'backtest'),
        (['vendor=unitrader'], 'unitrader'), (['cash=100'], 'default')])
    def test_vendor_spellings(self, tail, expected):
        from finhack.core.loader.stop_helper import parse_task
        assert parse_task(['finhack', 'trader', 'run'] + tail)['vendor'] == expected

    def test_functional_vendor_runner(self):
        """函数式 API backtest_vendor_subprocess 起的外部引擎子进程：python -c "… from finhack.trader.X.X_trader import …"。"""
        from finhack.core.loader.stop_helper import parse_task
        code = ("import sys, argparse; sys.path.insert(0, '/pkg');from finhack.trader.rqalpha.rqalpha_trader import RqalphaTrader;"
                "ns = argparse.Namespace(vendor='rqalpha', module='trader', action='run')")
        t = parse_task(['/root/anaconda3/envs/rqalpha/bin/python', '-c', code])
        assert t == {'module': 'trader', 'action': 'run', 'vendor': 'rqalpha', 'project_path': None}

    @pytest.mark.parametrize('cmdline', [
        ['/root/anaconda3/envs/finhack-dev/bin/python', '-u', 'submit.py'],             # 只是用了名字带 finhack 的环境
        ['/root/anaconda3/envs/finhack-dev/bin/python', '-m', 'uvicorn', 'app.main:app', '--port', '3107'],
        ['/root/anaconda3/envs/finhack/bin/python', '/root/anaconda3/envs/finhack/bin/jupyter-notebook'],
        ['/root/anaconda3/envs/finhack-dev/bin/python3.13', '-m', 'finhack.core.command.finhack'],          # 没写模块
        ['python', '-m', 'finhack.core.command.finhack', 'trader'],                                      # 没写动作
        ['finhack', '-h'], ['finhack', '--version'],
        ['python', '-c', 'import finhack; print(finhack.__file__)'],
        ['python', '-m', 'pytest', 'tests/test_oob_stop.py'],
        [],
    ])
    def test_not_a_task(self, cmdline):
        from finhack.core.loader.stop_helper import parse_task
        assert parse_task(cmdline) is None


# ---------------------------------------------------------------- 判定归属

def _task_info(project_path=None, action='run', vendor='demo', module=MOD):
    return {'module': module, 'action': action, 'vendor': vendor, 'project_path': project_path}


class TestClassify:
    def test_target_by_project_path_argument_or_cwd(self):
        from finhack.core.loader.stop_helper import classify
        assert classify(_task_info('/p/a'), None, MOD, 'demo', '/p/a') == 'target'      # 命令行带了项目路径
        assert classify(_task_info(None), '/p/a', MOD, 'demo', '/p/a') == 'target'      # 没带：看工作目录

    def test_other_project_is_left_alone(self):
        from finhack.core.loader.stop_helper import classify
        assert classify(_task_info('/p/other'), '/p/a', MOD, 'demo', '/p/a') == 'other_project'
        assert classify(_task_info(None), '/p/other', MOD, 'demo', '/p/a') == 'other_project'

    def test_same_dir_through_symlink_is_same_project(self, tmp_path):
        """/data/ssd2/x 与 /mnt/ssd2/x 是同一个目录的两种写法（本机就是这样的符号链接）。"""
        from finhack.core.loader.stop_helper import classify
        real = tmp_path / 'real'
        real.mkdir()
        link = tmp_path / 'link'
        try:
            os.symlink(str(real), str(link))
        except (OSError, NotImplementedError):
            pytest.skip('这个平台建不了符号链接')
        assert classify(_task_info(str(link)), None, MOD, 'demo', str(real)) == 'target'
        assert classify(_task_info(None), str(link) + '/', MOD, 'demo', str(real)) == 'target'

    def test_self_and_other_stop_command(self):
        from finhack.core.loader.stop_helper import classify
        assert classify(_task_info('/p/a'), None, MOD, 'demo', '/p/a', self_pids={4242}, pid=4242) == 'self'
        assert classify(_task_info('/p/a', action='stop'), None, MOD, 'demo', '/p/a') == 'stop_cmd'
        assert classify(None, '/p/a', MOD, 'demo', '/p/a') == 'not_task'

    def test_module_and_vendor(self):
        from finhack.core.loader.stop_helper import classify
        assert classify(_task_info('/p/a', module='server'), None, MOD, 'demo', '/p/a') == 'other_module'
        assert classify(_task_info('/p/a', vendor='other'), None, MOD, 'demo', '/p/a') == 'other_vendor'
        assert classify(_task_info('/p/a', vendor='other'), None, MOD, None, '/p/a') == 'target'       # 不带 --vendor：任意 vendor
        assert classify(_task_info('/p/a', vendor='default'), None, MOD, 'default', '/p/a') == 'target'
        assert classify(_task_info('/p/a'), None, MOD, 'default', '/p/a') == 'other_vendor'

    def test_unknown_owner(self):
        from finhack.core.loader.stop_helper import classify
        assert classify(_task_info(None), None, MOD, 'demo', '/p/a') == 'unknown_owner'


# ---------------------------------------------------------------- 真进程：stop 的实际效果

_SELF_STOP_SCRIPT = r'''
import os, sys, types
sys.path.insert(0, {root!r})
_rt = types.ModuleType('runtime.constant')
_rt.BASE_DIR = os.getcwd()
_pkg = types.ModuleType('runtime'); _pkg.__path__ = []
sys.modules['runtime'] = _pkg; sys.modules['runtime.constant'] = _rt
_gv = types.ModuleType('runtime.global_var')
_gv.module_name = {mod!r}; _gv.args = types.SimpleNamespace(vendor='demo'); _gv.g = {{}}
sys.modules['runtime.global_var'] = _gv
from finhack.core.loader.base_loader import BaseLoader
BaseLoader(types.SimpleNamespace(background=False, module={mod!r}, vendor='demo', action='stop')).stop()
print('SURVIVED', flush=True)
'''


@POSIX_ONLY
class TestStopTasksRealProcesses:
    def test_stop_command_does_not_kill_itself(self, tmp_path, finhack_exe):
        """命令行是 `finhack zz_oob_stop_test stop --vendor=demo` 的进程执行 BaseLoader.stop() 后应当还活着。

        修复前：它按子串匹配找到自己，把自己 terminate（SIGTERM，返回码 -15 / 退出码 143）。"""
        proj = tmp_path / 'proj'
        proj.mkdir()
        script = tmp_path / 'do_stop.py'
        script.write_text(_SELF_STOP_SCRIPT.format(root=ROOT, mod=MOD), encoding='utf-8')
        # 进程的真实命令行：python do_stop.py finhack zz_oob_stop_test stop --vendor=demo
        # （finhack 及其后的参数只是附在后面的「尾巴」，进程名 / 模块名 / vendor / finhack 字样全都满足旧的子串匹配）
        argv = [sys.executable, str(script), os.path.basename(finhack_exe), MOD, 'stop', '--vendor=demo']
        r = subprocess.run(argv, cwd=str(proj), capture_output=True, text=True, timeout=120)
        assert r.returncode == 0, 'stop 命令自己被终止了：返回码 %s\n%s' % (r.returncode, r.stderr[-800:])
        assert 'SURVIVED' in r.stdout

    def test_only_this_projects_task_is_stopped(self, tmp_path, finhack_exe, procs):
        from finhack.core.loader.stop_helper import stop_tasks
        proj, other = tmp_path / 'proj', tmp_path / 'other_project'
        proj.mkdir()
        other.mkdir()
        mine = procs(_task(finhack_exe), cwd=str(proj))
        theirs = procs(_task(finhack_exe), cwd=str(other))
        assert _wait_cmdline(mine.pid, MOD) and _wait_cmdline(theirs.pid, MOD)
        log = _Log()
        res = stop_tasks(MOD, vendor='demo', base_dir=str(proj), log=log)
        mine.wait(timeout=15)
        assert res['terminated'] == [mine.pid]
        assert theirs.poll() is None, '别的项目的任务被杀了'
        assert [(pid, w) for pid, w in res['other_project']] == [(theirs.pid, str(other))]
        assert '其它项目' in log.text() and str(other) in log.text()

    def test_without_vendor_stops_every_vendor_of_this_project(self, tmp_path, finhack_exe, procs):
        from finhack.core.loader.stop_helper import stop_tasks
        proj = tmp_path / 'proj'
        proj.mkdir()
        a = procs(_task(finhack_exe, vendor='a'), cwd=str(proj))
        b = procs(_task(finhack_exe, vendor='b', tail=['-p', str(proj)]), cwd=str(tmp_path))   # 命令行带项目路径
        assert _wait_cmdline(a.pid, MOD) and _wait_cmdline(b.pid, MOD)
        res = stop_tasks(MOD, vendor=None, base_dir=str(proj))
        a.wait(timeout=15)
        b.wait(timeout=15)
        assert res['terminated'] == sorted([a.pid, b.pid])

    def test_other_still_running_stop_command_is_not_a_task(self, tmp_path, finhack_exe, procs):
        from finhack.core.loader.stop_helper import stop_tasks
        proj = tmp_path / 'proj'
        proj.mkdir()
        run = procs(_task(finhack_exe), cwd=str(proj))
        other_stop = procs(_task(finhack_exe, action='stop'), cwd=str(proj))      # 另一个终端里正在跑的 stop
        assert _wait_cmdline(run.pid, MOD) and _wait_cmdline(other_stop.pid, MOD)
        res = stop_tasks(MOD, vendor='demo', base_dir=str(proj))
        run.wait(timeout=15)
        assert res['terminated'] == [run.pid] and other_stop.poll() is None

    def test_pid_file_stale_pids_are_not_killed(self, tmp_path, finhack_exe, procs):
        """.pids 里记着三个 PID：一个无关进程（PID 被回收后分给了它）、一个别的项目的任务、一个本项目任务。
        只有本项目任务该被停；另外两个不能碰，记录从文件里清掉。"""
        from finhack.core.loader.stop_helper import stop_tasks
        proj, other = tmp_path / 'proj', tmp_path / 'other_project'
        (proj / 'data' / 'cache' / 'runtime').mkdir(parents=True)
        other.mkdir()
        unrelated = _sleep_process()                       # 受害者候选：与 finhack 毫无关系
        try:
            theirs = procs(_task(finhack_exe), cwd=str(other))
            mine = procs(_task(finhack_exe), cwd=str(proj))
            assert _wait_cmdline(theirs.pid, MOD) and _wait_cmdline(mine.pid, MOD)
            pids_file = proj / 'data' / 'cache' / 'runtime' / (MOD + '_demo.pids')
            pids_file.write_text('%d\n%d\n%d\n' % (unrelated.pid, theirs.pid, mine.pid), encoding='utf-8')
            log = _Log()
            res = stop_tasks(MOD, vendor='demo', base_dir=str(proj), log=log)
            mine.wait(timeout=15)
            assert res['terminated'] == [mine.pid]
            assert unrelated.poll() is None, 'PID 文件里的陈旧 PID 指向的无关进程被杀了'
            assert theirs.poll() is None, '别的项目的任务被杀了'
            assert sorted(res['stale']) == sorted([unrelated.pid, theirs.pid])
            assert pids_file.read_text(encoding='utf-8') == ''                 # 陈旧记录清掉
            assert '多半是这个 PID 被系统回收' in log.text()
        finally:
            unrelated.kill()
            unrelated.wait(timeout=10)

    def test_pid_file_gone_pid_is_dropped_and_no_file_no_error(self, tmp_path):
        from finhack.core.loader.stop_helper import stop_tasks
        import psutil
        proj = tmp_path / 'proj'
        (proj / 'data' / 'cache' / 'runtime').mkdir(parents=True)
        gone = 999999999 if not psutil.pid_exists(999999999) else None
        assert gone is not None
        pids_file = proj / 'data' / 'cache' / 'runtime' / (MOD + '.pids')
        pids_file.write_text('%d\nnot-a-pid\n' % gone, encoding='utf-8')
        log = _Log()
        res = stop_tasks(MOD, vendor=None, base_dir=str(proj), log=log)
        assert res['terminated'] == [] and res['stale'] == []
        assert pids_file.read_text(encoding='utf-8') == ''
        assert '无效数据' in log.text() and '未找到需要停止的进程' in log.text()
        # 没有 .pids 文件、也没有任务：不报错，也不凭空建出文件
        pids_file.unlink()
        res = stop_tasks(MOD, vendor='demo', base_dir=str(proj), log=_Log())
        assert res['terminated'] == [] and not (proj / 'data' / 'cache' / 'runtime' / (MOD + '_demo.pids')).exists()

    def test_keeps_pid_it_cannot_inspect(self, tmp_path, procs, monkeypatch):
        """读不到某个 PID 的命令行（别的用户的进程）：确认不了归属就不动，记录保留并提示。"""
        import psutil
        from finhack.core.loader.stop_helper import stop_tasks
        proj = tmp_path / 'proj'
        (proj / 'data' / 'cache' / 'runtime').mkdir(parents=True)
        victim = procs([sys.executable, '-c', 'import time; time.sleep(120)'])
        real_process = psutil.Process

        def _process(pid_or_none=None):
            p = real_process(pid_or_none)
            if p.pid == victim.pid:
                raise psutil.AccessDenied(p.pid)
            return p
        monkeypatch.setattr(psutil, 'Process', _process)
        pids_file = proj / 'data' / 'cache' / 'runtime' / (MOD + '_demo.pids')
        pids_file.write_text('%d\n' % victim.pid, encoding='utf-8')
        log = _Log()
        res = stop_tasks(MOD, vendor='demo', base_dir=str(proj), log=log)
        assert victim.poll() is None and res['kept'] == [victim.pid]
        assert pids_file.read_text(encoding='utf-8') == '%d\n' % victim.pid
        assert '无权限确认' in log.text()

    def test_pid_file_is_left_untouched_when_processing_fails(self, tmp_path, procs, monkeypatch):
        """处理 PID 文件途中出错：不能把没处理到的记录弄丢——文件原样保留。"""
        from finhack.core.loader import stop_helper
        proj = tmp_path / 'proj'
        (proj / 'data' / 'cache' / 'runtime').mkdir(parents=True)
        pids_file = proj / 'data' / 'cache' / 'runtime' / (MOD + '_demo.pids')
        pids_file.write_text('111\n222\n', encoding='utf-8')
        monkeypatch.setattr(stop_helper, '_inspect',
                            lambda *a, **k: (_ for _ in ()).throw(RuntimeError('boom')))
        log = _Log()
        res = stop_helper.stop_tasks(MOD, vendor='demo', base_dir=str(proj), log=log)
        assert res['terminated'] == []
        assert pids_file.read_text(encoding='utf-8') == '111\n222\n'
        assert '原样保留' in log.text()

    def test_task_whose_parent_does_not_reap_it_counts_as_stopped(self, tmp_path, finhack_exe):
        """任务由别的进程启动、那个进程不回收子进程（任务退出后是僵尸状态）：要算「已停止」，不能报停止失败，也不能干等。"""
        from finhack.core.loader.stop_helper import stop_tasks
        proj = tmp_path / 'proj'
        proj.mkdir()
        holder_src = ('import subprocess, sys, time\n'
                      "p = subprocess.Popen(sys.argv[1:])\n"
                      'print(p.pid, flush=True)\n'
                      'time.sleep(120)\n')
        # 要读「父进程」的标准输出拿任务 PID，所以这里不经 procs 夹具，自己收拾
        holder = subprocess.Popen([sys.executable, '-c', holder_src] + _task(finhack_exe), cwd=str(proj),
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        try:
            task_pid = int(holder.stdout.readline().strip())
            assert _wait_cmdline(task_pid, MOD)
            import time
            t0 = time.time()
            res = stop_tasks(MOD, vendor='demo', base_dir=str(proj))
            cost = time.time() - t0
            assert res['terminated'] == [task_pid] and res['failed'] == []
            assert cost < 4.5, '进程早就退出了却还在等：%.1f 秒' % cost
            import psutil
            deadline = time.time() + 10
            while time.time() < deadline:                       # 僵尸进程：已退出，只等父进程回收
                try:
                    if psutil.Process(task_pid).status() == psutil.STATUS_ZOMBIE:
                        break
                except psutil.NoSuchProcess:
                    break
                time.sleep(0.05)
            else:
                pytest.fail('任务进程没有退出')
        finally:
            holder.kill()
            holder.wait(timeout=10)
            holder.stdout.close()

    def test_without_vendor_reads_every_vendor_pids_file(self, tmp_path, finhack_exe, procs):
        """不带 --vendor 的 stop = 任意 vendor：启动后台任务时 <module>.pids 和 <module>_<vendor>.pids 各记了一笔，
        两个都要处理（原来只看 <module>.pids，另一个文件里的陈旧 PID 一直留着）。别的模块的文件不能碰。"""
        from finhack.core.loader.stop_helper import stop_tasks
        proj = tmp_path / 'proj'
        runtime = proj / 'data' / 'cache' / 'runtime'
        runtime.mkdir(parents=True)
        a = procs(_task(finhack_exe, vendor='demo'), cwd=str(proj))
        b = procs(_task(finhack_exe, vendor='other'), cwd=str(proj))
        assert _wait_cmdline(a.pid, MOD) and _wait_cmdline(b.pid, MOD)
        (runtime / (MOD + '.pids')).write_text('999999999\n', encoding='utf-8')              # 早就不在的 PID
        (runtime / (MOD + '_demo.pids')).write_text('%d\n' % a.pid, encoding='utf-8')
        (runtime / (MOD + '_other.pids')).write_text('%d\n' % b.pid, encoding='utf-8')
        (runtime / (MOD + 'x_demo.pids')).write_text('424242\n', encoding='utf-8')           # 另一个模块（名字前缀相同）
        res = stop_tasks(MOD, vendor=None, base_dir=str(proj))
        a.wait(timeout=15)
        b.wait(timeout=15)
        assert res['terminated'] == sorted([a.pid, b.pid])
        assert (runtime / (MOD + '.pids')).read_text(encoding='utf-8') == ''
        assert (runtime / (MOD + '_demo.pids')).read_text(encoding='utf-8') == ''
        assert (runtime / (MOD + '_other.pids')).read_text(encoding='utf-8') == ''
        assert (runtime / (MOD + 'x_demo.pids')).read_text(encoding='utf-8') == '424242\n'

    def test_with_vendor_reads_only_that_vendor_pids_file(self, tmp_path, finhack_exe, procs):
        from finhack.core.loader.stop_helper import stop_tasks
        proj = tmp_path / 'proj'
        runtime = proj / 'data' / 'cache' / 'runtime'
        runtime.mkdir(parents=True)
        other_vendor = procs(_task(finhack_exe, vendor='other'), cwd=str(proj))
        assert _wait_cmdline(other_vendor.pid, MOD)
        (runtime / (MOD + '.pids')).write_text('%d\n' % other_vendor.pid, encoding='utf-8')
        res = stop_tasks(MOD, vendor='demo', base_dir=str(proj))
        assert res['terminated'] == [] and other_vendor.poll() is None
        assert (runtime / (MOD + '.pids')).read_text(encoding='utf-8') == '%d\n' % other_vendor.pid

    def test_keeps_pid_that_refuses_to_die(self, tmp_path, finhack_exe, procs, monkeypatch):
        import psutil
        from finhack.core.loader.stop_helper import stop_tasks
        proj = tmp_path / 'proj'
        (proj / 'data' / 'cache' / 'runtime').mkdir(parents=True)
        task = procs(_task(finhack_exe), cwd=str(proj))
        assert _wait_cmdline(task.pid, MOD)
        monkeypatch.setattr(psutil.Process, 'terminate', lambda self: None)       # 终止信号对它无效
        monkeypatch.setattr(psutil.Process, 'kill', lambda self: None)
        pids_file = proj / 'data' / 'cache' / 'runtime' / (MOD + '_demo.pids')
        pids_file.write_text('%d\n' % task.pid, encoding='utf-8')
        log = _Log()
        res = stop_tasks(MOD, vendor='demo', base_dir=str(proj), log=log, graceful_timeout=0.3, kill_timeout=0.3)
        assert res['failed'] == [task.pid] and res['terminated'] == []
        assert pids_file.read_text(encoding='utf-8') == '%d\n' % task.pid
        assert '部分进程停止失败' in log.text()
        monkeypatch.undo()
        task.kill()
        task.wait(timeout=15)

    def test_task_whose_owner_cannot_be_confirmed_is_left_alone(self, tmp_path, finhack_exe, procs, monkeypatch):
        import psutil
        from finhack.core.loader.stop_helper import stop_tasks
        proj = tmp_path / 'proj'
        proj.mkdir()
        task = procs(_task(finhack_exe), cwd=str(proj))           # 命令行不带项目路径
        assert _wait_cmdline(task.pid, MOD)
        def _no_cwd(self):
            raise psutil.AccessDenied(self.pid)              # 读不到工作目录（别的用户的进程）
        monkeypatch.setattr(psutil.Process, 'cwd', _no_cwd)
        log = _Log()
        res = stop_tasks(MOD, vendor='demo', base_dir=str(proj), log=log)
        assert res['terminated'] == [] and res['unconfirmed'] == [task.pid] and task.poll() is None
        assert '确认不了属于哪个项目' in log.text()


# ---------------------------------------------------------------- 两个入口都走同一套规则

class TestLoadersDelegate:
    @pytest.mark.parametrize('loader_name', ['base_loader.BaseLoader', 'kline_loader.KlineLoader'])
    def test_stop_passes_module_vendor_and_project(self, loader_name, monkeypatch, tmp_path):
        import importlib
        import finhack.core.loader.stop_helper as helper
        import runtime.global_var as global_var
        mod_name, cls_name = loader_name.split('.')
        loader_mod = importlib.import_module('finhack.core.loader.' + mod_name)
        monkeypatch.setattr(loader_mod, 'BASE_DIR', str(tmp_path), raising=False)
        monkeypatch.setattr(global_var, 'module_name', 'trader', raising=False)
        monkeypatch.setattr(global_var, 'args', types.SimpleNamespace(vendor='backtest'), raising=False)
        seen = {}
        monkeypatch.setattr(helper, 'stop_tasks',
                            lambda module_name, vendor=None, base_dir=None, log=None: seen.update(
                                module_name=module_name, vendor=vendor, base_dir=base_dir) or {'terminated': []})
        args = types.SimpleNamespace(background=False, module='trader', vendor='backtest', action='stop')
        getattr(loader_mod, cls_name)(args).stop()
        assert seen == {'module_name': 'trader', 'vendor': 'backtest', 'base_dir': str(tmp_path)}

    def test_stop_without_vendor_argument(self, monkeypatch, tmp_path):
        import finhack.core.loader.base_loader as loader_mod
        import finhack.core.loader.stop_helper as helper
        import runtime.global_var as global_var
        monkeypatch.setattr(loader_mod, 'BASE_DIR', str(tmp_path), raising=False)
        monkeypatch.setattr(global_var, 'module_name', 'kline', raising=False)
        monkeypatch.setattr(global_var, 'args', types.SimpleNamespace(vendor=None), raising=False)
        seen = {}
        monkeypatch.setattr(helper, 'stop_tasks',
                            lambda module_name, vendor=None, base_dir=None, log=None: seen.update(vendor=vendor) or {})
        loader_mod.BaseLoader(types.SimpleNamespace(background=False, module='kline', vendor=None, action='stop')).stop()
        assert seen == {'vendor': None}


class TestBackgroundStopIsNotRecorded:
    """`finhack <module> stop --background`：父进程原来把 stop 自己的 PID 也记进 .pids。"""

    def _run(self, monkeypatch, action):
        import finhack.core.command.finhack as cmd
        import finhack.library.utils as U
        monkeypatch.setattr(os, 'fork', lambda: 4242, raising=False)
        seen = {'pids': []}
        fake_core = types.SimpleNamespace(
            args=types.SimpleNamespace(background=True, module='trader', vendor='unitrader', action=action),
            project_path='/tmp/x', load_module=lambda: None)
        monkeypatch.setattr(cmd, 'Core', lambda: fake_core)
        monkeypatch.setattr(U.Utils, 'write_pids',
                            staticmethod(lambda pid='', module_name='', vendor_name='': seen['pids'].append(pid)))
        monkeypatch.setattr(sys, 'argv', ['finhack', 'trader', action, '--vendor=unitrader', '--background'])
        cmd.main()
        return seen['pids']

    def test_stop_is_not_recorded(self, monkeypatch, capsys):
        assert self._run(monkeypatch, 'stop') == []
        assert '停止后台任务' in capsys.readouterr().out

    def test_run_is_still_recorded(self, monkeypatch, capsys):
        assert self._run(monkeypatch, 'run') == [4242]
        assert '启动后台任务' in capsys.readouterr().out
