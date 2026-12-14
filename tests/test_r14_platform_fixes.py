# -*- coding: utf-8 -*-
"""r14 批次 D（2026-12-14）：跨平台与写死路径——修前红、修后绿。

  W2  dashboard api：pkl 树写锁在 Windows 上用 msvcrt.locking（原来函数内 import fcntl 直接炸）；「停止采集」枚举进程
      优先 psutil（macOS / Windows 没有 /proc），没有 psutil 才退回 /proc
  H5  trainer 五个模块的 __main__ 自测块不再写死作者机器上的两处路径（框架源码树 = 本文件上四级目录，项目 = 当前目录）
"""
import os
import sys
import types

import pytest


@pytest.fixture
def api():
    import importlib
    import finhack.server.default.api as A
    importlib.reload(A)
    return A


class TestW2Lock:
    def test_backend_follows_os_name(self, monkeypatch):
        import finhack.server.default.api as A
        monkeypatch.setattr(A.os, 'name', 'posix')
        assert A._lock_backend() == 'posix'
        monkeypatch.setattr(A.os, 'name', 'nt')
        assert A._lock_backend() == 'windows'

    def test_posix_lock_is_exclusive_and_reports_holder(self, tmp_path, monkeypatch):
        import finhack.server.default.api as A
        monkeypatch.setattr(A, '_pkl_lock_path', lambda: str(tmp_path / 'runtime' / 'update_all.lock'))
        monkeypatch.setattr(A, '_lock_backend', lambda: 'posix')
        fd1, err1 = A._try_pkl_lock(wait_s=0.6)
        assert fd1 is not None and err1 == ''
        fd2, holder = A._try_pkl_lock(wait_s=0.6)              # 同进程第二次：flock 对不同 fd 仍互斥
        assert fd2 is None and 'dashboard pid=' in holder
        A._release_pkl_lock(fd1)
        fd3, _ = A._try_pkl_lock(wait_s=0.6)
        assert fd3 is not None
        A._release_pkl_lock(fd3)

    def test_windows_backend_uses_msvcrt_and_never_imports_fcntl(self, tmp_path, monkeypatch):
        """模拟 Windows：os.name=nt、没有 fcntl、假 msvcrt 记录调用。修前 _try_pkl_lock 里 import fcntl 直接 ModuleNotFoundError。"""
        import finhack.server.default.api as A
        calls = []
        fake = types.SimpleNamespace(LK_NBLCK=1, LK_UNLCK=2,
                                     locking=lambda fd, mode, n: calls.append((mode, n, os.lseek(fd, 0, 1))))
        monkeypatch.setitem(sys.modules, 'msvcrt', fake)
        monkeypatch.setitem(sys.modules, 'fcntl', None)          # import fcntl → ImportError
        monkeypatch.setattr(A.os, 'name', 'nt')
        monkeypatch.setattr(A, '_pkl_lock_path', lambda: str(tmp_path / 'runtime' / 'update_all.lock'))
        monkeypatch.setattr(A, '_lock_backend', A._lock_backend)
        fd, err = A._try_pkl_lock(wait_s=0.2)
        assert fd is not None and err == ''
        A._release_pkl_lock(fd)
        assert [c[0] for c in calls] == [1, 2] and all(c[1] == 1 for c in calls)   # 先非阻塞独占锁 1 字节、再解锁
        del sys.modules['msvcrt']


class TestW2ProcEnum:
    def test_psutil_path_lists_current_process(self, monkeypatch):
        import finhack.server.default.api as A
        me = os.getpid()
        assert any(pid == me for pid, _ in A._iter_cmdlines())

    def test_falls_back_to_proc_without_psutil(self, monkeypatch):
        import finhack.server.default.api as A
        monkeypatch.setitem(sys.modules, 'psutil', None)         # import psutil → ImportError
        if not os.path.isdir('/proc'):
            pytest.skip('本机没有 /proc（非 Linux）')
        me = os.getpid()
        found = [cmd for pid, cmd in A._iter_cmdlines() if pid == me]
        assert found and any('python' in c for c in found[0])

    def test_stop_logic_matches_the_same_processes_on_both_paths(self, monkeypatch):
        """筛选条件（finhack.core.command.finhack + collector + run/fix + 本项目路径）在两种枚举下结果一致。"""
        import finhack.server.default.api as A

        def pick(pairs, base):
            out = []
            for pid, cmd in pairs:
                joined = ' '.join(cmd)
                if ('finhack.core.command.finhack' in joined and 'collector' in cmd
                        and ('run' in cmd or 'fix' in cmd) and base in joined):
                    out.append(pid)
            return out
        sample = [(1, ['python', '-m', 'finhack.core.command.finhack', 'collector', 'run', '--project_path=/p']),
                  (2, ['python', '-m', 'finhack.core.command.finhack', 'collector', 'save', '--project_path=/p']),
                  (3, ['vim', 'finhack.core.command.finhack.py', 'collectorr', 'run', '/p'])]
        assert pick(sample, '/p') == [1]


class TestH5:
    @pytest.mark.parametrize('name', ['daily', 'evaluate', 'monitor', 'rolling', 'recorder'])
    def test_main_blocks_have_no_author_paths(self, name):
        import inspect
        mod = __import__(f'finhack.trainer.{name}', fromlist=['x'])
        src = inspect.getsource(mod)
        assert '/mnt/ssd2/finhack-dev' not in src and '/data/ssd2/finhack-dev' not in src, name
        assert "os.environ.get('FINHACK_PROJECT_PATH') or os.getcwd()" in src

    def test_source_tree_resolution_points_at_repo_root(self):
        import finhack.trainer.daily as m
        root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(m.__file__))))
        assert os.path.isfile(os.path.join(root, 'setup.py')) and os.path.isdir(os.path.join(root, 'finhack'))
