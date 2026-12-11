# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，多 Python 版本 / 跨平台走查中发现）。

W1：没有 os.fork 的平台（Windows）上 --background 用独立子进程实现，不再 AttributeError。


全部零网络、零生产配置：需要 runtime 的地方用 conftest 的桩，需要配置目录的用临时目录。
"""
import os
import subprocess
import sys
import types

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TestBackgroundWithoutFork:
    def test_main_falls_back_to_detached_subprocess(self, monkeypatch, capsys):
        import finhack.core.command.finhack as cmd
        import finhack.library.utils as U
        monkeypatch.delattr(os, 'fork', raising=False)          # Windows 的 API 面
        seen = {}
        fake_core = types.SimpleNamespace(
            args=types.SimpleNamespace(background=True, module='trader', vendor='unitrader', action='run'),
            project_path='/tmp/x', load_module=lambda: None)
        monkeypatch.setattr(cmd, 'Core', lambda: fake_core)
        monkeypatch.setattr(cmd, '_run_detached', lambda core: seen.setdefault('pid', 4242))
        monkeypatch.setattr(U.Utils, 'write_pids', staticmethod(lambda pid='', module_name='', vendor_name='': seen.setdefault('pids', []).append(pid)))
        monkeypatch.setattr(sys, 'argv', ['finhack', 'trader', 'run', '--vendor=unitrader', '--background'])
        cmd.main()
        out = capsys.readouterr()
        assert seen['pid'] == 4242 and seen['pids'] == [4242]
        assert '启动后台任务' in out.out and 'Traceback' not in out.err

    def test_detached_strips_background_flag_and_detaches(self, monkeypatch, tmp_path):
        import finhack.core.command.finhack as cmd
        captured = {}

        class _P:
            pid = 777

            def __init__(self, argv, **kw):
                captured['argv'] = argv
                captured['kw'] = kw
        import subprocess
        monkeypatch.setattr(subprocess, 'Popen', _P)
        (tmp_path / 'data' / 'logs').mkdir(parents=True)
        monkeypatch.setattr(sys, 'argv', ['finhack', 'trader', 'run', '--background', 'cash=100'])
        core = types.SimpleNamespace(project_path=str(tmp_path),
                                     args=types.SimpleNamespace(module='trader', vendor='backtest'))
        pid = cmd._run_detached(core)
        assert pid == 777
        assert '--background' not in captured['argv'] and 'cash=100' in captured['argv']
        assert captured['argv'][1:4] == ['-m', 'finhack.core.command.finhack', 'trader']
        assert captured['kw']['stdin'] == subprocess.DEVNULL
        if sys.platform == 'win32':
            assert captured['kw']['creationflags']
        else:
            assert captured['kw']['start_new_session'] is True
        assert os.path.exists(tmp_path / 'data' / 'logs' / 'background_trader_backtest.out')

    def test_detached_without_project_dir_uses_devnull(self, monkeypatch):
        import finhack.core.command.finhack as cmd
        import subprocess
        captured = {}

        class _P:
            pid = 1

            def __init__(self, argv, **kw):
                captured['kw'] = kw
        monkeypatch.setattr(subprocess, 'Popen', _P)
        monkeypatch.setattr(sys, 'argv', ['finhack', 'trader', 'run', '--background'])
        cmd._run_detached(types.SimpleNamespace(project_path='',
                                                args=types.SimpleNamespace(module='trader', vendor=None)))
        assert captured['kw']['stdout'] == subprocess.DEVNULL
        assert captured['kw']['stderr'] == subprocess.DEVNULL


