# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，多 Python 版本 / 跨平台走查中发现）。

B43：finhack project <未知 / 拼错 / 没写动作 / 尚未实现的 renew> 给出提示并非零退出，不再 traceback。


全部零网络、零生产配置：需要 runtime 的地方用 conftest 的桩，需要配置目录的用临时目录。
"""
import os
import subprocess
import sys
import types

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _core_for(monkeypatch, argv):
    from finhack.core.core import Core
    core = Core.__new__(Core)
    core.project_path = ''
    core.usage = ''
    monkeypatch.setattr(sys, 'argv', ['finhack'] + argv)
    core.generate_args()
    return core


class TestProjectSubcommand:
    @pytest.mark.parametrize('argv, kw', [
        (['project'], 'create'),
        (['project', 'list'], 'create'),
        (['project', 'cerate'], 'create'),          # 拼错
        (['project', 'renew'], '尚未实现'),
    ])
    def test_bad_action_exits_with_hint(self, monkeypatch, tmp_path, capsys, argv, kw):
        """原来：没给 -p 就把 project_path 改成 <当前目录>/project_<时间戳>，再落到 refresh_runtime，
        报 FileNotFoundError …/constant.conf 的 traceback。"""
        monkeypatch.chdir(tmp_path)
        core = _core_for(monkeypatch, argv)
        with pytest.raises(SystemExit) as ei:
            core.check_project()
        out = capsys.readouterr()
        assert ei.value.code == 1
        assert kw in out.out
        assert 'Traceback' not in out.out + out.err
        assert core.project_path == ''                 # 没被误改成 project_<时间戳>
        assert list(tmp_path.iterdir()) == []          # 也没有留下半截目录

    def test_create_default_path_still_works(self, monkeypatch, tmp_path, capsys):
        from finhack.library.utils import Utils
        tmpl = tmp_path / 'template'
        (tmpl / 'data' / 'config').mkdir(parents=True)
        (tmpl / '.proj').write_text('')
        monkeypatch.setattr(Utils, 'get_template_path', staticmethod(lambda: str(tmpl)))
        workdir = tmp_path / 'work'
        workdir.mkdir()
        monkeypatch.chdir(workdir)
        core = _core_for(monkeypatch, ['project', 'create'])
        with pytest.raises(SystemExit) as ei:
            core.check_project()
        assert ei.value.code == 0
        made = [p for p in workdir.iterdir() if p.is_dir() and p.name.startswith('project_')]
        assert len(made) == 1 and (made[0] / '.proj').exists()
        assert '创建完毕' in capsys.readouterr().out


