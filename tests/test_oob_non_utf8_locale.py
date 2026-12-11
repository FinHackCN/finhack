# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，多 Python 版本 / 跨平台走查中发现）。

B48：非 UTF-8 区域设置（西文 Windows 控制台 cp1252 / LANG=C）下配置读得出来、帮助打得出来。


全部零网络、零生产配置：需要 runtime 的地方用 conftest 的桩，需要配置目录的用临时目录。
"""
import os
import subprocess
import sys
import types

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


ASCII_ENV = {'LC_ALL': 'C', 'LANG': 'C', 'PYTHONUTF8': '0', 'PYTHONCOERCECLOCALE': '0'}


class TestNonUtf8Locale:
    def test_config_with_chinese_comment_loads_under_ascii_locale(self, tmp_path):
        """configparser.read 不带 encoding 时按系统区域设置解码：西文 Windows / LANG=C 下
        所有命令一启动就 UnicodeDecodeError（配置文件是 UTF-8、带中文注释）。"""
        (tmp_path / 'x.conf').write_text('[s]\n# 中文注释：口令不要带引号\nk=v\n', encoding='utf-8')
        env = dict(os.environ, FINHACK_CONFIG_DIR=str(tmp_path), **ASCII_ENV)
        code = "from finhack.library.config import Config; print(Config.get_config('x', 's'))"
        r = subprocess.run([sys.executable, '-c', code], cwd=ROOT, env=env, capture_output=True, text=True)
        assert r.returncode == 0, r.stderr[-600:]
        assert "{'k': 'v'}" in r.stdout

    def test_help_prints_under_ascii_stdout(self):
        """finhack -h 的帮助是中文：stdout 编不了中文时原来直接 UnicodeEncodeError。"""
        env = dict(os.environ, **ASCII_ENV)
        r = subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack', '-h'],
                           cwd=ROOT, env=env, capture_output=True)
        assert r.returncode == 0, r.stderr[-600:]
        assert b'finhack project create' in r.stdout

    def test_make_stdio_safe_keeps_utf8_streams_untouched(self, capsys):
        from finhack.core.command.finhack import _make_stdio_safe
        _make_stdio_safe()
        print('中文 ok')
        assert '中文 ok' in capsys.readouterr().out


