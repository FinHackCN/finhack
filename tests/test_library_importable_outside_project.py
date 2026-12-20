"""D5（全面测试第一/二轮登记，用户 2026-12-21 裁决落地）：finhack/library 的 kline.py / data.py / ai.py
原来在模块级 `from runtime.constant import *`——项目外（装好包直接 import、单测、Notebook）一 import 就
`ModuleNotFoundError: No module named 'runtime'`。现在：项目内照旧；项目外用惰性占位，用到时才解析，
没有项目就清晰报错（绝不落到 'None/…' 这种路径上）。"""
import os
import subprocess
import sys

import pytest

from finhack.library.user_error import UserFacingError

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NAMES = ("finhack.library.data", "finhack.library.kline", "finhack.library.ai")


def _run(code, cwd):
    env = {"HOME": cwd, "PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8",
           "PYTHONDONTWRITEBYTECODE": "1", "PYTHONWARNINGS": "ignore", "PYTHONPATH": ROOT}
    return subprocess.run([sys.executable, "-c", code], cwd=cwd, env=env, capture_output=True, text=True, timeout=180)


@pytest.mark.parametrize("mod", NAMES)
def test_library_module_imports_outside_a_project(tmp_path, mod):
    r = _run("import %s; print('ok')" % mod, str(tmp_path))
    assert r.returncode == 0, r.stderr[-700:]
    assert "runtime" not in r.stderr


def test_path_use_outside_a_project_is_a_clear_error_not_a_None_path(tmp_path):
    code = ("from finhack.library import kline\n"
            "r = kline.inspectKline('cn_stock', '1d')\n"
            "print(r.get('error'))\n"
            "from finhack.library.ai import AI\n"
            "try:\n"
            "    AI.load_prompt('nope'); print('NO_ERROR')\n"
            "except Exception as e:\n"
            "    print(type(e).__name__, str(e)[:60])\n")
    r = _run(code, str(tmp_path))
    assert r.returncode == 0, r.stderr[-700:]
    assert "不在 finhack 项目内" in r.stdout, r.stdout
    assert "None/" not in r.stdout and "NO_ERROR" not in r.stdout and "FINHACK_PROJECT_PATH" in r.stdout


def test_lazy_value_resolves_when_runtime_constant_is_available(monkeypatch, tmp_path):
    import types
    from finhack.library.runtime_paths import LazyProjectValue
    mod = types.ModuleType("runtime.constant")
    mod.DATA_DIR = str(tmp_path / "data")
    monkeypatch.setitem(sys.modules, "runtime.constant", mod)
    v = LazyProjectValue("DATA_DIR")
    assert f"{v}/market/kline" == str(tmp_path / "data" / "market" / "kline")
    assert os.fspath(v) == str(tmp_path / "data") and bool(v) and v == str(tmp_path / "data") and str(v) + "/x" == str(tmp_path / "data") + "/x"
    monkeypatch.setitem(sys.modules, "runtime.constant", types.ModuleType("runtime.constant"))     # 有模块、没有这个常量
    assert not bool(v)
    with pytest.raises(UserFacingError) as ei:
        str(v)
    assert "runtime.constant.DATA_DIR" in str(ei.value)
