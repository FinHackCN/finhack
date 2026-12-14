# -*- coding: utf-8 -*-
"""B136（2026-12-15）：macOS 上 pip 安装的 lightgbm 依赖系统库 libomp。

GitHub 的 macOS runner（以及没装过 libomp 的 Mac）上 `import lightgbm` 抛的是
    OSError: dlopen(…/lightgbm/lib/lib_lightgbm.dylib, …): Library not loaded: @rpath/libomp.dylib
原样冒出来像 finhack 装坏了（CI #12 的「项目内导入」步骤）。现在统一走 finhack.trainer.lgb_import.import_lightgbm：
  · 缺 libomp → ImportError，写明 `brew install libomp`，原始异常挂在 __cause__；
  · lightgbm 没装 → ImportError，写明 `pip install -e .`；
  · 其他异常原样抛出；正常时返回 lightgbm 模块。
零网络：三種失败都用假的 __import__ 模拟，不需要真的卸 lightgbm。
"""
import builtins
import os
import re

import pytest

from finhack.trainer.lgb_import import import_lightgbm

LIBOMP_MSG = ("dlopen(/Library/Frameworks/Python.framework/Versions/3.12/lib/python3.12/site-packages/"
              "lightgbm/lib/lib_lightgbm.dylib, 0x0006): Library not loaded: @rpath/libomp.dylib\n"
              "  Referenced from: <D44045CD-B874-3A27-9A61-F131D99AACE4> …/lib_lightgbm.dylib")


def _fake_import(monkeypatch, exc):
    real = builtins.__import__

    def fake(name, *a, **k):
        if name == 'lightgbm' or name.startswith('lightgbm.'):
            raise exc
        return real(name, *a, **k)
    monkeypatch.setattr(builtins, '__import__', fake)


class TestImportLightgbm:
    def test_missing_libomp_becomes_actionable_importerror(self, monkeypatch):
        _fake_import(monkeypatch, OSError(LIBOMP_MSG))
        with pytest.raises(ImportError) as ei:
            import_lightgbm()
        assert 'brew install libomp' in str(ei.value) and 'macOS' in str(ei.value)
        assert isinstance(ei.value.__cause__, OSError) and 'libomp' in str(ei.value.__cause__)

    def test_not_installed_says_how_to_install(self, monkeypatch):
        _fake_import(monkeypatch, ModuleNotFoundError("No module named 'lightgbm'"))
        with pytest.raises(ImportError) as ei:
            import_lightgbm()
        assert 'pip install -e .' in str(ei.value) and 'libomp' not in str(ei.value)

    def test_unrelated_errors_pass_through_unchanged(self, monkeypatch):
        _fake_import(monkeypatch, OSError('[Errno 5] Input/output error'))
        with pytest.raises(OSError) as ei:
            import_lightgbm()
        assert '[Errno 5]' in str(ei.value) and 'libomp' not in str(ei.value)

    def test_normal_path_returns_lightgbm(self):
        lgb = import_lightgbm()
        import lightgbm
        assert lgb is lightgbm and hasattr(lgb, 'Booster')


class TestCallersUseTheHelper:
    FILES = ['trainer/lightgbm/lightgbm_trainer.py', 'trainer/daily.py', 'trainer/rolling.py', 'trainer/search.py']

    def test_no_bare_import_left(self):
        """四个用 lightgbm 的模块都不再直接 `import lightgbm as lgb`（否则 macOS 上又是裸 OSError）。"""
        import finhack
        root = os.path.dirname(finhack.__file__)
        for f in self.FILES:
            src = open(os.path.join(root, f), encoding='utf-8').read()
            assert not re.search(r'^\s*import lightgbm\b', src, re.M), f
            assert 'import_lightgbm()' in src, f

    def test_trainer_module_still_exposes_lgb(self):
        from finhack.trainer.lightgbm import lightgbm_trainer as T
        import lightgbm
        assert T.lgb is lightgbm                     # 既有测试 / 调用方按 T.lgb 打桩的照常可用
