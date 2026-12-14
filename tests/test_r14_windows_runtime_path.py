# -*- coding: utf-8 -*-
"""W4（2026-12-15，CI #8 的 Windows 冒烟失败）：生成的 runtime/constant.py 里项目路径必须用 repr() 写——
原来直接 '"' + path + '"'，Windows 路径的反斜杠成了转义序列（\\a 响铃、\\_ 非法转义 SyntaxWarning），BASE_DIR 变成另一个字符串，
日志目录打不开、任何 finhack 命令一启动就 traceback。"""
import os
import warnings

# ---------------------------------------------------------------- W4（CI #8 的 Windows 缺陷）
class TestW4RuntimePathEscape:
    def _write(self, home, project_path, monkeypatch):
        from finhack.library.utils import Utils
        from finhack.core.core import Core
        import shutil as _sh
        tpl = Utils.get_template_path()
        proj = os.path.join(home, project_path)                    # 反斜杠在 POSIX 上是普通字符：目录名本身就带反斜杠
        os.makedirs(os.path.join(proj, 'data', 'cache', 'runtime'))
        os.makedirs(os.path.join(proj, 'data', 'config'))
        for f in ('constant.conf', 'global_var.conf'):
            _sh.copy2(os.path.join(tpl, 'data', 'config', f), os.path.join(proj, 'data', 'config', f))
        monkeypatch.setattr(Utils, 'get_framework_path', staticmethod(lambda: r'D:\a\finhack\finhack'))
        core = Core.__new__(Core)
        core.project_path = proj
        core.refresh_runtime()
        path = os.path.join(proj, 'data', 'cache', 'runtime', 'constant.py')
        ns = {}
        with warnings.catch_warnings():
            warnings.simplefilter('error')                          # SyntaxWarning（非法转义）也当错误
            exec(compile(open(path, encoding='utf-8').read(), path, 'exec'), ns)
        return ns, path

    def test_windows_style_path_is_escaped_in_generated_constant(self, tmp_path, monkeypatch):
        """修前：'"' + path + '"' → 路径里的反斜杠成了转义序列（\\a 响铃、\\_ 非法转义）→ BASE_DIR 变成另一个字符串（CI #8 的 Windows 冒烟）。"""
        pp = 'D:\\a\\_temp\\smoke_project'
        ns, _ = self._write(str(tmp_path), pp, monkeypatch)
        assert ns['BASE_DIR'] == os.path.join(str(tmp_path), pp)    # 一字不差

    def test_posix_paths_unchanged(self, tmp_path, monkeypatch):
        ns, _ = self._write(str(tmp_path), 'p', monkeypatch)
        assert ns['BASE_DIR'] == str(tmp_path / 'p') and ns['DATA_DIR'] == str(tmp_path / 'p') + '/data/'
