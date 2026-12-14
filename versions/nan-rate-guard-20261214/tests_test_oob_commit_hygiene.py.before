# -*- coding: utf-8 -*-
"""提交内容卫生（2026-12-14 审计 main 全树后的修复，走查「不该提交的东西」）。

审出来的、会被别人机器执行到或拷进别人项目里的四类：
  1. finhack/trader/lean/lean_bridge.py、lean_trader.py 写死作者机器上的目录（一个 loadn 工作区路径、生产项目的行情目录、
     /home/woldy/.dotnet）——别的机器上这些目录都不存在，Lean 这个外部引擎一跑就是 FileNotFoundError / 读不到行情；
  2. 模板 finhack/widgets/templates/empty_project/data/cache/ 下被跟踪着 3 个「运行时生成」的文件（runtime.py、
     runtime/constant.py、runtime/global_var.py），里面是作者机器的 FRAMEWORK_DIR / BASE_DIR，project create 会原样拷进
     每个新项目（constant.py / global_var.py 首次运行会被重新生成，runtime.py 永远是旧的）；
  3. 框架内置 dashboard 的「调度任务模板」预设了三条命令，路径全是作者机器上的（/data/ssd2/finhack-dc …）；
  4. script/package.sh 最后一行 ls 的是作者机器上 conda 环境的 site-packages（调试残留）。
这里守：这四处代码行里不再出现作者机器路径；模板不再带生成的 runtime 文件；Lean 的路径约定与报错。不联网、不碰生产。"""
import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AUTHOR_PATH_PREFIXES = ('/mnt/ssd2/finhack-dev', '/data/ssd2/finhack-dev', '/root/anaconda3', '/data/ssd2/finhack-dc',
                        '/home/woldy', '/data/code/')
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')


def _code_lines(path):
    """去掉行内注释后的代码行（写死的路径只允许出现在说明里）。"""
    with open(path, encoding='utf-8') as f:
        for line in f:
            code = line.split('#', 1)[0] if not path.endswith('.sh') or not line.lstrip().startswith('#') else ''
            if code.strip():
                yield code


class TestNoAuthorMachinePathsInShippedCode:
    @pytest.mark.parametrize('rel', ['finhack/trader/lean/lean_bridge.py', 'finhack/trader/lean/lean_trader.py',
                                     'script/package.sh'])
    def test_lean_and_package_script(self, rel):
        hits = [l.strip()[:120] for l in _code_lines(os.path.join(ROOT, rel)) if any(p in l for p in AUTHOR_PATH_PREFIXES)]
        assert hits == [], '代码里还写死着作者机器上的路径：%s' % hits

    def test_dashboard_scheduler_templates(self):
        path = os.path.join(ROOT, 'finhack', 'widgets', 'dashboard', 'dashboard.html')
        with open(path, encoding='utf-8') as f:
            lines = f.readlines()
        tpl = [(i + 1, l) for i, l in enumerate(lines) if "cmd:'" in l or 'placeholder="cd ' in l]
        assert len(tpl) >= 4, '没找到调度任务模板那几行'
        bad = [(n, l.strip()[:120]) for n, l in tpl if any(p in l for p in AUTHOR_PATH_PREFIXES)]
        assert bad == [], '调度任务模板里还有作者机器上的路径：%s' % bad

    def test_tracked_files_are_not_generated_runtime_modules(self):
        """模板 data/cache 下只留目录占位的 __init__.py；runtime/constant.py、global_var.py 由首条命令按 constant.conf 生成。"""
        cache = os.path.join(TEMPLATE, 'data', 'cache')
        assert not os.path.exists(os.path.join(cache, 'runtime.py')), '模板里不该有 data/cache/runtime.py（旧布局的生成物）'
        rt = os.path.join(cache, 'runtime')
        assert os.path.exists(os.path.join(rt, '__init__.py'))
        assert sorted(f for f in os.listdir(rt) if f != '__pycache__') == ['__init__.py'], \
            '模板 data/cache/runtime/ 下不该预先放 constant.py / global_var.py（里面是作者机器的路径）'

    def test_template_text_files_carry_no_author_paths(self):
        bad = []
        for dp, dn, fn in os.walk(TEMPLATE):
            dn[:] = [d for d in dn if d != '__pycache__']
            for f in fn:
                if f.endswith(('.pyc', '.pkl', '.parquet')):
                    continue
                p = os.path.join(dp, f)
                try:
                    text = open(p, encoding='utf-8', errors='ignore').read()
                except Exception:
                    continue
                for pre in AUTHOR_PATH_PREFIXES:
                    if pre in text:
                        bad.append(os.path.relpath(p, ROOT) + '  ' + pre)
        assert bad == [], '模板里还有作者机器路径：%s' % bad


class TestDocsCarryNoAuthorPaths:
    """随包发布的文档（finhack/**/*.md、docs/*.md、README.md）里的示例命令不再写作者机器上的绝对路径
    （12-14 审计后「只列未改」的那几份 markets 说明文档，用户裁决：不影响功能的顺手修）。"""

    def _md_files(self):
        out = [os.path.join(ROOT, 'README.md')]
        for dp, dn, fn in os.walk(os.path.join(ROOT, 'finhack')):
            dn[:] = [d for d in dn if d not in ('__pycache__', 'static')]
            out += [os.path.join(dp, f) for f in fn if f.endswith('.md')]
        docs = os.path.join(ROOT, 'docs')
        if os.path.isdir(docs):
            out += [os.path.join(docs, f) for f in os.listdir(docs) if f.endswith('.md')]
        return sorted(out)

    def test_markdown_docs(self):
        files = self._md_files()
        assert len(files) >= 10, files
        bad = []
        for p in files:
            with open(p, encoding='utf-8', errors='ignore') as f:
                text = f.read()
            for pre in AUTHOR_PATH_PREFIXES:
                if pre in text:
                    bad.append('%s  %s' % (os.path.relpath(p, ROOT), pre))
        assert bad == [], '文档里还有作者机器上的绝对路径：%s' % bad


class TestLeanSourceLocation:
    """Lean 是外部引擎：源码位置取 FINHACK_LEAN_SRC，否则 ~/Lean；找不到就明确报错。"""

    def _import(self, env):
        """在子进程里导入被测源码树里的模块（PYTHONPATH 指向本树，不吃解释器里可编辑安装的那份）。"""
        code = ('import finhack.trader.lean.lean_trader as m;'
                'print(str(m.LEAN_SRC));'
                'import pathlib;'
                'print(str(pathlib.Path.home()))')
        e = dict(os.environ, **env)
        e['PYTHONPATH'] = ROOT + os.pathsep + e.get('PYTHONPATH', '')
        r = subprocess.run([sys.executable, '-c', code], cwd=ROOT, env=e, capture_output=True, text=True)
        assert r.returncode == 0, r.stderr[-800:]
        out = r.stdout.strip().splitlines()
        assert len(out) == 2, out
        return out

    def test_env_var_wins(self):
        out = self._import({'FINHACK_LEAN_SRC': '/tmp/lean_src_from_env'})
        assert out[0] == '/tmp/lean_src_from_env'

    def test_default_is_under_home(self):
        os.environ.pop('FINHACK_LEAN_SRC', None)
        out = self._import({})
        assert out[0] == os.path.join(out[1], 'Lean')

    def test_missing_engine_gives_a_clear_error(self, tmp_path):
        from finhack.trader.lean import lean_trader as m
        src = str(tmp_path / 'no_such_lean')                   # 一定不存在的目录
        old = m.LEAN_SRC
        m.LEAN_SRC = type(old)(src)
        try:
            with pytest.raises(FileNotFoundError, match='FINHACK_LEAN_SRC'):
                m.lean_bin_dir()
            # 指定对了就把目录原样给回去
            bin_dir = os.path.join(src, 'Launcher', 'bin', 'Debug')
            os.makedirs(bin_dir)
            assert str(m.lean_bin_dir()) == bin_dir
        finally:
            m.LEAN_SRC = old
