# -*- coding: utf-8 -*-
"""持续集成配置的回归测试（2026-12-12，用户要求加跨平台 CI 之后）。

守两件事：
  1. .github/workflows/ci.yml 能被解析，两个 job 的结构、矩阵、要求符合设计：
       pytest —— Ubuntu × 受支持的每个 Python 版本，必须通过；
       smoke  —— macOS（Intel 必须通过；Apple 芯片是观察项：GitHub 的 arm64 runner 排队超时会被平台取消）/ Windows / Ubuntu，
                 安装 + 导入 + 命令行冒烟必须通过，全量测试是观察项（continue-on-error）；
  2. CI 的 Python 版本矩阵与 setup.py 的 python_requires 保持一致（改了支持范围而忘了改 CI，这里会红）。
零网络、不依赖任何外部服务。
"""
import os
import re

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF = os.path.join(ROOT, '.github', 'workflows', 'ci.yml')


def _python_requires():
    text = open(os.path.join(ROOT, 'setup.py'), encoding='utf-8').read()
    m = re.search(r"python_requires\s*=\s*['\"]([^'\"]+)['\"]", text)
    assert m, 'setup.py 里没有 python_requires'
    return m.group(1)


def _supported_minor_versions(spec):
    """从 '>=3.11.5,<3.14' 这类声明里列出受支持的 minor 版本（3.11、3.12、3.13）。"""
    lo = re.search(r'>=\s*3\.(\d+)', spec)
    hi = re.search(r'<\s*3\.(\d+)', spec)
    assert lo, '看不懂 python_requires：%s' % spec
    first = int(lo.group(1))
    last = int(hi.group(1)) - 1 if hi else 13
    return ['3.%d' % v for v in range(first, last + 1)]


@pytest.fixture(scope='module')
def wf():
    yaml = pytest.importorskip('yaml')                  # PyYAML 是依赖锁文件里的（dashboard 的调度器配置读它）
    return yaml.safe_load(open(WF, encoding='utf-8'))


class TestWorkflowFile:
    def test_exists_and_parses(self, wf):
        assert isinstance(wf, dict) and set(wf['jobs']) == {'pytest', 'smoke'}
        triggers = wf.get('on') or wf.get(True)           # YAML 1.1 会把键 on 读成布尔 True
        assert {'push', 'pull_request'} <= set(triggers)
        assert triggers['push']['branches'] == ['main']

    def test_pytest_job_matrix_matches_setup_py(self, wf):
        versions = wf['jobs']['pytest']['strategy']['matrix']['python']
        assert versions == _supported_minor_versions(_python_requires())
        assert wf['jobs']['pytest']['runs-on'] == 'ubuntu-latest'
        assert not wf['jobs']['pytest'].get('continue-on-error')
        steps = wf['jobs']['pytest']['steps']
        run = '\n'.join(s.get('run', '') for s in steps)
        assert 'pip install -e ".[dev]"' in run
        assert 'compileall' in run and 'pytest' in run and 'project create' in run
        assert all(not s.get('continue-on-error') for s in steps), 'pytest job 里不该有允许失败的步骤'

    def test_smoke_job_covers_mac_and_windows(self, wf):
        job = wf['jobs']['smoke']
        assert set(job['strategy']['matrix']['os']) == {'macos-15-intel', 'macos-latest', 'windows-latest', 'ubuntu-latest'}
        # 只有 Apple 芯片那一个允许「不算失败」（arm64 runner 排队超时被平台取消）；Intel macOS / Windows / Ubuntu 必须通过
        assert job.get('continue-on-error') == "${{ matrix.os == 'macos-latest' }}", job.get('continue-on-error')
        assert job['defaults']['run']['shell'] == 'bash'
        observed = [s for s in job['steps'] if s.get('continue-on-error')]
        assert len(observed) == 1 and 'pytest' in observed[0]['run'], '只有「全量测试」这一步是观察项'
        must = [s for s in job['steps'] if not s.get('continue-on-error') and 'run' in s]
        run = '\n'.join(s['run'] for s in must)
        assert 'pip install -e ".[dev]"' in run and 'compileall' in run
        assert 'finhack.core.command.finhack' in run and '--version' in run and 'project create' in run
        assert 'runtime.constant' in run and 'indicatorEngine' in run, '项目内导入引擎这一步不能少'
        assert 'finhack.widgets.dashboard' not in run


@pytest.fixture(scope='module')
def smoke_steps(wf):
    """smoke job 的步骤列表（wf 是模块级夹具）。"""
    return wf['jobs']['smoke']['steps']


class TestSmokeDiagnosticsSurviveMacos:
    """冒烟失败时「哪一步、什么退出码」必须能从公开注释里看出来（CI #7～#11 一路排障换来的约束）。

    macOS runner 自带 bash 3.2 + BSD 工具：`sed 's/\\n/%0A/g'` 的正则不认 \\n（多行注释只剩第一行）、没有 tail -r / tac、
    没有 {1..3}；一个 job 的失败级注释最多留 10 条，最新的那几行必须先发。
    """

    def test_factor_run_exit_code_is_recorded_by_a_wrapper_not_by_shell(self, smoke_steps):
        """空项目里 factor run 的退出码由 Python 包装进程写进 ci_5_rc.txt（macOS bash 3.2 上 `$?; echo` 那两行根本没执行到，CI #11）。"""
        cli = [s for s in smoke_steps if s.get('name') == '命令行冒烟'][0]['run']
        assert 'ci_5_rc.txt' in cli and 'subprocess.run' in cli and 'sys.exit(r.returncode)' in cli
        assert 'factor' in cli and 'task_list=alpha101' in cli
        assert 'test "$wrc" -eq 2' in cli, '空项目里 factor run 应退出码 2（没入库就给指引），不是 0 也不是 1'

    def test_failure_scene_emits_exit_code_first_and_is_bsd_safe(self, smoke_steps):
        scene = [s for s in smoke_steps if s.get('if') == 'failure()'][0]['run']
        assert 'ci_5_rc.txt' in scene and '不存在' in scene
        assert scene.index('ci_5_rc.txt') < scene.index('（关键行）') < scene.index('（最后 5 行，最新在前）')
        assert 's/\\n/' not in scene, 'BSD sed 的正则不认 \\n：多行合成要用 awk'
        assert 'awk' in scene
        for tool in ('tail -r', 'tac ', '{1..'):
            assert tool not in scene, f'macOS 自带工具没有 {tool!r}'
        assert '1!G;h;$!d' in scene, '倒序用 sed（GNU / BSD 都认）'

    def test_failure_scene_annotation_budget(self, smoke_steps):
        """ci_5 存在时最多发 1 + 1 + 5 + 1 = 8 条（加 runner 自己那条不超过 9 ≤ 10），不再把安装 / 导入的尾部算进来。"""
        scene = [s for s in smoke_steps if s.get('if') == 'failure()'][0]['run']
        assert 'others="ci_6_import_inside.log"' in scene
        assert scene.count('::error') == 4

    def test_macos_installs_libomp_for_lightgbm(self, smoke_steps):
        """pip 装的 lightgbm 在 macOS 上要系统库 libomp（CI #12：import lightgbm → OSError: Library not loaded: @rpath/libomp.dylib）。"""
        mac = [s for s in smoke_steps if s.get('if') == "runner.os == 'macOS'"]
        assert len(mac) == 1 and 'brew install libomp' in mac[0]['run']
        names = [s.get('name') for s in smoke_steps]
        outside = [n for n in names if n and n.startswith('关键模块可导入（项目外')][0]
        assert names.index(mac[0]['name']) < names.index(outside), 'libomp 要在第一次导入 finhack 之前装好'


def test_readme_documents_the_ci():
    text = open(os.path.join(ROOT, 'README.md'), encoding='utf-8').read()
    assert '.github/workflows/ci.yml' in text
    assert 'actions/workflows/ci.yml' in text
    assert '观察项' in text, 'README 里要写明 macOS / Windows 的全量测试目前是观察项'


def test_no_unbraced_variable_right_before_multibyte():
    """B134 根因（2026-12-15，macOS runner 上重放 + xtrace 实证）：macOS 自带 bash 3.2 取变量名时，把紧跟其后的
    多字节字符的首字节也算进名字（依赖 locale 的 isalnum）。`$rc（应为 2）` 在 set -u 下报 unbound variable、退出码 1
    （CI #10 / #11 的 macOS 冒烟就是这样死的）；没有 -u 时变量被悄悄展开成空串。
    shell 脚本与 workflow 里 `$名字` 后面紧跟非 ASCII 字符（中文、全角标点、emoji……）一律写成 `${名字}`。"""
    import glob
    import re
    pat = re.compile(r'\$[A-Za-z_][A-Za-z0-9_]*[^\x00-\x7f]')
    # 排除按「相对仓库根的路径段」判断：GitHub runner 的检出路径是 /home/runner/work/<仓库>/<仓库>，
    # 按整条绝对路径判断会把仓库自己的目录名（work）当成要排除的目录——所有 .sh 都被排掉，只剩 ci.yml
    # （2026-12-16 CI run 49819450670：pytest ×3 红，本地路径里没有 work 段所以一直是绿的）
    skip = ('.git', 'versions', 'work', '.pytest_cache', '__pycache__')
    files = sorted({WF} | {f for f in glob.glob(os.path.join(ROOT, '**', '*.sh'), recursive=True)
                           if not any(part in skip for part in os.path.relpath(f, ROOT).split(os.sep))})
    assert len(files) >= 3, files
    bad = []
    for f in files:
        with open(f, encoding='utf-8') as fh:
            for i, line in enumerate(fh, 1):
                if not line.lstrip().startswith('#') and pat.search(line):
                    bad.append('%s:%d  %s' % (os.path.relpath(f, ROOT), i, line.strip()[:70]))
    assert not bad, '`$变量` 后面紧跟非 ASCII 字符——bash 3.2（macOS 自带）会把变量名取错，改写成 ${变量}：\n' + '\n'.join(bad)

