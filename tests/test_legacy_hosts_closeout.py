# -*- coding: utf-8 -*-
"""旧宿主收口（2026-12-19，用户裁决）：模板不再带 qmt / miniqmt / sim；BaseLoader 宿主加载失败不再以退出码 0 收场。

  1. 推翻 v20 B173「旧宿主目录按决定保留」：模板 widgets/templates/empty_project/trader/{qmt,sim,miniqmt}（40 文件）移到
     versions/legacy-template-hosts-20261219/。依据：用模板真实新建项目实测，--vendor=qmt|miniqmt 的宿主模块能加载，但类没有
     __init__(args)（只有 run(self, args=None)），与 BaseLoader 的契约不符 → TypeError: … takes no arguments，而且……
  2. ……进程退出码是 0（base_loader.py 两处裸 exit()）。调度场景会把这种崩溃当成功。修后：非 0 退出 + 一行面向用户的说明。
     模板目录本身的断言在 test_v20_strategy_dirs / test_v24_code_gaps（原「必须存在」改为「必须不存在」）。

子进程用例用按模板新建的临时项目（project create）；自定义 vendor 用 trader/<vendor>/<vendor>_trader.py 这个项目级覆盖口子，
不碰生产、不联网。"""
import configparser
import os
import subprocess
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')   # 路径少一层时 cp.read() 会静默返回 []


def _run(argv, cwd, timeout=240):
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout)


@pytest.fixture(scope='module')
def project(tmp_path_factory):
    base = tmp_path_factory.mktemp('closeout')
    p = base / 'proj'
    r = _run(['project', 'create', '-p', str(p)], base)
    assert r.returncode == 0, r.stderr[-800:]
    conf = p / 'data' / 'config' / 'db.conf'
    conf.write_text(conf.read_text(encoding='utf-8').replace('port=3307', 'port=3399').replace('port=6380', 'port=6399'),
                    encoding='utf-8')
    return p


class TestTemplateArgsConf:
    def test_trader_qmt_section_is_gone(self):
        """[trader-qmt] 是给已移除的 qmt 旧宿主用的专属配置段；其它 trader 段不受影响。"""
        cp = configparser.ConfigParser()
        cp.read(os.path.join(TEMPLATE, 'data', 'config', 'args.conf'), encoding='utf-8')
        assert not cp.has_section('trader-qmt')
        assert cp.has_section('trader') and cp.has_section('server')


class TestNewProject:
    def test_qmt_vendor_is_now_an_unknown_vendor(self, project):
        """新项目里 --vendor=qmt：模板不再带宿主 → 走框架的「没有供给侧」提示（退出码 2），不再是 TypeError / rc=0。"""
        r = _run(['trader', 'run', '--vendor=qmt', 'market=cn_stock', 'strategy=__x__',
                  'start_time=2026-12-18', 'end_time=2026-12-18'], project)
        assert r.returncode == 2, (r.returncode, r.stderr[-600:])
        assert "没有供给侧 'qmt'" in r.stderr
        assert not (project / 'trader' / 'qmt').exists()


class TestHostLoadFailureExitCode:
    """修前：base_loader.py 两处裸 exit() → rc=0（实例化失败 / 类名不对都被当成功）。修后：rc=1 + 一行【finhack】说明。"""

    def _write_vendor(self, project, body):
        d = project / 'trader' / 'bad'
        d.mkdir(parents=True, exist_ok=True)
        (d / '__init__.py').write_text('', encoding='utf-8')
        (d / 'bad_trader.py').write_text(body, encoding='utf-8')

    def test_host_without_init_args_exits_nonzero(self, project):
        """模板旧宿主的原样写法：类只有 run(self, args=None)，没有 __init__(args)。"""
        self._write_vendor(project, "class BadTrader:\n    def run(self, args=None):\n        pass\n")
        r = _run(['trader', 'run', '--vendor=bad', 'market=cn_stock', 'strategy=__x__',
                  'start_time=2026-12-18', 'end_time=2026-12-18'], project)
        assert r.returncode == 1, (r.returncode, r.stderr[-600:])
        assert "供给侧 'bad' 加载失败" in r.stderr and 'BadTrader' in r.stderr

    def test_host_with_wrong_class_name_exits_nonzero(self, project):
        """宿主文件在、但没定义约好的类名（<Vendor><Module>）：原来也是 rc=0。"""
        self._write_vendor(project, "class Wrong:\n    pass\n")
        r = _run(['trader', 'run', '--vendor=bad', 'market=cn_stock', 'strategy=__x__',
                  'start_time=2026-12-18', 'end_time=2026-12-18'], project)
        assert r.returncode == 1, (r.returncode, r.stderr[-600:])
        assert "没有类 'BadTrader'" in r.stderr
