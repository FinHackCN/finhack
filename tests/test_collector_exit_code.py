"""采集命令的退出码（B89）。

原来 `finhack collector run …` 不管采集结果如何都以 0 退出：全部失败、连续失败熔断中止、一只都没采到，
脚本 / 定时任务都看不出来。现在：
  0 = 正常（部分失败仍为 0——生产的 tushare 全量采集常年有零星接口失败，update_all.sh 按日志判断）
  3 = 一只都没成功（全部失败 / 连续失败熔断中止 / 采集器硬失败）
  4 = 写后校验未通过（采集器 run() 返回 False 且带 stats——akshare 的 collect() 校验）
"""
import sys
from types import SimpleNamespace

import pytest

from finhack.core.loader.collector_loader import CollectorLoader


class _Collector:
    def __init__(self, result=None, stats=None, aborted=False):
        self.result, self.stats, self.aborted = result, stats, aborted
        self.ran = 0

    def run(self):
        self.ran += 1
        return self.result


def _loader(collector):
    ld = CollectorLoader.__new__(CollectorLoader)      # 不走 BaseLoader.__init__（它会去加载真实的 vendor 模块）
    ld.klass = collector
    return ld


@pytest.mark.parametrize('collector, want', [
    (_Collector(True, {'done': 5, 'empty': 1, 'skipped': 0, 'failed': 0}), 0),      # 全部成功
    (_Collector(True, {'done': 5, 'empty': 0, 'skipped': 0, 'failed': 2}), 0),      # 部分失败：仍为 0（tushare 常态）
    (_Collector(True, {'done': 0, 'empty': 0, 'skipped': 3, 'failed': 0}), 0),      # 全部跳过（重跑已完成的项目）
    (_Collector(True, {'done': 0, 'empty': 0, 'skipped': 0, 'failed': 5}), 3),      # 一只都没成功
    (_Collector(True, {'done': 0, 'empty': 0, 'skipped': 0, 'failed': 0}, aborted=True), 3),   # 熔断中止
    (_Collector(False, {'done': 5, 'empty': 0, 'skipped': 0, 'failed': 0}), 4),     # 校验未通过
    (_Collector(False), 3),                                                          # tushare 硬失败（无 stats）
    (_Collector(None), 0),                                                           # tushare 正常跑完（隐式 None）
])
def test_exit_code_rules(collector, want):
    assert CollectorLoader.exit_code(collector.run(), collector) == want


def test_aborted_is_3_even_if_some_succeeded(capsys):
    c = _Collector(True, {'done': 40, 'empty': 0, 'skipped': 0, 'failed': 10}, aborted=True)
    assert CollectorLoader.exit_code(c.run(), c) == 3
    assert '熔断' in capsys.readouterr().err


def test_run_returns_exit_code_and_runs_collector_once():
    c = _Collector(True, {'done': 0, 'empty': 0, 'skipped': 0, 'failed': 3})
    assert _loader(c).run() == 3 and c.ran == 1
    c2 = _Collector(True, {'done': 3, 'empty': 0, 'skipped': 0, 'failed': 0})
    assert _loader(c2).run() == 0


def _core_with(loader_cls, action='run'):
    from finhack.core.core import Core
    core = Core.__new__(Core)
    core.module = SimpleNamespace(CollectorLoader=loader_cls)
    core.class_name = 'CollectorLoader'
    core.action = action
    core.args = SimpleNamespace(module='collector', action=action)
    return core


class _LoaderReturning:
    rc = 0

    def __init__(self, args):
        pass

    def run(self):
        return type(self).rc

    def fix(self):                                   # 非 run 动作：返回同一个 int，不应被当成退出码
        return type(self).rc


@pytest.mark.parametrize('rc, exits', [(3, 3), (4, 4), (0, None), (None, None), (True, None), (False, None)])
def test_do_action_turns_nonzero_int_into_process_exit_code(rc, exits):
    cls = type('L', (_LoaderReturning,), {'rc': rc})
    core = _core_with(cls)
    if exits is None:
        assert core.do_action() is None                 # 0 / None / bool：不退出（bool 是 int 的子类，但不是退出码）
    else:
        with pytest.raises(SystemExit) as ei:
            core.do_action()
        assert ei.value.code == exits


def test_do_action_ignores_int_return_of_other_actions():
    """非 run 动作（fix / count / stop …）返回的 int 不当退出码——它们各有各的语义。"""
    cls = type('L', (_LoaderReturning,), {'rc': 3})
    assert _core_with(cls, action='fix').do_action() is None
