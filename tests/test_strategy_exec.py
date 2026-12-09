# -*- coding: utf-8 -*-
"""策略源码执行（B25 回归）：策略文件可以用 from __future__ import。

原实现把自动注入段拼在策略源码前面再整体 exec，`from __future__ import ...`
必须位于文件开头 → 策略文件一旦含它即 SyntaxError（lotprobe 策略实锤）。
"""
import importlib.util
import os

import pytest

from finhack.trader.backtest.backtest_trader import exec_strategy_source, pick_strategy_class

FUTURE_SRC = '''from __future__ import annotations


def helper(x: int) -> int:
    return x + 1


class ProbeStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}

    def initialize(self, context):
        self.run_daily(self.trade, time="09:35")

    def trade(self, context):
        pass


__strategy__ = ProbeStrategy
'''

AUTO_IMPORTS = "import os\nVALUE = 42\n"


def _fresh_module(path):
    spec = importlib.util.spec_from_file_location('strategy', path)
    return importlib.util.module_from_spec(spec)


def test_future_import_strategy_loads(tmp_path):
    p = tmp_path / 'probe.py'
    p.write_text(FUTURE_SRC, encoding='utf-8')
    mod = exec_strategy_source(_fresh_module(str(p)), AUTO_IMPORTS, FUTURE_SRC, str(p))
    assert mod.__file__ == str(p)
    cls, source = pick_strategy_class(mod)
    assert source == '__strategy__' and cls.__name__ == 'ProbeStrategy'
    assert mod.helper(1) == 2
    assert mod.VALUE == 42 and mod.os is os          # 注入段定义的名字对策略可见


def test_strategy_docstring_and_module_dunder(tmp_path):
    src = '"""策略文档。"""\nfrom __future__ import annotations\nX: int = 1\n'
    p = tmp_path / 'doc.py'
    p.write_text(src, encoding='utf-8')
    mod = exec_strategy_source(_fresh_module(str(p)), AUTO_IMPORTS, src, str(p))
    assert mod.__doc__ == '策略文档。'
    assert mod.__name__ == 'strategy'


def test_syntax_error_points_at_strategy_file(tmp_path):
    bad = 'def broken(:\n'
    p = tmp_path / 'bad.py'
    p.write_text(bad, encoding='utf-8')
    with pytest.raises(SyntaxError) as ei:
        exec_strategy_source(_fresh_module(str(p)), AUTO_IMPORTS, bad, str(p))
    assert ei.value.filename == str(p)


def test_old_concatenation_reproduces_syntax_error():
    """锚定旧实现（注入段 + 策略原文拼接后整体 exec）的出错形态。"""
    with pytest.raises(SyntaxError, match='from __future__'):
        exec(AUTO_IMPORTS + FUTURE_SRC, {})
