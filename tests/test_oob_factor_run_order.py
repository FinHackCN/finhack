# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，多 Python 版本 / 跨平台走查中发现）。

B45 后续：模板指标模块改名之后，指标引擎会把 5 个常用基础字段当成「虚拟指标组」真的从行情现算一遍
（全市场、每个标的一套 pkl），于是 factor run 在没做基础字段入库时不再「中止并指引 factor init」，
而是闷头算全市场。纯公式清单改为先查后算。
B48 后续：指标模块源码是带中文注释的 UTF-8，解析时不带 encoding 在非 UTF-8 区域设置下直接崩。

全部零网络、零生产配置：需要 runtime 的地方用 conftest 的桩。
"""
import os
import subprocess
import sys
import types

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ASCII_ENV = {'LC_ALL': 'C', 'LANG': 'C', 'PYTHONUTF8': '0', 'PYTHONCOERCECLOCALE': '0'}


def _run(monkeypatch, alpha_list, indicator_list, missing, capsys):
    """按 taskRunner.runTask 的真实控制流走一遍，记录各步骤是否被调用（与 test_fresh_env 的 B06 用例同桩）。"""
    import finhack.factor.default.taskRunner as tr
    calls = []

    def _inspect(market, freq, start_date, end_date):
        calls.append('inspect')
        return list(missing)

    monkeypatch.setattr(tr, 'task_lists_found', lambda *a, **k: ['alpha101'])
    monkeypatch.setattr(tr.factorTiming, 'install', lambda *a, **k: None)
    monkeypatch.setattr(tr.indicatorEngine, 'getIndicatorList', lambda *a, **k: list(indicator_list))
    # B53（2026-12-12）：runTask 开算前会把清单条目分成「解析得到 / 解析不到」、算完后查落盘；
    # 这里指标目录指不到模板，按「全部解析得到、全部已落盘」处理，只看各步骤的先后顺序
    monkeypatch.setattr(tr.indicatorEngine, 'resolveIndicatorList', lambda lst, *a, **k: (list(lst), []))
    monkeypatch.setattr(tr.factorManager, 'inspectFactor', lambda *a, **k: {'exists': True})
    monkeypatch.setattr(tr.indicatorEngine, 'computeIndicatorBatch', lambda *a, **k: calls.append('indicators'))
    monkeypatch.setattr(tr.alphaEngine, 'get_alpha_list', lambda *a, **k: list(alpha_list))
    monkeypatch.setattr(tr.alphaEngine, 'computeAlphaBatch', lambda *a, **k: calls.append('alpha'))
    monkeypatch.setattr(tr, 'missing_base_fields', _inspect)
    args = types.SimpleNamespace(task_list='alpha101', market='cn_stock', freq='1d', start_date='', end_date='', process_num='2')
    code = None
    try:
        tr.taskRunner.runTask(args)
    except SystemExit as e:
        code = e.code
    return code, calls, capsys.readouterr().err


class TestFactorRunChecksBeforeComputing:
    def test_pure_alpha_list_aborts_before_indicator_engine_runs(self, monkeypatch, capsys):
        """没做基础字段入库时：必须在指标引擎动手之前就中止并指引，不能先把全市场现算一遍。"""
        import finhack.factor.default.taskRunner as tr
        code, calls, err = _run(monkeypatch, [{'name': 'a', 'formula': '$close'}], [], list(tr.BASE_FIELDS), capsys)
        assert code == 2
        assert calls == ['inspect']                 # 没有调 computeIndicatorBatch / computeAlphaBatch
        assert 'finhack factor init market=cn_stock freq=1d' in err

    def test_pure_alpha_list_with_base_fields_continues_in_order(self, monkeypatch, capsys):
        code, calls, err = _run(monkeypatch, [{'name': 'a', 'formula': '$close'}], [], [], capsys)
        assert code is None
        assert calls == ['inspect', 'indicators', 'alpha']

    def test_partial_missing_warns_once_then_continues(self, monkeypatch, capsys):
        code, calls, err = _run(monkeypatch, [{'name': 'a', 'formula': '$close'}], [], ['volume'], capsys)
        assert code is None and calls == ['inspect', 'indicators', 'alpha']
        assert '基础字段缺少 volume' in err and '中止' not in err

    def test_list_with_indicator_tasks_keeps_original_order(self, monkeypatch, capsys):
        """带指标任务的清单：指标先算（可能正好产出基础字段），算完再查。"""
        import finhack.factor.default.taskRunner as tr
        code, calls, err = _run(monkeypatch, [{'name': 'a', 'formula': '$close'}], ['EMA_90_0'], list(tr.BASE_FIELDS), capsys)
        assert code == 2 and calls == ['indicators', 'inspect']

    def test_indicator_only_list_untouched(self, monkeypatch, capsys):
        """只有指标任务的清单：不查基础字段；computeAlphaBatch 保持原来「无条件调用」（空清单由它自己处理）。"""
        code, calls, err = _run(monkeypatch, [], ['EMA_90_0'], ['close'], capsys)
        assert code is None and calls == ['indicators', 'alpha'] and err == ''


class TestIndicatorSourceIsReadAsUtf8:
    def test_get_indicator_info_under_ascii_locale(self, tmp_path):
        """指标模块带中文注释：解析它的源码时必须显式按 UTF-8 读，否则非 UTF-8 区域设置下所有指标都解析不了。"""
        ind = tmp_path / 'indicators' / 'cn_stock' / 'x1d'
        ind.mkdir(parents=True)
        (ind / 'ts_demo.py').write_text(
            "# 中文注释：单标的时序指标\ndef EMA(df, p):\n    df['EMA'] = df['close'].rolling(p[1]).mean()\n    return df\n",
            encoding='utf-8')
        code = ("import types, sys\n"
                "rt = types.ModuleType('runtime'); rt.__path__ = []; sys.modules['runtime'] = rt\n"
                "rc = types.ModuleType('runtime.constant')\n"
                "for a in ('FRAMEWORK_DIR','BASE_DIR','DATA_DIR','CACHE_DIR','KLINE_DIR','REPORTS_DIR','BACKTEST_DIR',"
                "'CONFIG_DIR','MODELS_DIR','PREDS_DIR','LOGS_DIR','USER_DIR','RUNNING_DIR','FACTORS_DIR','FACTORS_CACHE_DIR',"
                "'PRICE_CACHE_DIR','CHOICE_CACHE_DIR','KV_CACHE_DIR','INDICATORS_DIR','CHECKPOINT_DIR','STRATEGIES_DIR'):\n"
                "    setattr(rc, a, '/tmp/dummy')\n"
                "sys.modules['runtime.constant'] = rc\n"
                "gv = types.ModuleType('runtime.global_var'); gv.args = None; sys.modules['runtime.global_var'] = gv\n"
                "import finhack.factor.default.indicatorEngine as E\n"
                "E.INDICATORS_DIR = %r + '/'\n"
                "print(E.indicatorEngine.getIndicatorInfo('EMA_90_0', 'cn_stock', '1d')[:2])\n" % (str(tmp_path / 'indicators'),))
        env = dict(os.environ, **ASCII_ENV)
        r = subprocess.run([sys.executable, '-c', code], cwd=ROOT, env=env, capture_output=True, text=True)
        assert r.returncode == 0, r.stderr[-600:]
        assert "('ts_demo', 'EMA')" in r.stdout
