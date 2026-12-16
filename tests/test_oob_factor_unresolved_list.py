# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，走查 B53）：清单里的指标一条都解析不到时，factor run 不能退出码 0。

背景：indicatorEngine 对解析不到的条目只是各打印一句 wrong indicator_name 就丢掉；一张清单一条都解析不到时
（典型：把 alpha 公式清单放进了 indicatorlist/ 目录——mini5 清单就这么踩过），引擎只算那组虚拟基础字段，
命令行照样退出码 0、0 产出，「没做基础字段入库就中止并指引」的保护也因为「指标清单非空」而不触发。
顺带：清单里的空白行原来会被补成指标名「_0」。

这里守四件事：
  1. 清单里的空白行不成指标；
  2. 全部解析不到 → 退出码 2 + 指引（说清公式清单该放哪、指标名怎么写），且不动手计算；
  3. 部分解析不到 → 提示后继续；
  4. 都能解析、但一个都没落盘 → 退出码 2 + 指引；只是部分没落盘 → 提示后继续；正常情况退出码 0；
  5. 函数式入口 computeIndicatorBatch 返回统计（原来没有返回值）。

零网络、不碰生产配置：runtime 用 conftest 的桩；清单写在临时目录；指标目录指到模板。
"""
import os
import sys
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')
IND = os.path.join(TEMPLATE, 'indicators')
ALPHA101 = os.path.join(TEMPLATE, 'data', 'config', 'factorlist', 'alphalist', 'cn_stock', 'x1d', 'alpha101')


@pytest.fixture
def lists_dir(monkeypatch, tmp_path):
    """清单目录指到临时目录（指标目录仍是模板）：CONFIG_DIR/factorlist/indicatorlist/cn_stock/x1d/<清单名>。"""
    import finhack.factor.default.alphaEngine as A
    import finhack.factor.default.indicatorEngine as E
    import finhack.factor.default.taskRunner as tr
    cfg = tmp_path / 'config'
    (cfg / 'factorlist' / 'indicatorlist' / 'cn_stock' / 'x1d').mkdir(parents=True)
    monkeypatch.setattr(E, 'CONFIG_DIR', str(cfg) + '/')
    monkeypatch.setattr(E, 'INDICATORS_DIR', IND + '/')
    # taskRunner 找清单、alphaEngine 读公式清单用的是各自模块里的 CONFIG_DIR，一并指过来
    monkeypatch.setattr(tr, 'CONFIG_DIR', str(cfg) + '/')
    monkeypatch.setattr(A, 'CONFIG_DIR', str(cfg) + '/')
    E.indicatorEngine.getIndicatorInfo.cache_clear()
    E.indicatorEngine.getIndicatorList.cache_clear()
    yield cfg
    E.indicatorEngine.getIndicatorInfo.cache_clear()
    E.indicatorEngine.getIndicatorList.cache_clear()


def _write_list(cfg, name, text, kind='indicatorlist'):
    d = cfg / 'factorlist' / kind / 'cn_stock' / 'x1d'
    d.mkdir(parents=True, exist_ok=True)
    (d / name).write_text(text, encoding='utf-8')


def _args(task_list, start='20240101', end='20241231'):
    return types.SimpleNamespace(task_list=task_list, market='cn_stock', freq='1d',
                                 start_date=start, end_date=end, process_num='2')


def _run_task(monkeypatch, persisted):
    """按 taskRunner.runTask 的真实控制流走：清单读取与解析是真的，计算换成记录桩，落盘检查按 persisted。"""
    import finhack.factor.default.taskRunner as tr
    calls = []

    def _inspect(name, *a, **k):
        return {'exists': name in persisted}

    monkeypatch.setattr(tr.factorTiming, 'install', lambda *a, **k: None)
    monkeypatch.setattr(tr.indicatorEngine, 'computeIndicatorBatch', lambda *a, **k: calls.append('indicators'))
    monkeypatch.setattr(tr.alphaEngine, 'computeAlphaBatch', lambda *a, **k: calls.append('alpha'))
    monkeypatch.setattr(tr, 'missing_base_fields', lambda *a, **k: [])
    monkeypatch.setattr(tr.factorManager, 'inspectFactor', _inspect)
    return calls


class TestBlankLines:
    def test_blank_lines_do_not_become_an_indicator(self, lists_dir):
        import finhack.factor.default.indicatorEngine as E
        _write_list(lists_dir, 'blanks', 'EMA_90_0\n\n   \n\t\nRSI_0\n\n')
        assert E.indicatorEngine.getIndicatorList('cn_stock', '1d', 'blanks') == ['EMA_90_0', 'RSI_0']


class TestNothingResolves:
    def test_alpha_formulas_in_indicatorlist_abort_with_hint(self, lists_dir, monkeypatch, capsys):
        import finhack.factor.default.taskRunner as tr
        with open(ALPHA101, encoding='utf-8') as f:
            formulas = [ln.strip() for ln in f if ln.strip()][:3]
        _write_list(lists_dir, 'oops', '\n'.join(formulas) + '\n')
        calls = _run_task(monkeypatch, persisted=set())
        code = None
        try:
            tr.taskRunner.runTask(_args('oops'))
        except SystemExit as e:
            code = e.code
        err = capsys.readouterr().err
        assert code == 2
        assert calls == [], '全部解析不到时不应动手计算'
        assert '一条都解析不到指标函数' in err
        assert 'alphalist/cn_stock/x1d/' in err and '<清单名>_<序号>' in err
        assert formulas[0][:20] in err

    def test_cli_exit_code_is_nonzero(self, lists_dir):
        """命令行层面的退出码：子进程里跑真实的 finhack factor run（runtime 用桩，清单目录用临时目录）。"""
        d = lists_dir / 'factorlist' / 'indicatorlist' / 'cn_stock' / 'x1d'
        (d / 'oops').write_text('($close - Mean($close, 12)) / Mean($close, 12)\n', encoding='utf-8')
        code = (
            "import types, sys\n"
            "rt = types.ModuleType('runtime'); rt.__path__ = []; sys.modules['runtime'] = rt\n"
            "rc = types.ModuleType('runtime.constant')\n"
            "for a in ('FRAMEWORK_DIR','BASE_DIR','DATA_DIR','CACHE_DIR','KLINE_DIR','REPORTS_DIR','BACKTEST_DIR',"
            "'CONFIG_DIR','MODELS_DIR','PREDS_DIR','LOGS_DIR','USER_DIR','RUNNING_DIR','FACTORS_DIR','FACTORS_CACHE_DIR',"
            "'PRICE_CACHE_DIR','CHOICE_CACHE_DIR','KV_CACHE_DIR','INDICATORS_DIR','CHECKPOINT_DIR','STRATEGIES_DIR'):\n"
            "    setattr(rc, a, '/tmp/dummy')\n"
            "rc.CONFIG_DIR = %r + '/'\n"
            "rc.INDICATORS_DIR = %r + '/'\n"
            "sys.modules['runtime.constant'] = rc\n"
            "gv = types.ModuleType('runtime.global_var'); gv.args = None; sys.modules['runtime.global_var'] = gv\n"
            "import finhack.factor.default.indicatorEngine as E\n"
            "import finhack.factor.default.taskRunner as tr\n"
            "import finhack.factor.default.alphaEngine as A\n"
            "tr.CONFIG_DIR = %r + '/'\n"
            "A.CONFIG_DIR = %r + '/'\n"
            "import types as t\n"
            "tr.factorTiming.install = lambda *a, **k: None\n"
            "tr.taskRunner.runTask(t.SimpleNamespace(task_list='oops', market='cn_stock', freq='1d', "
            "start_date='20240101', end_date='20241231', process_num='2'))\n"
            % (str(lists_dir), IND, str(lists_dir), str(lists_dir)))
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
        import subprocess
        r = subprocess.run([sys.executable, '-c', code], cwd=ROOT, env=env, capture_output=True, text=True, timeout=300)
        assert r.returncode == 2, (r.returncode, r.stderr[-500:])
        assert '一条都解析不到指标函数' in r.stderr


class TestPartiallyUnresolved:
    def test_warns_once_then_continues(self, lists_dir, monkeypatch, capsys):
        import finhack.factor.default.taskRunner as tr
        _write_list(lists_dir, 'mixed', 'EMA_90_0\nnot_an_indicator_0\nRSI_0\n')
        calls = _run_task(monkeypatch, persisted={'EMA_90_0', 'RSI_0'})
        code = None
        try:
            tr.taskRunner.runTask(_args('mixed'))
        except SystemExit as e:
            code = e.code
        err = capsys.readouterr().err
        assert code is None and calls == ['indicators', 'alpha']
        assert '1 条指标解析不到指标函数' in err and 'not_an_indicator_0' in err


class TestNothingPersisted:
    def test_resolved_but_no_persisted_aborts(self, lists_dir, monkeypatch, capsys):
        import finhack.factor.default.taskRunner as tr
        _write_list(lists_dir, 'ta', 'EMA_90_0\nRSI_0\n')
        calls = _run_task(monkeypatch, persisted=set())
        code = None
        try:
            tr.taskRunner.runTask(_args('ta'))
        except SystemExit as e:
            code = e.code
        err = capsys.readouterr().err
        assert code == 2 and calls == ['indicators'], '一个都没落盘时不应接着算公式因子'
        assert '一个都没有落盘' in err and 'finhack factor init' in err
        assert '20240101' in err and '20241231' in err

    def test_partially_persisted_warns_and_continues(self, lists_dir, monkeypatch, capsys):
        import finhack.factor.default.taskRunner as tr
        _write_list(lists_dir, 'ta', 'EMA_90_0\nRSI_0\n')
        calls = _run_task(monkeypatch, persisted={'EMA_90_0'})
        code = None
        try:
            tr.taskRunner.runTask(_args('ta'))
        except SystemExit as e:
            code = e.code
        err = capsys.readouterr().err
        assert code is None and calls == ['indicators', 'alpha']
        assert '1 个指标在本次区间内没有落盘' in err and 'RSI_0' in err and '中止' not in err

    def test_everything_persisted_is_silent(self, lists_dir, monkeypatch, capsys):
        import finhack.factor.default.taskRunner as tr
        _write_list(lists_dir, 'ta', 'EMA_90_0\nRSI_0\n')
        calls = _run_task(monkeypatch, persisted={'EMA_90_0', 'RSI_0'})
        code = None
        try:
            tr.taskRunner.runTask(_args('ta'))
        except SystemExit as e:
            code = e.code
        err = capsys.readouterr().err
        assert code is None and calls == ['indicators', 'alpha'] and 'finhack' not in err

    def test_dates_out_of_plain_form_do_not_crash_the_check(self, lists_dir, monkeypatch, capsys):
        """start_date / end_date 是空串或 'now' 时落盘检查按「不限年份」查，不能因为日期写法崩掉。"""
        import finhack.factor.default.taskRunner as tr
        _write_list(lists_dir, 'ta', 'EMA_90_0\n')
        seen = []
        monkeypatch.setattr(tr.factorTiming, 'install', lambda *a, **k: None)
        monkeypatch.setattr(tr.indicatorEngine, 'computeIndicatorBatch', lambda *a, **k: None)
        monkeypatch.setattr(tr.alphaEngine, 'computeAlphaBatch', lambda *a, **k: None)
        monkeypatch.setattr(tr, 'missing_base_fields', lambda *a, **k: [])
        monkeypatch.setattr(tr.factorManager, 'inspectFactor',
                            lambda name, *x, **k: seen.append((k.get('start_date'), k.get('end_date'))) or {'exists': True})
        import datetime as _dt
        _today = _dt.date.today()
        # 【v19】空串 / 'now' 现在由 runTask 补成具体日期（库里没有基础字段时起点 = 10 年前的 1 月 1 日、终点 = 今天）
        _sd, _ed = f'{_today.year - 10}0101', _today.strftime('%Y%m%d')
        for a, expect in ((_args('ta', '', ''), (_sd, _ed)), (_args('ta', '', 'now'), (_sd, _ed)),
                          (_args('ta', '2024-01-01', '2024-12-31'), ('20240101', '20241231'))):
            seen.clear()
            code = None
            try:
                tr.taskRunner.runTask(a)
            except SystemExit as e:
                code = e.code
            assert code is None and seen, (a.start_date, a.end_date, seen)
            assert set(seen) == {expect}, (a.start_date, a.end_date, seen)


class TestBatchStats:
    def test_compute_batch_returns_stats(self, monkeypatch):
        import finhack.factor.default.indicatorEngine as E
        monkeypatch.setattr(E, 'INDICATORS_DIR', IND + '/')
        E.indicatorEngine.getIndicatorInfo.cache_clear()
        done = []
        monkeypatch.setattr(E.indicatorEngine, 'computeIndicatorByLevelGroup', lambda m, f, g, *a, **k: done.append(g))
        try:
            stats = E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', ['EMA_90_0', 'not_an_indicator_0', 'EMA_90_0', ''],
                                                            process_num=1, start_date='20240101', end_date='20241231')
        finally:
            E.indicatorEngine.getIndicatorInfo.cache_clear()
        assert stats['requested'] == 3 and stats['resolved'] == 1
        assert stats['unresolved'] == ['not_an_indicator_0']
        assert stats['levels'] == 2, stats            # 虚拟基础字段组 + EMA 一层
        assert sum(len(g) for g in done) == stats['levels']

    def test_all_unresolved_still_returns_without_raising(self, monkeypatch, capsys):
        import finhack.factor.default.indicatorEngine as E
        monkeypatch.setattr(E, 'INDICATORS_DIR', IND + '/')
        E.indicatorEngine.getIndicatorInfo.cache_clear()
        monkeypatch.setattr(E.indicatorEngine, 'computeIndicatorByLevelGroup', lambda *a, **k: None)
        try:
            stats = E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', ['($close - Mean($close, 12)) / Mean($close, 12)'])
        finally:
            E.indicatorEngine.getIndicatorInfo.cache_clear()
        assert stats['resolved'] == 0 and stats['requested'] == 1
        assert '一条都解析不到指标函数' in capsys.readouterr().err
