# -*- coding: utf-8 -*-
"""第四批对赌（S1.4 其余步骤集抓到的问题）：
  B20  `finhack factor run` 重跑：82 个已存在被跳过、19 个算不出 → 「全部失败」退出码 3（默认窗口到「今天」越过行情末日时，区间被当成 empty 失败）
  B21  `finhack factor mining --method=gplearn`：while True 无限挖、永不退出；min_n / max_n 没登记 → 给了 stock25/stock300 也是 AttributeError
  B22  `finhack trainer run --vendor=sklearn`：SklearnTrainer 没有 run → AttributeError 的 traceback（文档说训练器可用 lightgbm / sklearn）
  B23  `finhack run --steps=factor,trader` 不写日期：把 start_time=/end_time= 空串塞给 trader run → 「无法解析日期」102 段 traceback
  B24  模拟盘只读 parquet：行情 CSV 在、缓存没建时也提示「先采行情」（应提示 finhack kline cache）
  B25  框架库自动建表在 sqlite / duckdb 连接上用 MySQL 方言（AUTO_INCREMENT / UNIQUE KEY / COMMENT）；库文件不存在时被当成「不可达」
全部在全新模板项目里用命令行子进程实跑（演示数据包 → factor init 两只 → 两条公式）。
"""
import os
import re
import sqlite3
import subprocess
import sys
import time
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NAME = 'finhack-demo-cn_stock-2019-2025'


def _cli(argv, cwd, env_extra=None, timeout=600):
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    env.pop('FINHACK_TEST_MYSQL', None)
    env.pop('FINHACK_CONFIG_DIR', None)
    env.update(env_extra or {})
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, errors='replace', timeout=timeout)


@pytest.fixture(scope='module')
def seeded(tmp_path_factory):
    """演示数据包 + 两只股票的基础字段 + 两条公式的因子（第一次真算，后面的用例都靠重跑）。"""
    p = tmp_path_factory.mktemp('b4') / 'proj'
    assert _cli(['project', 'create', '-p', str(p)], tmp_path_factory.mktemp('b4b')).returncode == 0
    r = _cli(['demo', 'init', '-p', str(p)], p, timeout=600)
    assert r.returncode == 0, r.stderr[-600:]
    r = _cli(['factor', 'init', 'codes=600036.SH,000001.SZ'], p, timeout=600)
    assert r.returncode == 0, r.stderr[-600:]
    lst = p / 'data' / 'config' / 'factorlist' / 'alphalist' / 'cn_stock' / 'x1d' / 'tiny'
    lst.write_text('($close / $open)\n(rank($volume)\n'.replace('(rank($volume)\n', '(rank($volume))\n'), encoding='utf-8')
    r = _cli(['factor', 'run', 'task_list=tiny', 'codes=600036.SH,000001.SZ', 'start_date=20240101', 'end_date=20241231'], p, timeout=900)
    assert r.returncode == 0, r.stderr[-800:]
    assert os.path.isfile(p / 'data' / 'factors' / 'matrix' / 'cn_stock' / '1d' / '2024' / '600036.SH' / 'tiny_001.pkl'), r.stderr[-600:]
    return p


class TestB20FactorRunRerun:
    def test_rerun_past_data_end_is_not_a_failure(self, seeded):
        """重跑并把窗口拉到 2026（行情只到 2025-12-31）：2024 已是最新跳过、2025～2026 没有数据——都不是失败，退出码 0。
        修前：2026 区间落到 empty → 「全部失败」退出码 3、还提示去 factor init。"""
        r = _cli(['factor', 'run', 'task_list=tiny', 'codes=600036.SH,000001.SZ', 'start_date=20240101', 'end_date=20261231'], seeded)
        assert r.returncode == 0, (r.returncode, r.stderr[-700:])
        assert '没有基础字段数据，这个区间无事可做' in r.stderr        # 2026 区间：无事可做
        assert '全部失败' not in r.stderr and 'Traceback' not in r.stderr

    def test_default_window_rerun_exits_0(self, seeded):
        r = _cli(['factor', 'run', 'task_list=tiny', 'codes=600036.SH,000001.SZ'], seeded)
        assert r.returncode == 0 and '全部失败' not in r.stderr, r.stderr[-600:]


class TestB21MiningBounded:
    def test_params_registered_with_defaults(self):
        import finhack.core.cli_spec as C
        params = C.MODULES['factor']['actions']['mining']['params']
        assert {'min_n', 'max_n', 'max_rounds'} <= set(params) and '0 = 不限' in params['max_rounds']
        src = open(os.path.join(ROOT, 'finhack', 'factor', 'default', 'default_factor.py'), encoding='utf-8').read()
        assert "getattr(self.args, 'max_rounds', 1)" in src and "getattr(self.args, 'min_n', 5)" in src

    def test_loop_ends_after_max_rounds(self, monkeypatch, capsys):
        import finhack.factor.default.default_factor as F
        import pandas as pd
        calls = []

        def fake_loadFactors(matrix_list=None, code_list=None, market=None, freq=None, start_date=None, end_date=None):
            n = 30
            data = {'time': pd.date_range('2024-01-02', periods=n), 'code': '600036.SH', 'open': 10.0, 'close': 10.5, 'Y': 0.01}
            for f in (matrix_list or []):
                data.setdefault(f, 1.0)
            return pd.DataFrame(data).set_index(['time', 'code'])          # 真 loadFactors 返回 (time, code) MultiIndex
        monkeypatch.setattr(F.factorManager, 'loadFactors', fake_loadFactors)
        monkeypatch.setattr(F.factorManager, 'list_factors', lambda market=None, freq=None: [f'f{i}' for i in range(30)])
        monkeypatch.setattr(F.DB, 'select_to_df', lambda sql, tag: pd.DataFrame())
        monkeypatch.setattr(F.factorMining, 'gplearn', lambda *a, **k: calls.append(1))
        obj = F.DefaultFactor.__new__(F.DefaultFactor)
        obj.args = types.SimpleNamespace(method='gplearn', market='cn_stock', freq='1d', start_date='20240101', end_date='20241231',
                                         stock25='600036.SH,000001.SZ', stock300='600036.SH,000001.SZ', max_rounds=3, min_n=2, max_n=4)
        obj.mining()
        out = capsys.readouterr().out
        assert len(calls) == 3 and '因子挖掘结束：gplearn 跑了 3 轮' in out


class TestB22SklearnRun:
    def test_sklearn_vendor_runs(self, seeded):
        r = _cli(['trainer', 'run', '--vendor=sklearn', 'matrix_list=tiny_001,tiny_002', 'start_date=20240101', 'valid_date=20240601',
                  'end_date=20241231', 'device=cpu'], seeded, timeout=900)
        assert r.returncode == 0, (r.returncode, r.stderr[-800:])
        out = r.stdout + r.stderr
        assert ('Saved model' in out or '命中已有模型' in out) and 'Traceback' not in r.stderr   # 同参数模型在共享测试库里已有缓存时命中

    def test_unreachable_framework_db_fails_fast_with_hint(self, seeded):
        """框架库连不上（端口填错 / MySQL 没起）：dbMonitor 原来三层嵌套重试 5×5×5，同一条命令在 GitHub runner 上
        跑满 900 秒被杀、用户本机也要干等十几分钟。现在单层重试到底后跳闸：几十秒内结束，说清哪个库连不上、怎么办；
        模型与预测照常生成，并明说训练记录没写进库。2026-12-23。"""
        conf = seeded / 'data' / 'config' / 'db.conf'
        original = conf.read_text(encoding='utf-8')
        conf.write_text(re.sub(r'(\[finhack\][^\[]*?^port=)\d+', r'\g<1>1', original, flags=re.S | re.M), encoding='utf-8')
        try:
            t0 = time.time()
            r = _cli(['trainer', 'run', '--vendor=sklearn', 'matrix_list=tiny_001,tiny_002', 'start_date=20240101', 'valid_date=20240601',
                      'end_date=20241231', 'device=cpu'], seeded, timeout=600)
            elapsed = time.time() - t0
        finally:
            conf.write_text(original, encoding='utf-8')
        assert r.returncode == 0, (r.returncode, r.stderr[-800:])
        out = r.stdout + r.stderr
        assert '数据库连不上 [127.0.0.1:1/finhack]' in out and 'MySQL 服务不可达' in out, out[-900:]
        assert 'Traceback' not in r.stderr
        assert '训练记录没有写进 MySQL' in out
        assert elapsed < 120, elapsed            # 单层重试 1+2+4+8+16 = 31 秒 + 启动；原来 > 900 秒


class TestB23RunPipeline:
    def test_steps_without_dates_use_trader_defaults(self, seeded):
        r = _cli(['run', '--steps=factor,trader', 'task_list=tiny', 'codes=600036.SH,000001.SZ', 'strategy=buyhold',
                  'start_date=20240102', 'end_date=20240628'], seeded, timeout=900)
        assert r.returncode == 0, (r.returncode, r.stderr[-800:])
        assert '回测绩效' in r.stdout + r.stderr and 'Traceback' not in r.stderr


class TestB24PaperHint:
    def test_missing_parquet_points_to_kline_cache(self, seeded):
        """演示数据包只有 CSV、没有 parquet：模拟盘要的是缓存，不是采集。"""
        r = _cli(['trader', 'run', '--vendor=unitrader', 'channel=paper', 'strategy=buyhold', 'start_time=2025-01-02', 'end_time=2025-03-31'], seeded)
        assert r.returncode == 4 and 'Traceback' not in r.stderr
        assert '只差 parquet 缓存' in r.stderr and 'finhack kline cache --market=cn_stock --freq=1d' in r.stderr
        assert '先采行情' not in r.stderr

    def test_empty_project_still_points_to_data_sources(self, tmp_path):
        p = tmp_path / 'e'
        assert _cli(['project', 'create', '-p', str(p)], tmp_path).returncode == 0
        r = _cli(['trader', 'run', '--vendor=unitrader', 'channel=paper', 'strategy=buyhold', 'start_time=2025-01-02', 'end_time=2025-03-31'], p)
        assert r.returncode == 4 and 'finhack demo init' in r.stderr and 'kline cache' not in r.stderr.split('finhack demo init')[0]


class TestB25SqliteDdl:
    def test_structure_sql_translates_to_sqlite(self):
        from finhack.library.schema import structure_statements, to_sqlite_ddl, structure_sql_path
        stmts = structure_statements(open(structure_sql_path(), encoding='utf-8').read())
        assert len(stmts) == 6
        c = sqlite3.connect(':memory:')
        for table, stmt in stmts:
            c.execute(to_sqlite_ddl(stmt))
        names = {r[0] for r in c.execute("select name from sqlite_master where type='table'")}
        assert {t for t, _ in stmts} <= names
        c.execute("insert into factors_analysis(factor_name) values ('x')")          # 自增主键：不给 id 也能插
        assert c.execute('select id from factors_analysis').fetchone()[0] == 1

    def test_table_exists_uses_dialect(self, tmp_path, monkeypatch):
        import finhack.library.schema as S
        from finhack.library.db import DB
        db = tmp_path / 'x.sqlite'
        c = sqlite3.connect(str(db))
        c.execute('create table factors_analysis(id integer primary key, factor_name text)')
        c.commit()
        c.close()

        class _A:
            config = {'type': 'sqlite', 'path': str(db)}
        import finhack.library.db_adpter.adapter_factory as AF
        monkeypatch.setattr(AF.DbAdapterFactory, 'get_adapter', lambda name: _A())
        from finhack.library.db_adpter.sqlite_adapter import SQLiteAdapter
        real = SQLiteAdapter({'type': 'sqlite', 'path': str(db)})
        monkeypatch.setattr(DB, 'select_to_df', lambda sql, tag: real.select_to_df(sql))
        assert S._table_exists('factors_analysis', 'finhack') is True
        assert S._table_exists('nope_table', 'finhack') is False
        assert S._table_exists("x'; drop table y", 'finhack') is False            # 表名只允许字母数字下划线


class TestB187MissingCacheDir:
    def test_commands_survive_without_data_cache(self, seeded):
        """项目里的 data/cache/ 被手删时任何命令都是 FileNotFoundError 的 traceback（退出码 1）。"""
        import shutil
        shutil.rmtree(os.path.join(str(seeded), 'data', 'cache'), ignore_errors=True)
        r = _cli(['factor', 'list'], seeded)
        assert r.returncode == 0, (r.returncode, r.stderr[-500:])
        assert 'Traceback' not in r.stderr
        assert os.path.isfile(os.path.join(str(seeded), 'data', 'cache', 'runtime', 'constant.py'))


class TestB26TaskFailureWithoutTraceback:
    def _wait(self, tid):
        import time
        from finhack.server.default import tasks as T
        for _ in range(100):
            t = T.get_task(tid)
            if t and t.get('status') in ('done', 'error'):
                return t
            time.sleep(0.05)
        return T.get_task(tid)

    def test_task_failure_keeps_message_only(self):
        from finhack.server.default import tasks as T

        def boom():
            raise T.TaskFailure('采集 子进程退出码 3\n【finhack】采集没有开始：ts.conf 里没有填 token')
        t = self._wait(T.create_task(boom))
        assert t['status'] == 'error'
        assert t['error'].startswith('采集 子进程退出码 3') and 'ts.conf' in t['error'] and 'Traceback' not in t['error']

    def test_unexpected_exception_still_has_traceback(self):
        from finhack.server.default import tasks as T

        def bug():
            raise ValueError('unexpected')
        t = self._wait(T.create_task(bug))
        assert t['status'] == 'error' and 'unexpected' in t['error'] and 'Traceback' in t['error']

    def test_cli_task_surfaces_child_last_lines(self, tmp_path):
        """子进程非零退出：提示 = 退出码 + 子进程最后几行非日志输出（CLI 打的「缺什么、怎么办」），不带框架 traceback。"""
        import sys as _sys
        from finhack.server.default.api import _cli_task
        argv = [_sys.executable, '-c', 'import sys; print("2026 - INFO - noisy"); print("【finhack】采集没有开始：ts.conf 里没有填 token"); '
                'print("  · 没有 token：用免费数据源 finhack collector run --vendor=akshare"); sys.exit(3)']
        t = self._wait(_cli_task(argv, str(tmp_path), '数据采集'))
        assert t['status'] == 'error'
        assert t['error'].startswith('数据采集 子进程退出码 3')
        assert 'ts.conf 里没有填 token' in t['error'] and '--vendor=akshare' in t['error']
        assert 'Traceback' not in t['error'] and 'INFO - noisy' not in t['error']


class TestB27SupplyScanCodebased:
    def test_codebased_year_files_count_as_data(self, tmp_path, monkeypatch):
        """按年份 CSV 落盘的项目（demo init / 手工拷入 / collector save）原来在数据管理页显示「还没有任何行情落盘」：
        _supply_scan 只看 timebased 日目录。"""
        import time as _t
        from finhack.server.default import api as A
        y = _t.localtime().tm_year
        d = tmp_path / 'kline' / 'codebased' / 'cn_stock' / '1d' / str(y)
        d.mkdir(parents=True)
        (d / '600036.SH.csv').write_text('2026-01-05 09:30:00+08:00,600036.SH,1,1,1,1,10,100\n2026-01-06 09:30:00+08:00,600036.SH,1,1,1,1,10,100\n')
        r = A._supply_scan('cn_stock', '1d', 'tushare')
        # 没有落盘 timebased：monkeypatch KLINE_DIR 指向临时目录
        import runtime.constant as RC
        monkeypatch.setattr(RC, 'KLINE_DIR', str(tmp_path / 'kline'), raising=False)
        r = A._supply_scan('cn_stock', '1d', 'tushare')
        assert r['last_date'] == f'{y}0106' and r.get('from') == 'codebased' and r['size_kb'] >= 0

    def test_nothing_anywhere_still_empty(self, tmp_path, monkeypatch):
        from finhack.server.default import api as A
        import runtime.constant as RC
        monkeypatch.setattr(RC, 'KLINE_DIR', str(tmp_path / 'kline'), raising=False)
        (tmp_path / 'kline' / 'codebased' / 'cn_stock' / '1d').mkdir(parents=True)
        assert A._supply_scan('cn_stock', '1d', 'tushare')['last_date'] is None
