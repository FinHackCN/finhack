# -*- coding: utf-8 -*-
"""v19（2026-12-16 全面复核）坐实的「开箱流程」缺陷——修前红、修后绿。

  OOB-1  没有行情时 `finhack factor init` 照常把股票列表里的几千只逐只逐年跑一遍：24 万行「读取…失败 / 文件不存在」、
         最后一行 ok=0 + 退出码 3，没说该怎么办。
  OOB-2  `factor init` 不带日期号称「不限」，实际只入库 2024 年起（DataInterface.get_klines 的缺省起点写死 2024-01-01）：
         100 只 × 2019～2025 只入库 48,450 行（两年）。
  OOB-3  模板 [factor-default-run] 把 factor run 的区间写死 2016～2023：新项目做完 factor init 直接 factor run →
         「没有行情基础字段数据」退出码 2（README 第 3→4 步必断）；区间留空也不行——引擎只认 YYYYMMDD，空串让 101 条公式全失败。
  OOB-4  回测 / 模拟盘在零行情下：回测「成功」跑完一条空曲线、结果落盘、退出码 0；模拟盘一行 RuntimeError 的 traceback。
  OOB-5  MySQL 的库本身不存在（自建库忘了 CREATE DATABASE）时 trainer run 开局 75 段 traceback、两千多行。
  OOB-6  行情读取把「这一年 / 这个月没有文件」当 WARNING 打：全市场逐只逐年就是几万行噪音。
全部用临时目录 / 假数据接口，不碰生产；MySQL 那例在本机 127.0.0.1:3307 没有测试容器时跳过。"""
import datetime as dt
import os
import socket
import subprocess
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
A = '000001.SZ'


# --------------------------------------------------------------------------- OOB-1 / OOB-2 / OOB-6：行情布局与 factor init
class _FakeDI:
    """DataInterface 的替身：只提供 init_base_fields 开头要看的几个路径属性。"""
    instances = []

    def __init__(self, project_path=None, **kw):
        self.project_path = project_path
        self.data_dir = os.path.join(project_path, 'data')
        self.market_data_dir = os.path.join(project_path, 'data', 'market')
        self.factors_data_dir = os.path.join(project_path, 'data', 'factors')
        _FakeDI.instances.append(self)

    def get_stock_list(self, market='cn_stock', use_cache=False):
        return pd.DataFrame({'code': ['000001.SZ', '000002.SZ', '600000.SH']})


@pytest.fixture
def fake_di(monkeypatch):
    import finhack.library.data as data_mod
    _FakeDI.instances = []
    monkeypatch.setattr(data_mod, 'DataInterface', _FakeDI)
    return _FakeDI


class TestFactorInitLayout:
    def test_layout_recognises_both_codebased_layouts_and_timebased(self, tmp_path):
        from finhack.factor.default.baseFields import _kline_layout
        assert _kline_layout(str(tmp_path), 'cn_stock', '1d') == \
            {'codebased': False, 'timebased': False, 'years': [], 'codes': set()}
        csv_layout = tmp_path / 'csv'
        d = csv_layout / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024'
        d.mkdir(parents=True)
        (d / f'{A}.csv').write_text('x')
        lay = _kline_layout(str(csv_layout), 'cn_stock', '1d')
        assert lay['codebased'] and lay['years'] == ['2024'] and lay['codes'] == {A}
        pq_layout = tmp_path / 'pq'
        d2 = pq_layout / 'kline' / 'codebased' / 'cn_stock' / '1d'
        d2.mkdir(parents=True)
        pd.DataFrame({'time': ['2024-01-02'], 'code': [A, A][0:1], 'close': [1.0]}).to_parquet(d2 / '2024.parquet')
        lay2 = _kline_layout(str(pq_layout), 'cn_stock', '1d')
        assert lay2['codebased'] and lay2['years'] == ['2024'] and lay2['codes'] == {A}
        tb = tmp_path / 'tb' / 'kline' / 'timebased' / 'cn_stock' / '1d' / '2023' / '01'
        tb.mkdir(parents=True)
        lay3 = _kline_layout(str(tmp_path / 'tb'), 'cn_stock', '1d')
        assert lay3['timebased'] and lay3['years'] == ['2023']

    def test_no_kline_gives_hint_and_does_not_iterate(self, tmp_path, fake_di, capsys):
        from finhack.factor.default.baseFields import init_base_fields
        res = init_base_fields('cn_stock', project_path=str(tmp_path), log=print)
        out = capsys.readouterr().out
        assert res['ok'] == 0 and res['codes'] == 0 and res['rows'] == 0
        assert 'factor init 没有开始' in out and 'finhack collector run --vendor=akshare' in out
        assert not fake_di.instances[0].__dict__.get('_touched_list')     # 开工前就返回

    def test_missing_kline_codes_are_skipped_for_parquet_layout(self, tmp_path):
        from finhack.factor.default.baseFields import _codes_without_klines
        d = tmp_path / 'kline' / 'codebased' / 'cn_stock' / '1d'
        d.mkdir(parents=True)
        pd.DataFrame({'time': ['2024-01-02'], 'code': [A], 'close': [1.0]}).to_parquet(d / '2024.parquet')
        codes = [A, '000002.SZ', '600000.SH']
        assert _codes_without_klines(str(tmp_path), 'cn_stock', '1d', codes) == ['000002.SZ', '600000.SH']

    def test_start_date_defaults_to_earliest_year_in_data(self, tmp_path, fake_di, monkeypatch):
        """不带 start_date = 全部历史：传给工作进程的起点是行情里最早的年份（修前是 DataInterface 的缺省 2024-01-01）。"""
        import finhack.factor.default.baseFields as bf
        d = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2019'
        d.mkdir(parents=True)
        (d / f'{A}.csv').write_text('x')
        seen = {}

        class FakePool:
            def __init__(self, n, initializer=None, initargs=None, maxtasksperchild=None):
                seen['initargs'] = initargs

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def imap_unordered(self, f, it, chunksize=None):
                return iter([])
        monkeypatch.setattr(bf.mp, 'get_context', lambda m: SimpleNamespace(Pool=FakePool))
        res = bf.init_base_fields('cn_stock', project_path=str(tmp_path), code_list=[A], log=lambda *a: None)
        assert seen['initargs'][3:5] == ('20190101', None)                 # (project_path, market, freq, start_date, end_date)
        assert res['ok'] == 0 and res['codes'] == 1

    def test_missing_year_files_are_not_warnings(self, tmp_path, caplog):
        """OOB-6：某年 / 某月没有文件是常态，不再以 WARNING 打「文件不存在 / 没有加载到任何数据」。"""
        import logging
        import finhack.library.data as data_mod
        di = data_mod.DataInterface.__new__(data_mod.DataInterface)
        di.market_data_dir = str(tmp_path)
        di._cb_daterange_cache = {}
        with caplog.at_level(logging.WARNING, logger='finhack.library.data'):
            out = di._load_single_codebased_kline('cn_stock', A, '1d', '20240101', '20241231', ['close'])
            di._load_timebased_klines_monthly(2024, 1, [dt.date(2024, 1, 2)], None, 'cn_stock', '1d', ['close']) \
                if hasattr(di, '_load_timebased_klines_monthly') else None
        assert out.empty
        assert '文件不存在' not in caplog.text and '年数据失败' not in caplog.text


# --------------------------------------------------------------------------- OOB-3：factor run 的区间
class TestFactorRunRange:
    def _run(self, monkeypatch, tmp_path, start, end, years):
        import finhack.factor.default.taskRunner as tr
        seen = {}

        class Timing:
            @staticmethod
            def install(*a, **k):
                seen['timing'] = a
        monkeypatch.setattr(tr, 'factorTiming', Timing)
        monkeypatch.setattr(tr, 'task_lists_found', lambda m, f, t: ['alpha101'])
        monkeypatch.setattr(tr, 'base_field_years', lambda m, f: years)
        monkeypatch.setattr(tr.indicatorEngine, 'getIndicatorList', lambda m, f, t: [])
        monkeypatch.setattr(tr.indicatorEngine, 'resolveIndicatorList', lambda names, m, f: ([], []))
        monkeypatch.setattr(tr.indicatorEngine, 'computeIndicatorBatch',
                            lambda m, f, lst, start_date='', end_date='', process_num='auto': seen.update(ind=(start_date, end_date)))
        monkeypatch.setattr(tr.alphaEngine, 'get_alpha_list', lambda m, f, t: ['alpha101_001'])
        monkeypatch.setattr(tr.alphaEngine, 'computeAlphaBatch',
                            lambda m, f, lst, start_date='', end_date='', process_num='auto': (
                                seen.update(alpha=(start_date, end_date)) or [{'name': 'alpha101_001', 'status': 'ok'}]))
        monkeypatch.setattr(tr, 'missing_base_fields', lambda *a, **k: [])
        args = SimpleNamespace(market='cn_stock', freq='1d', task_list='alpha101', start_date=start, end_date=end,
                               process_num='auto', codes='')
        tr.taskRunner.runTask(args)
        return seen

    def test_blank_range_is_filled_from_store(self, monkeypatch, tmp_path, capsys):
        """OOB-3：区间留空 → 起点取库里最早有基础字段的年份、终点今天（修前：空串直接交给引擎，101 条公式全失败）。"""
        seen = self._run(monkeypatch, tmp_path, '', '', ['2021', '2022', '2023'])
        today = dt.date.today().strftime('%Y%m%d')
        assert seen['alpha'] == ('20210101', today) and seen['ind'] == ('20210101', today)
        assert '没指定区间' in capsys.readouterr().out

    def test_blank_range_without_store_falls_back_ten_years(self, monkeypatch, tmp_path):
        seen = self._run(monkeypatch, tmp_path, '', 'now', [])
        assert seen['alpha'][0].endswith('0101') and int(seen['alpha'][0][:4]) == dt.date.today().year - 10
        assert seen['alpha'][1] == dt.date.today().strftime('%Y%m%d')

    def test_explicit_range_is_kept(self, monkeypatch, tmp_path):
        seen = self._run(monkeypatch, tmp_path, '2024-01-01', '20241231', ['2019'])
        assert seen['alpha'] == ('20240101', '20241231')

    def test_hint_names_store_years_when_range_does_not_overlap(self, monkeypatch, tmp_path):
        import finhack.factor.default.taskRunner as tr
        for y in ('2024', '2025'):
            (tmp_path / 'matrix' / 'cn_stock' / '1d' / y / A).mkdir(parents=True)
            (tmp_path / 'matrix' / 'cn_stock' / '1d' / y / A / 'close.pkl').write_bytes(b'x')
        monkeypatch.setattr(tr, 'FACTORS_DIR', str(tmp_path))
        assert tr.base_field_years('cn_stock', '1d') == ['2024', '2025']
        msg = tr.base_fields_hint('cn_stock', '1d', ['open', 'close'], '20160101', '20230101')
        assert '请求区间 20160101～20230101' in msg and '2024～2025' in msg and '没有交集' in msg
        assert 'start_date=20240101 end_date=20251231' in msg and 'finhack factor init market=cn_stock start_date=20160101' in msg
        msg2 = tr.base_fields_hint('cn_stock', '1d', ['open', 'close'], '20240101', '20251231')
        assert '没有交集' not in msg2                                   # 区间对得上时不废话

    def test_template_no_longer_pins_2016_2023(self):
        conf = open(os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project', 'data', 'config', 'args.conf'),
                    encoding='utf-8').read()
        import re
        m = re.search(r'^\[factor-default-run\]\n(.*?)(?=^\[)', conf, re.S | re.M)
        sec = m.group(1)
        assert '\nstart_date=2016' not in sec and '\nend_date=2023' not in sec
        assert '#start_date=20160101' in sec                              # 留作示例，不再生效


# --------------------------------------------------------------------------- OOB-4：零行情的回测 / 模拟盘
class TestZeroDataBacktest:
    def _engine(self, tmp_path, monkeypatch):
        from finhack.trader.backtest.engine.backtest_engine import BacktestEngine
        eng = BacktestEngine.__new__(BacktestEngine)
        eng.context = {'settings': {'market': 'cn_stock', 'freq': '1d', 'data_source': 'file'}}
        eng.data_center = SimpleNamespace(market_data_dir=str(tmp_path / 'data' / 'market'))
        return eng

    def test_missing_market_dir_is_fatal(self, tmp_path, monkeypatch):
        eng = self._engine(tmp_path, monkeypatch)
        fatal = eng._precheck_data('cn_stock', '1d', [A], '2024-01-02', '2024-06-28', [])
        assert fatal and '没有任何行情文件' in fatal and 'finhack collector run --vendor=akshare' in fatal

    def test_empty_market_dir_is_fatal(self, tmp_path, monkeypatch):
        (tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024').mkdir(parents=True)
        eng = self._engine(tmp_path, monkeypatch)
        assert eng._precheck_data('cn_stock', '1d', [A], '2024-01-02', '2024-06-28', [])

    def test_year_parquet_layout_is_not_fatal(self, tmp_path, monkeypatch):
        d = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d'
        d.mkdir(parents=True)
        pd.DataFrame({'time': ['2024-01-02'], 'code': [A], 'close': [1.0]}).to_parquet(d / '2024.parquet')
        eng = self._engine(tmp_path, monkeypatch)
        assert not eng._precheck_data('cn_stock', '1d', [A], '2024-01-02', '2024-06-28', [])

    def test_timebased_layout_is_not_fatal(self, tmp_path, monkeypatch):
        (tmp_path / 'data' / 'market' / 'kline' / 'timebased' / 'cn_stock' / '1d' / '2024').mkdir(parents=True)
        eng = self._engine(tmp_path, monkeypatch)
        assert not eng._precheck_data('cn_stock', '1d', [A], '2024-01-02', '2024-06-28', [])

    def test_non_file_source_skips_zero_data_check(self, tmp_path, monkeypatch):
        eng = self._engine(tmp_path, monkeypatch)
        eng.context['settings']['data_source'] = 'mysql'
        assert not eng._precheck_data('cn_stock', '1d', [A], '2024-01-02', '2024-06-28', [])

    def test_user_facing_error_contract(self):
        from finhack.library.user_error import UserFacingError
        from finhack.trader.backtest.engine.backtest_engine import NoMarketDataError
        assert issubclass(NoMarketDataError, UserFacingError) and UserFacingError.exit_code == 4


@pytest.fixture(scope='module')
def empty_project(tmp_path_factory):
    p = tmp_path_factory.mktemp('oob') / 'proj'
    env = dict(os.environ)
    env.pop('FINHACK_CONFIG_DIR', None)      # pytest 进程里被 conftest 强制成空临时目录（m11 硬闸）；子进程 CLI 要读项目自己的配置
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    r = subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack', 'project', 'create', '-p', str(p)],
                       cwd=str(tmp_path_factory.mktemp('oob')), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                       text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-600:]
    return p


def _cli(argv, cwd):
    env = dict(os.environ)
    env.pop('FINHACK_CONFIG_DIR', None)      # pytest 进程里被 conftest 强制成空临时目录（m11 硬闸）；子进程 CLI 要读项目自己的配置
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=180)


class TestZeroDataEndToEnd:
    def test_factor_init_without_kline_is_three_lines(self, empty_project):
        r = _cli(['factor', 'init', 'market=cn_stock'], empty_project)
        assert r.returncode == 3
        out = r.stdout + r.stderr
        assert 'factor init 没有开始' in out and 'finhack collector run --vendor=akshare' in out
        assert out.count('\n') < 40 and '读取' not in out            # 修前：24 万行

    def test_backtest_without_kline_exits_4(self, empty_project):
        r = _cli(['trader', 'run', '--vendor=backtest', 'start_time=2024-01-02', 'end_time=2024-06-28'], empty_project)
        assert r.returncode == 4 and 'Traceback' not in r.stderr      # 修前：rc 0 + 「回测完成」
        assert '没有任何行情文件' in r.stderr and 'finhack collector run' in r.stderr

    def test_paper_without_kline_exits_4(self, empty_project):
        r = _cli(['trader', 'run', '--vendor=unitrader', 'channel=paper', 'market=cn_stock', 'strategy=ma_cross',
                  'start_time=2025-09-01', 'end_time=2025-12-31'], empty_project)
        assert r.returncode == 4 and 'Traceback' not in r.stderr      # 修前：RuntimeError 的 traceback
        assert '没有任何行情' in r.stderr and 'finhack kline cache' in r.stderr


# --------------------------------------------------------------------------- OOB-5：MySQL 库不存在
def _mysql_reachable():
    try:
        with socket.create_connection(('127.0.0.1', 3307), timeout=1.0):
            return True
    except OSError:
        return False


class TestMysqlDatabaseAutoCreate:
    def test_missing_database_is_created(self, tmp_path, monkeypatch):
        if os.environ.get('FINHACK_TEST_MYSQL') == '0' or not _mysql_reachable():
            pytest.skip('本机 127.0.0.1:3307 没有测试 MySQL（在仓库根目录运行 bash script/docker.sh 可建）')
        import pymysql
        from finhack.library.db import DB
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        dbname = f'fhv19_t_{os.getpid()}'
        cfg = tmp_path / 'config'
        cfg.mkdir()
        (cfg / 'db.conf').write_text(
            '[finhack]\ntype=mysql\nhost=127.0.0.1\nport=3307\nuser=root\npassword=finhack\n'
            f'db={dbname}\ncharset=utf8mb4\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()
        root = pymysql.connect(host='127.0.0.1', port=3307, user='root', password='finhack', autocommit=True)
        try:
            with root.cursor() as c:
                c.execute(f'DROP DATABASE IF EXISTS {dbname}')
            from finhack.library.schema import _ensure_mysql_database, ensure_structure_tables
            lines = []
            assert _ensure_mysql_database('finhack', log=lines.append) == ''
            assert any('自动创建' in x for x in lines)
            res = ensure_structure_tables('finhack', log=lines.append)
            with root.cursor() as c:
                c.execute(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{dbname}'")
                n = c.fetchone()[0]
            assert n > 0 and 'error' not in res, (res, n)              # 库建好了，表也补齐了
        finally:
            with root.cursor() as c:
                c.execute(f'DROP DATABASE IF EXISTS {dbname}')
            root.close()

    def test_existing_database_is_left_alone(self, tmp_path, monkeypatch):
        if os.environ.get('FINHACK_TEST_MYSQL') == '0' or not _mysql_reachable():
            pytest.skip('本机 127.0.0.1:3307 没有测试 MySQL')
        from finhack.library.schema import _ensure_mysql_database
        dbname = f'fhv19_keep_{os.getpid()}'
        cfg = tmp_path / 'config'
        cfg.mkdir()
        (cfg / 'db.conf').write_text(
            '[finhack]\ntype=mysql\nhost=127.0.0.1\nport=3307\nuser=root\npassword=finhack\n'
            f'db={dbname}\ncharset=utf8mb4\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        import pymysql
        root = pymysql.connect(host='127.0.0.1', port=3307, user='root', password='finhack', autocommit=True)
        try:
            with root.cursor() as c:
                c.execute(f'CREATE DATABASE IF NOT EXISTS {dbname}')
                c.execute(f'CREATE TABLE IF NOT EXISTS {dbname}.marker (id INT)')
            lines = []
            assert _ensure_mysql_database('finhack', log=lines.append) == ''
            assert lines == []                                          # 库已经在：什么都没做、没打日志
            with root.cursor() as c:
                c.execute(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{dbname}' AND table_name='marker'")
                assert c.fetchone()[0] == 1                             # 原有表没被动
        finally:
            with root.cursor() as c:
                c.execute(f'DROP DATABASE IF EXISTS {dbname}')
            root.close()
