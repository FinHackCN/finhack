# -*- coding: utf-8 -*-
"""整表替换失败不再「假成功」，并上浮到采集命令的退出码（B175，2026-12-16）。

修之前（三个适配器都一样）：replace_table 里每一步的 exec_sql 失败都会被 dbMonitor 咽掉——只记一条
ERROR、返回 None，而 replace_table 不看返回值，照样打「成功将临时表重命名为 …」并返回 True。
最坏的一种（MySQL）：原表已经改成 _old、临时表没改过来，接着把 _old 删掉、return True——旧数据没了、
新数据卡在临时表、日志写着成功。DB.replace_table 失败时返回的是临时表名，采集器拿它去建索引、
日志写「成功保存到表 …_tmp」，正式表还是旧数据；finhack collector run 以 0 退出。

修之后：适配器逐步看结果（失败不再报成功）；MySQL 两个名字在一条 RENAME 里一起改（要么都成、要么都不动），
上次在中间断掉留下的 _old 先改回来；DB.replace_table 按事实判定（目标表在、临时表已不在），失败登记到
pop_replace_failures() 并返回空串；采集器 14 处替换统一走 tsSHelper.replaceTable；TushareCollector.run()
结束时汇总替换失败 → stderr 一段话 + 退出码 3。

SQLite / DuckDB 用临时文件库实跑；MySQL 那组在本机 127.0.0.1:3307 有测试容器才跑（否则 skip）。"""
import ast
import os
import socket
from types import SimpleNamespace

import pandas as pd
import pytest

from finhack.library.db import DB
from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
import finhack.library.log as Log

OLD = pd.DataFrame({'ts_code': ['a', 'a'], 'trade_date': ['20240101', '20240102'], 'close': [1.0, 1.1]})
NEW = pd.DataFrame({'ts_code': ['a', 'a'], 'trade_date': ['20250102', '20250103'], 'close': [2.0, 2.1]})


def _put(df, table):
    DB.safe_to_sql(df, table, 'tushare', index=False, if_exists='replace')


def _dates(table):
    rows = DB.select_to_list(f"SELECT trade_date FROM {table} ORDER BY trade_date", 'tushare')
    return sorted(str(r['trade_date']) for r in rows)


def _adapter():
    return DbAdapterFactory.get_adapter('tushare')


def _flaky(monkeypatch, needle, kind):
    """让适配器的 exec_sql 遇到含 needle 的 kind 类语句时「像被 dbMonitor 咽掉一样」只记日志、返回 None。"""
    ad = _adapter()
    orig = ad.exec_sql
    seen = []

    def wrapper(sql, *a, **k):
        seen.append(sql)
        if needle in sql and sql.strip().upper().startswith(kind):
            Log.logger.error(f"[测试] 模拟执行失败：{sql}")
            return None
        return orig(sql, *a, **k)

    monkeypatch.setattr(ad, 'exec_sql', wrapper)
    return seen


@pytest.fixture(params=['sqlite', 'duckdb'])
def store(request, tmp_path, monkeypatch):
    if request.param == 'duckdb':
        pytest.importorskip('duckdb', reason='DuckDB 是可选的采集库后端；未装则跳过')
    cfg = tmp_path / 'config'
    cfg.mkdir()
    path = tmp_path / f't.{request.param}'
    (cfg / 'db.conf').write_text(f'[tushare]\ntype={request.param}\ndb=tushare\npath={path}\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    DB.pop_replace_failures() if hasattr(DB, 'pop_replace_failures') else None
    yield request.param
    for name in list(DbAdapterFactory._adapters):
        ad = DbAdapterFactory._adapters.pop(name)
        try:
            ad.close()
        except Exception:
            pass
    DB._adapters.clear()


class TestAdapterDoesNotClaimSuccess:
    def test_success_path(self, store):
        _put(OLD, 'px')
        _put(NEW, 'px_tmp')
        assert DB.replace_table('px', 'px_tmp', 'tushare') == 'px'
        assert _dates('px') == ['20250102', '20250103']
        assert not DB.table_exists('px_tmp', 'tushare')
        assert not DB.table_exists('px_old', 'tushare')
        assert DB.pop_replace_failures() == []

    def test_failed_rename_of_tmp_is_not_success_and_keeps_old_rows(self, store, monkeypatch):
        """临时表改名那一步失败：原来照样 return True。SQLite 要把原表从备份改回来；DuckDB 没有备份机制，
        原表已删，但临时表必须原样保留（新数据不能丢），且这次替换必须算失败。"""
        _put(OLD, 'px')
        _put(NEW, 'px_tmp')
        _flaky(monkeypatch, 'px_tmp', 'ALTER')
        res = DB.replace_table('px', 'px_tmp', 'tushare')
        assert res == '', res                                     # 失败返回空串（原来返回 'px'）
        if store == 'sqlite':
            assert _dates('px') == ['20240101', '20240102']       # 旧数据原样在
            assert not DB.table_exists('px_old', 'tushare')
        else:
            assert _dates('px_tmp') == ['20250102', '20250103']   # 新数据没丢
        fails = DB.pop_replace_failures()
        assert len(fails) == 1 and fails[0]['table'] == 'px' and fails[0]['connection'] == 'tushare'

    def test_failed_drop_of_target_stops_there(self, store, monkeypatch):
        """SQLite 的「原表改名备份」/ DuckDB 的「删原表」没成功就不能往下走。"""
        _put(OLD, 'px')
        _put(NEW, 'px_tmp')
        # SQLite 拦「ALTER TABLE px RENAME TO px_old」，DuckDB 拦「DROP TABLE IF EXISTS px」（都不碰 px_tmp）
        _flaky(monkeypatch, 'px ' if store == 'sqlite' else 'IF EXISTS px', 'ALTER' if store == 'sqlite' else 'DROP')
        res = DB.replace_table('px', 'px_tmp', 'tushare')
        assert res == ''
        assert _dates('px') == ['20240101', '20240102']           # 原表没动
        assert _dates('px_tmp') == ['20250102', '20250103']       # 临时表没动
        assert [f['table'] for f in DB.pop_replace_failures()] == ['px']

    def test_missing_tmp_table_is_a_failure(self, store):
        _put(OLD, 'px')
        assert DB.replace_table('px', 'px_tmp', 'tushare') == ''
        assert _dates('px') == ['20240101', '20240102']
        assert [f['table'] for f in DB.pop_replace_failures()] == ['px']


class TestSqliteLeftoverBackup:
    @pytest.fixture
    def sqlite(self, store):
        if store != 'sqlite':
            pytest.skip('只在 SQLite 上')
        return store

    def test_interrupted_replace_is_healed(self, sqlite, logs):
        """上次在两条改名之间断掉：目标表没了、原数据在 _old 里。先改回来，再正常替换。"""
        _put(pd.DataFrame({'ts_code': ['a'], 'trade_date': ['20230101'], 'close': [0.5]}), 'px_old')
        _put(NEW, 'px_tmp')
        assert DB.replace_table('px', 'px_tmp', 'tushare') == 'px'
        assert _dates('px') == ['20250102', '20250103']
        assert not DB.table_exists('px_old', 'tushare')
        assert any('已把 px_old 改回 px' in m for _lvl, m in logs)

    def test_stale_backup_next_to_target_does_not_block(self, sqlite):
        """目标表在、还留着一张过期的 _old：原来改名备份这一步因重名失败，最后带着旧数据报成功。"""
        _put(OLD, 'px')
        _put(pd.DataFrame({'ts_code': ['a'], 'trade_date': ['20230101'], 'close': [0.5]}), 'px_old')
        _put(NEW, 'px_tmp')
        assert DB.replace_table('px', 'px_tmp', 'tushare') == 'px'
        assert _dates('px') == ['20250102', '20250103']
        assert not DB.table_exists('px_old', 'tushare') and not DB.table_exists('px_tmp', 'tushare')
        assert DB.pop_replace_failures() == []


@pytest.fixture
def logs():
    msgs = []
    hid = Log.logger.add(lambda m: msgs.append((m.record['level'].name, m.record['message'])), level='DEBUG')
    yield msgs
    Log.logger.remove(hid)


# --------------------------------------------------------------------------- 真 MySQL（3307 测试容器）
def _mysql_reachable():
    try:
        with socket.create_connection(('127.0.0.1', 3307), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.fixture
def mysql(tmp_path, monkeypatch):
    if os.environ.get('FINHACK_TEST_MYSQL') == '0' or not _mysql_reachable():
        pytest.skip('本机 127.0.0.1:3307 没有测试 MySQL（在仓库根目录运行 bash script/docker.sh 可建）')
    import pymysql
    dbname = f'fhv20_t_{os.getpid()}'
    cfg = tmp_path / 'config'
    cfg.mkdir()
    (cfg / 'db.conf').write_text(
        '[tushare]\ntype=mysql\nhost=127.0.0.1\nport=3307\nuser=root\npassword=finhack\n'
        f'db={dbname}\ncharset=utf8mb4\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    root = pymysql.connect(host='127.0.0.1', port=3307, user='root', password='finhack', autocommit=True)
    with root.cursor() as c:
        c.execute(f'CREATE DATABASE {dbname}')
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    yield dbname
    for name in list(DbAdapterFactory._adapters):
        ad = DbAdapterFactory._adapters.pop(name)
        try:
            ad.close()
        except Exception:
            pass
    DB._adapters.clear()
    with root.cursor() as c:
        c.execute(f'DROP DATABASE IF EXISTS {dbname}')
    root.close()


class TestMysqlReal:
    def test_both_names_renamed_in_one_statement(self, mysql, monkeypatch):
        _put(OLD, 'px')
        _put(NEW, 'px_tmp')
        seen = _flaky(monkeypatch, '\x00never', 'NOTHING')        # 只记录、不拦截
        assert DB.replace_table('px', 'px_tmp', 'tushare') == 'px'
        assert _dates('px') == ['20250102', '20250103']
        assert any('RENAME TABLE px TO px_old, px_tmp TO px' in s for s in seen), seen
        assert not DB.table_exists('px_old', 'tushare')
        assert DB.pop_replace_failures() == []

    def test_failed_rename_keeps_old_rows(self, mysql, monkeypatch):
        """修之前：原表已改成 _old、临时表没改过来 → 把 _old 删掉并报成功（旧数据没了）。"""
        _put(OLD, 'px')
        _put(NEW, 'px_tmp')
        _flaky(monkeypatch, 'px_tmp', 'RENAME')
        assert DB.replace_table('px', 'px_tmp', 'tushare') == ''
        assert _dates('px') == ['20240101', '20240102']
        assert _dates('px_tmp') == ['20250102', '20250103']
        assert not DB.table_exists('px_old', 'tushare')
        assert [f['table'] for f in DB.pop_replace_failures()] == ['px']

    def test_interrupted_replace_is_healed(self, mysql, logs):
        _put(pd.DataFrame({'ts_code': ['a'], 'trade_date': ['20230101'], 'close': [0.5]}), 'px_old')
        _put(NEW, 'px_tmp')
        assert DB.replace_table('px', 'px_tmp', 'tushare') == 'px'
        assert _dates('px') == ['20250102', '20250103']
        assert not DB.table_exists('px_old', 'tushare')
        assert any('已把 px_old 改回 px' in m for _lvl, m in logs)

    def test_stale_backup_next_to_target_does_not_block(self, mysql):
        """修之前：RENAME px TO px_old 因重名失败 → 临时表也改不过来 → 带着 px_old 被删、旧数据还在的 px 报成功。"""
        _put(OLD, 'px')
        _put(pd.DataFrame({'ts_code': ['a'], 'trade_date': ['20230101'], 'close': [0.5]}), 'px_old')
        _put(NEW, 'px_tmp')
        assert DB.replace_table('px', 'px_tmp', 'tushare') == 'px'
        assert _dates('px') == ['20250102', '20250103']
        assert not DB.table_exists('px_old', 'tushare')
        assert DB.pop_replace_failures() == []


# --------------------------------------------------------------------------- DB 层：按事实判定 + 登记
class _FakeAdapter:
    def __init__(self, result=None, exc=None, exists=()):
        self.result, self.exc, self.exists, self.calls = result, exc, set(exists), []

    def replace_table(self, target, source):
        self.calls.append((target, source))
        if self.exc:
            raise self.exc
        return self.result

    def table_exists(self, name):
        return name in self.exists


@pytest.fixture
def fake_adapter(monkeypatch):
    def install(result=None, exc=None, exists=()):
        ad = _FakeAdapter(result, exc, exists)
        monkeypatch.setattr(DbAdapterFactory, 'get_adapter', staticmethod(lambda name: ad))
        return ad
    return install


class TestDbLevelChecks:
    def test_success(self, fake_adapter):
        fake_adapter((True, 'px'), exists={'px'})
        assert DB.replace_table('px', 'px_tmp', 'x') == 'px'
        assert DB.pop_replace_failures() == []

    def test_adapter_says_success_but_tmp_still_there(self, fake_adapter):
        fake_adapter((True, 'px'), exists={'px', 'px_tmp'})
        assert DB.replace_table('px', 'px_tmp', 'x') == ''
        fails = DB.pop_replace_failures()
        assert len(fails) == 1 and fails[0]['table'] == 'px' and fails[0]['connection'] == 'x'
        assert '临时表已消失=False' in fails[0]['reason']

    def test_adapter_returns_tmp_name(self, fake_adapter):
        fake_adapter((False, 'px_tmp'), exists={'px_tmp'})
        assert DB.replace_table('px', 'px_tmp', 'x') == ''
        assert DB.pop_replace_failures()[0]['in_use'] == 'px_tmp'

    def test_adapter_raises(self, fake_adapter):
        fake_adapter(exc=RuntimeError('boom'))
        assert DB.replace_table('px', 'px_tmp', 'x') == ''
        assert 'RuntimeError' in DB.pop_replace_failures()[0]['reason']

    def test_pop_clears(self, fake_adapter):
        fake_adapter((False, ''), exists=set())
        assert DB.replace_table('px', 'px_tmp', 'x') == ''
        assert len(DB.pop_replace_failures()) == 1
        assert DB.pop_replace_failures() == []

    def test_write_lock_timeout_is_a_failure(self, fake_adapter, monkeypatch):
        class _StuckLock:                                   # 假锁：拿不到（不去真等 5 分钟）
            def acquire(self, timeout=None):
                return False

            def release(self):
                pass

        monkeypatch.setattr(DB, '_write_lock', _StuckLock())
        assert DB.replace_table('px', 'px_tmp', 'x') == ''
        assert '写入锁超时' in DB.pop_replace_failures()[0]['reason']


# --------------------------------------------------------------------------- 采集器：统一入口 / 汇总 / 退出码
class TestCollectorHelper:
    def test_replace_table_returns_false_and_skips_index(self, fake_adapter, monkeypatch):
        from finhack.collector.tushare.helper import tsSHelper
        calls = []
        monkeypatch.setattr(tsSHelper, 'setIndex', lambda table, db='default': calls.append(table))
        fake_adapter((False, 'px_tmp'), exists={'px_tmp'})
        assert tsSHelper.replaceTable('px', 'tushare') is False
        assert calls == []                                          # 原来给临时表建索引

    def test_replace_table_success_builds_index_on_target(self, fake_adapter, monkeypatch):
        from finhack.collector.tushare.helper import tsSHelper
        calls = []
        monkeypatch.setattr(tsSHelper, 'setIndex', lambda table, db='default': calls.append(table))
        fake_adapter((True, 'px'), exists={'px'})
        assert tsSHelper.replaceTable('px', 'tushare') is True
        assert calls == ['px']


_STEPS = ['getAStockPrice', 'getAStockFinance', 'getAStockMarket', 'getAStockIndex', 'getAStockOther', 'getFund',
          'getEcono', 'getOther', 'getFutures', 'getUStock', 'getHStock', 'getCB', 'getFX']


def _stubbed_collector(monkeypatch):
    import finhack.collector.tushare.tushare_collector as tc
    c = tc.TushareCollector(SimpleNamespace())
    monkeypatch.setattr(tc.Config, 'get_config', staticmethod(lambda name: {'token': 't', 'db': 'tushare'}))
    monkeypatch.setattr(tc, 'ts', SimpleNamespace(set_token=lambda t: None, pro_api=lambda: object()))
    monkeypatch.setattr(c, 'ensure_db_directory', lambda db: True)
    monkeypatch.setattr(c, '_token_problem', lambda: '')
    monkeypatch.setattr(c, 'check_dependency', lambda t: True)
    monkeypatch.setattr(c, 'getAStockBasic', lambda: True)
    for name in _STEPS:
        monkeypatch.setattr(c, name, lambda: True)
    monkeypatch.setattr(c, '_run_threads', lambda: [])
    return c


class TestCollectorRun:
    def test_message_lists_tables_and_how_to_rerun(self):
        from finhack.collector.tushare.tushare_collector import TushareCollector
        msg = TushareCollector.replace_failure_message([
            {'table': 'astock_trade_cal'}, {'table': 'fund_basic'}, {'table': 'astock_trade_cal'}])
        assert 'astock_trade_cal, fund_basic' in msg and '有 2 张表' in msg and 'collector run --vendor=tushare' in msg
        assert TushareCollector.replace_failure_message([]) == ''

    def test_replace_failure_fails_the_run_with_exit_code_3(self, monkeypatch, capsys):
        from finhack.collector.tushare.tushare_collector import TushareCollector
        from finhack.core.loader.collector_loader import CollectorLoader
        DB.pop_replace_failures()
        c = _stubbed_collector(monkeypatch)
        DB._replace_failures.append({'connection': 'tushare', 'table': 'astock_trade_cal', 'source': 'astock_trade_cal_tmp',
                                     'in_use': 'astock_trade_cal', 'reason': '模拟：改名失败'})
        assert c.run() is False                                     # 原来 True → 退出码 0
        err = capsys.readouterr().err
        assert 'astock_trade_cal' in err and '没有更新' in err and '_tmp' in err
        assert CollectorLoader.exit_code(False, c) == 3
        assert DB.pop_replace_failures() == []                      # 取走了，不会带到下一次

    def test_clean_run_is_still_success(self, monkeypatch, capsys):
        from finhack.core.loader.collector_loader import CollectorLoader
        DB.pop_replace_failures()
        c = _stubbed_collector(monkeypatch)
        assert c.run() is True
        assert CollectorLoader.exit_code(True, c) == 0
        assert '没有更新' not in capsys.readouterr().err


def _calls_named(root, name):
    found = []
    for dp, _dn, fns in os.walk(os.path.dirname(root)):     # root 传的是 finhack.collector.__file__
        for fn in fns:
            if not fn.endswith('.py'):
                continue
            p = os.path.join(dp, fn)
            with open(p, encoding='utf-8') as f:
                tree = ast.parse(f.read())
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == name:
                    found.append((os.path.relpath(p, os.path.dirname(root)), ast.unparse(node.func.value)))
    return found


class TestNoDirectCallsLeft:
    def test_collectors_only_replace_through_the_helper(self):
        import finhack.collector as pkg
        direct = [(p, who) for p, who in _calls_named(pkg.__file__, 'replace_table') if who == 'DB']
        # 只剩统一入口那一处（tushare/helper_db.py 是从没被 import 过的旧版辅助类，带着同样的问题，已删除）
        assert sorted(p.replace(os.sep, '/') for p, _w in direct) == ['tushare/helper.py'], direct

    def test_fourteen_call_sites_use_replace_table_helper(self):
        import finhack.collector as pkg
        sites = [p for p, who in _calls_named(pkg.__file__, 'replaceTable') if who == 'tsSHelper']
        # 【2026-12-22 净室走查】14 → 15：85be508（tushare 采集器核查）在 astockindex.py 里新增了一处经统一入口的整表替换调用
        # （index_basic 按分类分批 replaceWithData），是走 helper 的正确写法；计数断言只在该提交后一直红着没人更新。
        assert len(sites) == 15, sites
