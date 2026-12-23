# -*- coding: utf-8 -*-
"""指标变更预检对赌（2026-12-23）：checkIndicatorsChange 写进库的因子必须出现在返回清单里——用真库实跑，不打桩。

背景：12-22 修 B9（/api/indicator_precheck 恒「预检不可用」）时，`_db_exec` 写成 `return DB.exec(...)`，而 DB.exec 按设计
恒返回 None（成功 / 出错 / 锁超时在返回值上分不出来）。于是只要这次调用发生过写入，函数就当成「写失败」直接返回空清单：
变了 / 新增的指标写进了 factors_list 却一个都不报，还打印一句不实的「框架库不可用，变动记录没有写入」
（生产实测：写 23 行、接口回 []）。当时的对赌用返回 1 的假 DB 桩，桩的返回值契约与真库不一致，所以没拦住——
这里的每条用例都连真库（MySQL 测试容器 / SQLite 文件），不替换 DB。

契约（dashboard 指标管理页保存前调用的就是这个）：
  1. 空库首调：写进 factors_list 的因子 = 返回的「新增」清单（一个都不能少），并且不打印「不可用 / 没有写入」。
  2. 没改动再调：返回「未复核」清单（check_type=0 的非 alpha 因子），与首调相同。
  3. 全部标成已复核后再调：没有变动 → 空清单。
  4. 新增一个指标函数 → 只报它；把它标成已复核后改函数体 → 走 update，只报它，check_type 回到 0。
  5. DB.exec_ok：成功 True、出错 False、不抛；DB.exec 仍恒返回 None（既有调用方不受影响）。
"""
import configparser
import json
import os
import re
import sqlite3
import subprocess
import sys
import textwrap

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEST_DB = 'finhack_precheck_test'
NEW_FACTOR = 'ZZPROBE_0'                                  # 只可能来自本测试放进项目的指标文件
NEW_FILE_REL = os.path.join('indicators', 'cn_stock', 'x1d', 'zz_precheck_probe.py')
BODY_V1 = "    df['%s'] = df['close']\n" % NEW_FACTOR
BODY_V2 = "    df['%s'] = df['close'] * 1.0\n" % NEW_FACTOR          # 改函数体 → md5 变


def _indicator_file(body):
    return '# -*- coding: utf-8 -*-\ndef zz_precheck_probe(df, p):\n' + body + '    return df\n'


def _cli_env(proj):
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '') + os.pathsep + str(proj / 'data' / 'cache')   # runtime 包在项目里
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    env.pop('FINHACK_TEST_MYSQL', None)
    env.pop('FINHACK_CONFIG_DIR', None)
    return env


def _finhack(argv, cwd, proj):
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=_cli_env(proj),
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, errors='replace', timeout=300)


def _precheck(proj):
    """在项目目录里起子进程真调 checkIndicatorsChange（连真库），取回返回清单与全部输出。"""
    code = textwrap.dedent('''
        import json
        from finhack.factor.default import preCheck
        print('RESULT ' + json.dumps(preCheck.preCheck.checkIndicatorsChange()))
    ''')
    r = subprocess.run([sys.executable, '-c', code], cwd=str(proj), env=_cli_env(proj),
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, errors='replace', timeout=900)
    assert r.returncode == 0, r.stderr[-1500:]
    out = r.stdout + r.stderr                     # 框架把 stdout 重定向到日志（stderr），两边合起来看
    m = re.search(r'^RESULT (.*)$', out, flags=re.M)
    assert m, out[-1500:]
    return json.loads(m.group(1)), out


@pytest.fixture(scope='module')
def proj(tmp_path_factory):
    p = tmp_path_factory.mktemp('precheck') / 'proj'
    r = _finhack(['project', 'create', '-p', str(p)], tmp_path_factory.mktemp('precheck_b'), p)
    assert r.returncode == 0, r.stderr[-800:]
    r = _finhack(['factor', 'list'], p, p)                        # runtime 包（data/cache/runtime）是命令启动时生成的：先跑一条最便宜的
    assert r.returncode == 0, r.stderr[-800:]
    return p


def _db_section(proj):
    cp = configparser.ConfigParser(strict=False)
    cp.read(str(proj / 'data' / 'config' / 'db.conf'), encoding='utf-8')
    return cp['finhack']


def _use_db(proj, section_text):
    """把项目 db.conf 的 [finhack] 段换成给定内容；返回还原函数。"""
    conf = proj / 'data' / 'config' / 'db.conf'
    original = conf.read_text(encoding='utf-8')
    conf.write_text(re.sub(r'\[finhack\][^\[]*', lambda m: section_text, original, flags=re.S), encoding='utf-8')
    return lambda: conf.write_text(original, encoding='utf-8')


@pytest.fixture
def mysql_db(proj):
    """独立的测试库 finhack_precheck_test（127.0.0.1:3307 测试容器，conftest 的硬闸对这里的连接生效）；用完删库。"""
    s = _db_section(proj)
    if os.environ.get('FINHACK_TEST_MYSQL') == '0':
        pytest.skip('FINHACK_TEST_MYSQL=0：真 MySQL 测试本轮跳过')
    import pymysql
    cfg = dict(host=s['host'], port=int(s.get('port', '3306')), user=s['user'], password=s['password'])
    try:
        admin = pymysql.connect(autocommit=True, connect_timeout=5, **cfg)
    except Exception as e:  # noqa: BLE001
        pytest.skip('3307 测试 MySQL 连不上：%s' % type(e).__name__)
    with admin.cursor() as c:
        c.execute('drop database if exists `%s`' % TEST_DB)
        c.execute('create database `%s` default character set utf8mb4' % TEST_DB)
    section = '\n'.join(['[finhack]'] + ['%s=%s' % (k, s.get(k, '')) for k in ('type', 'host', 'port', 'user', 'password', 'charset')]
                        + ['db=' + TEST_DB, '', ''])
    restore = _use_db(proj, section)
    try:
        yield 'mysql', cfg
    finally:
        restore()
        with admin.cursor() as c:
            c.execute('drop database if exists `%s`' % TEST_DB)
        admin.close()


@pytest.fixture
def sqlite_db(proj):
    """模板默认是 MySQL；用户把 [finhack] 改成 sqlite（安装.md 的方式三）时预检同样要能用。"""
    path = proj / 'data' / 'db' / 'finhack_precheck.sqlite'
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        os.remove(path)
    restore = _use_db(proj, '[finhack]\ntype=sqlite\ndb=finhack\npath=data/db/finhack_precheck.sqlite\ncharset=utf8mb4\n\n')
    try:
        yield 'sqlite', dict(path=str(path))
    finally:
        restore()


def _rows(kind, cfg, sql='select factor_name, check_type from factors_list order by factor_name'):
    if kind == 'mysql':
        import pymysql
        con = pymysql.connect(database=TEST_DB, **cfg)
        try:
            with con.cursor() as c:
                c.execute(sql)
                return [tuple(str(x) for x in r) for r in c.fetchall()]
        finally:
            con.close()
    con = sqlite3.connect(cfg['path'])
    try:
        return [tuple(str(x) for x in r) for r in con.execute(sql).fetchall()]
    finally:
        con.close()


def _exec(kind, cfg, sql):
    if kind == 'mysql':
        import pymysql
        con = pymysql.connect(database=TEST_DB, autocommit=True, **cfg)
        try:
            with con.cursor() as c:
                c.execute(sql)
        finally:
            con.close()
        return
    con = sqlite3.connect(cfg['path'])
    con.execute(sql)
    con.commit()
    con.close()


def _add_probe_indicator(proj, body):
    path = proj / NEW_FILE_REL
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(_indicator_file(body), encoding='utf-8')


@pytest.mark.parametrize('db_fixture', ['mysql_db', 'sqlite_db'])
def test_precheck_reports_what_it_writes(request, proj, db_fixture):
    kind, cfg = request.getfixturevalue(db_fixture)
    if os.path.exists(proj / NEW_FILE_REL):
        os.remove(proj / NEW_FILE_REL)
    # 1 空库首调：写进库的 = 报出来的
    r1, out1 = _precheck(proj)
    rows = _rows(kind, cfg)
    assert len(rows) >= 50, rows[:5]                                   # 模板指标库有几百个指标函数
    assert sorted(r1) == sorted(n for n, _ in rows)                    # 一个都不能少、也不多报
    assert '不可用' not in out1 and '没有写入' not in out1              # 不再打印那句不实的「写失败」
    # 2 没改动再调：返回「未复核」清单 = 同一批
    r2, _ = _precheck(proj)
    assert sorted(set(r2)) == sorted(n for n, t in rows if t == '0')
    # 3 全部标成已复核 → 没有变动就是空清单
    _exec(kind, cfg, 'update factors_list set check_type=11')
    r3, _ = _precheck(proj)
    assert r3 == [], r3[:10]
    # 4a 新增一个指标函数 → 只报它
    _add_probe_indicator(proj, BODY_V1)
    r4, _ = _precheck(proj)
    assert sorted(set(r4)) == [NEW_FACTOR], r4[:10]
    assert (NEW_FACTOR, '0') in _rows(kind, cfg)
    # 4b 标成已复核后改函数体 → 走 update，只报它，check_type 回到 0
    _exec(kind, cfg, "update factors_list set check_type=11 where factor_name='%s'" % NEW_FACTOR)
    assert _precheck(proj)[0] == []
    _add_probe_indicator(proj, BODY_V2)
    r6, _ = _precheck(proj)
    assert sorted(set(r6)) == [NEW_FACTOR], r6[:10]
    assert (NEW_FACTOR, '0') in _rows(kind, cfg)
    os.remove(proj / NEW_FILE_REL)


class TestDbExecOk:
    @pytest.fixture
    def sq(self, tmp_path, monkeypatch):
        from finhack.library.db import DB
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        cfg = tmp_path / 'config'
        cfg.mkdir()
        path = tmp_path / 't.sqlite'
        (cfg / 'db.conf').write_text('[sq]\ntype=sqlite\ndb=tushare\npath=%s\n' % path, encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()
        yield 'sq'
        for name in list(DbAdapterFactory._adapters):
            DbAdapterFactory._adapters.pop(name)
        DB._adapters.clear()

    def test_success_true_failure_false_never_raises(self, sq, caplog):
        from finhack.library.db import DB
        assert DB.exec_ok('create table t(a int)', sq) is True
        assert DB.exec_ok('insert into t values (1)', sq) is True
        assert DB.exec_ok('insert into nosuch values (1)', sq) is False       # 出错：记日志、不抛
        assert DB.exec_ok('select * from t', sq) in (True, False)              # 查询语句不是它的用途：只要不抛
        assert DB.select_to_list('select a from t order by a', sq) == [{'a': 1}]

    def test_exec_keeps_returning_none_and_still_writes(self, sq):
        from finhack.library.db import DB
        assert DB.exec('create table t(a int)', sq) is None
        assert DB.exec('insert into t values (7)', sq) is None                 # 既有调用方：照旧不看成败
        assert DB.exec('insert into nosuch values (7)', sq) is None            # 出错也照旧：None、不抛
        assert DB.select_to_list('select a from t order by a', sq) == [{'a': 7}]
