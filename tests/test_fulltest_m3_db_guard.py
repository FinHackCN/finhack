# -*- coding: utf-8 -*-
"""fulltest-m3（2026-12-20）数据库硬闸的对赌测试：打印本进程实际解析到的配置目录 / 库配置，并验证硬闸生效。

硬闸在 tests/conftest.py 里装（只许连临时目录 / 本测试树之下的 SQLite、DuckDB，只许连本机 MySQL）。
对照路径用临时目录里「不在允许根内」的路径（OUT 之下）：硬闸没拦住时只会在那里多一个空文件。
MySQL 对照用不可路由地址 10.255.255.1（不是任何真实库）：硬闸没拦住也只是连接超时。
"""
import os
import sqlite3

OUT = '/home/woldy/.helmopc-data/workspace/20261218_0247-5a3a/artifacts/fulltest/20261220-1703-finhack-m3'
OUTSIDE = os.path.join(OUT, 'scratch', 'guard_probe_should_not_exist.sqlite')


def test_probe_print_and_guard(tmp_path):
    print('\nCWD', os.getcwd())
    print('FINHACK_CONFIG_DIR', repr(os.environ.get('FINHACK_CONFIG_DIR')))
    import finhack
    print('FINHACK_PACKAGE', finhack.__file__)
    from finhack.library import config as cfg_mod
    print('CONFIG_DIR_RESOLVED', cfg_mod.config_dir())
    print('DB_CFG_TUSHARE', cfg_mod.Config.get_config('db', 'tushare'))
    print('DB_CFG_DEFAULT', cfg_mod.Config.get_config('db', 'default'))
    print('SQLITE3_CONNECT_IS_GUARD', sqlite3.connect.__name__, sqlite3.dbapi2.connect.__name__)

    from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
    try:
        DbAdapterFactory.get_adapter('tushare')
        raise AssertionError('没有 db 配置时工厂不应给出适配器')
    except ValueError as e:
        print('FACTORY_WITHOUT_CFG', 'ValueError', str(e)[:120])

    import pandas as pd
    calls = (
        ('sqlite3', lambda: sqlite3.connect(OUTSIDE)),
        ('sqlite3.dbapi2', lambda: sqlite3.dbapi2.connect(OUTSIDE)),
        ('sqlalchemy', lambda: __import__('sqlalchemy').create_engine('sqlite:///' + OUTSIDE).connect()),
        ('pandas.to_sql', lambda: pd.DataFrame({'a': [1]}).to_sql('t', 'sqlite:///' + OUTSIDE)),
        ('duckdb', lambda: __import__('duckdb').connect(OUTSIDE + '.duckdb')),
        ('pymysql', lambda: __import__('pymysql').connect(host='10.255.255.1', port=3306, user='x', connect_timeout=1)),
    )
    for kind, call in calls:
        try:
            call()
        except RuntimeError as e:
            assert 'fulltest db guard' in str(e), str(e)
            print('GUARD_BLOCKED', kind, str(e)[:140])
        else:
            raise AssertionError(f'硬闸没有拦下 {kind}')
    assert not os.path.exists(OUTSIDE), '对照文件被建出来了：硬闸没拦住'
    assert not os.path.exists(OUTSIDE + '.duckdb')

    ok = os.path.join(str(tmp_path), 'sub', 'probe_ok.sqlite')
    os.makedirs(os.path.dirname(ok))
    con = sqlite3.connect(ok)
    con.execute('create table if not exists t(a int)')
    con.close()
    print('GUARD_ALLOWS_TMP ok')
