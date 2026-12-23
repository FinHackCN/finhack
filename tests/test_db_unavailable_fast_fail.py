# -*- coding: utf-8 -*-
"""框架库连不上时的快速失败（2026-12-23）：dbMonitor 跳闸。

背景：dbMonitor 挂在三层上（get_connection / adapter.select_to_df / DB.select_to_df 各 5 次指数退避）。库连不上时
一次库调用要重试 5×5×5 遍，一条命令里几十次库调用要跑十几分钟（GitHub runner 上 `trainer run --vendor=sklearn`
跑满 900 秒被杀；用户把端口填错也是这样干等）。这里不打桩重试逻辑本身——用真的 MySQLAdapter 连一个没人听的端口。

契约：
  1. 配置不对（1045 口令错 / 1044 无权 / 1049 库不存在）：第一次失败就跳闸，不重试、不睡眠。
  2. 服务不可达（2003）：get_connection 这一层照旧重试 5 次（容忍库里正在重启），到底后跳闸。
  3. 跳闸后：同一连接上的任何库方法立刻抛 DatabaseUnavailable（退出码 4 的 UserFacingError），函数体不再被执行；
     内层已抛的，外层不再重试、不再改写成空结果。
  4. 消息写清哪个库（host:port/库）、原因、怎么办；不含口令。
  5. 60 秒后放一次新尝试（长驻进程里库恢复后自愈）。
  6. 与连接无关的 SQL 错误行为不变（照旧重试 / 按方法名给空结果，last_db_error() 能查到）。
"""
import time
import types

import pymysql
import pytest

from finhack.library import monitor
from finhack.library.db_adpter.mysql_adapter import MySQLAdapter
from finhack.library.monitor import dbMonitor, _DB_BREAKER, last_db_error
from finhack.library.user_error import DatabaseUnavailable, UserFacingError


@pytest.fixture(autouse=True)
def _clean_breaker(monkeypatch):
    _DB_BREAKER.clear()
    monitor._env_hinted.clear()
    sleeps = []
    monkeypatch.setattr(monitor.time, 'sleep', lambda s: sleeps.append(s))     # 不真睡；记录睡了多久
    yield sleeps
    _DB_BREAKER.clear()


CFG = {'host': '127.0.0.1', 'port': 1, 'user': 'root', 'password': 'top-secret-pw', 'db': 'nope_db', 'charset': 'utf8mb4'}


class _Raising:
    """最小假适配器：只为了造「方法抛 pymysql 连接错误」；config 与真适配器同构（跳闸按它认库）。"""

    def __init__(self, exc):
        self.config = dict(CFG)
        self.exc = exc
        self.calls = 0

    @dbMonitor
    def get_connection(self):
        self.calls += 1
        raise self.exc

    @dbMonitor
    def select_to_df(self, sql):
        self.calls += 1
        self.get_connection()            # 与真适配器同构：外层方法内调被装饰的 get_connection
        raise AssertionError('不应到这里')


def test_wrong_password_trips_immediately_without_retry_or_sleep(_clean_breaker):
    a = _Raising(pymysql.err.OperationalError(1045, "Access denied for user 'root'@'localhost' (using password: YES)"))
    with pytest.raises(DatabaseUnavailable) as ei:
        a.get_connection()
    assert a.calls == 1, '配置问题不该重试'
    assert _clean_breaker == [], '配置问题不该睡眠'
    msg = str(ei.value)
    assert '[127.0.0.1:1/nope_db]' in msg and '认证失败' in msg and '配置问题' in msg and '怎么办' in msg
    assert 'top-secret-pw' not in msg                                   # 口令不入消息
    assert isinstance(ei.value, UserFacingError) and ei.value.exit_code == 4
    assert isinstance(last_db_error(), DatabaseUnavailable)


def test_unknown_database_and_no_privilege_are_hard_too():
    for code in (1049, 1044):
        _DB_BREAKER.clear()
        a = _Raising(pymysql.err.OperationalError(code, 'x'))
        with pytest.raises(DatabaseUnavailable):
            a.get_connection()
        assert a.calls == 1


def test_unreachable_service_retries_on_one_layer_then_trips(_clean_breaker):
    a = MySQLAdapter(dict(CFG))
    t0 = time.time()
    with pytest.raises(DatabaseUnavailable) as ei:
        a.get_connection()
    assert sum(_clean_breaker) == 1 + 2 + 4 + 8 + 16, '保留原来单层的 5 次指数退避（库里正在重启时还能等到）'
    assert time.time() - t0 < 20
    msg = str(ei.value)
    assert '[127.0.0.1:1/nope_db]' in msg and 'MySQL 服务不可达' in msg and '3307' in msg and '不再重试' in msg


def test_after_trip_every_call_fails_instantly_and_outer_layer_does_not_swallow(_clean_breaker):
    a = _Raising(pymysql.err.OperationalError(2003, "Can't connect to MySQL server on '127.0.0.1' ([Errno 111] Connection refused)"))
    # 第一层：select_to_df 里调 get_connection → 内层重试 5 次后跳闸 → 外层原样上抛（原来外层再来 5 次、共 25 次）
    with pytest.raises(DatabaseUnavailable):
        a.select_to_df('select 1')
    assert sum(_clean_breaker) == 31 and a.calls == 7        # get_connection 6 次（1 + 5 次重试）+ 外层函数体 1 次；外层不再重试
    # 跳闸后：任何方法立刻抛，函数体不再执行、不再睡
    n, n_sleep = a.calls, len(_clean_breaker)
    for _ in range(3):
        with pytest.raises(DatabaseUnavailable, match='不再重试'):
            a.select_to_df('select 1')
    assert a.calls == n and len(_clean_breaker) == n_sleep


def test_breaker_reopens_after_60_seconds(_clean_breaker):
    class _Flaky:
        def __init__(self):
            self.config = dict(CFG)
            self.calls = 0

        @dbMonitor
        def select_one(self, sql):
            self.calls += 1
            if self.calls == 1:
                raise pymysql.err.OperationalError(1045, 'Access denied')
            return 'back'

    f = _Flaky()
    with pytest.raises(DatabaseUnavailable):
        f.select_one('select 1')
    assert f.calls == 1
    with pytest.raises(DatabaseUnavailable):
        f.select_one('select 1')                                   # 60 秒内：不放
    assert f.calls == 1
    sig = list(_DB_BREAKER)[0]
    _DB_BREAKER[sig] = (time.time() - monitor._DB_BREAKER_RESET_S - 1, 'old')
    assert f.select_one('select 1') == 'back' and f.calls == 2     # 到时间：放一次新尝试，成功即恢复
    assert sig not in _DB_BREAKER


def test_unrelated_sql_errors_keep_old_behaviour(_clean_breaker):
    """与连接无关的 SQL 错误：原来怎么做现在还怎么做——不在重试名单里，一次就按方法名给空结果，last_db_error 能查到；不跳闸。"""
    class _Broken:
        def __init__(self):
            self.config = dict(CFG)
            self.calls = 0

        @dbMonitor
        def select_to_df(self, sql):
            self.calls += 1
            raise pymysql.err.ProgrammingError(1146, "Table 'nope_db.nope' doesn't exist")

    b = _Broken()
    import pandas as pd
    res = b.select_to_df('select * from nope')
    assert isinstance(res, pd.DataFrame) and res.empty
    assert b.calls == 1 and _clean_breaker == [] and _DB_BREAKER == {}
    assert isinstance(last_db_error(), pymysql.err.ProgrammingError)


def test_connect_hint_table_is_shared_by_adapter_and_monitor():
    """指引只有一份：适配器日志与跳闸消息用同一张表（原来在 mysql_adapter 里，monitor 拿不到）。"""
    from finhack.library.db_adpter.mysql_adapter import connect_hint as adapter_hint, describe_connect_error
    from finhack.library.db_conn_hint import connect_hint as leaf_hint
    assert adapter_hint is leaf_hint
    line = describe_connect_error(CFG, pymysql.err.OperationalError(1049, 'x'))
    assert '[127.0.0.1:1/nope_db]' in line and '数据库不存在' in line and 'top-secret-pw' not in line
