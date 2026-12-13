# -*- coding: utf-8 -*-
"""数据库适配器工厂（B05/B24 回归）。

原实现：db.conf 连接节缺 type（或节不存在——Config.get_config 对缺失节返回 {}）
→ 库代码里 sys.exit(1) 直接杀进程，调用方无法处理，后面的 raise 是死代码。
修复：缺 type 抛 ValueError；其余异常（如 MySQL 缺连接参数、未知类型）保持
原有的「回退内存 SQLite」行为不变。
"""
import pytest

import finhack.library.db_adpter.adapter_factory as af
from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
from finhack.library.db_adpter.duckdb_adapter import DuckDBAdapter
from finhack.library.db_adpter.mysql_adapter import MySQLAdapter
from finhack.library.db_adpter.sqlite_adapter import SQLiteAdapter


class _FakeConfig:
    """替身：只响应 get_config('db', section)，配置由测试逐个用例给出。"""

    def __init__(self):
        self.sections = {}

    def get_config(self, config_name, section='default'):
        assert config_name == 'db'
        return dict(self.sections.get(section, {}))


@pytest.fixture
def cfg(monkeypatch):
    fake = _FakeConfig()
    monkeypatch.setattr(af, 'Config', fake)          # 工厂模块里引用的 Config
    monkeypatch.setattr(DbAdapterFactory, '_adapters', {})   # 实例缓存隔离
    return fake.sections


MYSQL_OK = {'type': 'mysql', 'host': '127.0.0.1', 'port': '3306', 'user': 'u',
            'password': 'p', 'db': 'x', 'charset': 'utf8mb4'}


@pytest.mark.parametrize('dbcfg,why', [
    ({}, '连接节不存在'),
    ({k: v for k, v in MYSQL_OK.items() if k != 'type'}, '节存在但缺 type'),
])
def test_missing_type_raises_value_error_instead_of_killing_process(cfg, dbcfg, why):
    cfg['conn'] = dbcfg
    with pytest.raises(ValueError, match="'conn' 不存在或缺少 'type'") as ei:
        DbAdapterFactory.get_adapter('conn')
    assert 'db.conf' in str(ei.value)          # 报错告诉用户去哪里改
    assert 'conn' not in DbAdapterFactory._adapters   # 出错的连接不进缓存


def test_mysql_adapter_created_when_config_complete(cfg):
    cfg['finhack'] = dict(MYSQL_OK)            # 模板 db.conf [finhack] 补 type 后的形态
    adapter = DbAdapterFactory.get_adapter('finhack')
    assert isinstance(adapter, MySQLAdapter)
    assert DbAdapterFactory.get_adapter('finhack') is adapter   # 走缓存


def test_sqlite_and_duckdb_dispatch(cfg):
    cfg['a'] = {'type': 'sqlite', 'path': ':memory:'}
    cfg['b'] = {'type': 'duckdb', 'path': ':memory:'}
    assert isinstance(DbAdapterFactory.get_adapter('a'), SQLiteAdapter)
    assert isinstance(DbAdapterFactory.get_adapter('b'), DuckDBAdapter)


def test_bad_config_raises_by_default(cfg, monkeypatch):
    """【2026-12-09 开箱即用修复】MySQL 缺连接参数 / 未知类型不再静默回退到内存 SQLite——
    那会让入库/训练/查询「成功」却什么都没存下（全新环境没装 MySQL 时正是这种情况）。
    现在默认报错并说明怎么改，出错的连接不进缓存。"""
    monkeypatch.delenv('FINHACK_DB_FALLBACK_SQLITE', raising=False)
    cfg['m'] = {k: v for k, v in MYSQL_OK.items() if k != 'password'}
    cfg['u'] = {'type': 'oracle'}
    with pytest.raises(ValueError, match=r"\[m\] type=mysql 但缺少.*password"):
        DbAdapterFactory.get_adapter('m')
    with pytest.raises(ValueError, match=r"\[u\] 的 type='oracle' 无法识别"):
        DbAdapterFactory.get_adapter('u')
    assert DbAdapterFactory._adapters == {}


def test_fallback_kept_behind_switch(cfg, monkeypatch):
    """确实要旧行为：FINHACK_DB_FALLBACK_SQLITE=1 → 内存 SQLite（与原来一致）。"""
    monkeypatch.setenv('FINHACK_DB_FALLBACK_SQLITE', '1')
    cfg['m'] = {k: v for k, v in MYSQL_OK.items() if k != 'password'}
    cfg['u'] = {'type': 'oracle'}
    cfg['x'] = {'type': 'mysql', 'port': 'not_a_number'}   # 配置齐全：交给适配器自己处理
    assert isinstance(DbAdapterFactory.get_adapter('m'), SQLiteAdapter)
    assert isinstance(DbAdapterFactory.get_adapter('u'), SQLiteAdapter)
    assert isinstance(DbAdapterFactory.get_adapter('x'), (SQLiteAdapter, MySQLAdapter))


def test_constructor_error_raises_with_context(cfg, monkeypatch):
    """适配器构造异常：带上连接名与排查建议抛出；开关开启才回退（且不缓存内存库）。"""
    monkeypatch.delenv('FINHACK_DB_FALLBACK_SQLITE', raising=False)
    cfg['bad'] = {'type': 'duckdb', 'path': ':memory:'}

    def boom(config):
        raise RuntimeError('disk full')

    monkeypatch.setattr(af, 'DuckDBAdapter', boom)
    with pytest.raises(ValueError, match=r"(?s)连接 'bad'.*RuntimeError: disk full.*FINHACK_DB_FALLBACK_SQLITE"):
        DbAdapterFactory.get_adapter('bad')
    assert 'bad' not in DbAdapterFactory._adapters
    monkeypatch.setenv('FINHACK_DB_FALLBACK_SQLITE', '1')
    assert isinstance(DbAdapterFactory.get_adapter('bad'), SQLiteAdapter)
    assert 'bad' not in DbAdapterFactory._adapters            # 内存库不进缓存


def test_template_db_conf_declares_type_for_mysql_sections():
    """模板本身：MySQL 连接节都带 type（新项目开箱可用）；作者的私网连接不进模板。"""
    import configparser
    import os
    import finhack
    tpl = os.path.join(os.path.dirname(finhack.__file__), 'widgets', 'templates', 'empty_project',
                       'data', 'config', 'db.conf')
    c = configparser.ConfigParser()
    c.read(tpl, encoding='utf-8')
    mysql_sections = [s for s in c.sections() if c[s].get('type') == 'mysql']
    assert mysql_sections == ['finhack', 'finhackcn']
    assert 'woldycvm' not in c.sections()
    assert (c['tushare'].get('type'), c['tushare'].get('path')) == ('sqlite', 'data/db/tushare.sqlite')
