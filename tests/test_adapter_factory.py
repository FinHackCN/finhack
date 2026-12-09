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


def test_fallback_behaviour_unchanged(cfg):
    """原有的回退语义不动：MySQL 缺连接参数 / 未知类型 → 内存 SQLite。"""
    cfg['m'] = {k: v for k, v in MYSQL_OK.items() if k != 'password'}
    cfg['u'] = {'type': 'oracle'}
    cfg['x'] = {'type': 'mysql', 'port': 'not_a_number'}   # 交给适配器自己处理
    assert isinstance(DbAdapterFactory.get_adapter('m'), SQLiteAdapter)
    assert isinstance(DbAdapterFactory.get_adapter('u'), SQLiteAdapter)
    assert isinstance(DbAdapterFactory.get_adapter('x'), (SQLiteAdapter, MySQLAdapter))


def test_template_db_conf_declares_type_for_mysql_sections():
    """模板本身：三个 MySQL 连接节都带 type（新项目开箱可用）。"""
    import configparser
    import os
    import finhack
    tpl = os.path.join(os.path.dirname(finhack.__file__), 'widgets', 'templates', 'empty_project',
                       'data', 'config', 'db.conf')
    c = configparser.ConfigParser()
    c.read(tpl, encoding='utf-8')
    for sec in ('finhack', 'finhackcn', 'woldycvm'):
        assert c[sec].get('type') == 'mysql', sec
    assert c['tushare'].get('type') == 'duckdb'
