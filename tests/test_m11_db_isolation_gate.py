"""【fulltest M11-01 2026-12-20】测试库强制隔离 + 硬闸 的对赌测试。

未修（tests/conftest.py 只桩 runtime、配置目录「碰巧」落到 /tmp/dummy）：
环境或夹具把 FINHACK_CONFIG_DIR 指到一份形似线上的 db.conf 时，DB.get_adapter 会照着那份配置去建适配器
（线上 [tushare] = sqlite 相对路径按 cwd 解析；[finhack] = 非回环 MySQL），不抛错 —— 对赌用例红。
修后：conftest 强制覆盖配置目录；硬闸在建立任何连接 / 落盘之前抛错 —— 绿。

对赌用例里的「非回环地址」用文档保留网段 192.0.2.10（RFC 5737 TEST-NET-1），且用例内封死 socket：
即便在未修的树上跑，也不会有任何数据包发往真实主机。
"""
import os
import socket

import pytest

# 线上 db.conf 两个连接节的形态（只取 shape；不含任何真实地址 / 口令）
LIVE_SHAPED_SQLITE = '[tushare]\ntype=sqlite\npath=data/db/tushare.sqlite\n'
LIVE_SHAPED_MYSQL = ('[finhack]\ntype=mysql\nhost=192.0.2.10\nport=3306\nuser=u\n'
                     'password=p\ndb=d\ncharset=utf8\n')


def _write_conf(d, body):
    d.mkdir(parents=True, exist_ok=True)
    (d / 'db.conf').write_text(body, encoding='utf-8')


def _fresh(name):
    """两级缓存都清掉，保证下一次 get_adapter 真的走工厂（也就是走硬闸）。"""
    from finhack.library.db import DB
    from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
    DB._adapters.pop(name, None)
    DbAdapterFactory._adapters.pop(name, None)
    return DB


def _outside_temp_dir():
    """临时目录之外的一个**全新空目录**（仓库树内、按进程号命名，用完即删）：用来证明「相对路径落在临时目录之外」会被拦。
    【2026-12-22 净室走查】原来用「仓库树的上一级目录」——那是本机上一个真实存在的目录，里面可能早就有 data/db/tushare.sqlite
    （finhack-wt-r2 的上一级 /mnt/ssd2/finhack-dev 就有 8 月的旧文件），用例自己的前置断言 `assert not exists` 直接假红。"""
    import shutil
    import tempfile
    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if os.path.realpath(repo).startswith(os.path.realpath(tempfile.gettempdir()).rstrip(os.sep) + os.sep):
        pytest.skip('仓库树本身位于临时目录下，无法构造「临时目录之外的相对路径」')
    d = os.path.join(repo, f'.m11_probe_{os.getpid()}')
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    return d


def test_env_config_dir_is_overridden_by_conftest():
    """启动环境里带着什么值都算：配置目录必须是 finhack-test-config-* 空临时目录（里面没有 db.conf）。"""
    cur = os.environ.get('FINHACK_CONFIG_DIR') or ''
    assert 'finhack-test-config-' in os.path.basename(cur), cur
    assert os.path.isdir(cur), cur
    assert not os.path.exists(os.path.join(cur, 'db.conf'))


def test_gate_blocks_cwd_relative_sqlite_shaped_like_live_conf(tmp_path, monkeypatch):
    conf = tmp_path / 'conf'
    _write_conf(conf, LIVE_SHAPED_SQLITE)
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(conf) + os.sep)
    outside = _outside_temp_dir()
    monkeypatch.chdir(outside)
    target = os.path.join(outside, 'data', 'db', 'tushare.sqlite')
    assert not os.path.exists(target)
    DB = _fresh('tushare')
    with pytest.raises(ValueError, match='硬闸'):
        DB.get_adapter('tushare')
    assert not os.path.exists(target), '硬闸必须在落盘之前拦截'
    assert not os.path.exists(os.path.join(outside, 'data', 'db')), '硬闸拦截后不得留下任何目录'
    import shutil
    shutil.rmtree(outside, ignore_errors=True)


def test_gate_blocks_non_loopback_mysql_shaped_like_live_conf(tmp_path, monkeypatch):
    conf = tmp_path / 'conf'
    _write_conf(conf, LIVE_SHAPED_MYSQL)
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(conf) + os.sep)

    def _no_connect(*a, **k):
        raise AssertionError('对赌用例内禁止建立任何网络连接')

    monkeypatch.setattr(socket, 'create_connection', _no_connect)
    monkeypatch.setattr(socket.socket, 'connect', _no_connect)
    monkeypatch.setattr(socket, 'getaddrinfo', _no_connect)
    DB = _fresh('finhack')
    with pytest.raises(ValueError, match='硬闸'):
        DB.get_adapter('finhack')


def test_gate_blocks_absolute_sqlite_outside_temp(tmp_path, monkeypatch):
    conf = tmp_path / 'conf'
    outside = _outside_temp_dir()
    _write_conf(conf, '[o]\ntype=sqlite\npath=%s\n' % os.path.join(outside, 'not-a-test-db.sqlite'))
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(conf) + os.sep)
    DB = _fresh('o')
    with pytest.raises(ValueError, match='硬闸'):
        DB.get_adapter('o')
    import shutil
    shutil.rmtree(outside, ignore_errors=True)


def test_gate_allows_memory_tmp_sqlite_and_loopback_mysql(tmp_path, monkeypatch):
    """既有用例的形态（:memory: / 临时目录下的 sqlite 文件 / 回环 MySQL）必须原样放行，硬闸不得误伤。"""
    conf = tmp_path / 'conf'
    _write_conf(conf, '[mem]\ntype=sqlite\npath=:memory:\n\n'
                      '[fil]\ntype=sqlite\npath=%s\n\n'
                      '[rel]\ntype=sqlite\npath=db.sqlite\n\n'
                      '[my]\ntype=mysql\nhost=127.0.0.1\nport=3307\nuser=u\npassword=p\ndb=d\ncharset=utf8\n'
               % (tmp_path / 'x.sqlite'))
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(conf) + os.sep)
    monkeypatch.chdir(tmp_path)                       # 相对路径 db.sqlite 落在临时目录下 → 放行
    assert _fresh('mem').get_adapter('mem') is not None
    assert _fresh('fil').get_adapter('fil') is not None
    assert _fresh('rel').get_adapter('rel') is not None
    try:                                              # 回环 MySQL：构造适配器本身不联网；这里只要求「不被硬闸拦」
        _fresh('my').get_adapter('my')
    except ValueError as e:
        assert '硬闸' not in str(e), str(e)
    except Exception:
        pass


def test_gate_keeps_factory_errors_for_missing_or_unknown_type(tmp_path, monkeypatch):
    """缺 type / 类型未知：不是硬闸的事，保持工厂原有的 ValueError（既有用例依赖这个语义）。"""
    conf = tmp_path / 'conf'
    _write_conf(conf, '[a]\nhost=x\n\n[b]\ntype=nosuch\n')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(conf) + os.sep)
    for name in ('a', 'b'):
        DB = _fresh(name)
        with pytest.raises(ValueError) as ei:
            DB.get_adapter(name)
        assert '硬闸' not in str(ei.value)


def test_probe_effective_db_targets(capsys):
    """只读探针（任务书第 0 步）：把测试进程实际解析到的配置目录与各连接节目标打印出来写进日志。"""
    from finhack.library.config import Config, config_dir
    d = config_dir()
    sections = Config.get_section_list('db')
    print(f"[db-probe] config_dir={d} isdir={os.path.isdir(d)} FINHACK_CONFIG_DIR={os.environ.get('FINHACK_CONFIG_DIR')!r}")
    for s in sections:
        cfg = {k.lower(): v for k, v in Config.get_config('db', s).items()}
        target = cfg.get('path') or f"{cfg.get('host')}:{cfg.get('port')}/{cfg.get('db')}"
        print(f"[db-probe] [{s}] type={cfg.get('type')} target={target}")
    with capsys.disabled():
        pass
    assert 'finhack-test-config-' in d and not sections, '测试进程的配置目录必须是空的临时目录（无任何连接节）'
