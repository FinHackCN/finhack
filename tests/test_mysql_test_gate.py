"""MySQL 测试硬闸的对赌测试（全面测试第二轮第 0 步；12-20 cuoci 事故教训：测试把生产库清空）。

闸门规则见 mysql_test_gate.py：对方 @@port 是 3307，或 @@port 不是 3307 但 @@hostname 不是本机（Docker 把
127.0.0.1:3307 映射到容器内 3306）→ 放行；@@port 不是 3307 且 @@hostname 就是本机（3307 被转发到本机生产实例）
→ 断开并抛错；读不到 → 拒绝。
"""
import socket

import pytest

from mysql_test_gate import PROD_PORT, TEST_PORT, install_mysql_test_gate, looks_like_test_instance

LOCAL = socket.gethostname()
CONTAINER_ID = '3f9c1a7b2d41'


class _Cur:
    def __init__(self, port, hostname):
        self._row = (port, hostname)
        self.sql = None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql):
        self.sql = sql

    def fetchone(self):
        return self._row

    def close(self):
        pass


class _Conn:
    def __init__(self, port, hostname):
        self.port, self.hostname = port, hostname
        self.closed = False

    def cursor(self):
        return _Cur(self.port, self.hostname)

    def close(self):
        self.closed = True


class _FakePymysql:
    """pymysql 的最小替身：connect 返回一个 @@port / @@hostname 固定的连接。"""

    def __init__(self, server_port, server_hostname):
        self.server_port, self.server_hostname = server_port, server_hostname
        self.calls = []

    def connect(self, *a, **k):
        self.calls.append((a, k))
        return _Conn(self.server_port, self.server_hostname)


# ---------------------------------------------------------------- 纯判定函数

@pytest.mark.parametrize("port,host,ok", [
    (3307, LOCAL, True),                 # 原生起在 3307 的测试 mysqld
    (3306, CONTAINER_ID, True),          # Docker：127.0.0.1:3307 -> 容器内 3306，@@hostname 是容器 ID
    (3306, 'gh-runner-abc123', True),    # CI 的 service 容器
    (3306, LOCAL, False),                # 3307 被转发到本机 MySQL（生产实例在 3306）→ 拒绝
    (3306, LOCAL.upper(), False),        # 主机名大小写不敏感
    (3306, '  ' + LOCAL + '  ', False),  # 两端空白不算不同
    (3307, '', True),                    # 端口对就行（主机名读到了但为空）
    (None, LOCAL, False),                # 读不到端口
    (3306, None, False),                 # 读不到主机名
    (3306, '', False),
])
def test_looks_like_test_instance(port, host, ok):
    assert looks_like_test_instance(port, host, local_hostname=LOCAL) is ok


# ---------------------------------------------------------------- 带闸的 connect

def test_gate_passes_when_server_is_a_native_test_instance_on_3307():
    mod = _FakePymysql(3307, LOCAL)
    conn = install_mysql_test_gate(mod)()
    assert isinstance(conn, _Conn) and not conn.closed


def test_gate_passes_for_the_documented_docker_container_3307_to_3306():
    mod = _FakePymysql(3306, CONTAINER_ID)
    conn = install_mysql_test_gate(mod)(host='127.0.0.1', port=3307, user='root', password='x')
    assert isinstance(conn, _Conn) and not conn.closed
    assert mod.calls == [((), {'host': '127.0.0.1', 'port': 3307, 'user': 'root', 'password': 'x'})]


def test_gate_refuses_and_closes_when_3307_is_forwarded_to_the_local_mysql():
    mod = _FakePymysql(PROD_PORT, LOCAL)
    gated = install_mysql_test_gate(mod, real_connect=mod.connect)
    with pytest.raises(RuntimeError) as ei:
        gated(host='127.0.0.1', port=3307, user='root', password='x')
    msg = str(ei.value)
    assert str(PROD_PORT) in msg and str(TEST_PORT) in msg and LOCAL in msg and '没有执行任何语句' in msg


def test_gate_closes_connection_when_it_cannot_read_server_identity():
    class _Broken(_Conn):
        def cursor(self):
            raise OSError('断连')

    def broken_connect(*a, **k):
        return _Broken(3307, LOCAL)

    mod = _FakePymysql(3307, LOCAL)
    gated = install_mysql_test_gate(mod, real_connect=broken_connect)
    with pytest.raises(RuntimeError) as ei:
        gated(host='127.0.0.1', port=3307)
    assert '3307' in str(ei.value)


def test_gate_logs_each_connection_without_password(tmp_path):
    log = tmp_path / 'probe.log'
    mod = _FakePymysql(3306, CONTAINER_ID)
    gated = install_mysql_test_gate(mod, real_connect=mod.connect, log_path=str(log))
    gated(host='127.0.0.1', port=3307, user='root', password='SECRET_PW', database='finhack_b105_test')
    text = log.read_text(encoding='utf-8')
    assert '"server_port": 3306' in text and '"server_hostname": "%s"' % CONTAINER_ID in text
    assert 'finhack_b105_test' in text and '"outcome": "ok"' in text
    assert 'SECRET_PW' not in text


def test_gate_is_idempotent():
    mod = _FakePymysql(3307, LOCAL)
    first = install_mysql_test_gate(mod, real_connect=mod.connect)
    second = install_mysql_test_gate(mod, real_connect=lambda *a, **k: _Conn(9999, 'x'))
    assert second is first
    assert mod.connect is first


class _DictConn:
    """适配器把连接默认游标设成 DictCursor 的形态：cursor() 给 dict 行，cursor(cls) 才给普通游标。"""

    def __init__(self):
        self.closed = False

    def cursor(self, cursor_class=None):
        class _C:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql):
                pass

            def fetchone(self):
                if cursor_class is not None:
                    return (3306, CONTAINER_ID)
                return {'@@port': 3306, '@@hostname': CONTAINER_ID}

            def close(self):
                pass
        return _C()

    def close(self):
        self.closed = True


def test_gate_reads_identity_from_dict_cursor_connections(tmp_path):
    conn = _DictConn()
    mod = _FakePymysql(3306, CONTAINER_ID)
    log = tmp_path / 'p.log'
    gated = install_mysql_test_gate(mod, real_connect=lambda *a, **k: conn, log_path=str(log))
    assert gated(database='finhack_b105_test') is conn and not conn.closed
    assert '"outcome": "ok"' in log.read_text(encoding='utf-8')
