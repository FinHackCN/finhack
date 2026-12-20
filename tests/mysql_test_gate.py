"""MySQL 测试硬闸（全面测试第二轮 2026-12-20；12-20 cuoci 事故教训：测试夹具把生产库清空）。

仓内所有真 MySQL 测试都写死连 127.0.0.1:3307 的测试容器——连接目标是强制的，但没有闸门：只要 3307 被转发到
生产实例（本机 3306）、或有人在 3307 起了一个真库，夹具里的 DROP DATABASE 照样执行。

闸门：把 pymysql.connect 换成带闸的版本——连上以后先问对方 `SELECT @@port, @@hostname`，判定它是不是测试实例：
  · 对方 @@port 就是 3307            → 测试实例（原生起在 3307 的 mysqld）；
  · 对方 @@port 不是 3307，但 @@hostname 不是本机主机名 → 测试实例（Docker 把 127.0.0.1:3307 映射到容器内 3306，
    容器里的 @@port 就是 3306、@@hostname 是容器 ID；仓库 script/docker.sh 就是这种部署；CI 的 service 容器同理）；
  · 对方 @@port 不是 3307 且 @@hostname 就是本机   → **拒绝并断开**：这是「3307 被转发到本机 MySQL」的形态，
    本机 3306 上跑的正是生产实例；
  · 读不到 @@port / @@hostname        → 拒绝（无法确认是测试实例）。
每次连接把 host / port / user / 库名 / 对方 @@port / @@hostname 记进 FINHACK_TEST_DB_PROBE_LOG（不记密码）。
tests/conftest.py 在收集前调用 install_mysql_test_gate()，所有测试都绕不过去。
残留风险（如实）：3307 被转发到**另一台机器**上的生产库时，对方主机名与本机不同，闸门放行——这种拓扑本闸管不了。
"""
import json
import os
import socket
import threading
import time

TEST_HOST = '127.0.0.1'
TEST_PORT = 3307
PROD_PORT = 3306
_LOCK = threading.Lock()
_LOG_LOCK = threading.Lock()


def _log(log_path, target, server_port, server_hostname, outcome='ok', error=''):
    if not log_path:
        return
    line = json.dumps({'t': time.strftime('%H:%M:%S'), 'pid': os.getpid(), 'target': target,
                       'server_port': server_port, 'server_hostname': server_hostname,
                       'outcome': outcome, 'error': error[:160]}, ensure_ascii=False)
    try:
        with _LOG_LOCK:
            with open(log_path, 'a', encoding='utf-8') as fh:
                fh.write(line + '\n')
    except OSError:
        pass


def looks_like_test_instance(server_port, server_hostname, expected_port=TEST_PORT, local_hostname=None):
    """判定连到的是不是测试实例（纯函数，便于对赌测试）。"""
    local = (local_hostname or socket.gethostname()).strip().lower()
    if server_port is None:
        return False
    if int(server_port) == int(expected_port):
        return True
    if server_hostname is None or server_hostname.strip() == '':
        return False
    return server_hostname.strip().lower() != local


def _plain_cursor(conn):
    """尽量拿一个普通游标（适配器把连接默认设成 DictCursor，dict 行不能下标取值）；拿不到就用默认游标。"""
    try:
        import pymysql.cursors
        return conn.cursor(pymysql.cursors.Cursor)
    except Exception:  # noqa: BLE001
        return conn.cursor()


def _cell(row, index, name):
    if isinstance(row, (tuple, list)):
        return row[index]
    try:
        return row[name]
    except (KeyError, IndexError, TypeError):
        try:
            return tuple(row.values())[index] if hasattr(row, 'values') else row[index]
        except Exception:  # noqa: BLE001
            raise KeyError(name)


def install_mysql_test_gate(pymysql_module, real_connect=None, expected_port=TEST_PORT, log_path=None):
    """给 pymysql 模块装闸门；返回带闸的 connect。重复调用幂等（已装过就返回同一个）。"""
    real_connect = real_connect or pymysql_module.connect
    with _LOCK:
        existing = getattr(pymysql_module, 'connect', None)
        if getattr(existing, '_finhack_test_gate', False):
            return existing

        def gated_connect(*args, **kwargs):
            conn = real_connect(*args, **kwargs)
            target = {k: kwargs.get(k) for k in ('host', 'port', 'user', 'database', 'db') if kwargs.get(k) is not None}
            if args:
                target.setdefault('host', str(args[0]))
            try:
                c = _plain_cursor(conn)
                try:
                    c.execute('SELECT @@port, @@hostname')
                    row = c.fetchone()
                finally:
                    try:
                        c.close()
                    except Exception:  # noqa: BLE001
                        pass
                server_port, server_hostname = int(_cell(row, 0, '@@port')), str(_cell(row, 1, '@@hostname')).strip()
            except Exception as e:  # noqa: BLE001
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
                _log(log_path, target, None, None, 'refused', f'读不到 @@port/@@hostname: {e!r}')
                raise RuntimeError(
                    f'测试拒绝使用这个 MySQL 连接：读不到对方 @@port / @@hostname（{e!r}）——无法确认它是测试实例'
                    f'（应为 {TEST_HOST}:{expected_port} 的测试容器）') from e
            if not looks_like_test_instance(server_port, server_hostname, expected_port):
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
                why = (f'对方 @@port={server_port}（不是 {expected_port}）且 @@hostname={server_hostname!r} 就是本机'
                       f'——像「{expected_port} 被转发到本机 MySQL（{PROD_PORT} 上是生产实例）」')
                _log(log_path, target, server_port, server_hostname, 'refused', why)
                raise RuntimeError(f'测试拒绝连接 MySQL：{why}。已断开，没有执行任何语句。')
            _log(log_path, target, server_port, server_hostname)
            return conn

        gated_connect._finhack_test_gate = True
        pymysql_module.connect = gated_connect
        return gated_connect
