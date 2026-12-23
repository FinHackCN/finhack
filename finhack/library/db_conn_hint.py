# -*- coding: utf-8 -*-
"""数据库连接失败的中文排查建议（叶子模块：monitor 与各适配器都要用，不能互相 import）。

【2026-12-09 开箱即用修复】连接失败时 pymysql 只给一句英文（如 "Can't connect to MySQL server on
'127.0.0.1'"），新用户不知道该去改哪。按错误码附一句中文指引；口令不入日志。
2026-12-23 从 mysql_adapter.py 挪到这里：dbMonitor 跳闸时也要用同一份指引（mysql_adapter import monitor，反过来不行）。
"""

CONNECT_HINTS = {
    2003: ("MySQL 服务不可达：请确认 MySQL 已启动，且 data/config/db.conf 里该连接的 host/port 正确"
           "（用 script/docker.sh 创建的容器是 127.0.0.1:3307）"),
    2002: "MySQL 服务不可达（socket 文件不存在）：请确认 MySQL 已启动，或改用 TCP 的 host/port",
    1045: "认证失败：请检查 data/config/db.conf 里该连接的 user/password",
    1044: "无权访问该库：请检查 data/config/db.conf 里该连接的 user 与 db，以及 MySQL 里的授权",
    1049: "数据库不存在：请检查 data/config/db.conf 里该连接的 db，或先导入 database/finhack_structure.sql",
    1040: "连接数已满：请稍后重试，或调大 MySQL 的 max_connections",
}

# 这些码是配置不对（口令 / 授权 / 库名）：重试没有用，第一次失败就跳闸
HARD_CONNECT_CODES = (1044, 1045, 1049)


def connect_hint(code):
    """pymysql 错误码 → 中文排查建议（没有对应建议返回 None）。"""
    return CONNECT_HINTS.get(code)


def describe_connect_error(config, exc):
    """生成一行不含口令的连接失败说明。"""
    where = "%s:%s/%s" % (config.get('host'), config.get('port'), config.get('db'))
    hint = connect_hint(exc.args[0] if exc.args else None)
    return f"连接 MySQL 失败 [{where}]: {exc}" + (f" —— {hint}" if hint else "")
