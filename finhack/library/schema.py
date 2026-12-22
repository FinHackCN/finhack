# -*- coding: utf-8 -*-
"""框架表结构自愈（【B146 2026-12-15】）。

框架自己的表（auto_train / backtest / factors_analysis / factors_list / factors_mining / rqalpha）由
`database/finhack_structure.sql` 建出来——`script/docker.sh` 会导一次，但自建 MySQL 的项目经常漏掉这一步：
`trainer run` / `factor analys` 照常算、文件照常落盘，记录却进不了库（日志里一串 `Table … doesn't exist`、退出码 0，
dashboard 的模型管理 / 因子分析页一片空白）。这里在用到这些表之前把缺失的表按同一份 SQL 补建。

- 只执行文件里的 `CREATE TABLE` 语句（dump 里的 `DROP TABLE IF EXISTS` / `SET …` 一律不碰），且表已存在就跳过；
- MySQL 不可达 / 文件不存在（非源码安装）时不抛、不阻断主链——与 recorder.ensure_tables 同一哲学。
"""
import os
import re
import threading

from finhack.library.db import DB

_CONN = 'finhack'
_LOCK = threading.Lock()
_DONE = {}


def structure_sql_path() -> str:
    """database/finhack_structure.sql：按源码树布局找（finhack/library/ → 仓库根）。"""
    here = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(os.path.dirname(os.path.dirname(here)), 'database', 'finhack_structure.sql')


def structure_statements(sql: str):
    """从 dump 文本里只抽 CREATE TABLE 语句（去注释；返回 [(表名, 语句)]）。"""
    out, buf = [], []
    for line in sql.splitlines():
        s = line.strip()
        if s.startswith('--') or s.startswith('#'):
            continue
        buf.append(line)
        if s.endswith(';'):
            stmt = '\n'.join(buf).strip().rstrip(';').strip()
            buf = []
            if not stmt:
                continue
            m = re.match(r'CREATE TABLE\s+`?(\w+)`?', stmt, re.IGNORECASE)
            if m:
                out.append((m.group(1), stmt))
    return out


def _table_exists(table: str, conn: str) -> bool:
    """按连接的方言查表在不在：MySQL / DuckDB 走 information_schema，SQLite 走 sqlite_master（B25）。
    表名只允许字母数字下划线（都是 finhack_structure.sql 里的固定表名），拼进 SQL 不算注入面。"""
    if not re.fullmatch(r'\w+', table or ''):
        return False
    try:
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        kind = str((getattr(DbAdapterFactory.get_adapter(conn), 'config', None) or {}).get('type', '')).lower()
    except Exception:  # noqa: BLE001
        kind = 'mysql'
    try:
        if kind == 'sqlite':
            r = DB.select_to_df("SELECT name AS table_name FROM sqlite_master WHERE type='table' "
                                f"AND name='{table}'", conn)
        elif kind == 'duckdb':
            r = DB.select_to_df(f"SELECT table_name FROM information_schema.tables WHERE table_name='{table}'", conn)
        else:
            r = DB.select_to_df(
                "SELECT table_name FROM information_schema.tables "
                f"WHERE table_schema=DATABASE() AND table_name='{table}'", conn)
        return r is not None and not r.empty
    except Exception:
        return False


def _ensure_mysql_database(conn: str = _CONN, log=print) -> str:
    """MySQL 的**库**本身不存在（错误 1049）时按 db.conf 里的库名建一个空库；返回 '' 或一句说明（建不了的原因）。

    【v19 2026-12-16】B146 会补建缺的表，但库不存在时每条语句都在连接阶段失败：`trainer run` 开局 75 段 traceback、
    两千多行，最后以退出码 1 结束（实测：自建 MySQL 忘了先 CREATE DATABASE）。现在能建就建（需要 CREATE 权限，
    script/docker.sh 起的容器是 root，没问题），建不了就把原因交给后面统一报。口令只在这里进程内使用，不打日志。
    """
    try:
        from finhack.library.config import Config
        cfg = Config.get_config('db', conn) or {}
        if str(cfg.get('type', '')).lower() != 'mysql' or not cfg.get('db'):
            return ''
        import pymysql
        kw = dict(host=str(cfg.get('host', '127.0.0.1')), port=int(cfg.get('port', 3306) or 3306),
                  user=str(cfg.get('user', 'root')), password=str(cfg.get('password', '') or ''),
                  connect_timeout=5)
        try:
            pymysql.connect(database=cfg['db'], **kw).close()
            return ''                                    # 库在：没事
        except pymysql.err.OperationalError as e:
            if not (e.args and e.args[0] == 1049):
                return ''                                # 别的连接错误（不可达 / 口令错）交给后面统一报
        c = pymysql.connect(**kw)                        # 不带库名连上去建库
        try:
            with c.cursor() as cur:
                cur.execute(f"CREATE DATABASE IF NOT EXISTS `{cfg['db']}` DEFAULT CHARACTER SET utf8mb4")
        finally:
            c.close()
        log(f"【finhack】框架库 `{cfg['db']}` 还不存在：已按 data/config/db.conf 自动创建（空库，表结构随后自动补建）")
        return ''
    except Exception as e:  # noqa: BLE001
        return f'自动建库失败：{str(e)[:160]}（手动：在 MySQL 里执行 CREATE DATABASE，再导入 database/finhack_structure.sql）'


def _unreachable_reason() -> str:
    """dbMonitor 咽掉的最近一次异常 → 一句原因（没有就写「不可达」）。"""
    from finhack.library.monitor import last_db_error
    e = last_db_error()
    return (str(e)[:200] if e else '不可达（连接被拒 / 超时 / 认证失败）')


_SQLITE_LIKE = ('sqlite', 'duckdb')


def _conn_is_sqlite_like(conn):
    """连接配成 sqlite / duckdb 时，MySQL 方言的建表语句要转一下（B25）。探测不了就按 MySQL 处理。"""
    try:
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        adapter = DbAdapterFactory.get_adapter(conn)
        return str((getattr(adapter, 'config', None) or {}).get('type', '')).lower() in _SQLITE_LIKE
    except Exception:  # noqa: BLE001
        return False


def to_sqlite_ddl(stmt):
    """把 database/finhack_structure.sql 里的 MySQL CREATE TABLE 转成 SQLite / DuckDB 能执行的写法：
    去掉 AUTO_INCREMENT、列级 COMMENT / COLLATE / CHARACTER SET、表级 ENGINE=… CHARSET=… COMMENT=…，
    `DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP` 只留 DEFAULT CURRENT_TIMESTAMP。
    【2026-12-22 净室走查 B25】[finhack] 配成 sqlite 时自动补建框架表原来一律 `near "AUTO_INCREMENT": syntax error`：
    因子分析 / 训练 / 回测记录一条都进不了库，命令却 rc 0。"""
    import re as _re
    out = stmt
    out = _re.sub(r"\s+AUTO_INCREMENT", "", out)
    out = _re.sub(r"\s+ON\s+UPDATE\s+CURRENT_TIMESTAMP", "", out, flags=_re.I)
    out = _re.sub(r"\s+COMMENT\s+'(?:[^'\\\\]|\\\\.|'')*'", "", out, flags=_re.I)
    out = _re.sub(r"\s+COLLATE\s+\w+", "", out, flags=_re.I)
    out = _re.sub(r"\s+CHARACTER\s+SET\s+\w+", "", out, flags=_re.I)
    # 表级选项：最后一个右括号之后的 ENGINE=… / DEFAULT CHARSET=… / COLLATE=… / COMMENT=…
    m = _re.search(r"\)\s*(ENGINE|DEFAULT\s+CHARSET|COLLATE|COMMENT)\b", out, flags=_re.I)
    if m:
        out = out[:m.start()] + ")"
    out = _re.sub(r"\s+DEFAULT\s+CURRENT_TIMESTAMP\s+DEFAULT\s+CURRENT_TIMESTAMP", " DEFAULT CURRENT_TIMESTAMP", out, flags=_re.I)
    # 自增主键：`id` int NOT NULL AUTO_INCREMENT … PRIMARY KEY (`id`) → `id` INTEGER PRIMARY KEY AUTOINCREMENT
    # （SQLite 只有这样写才会在不给 id 插入时自动编号；否则 NOT NULL 约束直接拒绝）
    if _re.search(r"PRIMARY\s+KEY\s*\(\s*`?id`?\s*\)", out, flags=_re.I) and _re.search(r"`id`\s+int\s+NOT\s+NULL", out, flags=_re.I):
        out = _re.sub(r"`id`\s+int\s+NOT\s+NULL", "`id` INTEGER PRIMARY KEY AUTOINCREMENT", out, count=1, flags=_re.I)
        out = _re.sub(r",?\s*PRIMARY\s+KEY\s*\(\s*`?id`?\s*\)", "", out, count=1, flags=_re.I)
    # UNIQUE KEY `名` (`列`(前缀)) USING BTREE → UNIQUE (`列`)：SQLite 的表内索引只认 UNIQUE(col)
    out = _re.sub(r"UNIQUE\s+KEY\s+`?\w+`?\s*\(\s*`?(\w+)`?(?:\(\d+\))?\s*\)(?:\s+USING\s+\w+)?", r"UNIQUE (`\1`)", out, flags=_re.I)
    # 普通索引 KEY `名` (…) / INDEX …：SQLite 不支持表内建索引，去掉（需要时单独 CREATE INDEX）
    out = _re.sub(r",\s*(?:UNIQUE\s+)?(?:KEY|INDEX)\s+`?\w+`?\s*\([^)]*\)(?:\s+USING\s+\w+)?", "", out, flags=_re.I)
    return out.strip()


def ensure_structure_tables(conn: str = _CONN, only=None, log=print) -> dict:
    """把 `database/finhack_structure.sql` 里缺失的表建出来。返回 {'created': [...], 'missing_before': [...]}。

    only：只管这些表（如 ['factors_analysis']）。同一 (conn, only) 进程内只做一次；MySQL 不可达时返回 {'error': …}。
    【2026-12-22 文档走查】DB 层的方法失败时不抛异常（dbMonitor 咽掉后返回空结果 / None），所以这里不看异常、看结果：
    探测 `SELECT 1` 要真的拿到一行；每条建表语句执行后要真的查到表——查不到就说「自动建表失败」并带上原因。
    修前：全新环境里连不上库，照样逐表打印「已自动建好」6 次。
    """
    only = tuple(sorted(only)) if only else ()
    key = (conn, only)
    with _LOCK:
        if _DONE.get(key):
            return {'created': [], 'missing_before': [], 'cached': True}
        path = structure_sql_path()
        if not os.path.exists(path):
            _DONE[key] = True
            return {'created': [], 'missing_before': [], 'error': f'找不到 {path}（非源码安装？）请手动导入表结构'}
        try:
            with open(path, encoding='utf-8', errors='replace') as f:
                stmts = structure_statements(f.read())
        except Exception as e:
            return {'created': [], 'missing_before': [], 'error': str(e)[:160]}
        _why = _ensure_mysql_database(conn, log=log)            # 【v19】库不存在（1049）先建库；建不了不阻断
        if _why:
            log(f"【finhack】{_why}")
        # 探测：真库失败时 dbMonitor 不抛异常、只返回空结果（所以要看返回值）；也兼容会抛异常的适配器 / 测试桩
        try:
            probe = DB.select_to_df('SELECT 1', conn)
        except Exception as e:
            return {'created': [], 'missing_before': [], 'error': f'MySQL 连接 {conn} 不可达：{str(e)[:160]}'}
        if _conn_is_sqlite_like(conn) and (probe is None or getattr(probe, 'empty', True)):
            # 【B25】sqlite / duckdb 的库文件还不存在时，适配器为了「读操作不落盘」直接回空表（B180）——这不是不可达，
            # 是「库还没建」：把空文件建出来再探一次，后面的建表才有地方落。
            try:
                from finhack.library.config import Config
                _path = str((Config.get_config('db', conn) or {}).get('path', '') or '')
                if _path:
                    _d = os.path.dirname(_path)
                    if _d:
                        os.makedirs(_d, exist_ok=True)
                    open(_path, 'a').close()
                    DbAdapterFactory_probe = DB.select_to_df('SELECT 1', conn)
                    probe = DbAdapterFactory_probe
            except Exception:  # noqa: BLE001
                pass
        if probe is None or getattr(probe, 'empty', True):
            # 不记 _DONE：连接恢复后下次再试
            return {'created': [], 'missing_before': [], 'error': f'MySQL 连接 {conn} 不可达：{_unreachable_reason()}'}
        created, missing, failed = [], [], []
        _sqlite_like = _conn_is_sqlite_like(conn)
        for table, stmt in stmts:
            if only and table not in only:
                continue
            if _table_exists(table, conn):
                continue
            missing.append(table)
            try:
                DB.exec(to_sqlite_ddl(stmt) if _sqlite_like else stmt, conn)
            except Exception as e:
                failed.append(table)
                log(f"【finhack】框架库缺表 {table}，自动建表失败：{str(e)[:160]}"
                    f"（手动：mysql -u root -p <库> < {path}）")
                continue
            if _table_exists(table, conn):                      # 以「查得到表」为准，不以「exec 没抛异常」为准
                created.append(table)
                log(f"【finhack】框架库缺表 {table}：已按 database/finhack_structure.sql 自动建好")
            else:
                failed.append(table)
                log(f"【finhack】框架库缺表 {table}，自动建表失败：{_unreachable_reason()}"
                    f"（手动：mysql -u root -p <库> < {path}）")
        if not failed:
            _DONE[key] = True
        return {'created': created, 'missing_before': missing, 'failed': failed}
