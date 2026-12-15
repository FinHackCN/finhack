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
    try:
        r = DB.select_to_df(
            "SELECT table_name FROM information_schema.tables "
            f"WHERE table_schema=DATABASE() AND table_name='{table}'", conn)
        return r is not None and not r.empty
    except Exception:
        return False


def ensure_structure_tables(conn: str = _CONN, only=None, log=print) -> dict:
    """把 `database/finhack_structure.sql` 里缺失的表建出来。返回 {'created': [...], 'missing_before': [...]}。

    only：只管这些表（如 ['factors_analysis']）。同一 (conn, only) 进程内只做一次；MySQL 不可达时返回 {'error': …}。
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
        try:
            DB.select_to_df('SELECT 1', conn)                   # 不可达时 DB 层已经打过「怎么办」，这里不再逐表撞 6 次
        except Exception:
            return {'created': [], 'missing_before': [], 'error': f'MySQL 连接 {conn} 不可达'}   # 不记 _DONE：连接恢复后下次再试
        created, missing = [], []
        for table, stmt in stmts:
            if only and table not in only:
                continue
            try:
                if _table_exists(table, conn):
                    continue
            except Exception:
                pass
            missing.append(table)
            try:
                DB.exec(stmt, conn)
                created.append(table)
                log(f"【finhack】框架库缺表 {table}：已按 database/finhack_structure.sql 自动建好")
            except Exception as e:
                log(f"【finhack】框架库缺表 {table}，自动建表失败：{str(e)[:160]}"
                    f"（手动：mysql -u root -p <库> < {path}）")
        _DONE[key] = True
        return {'created': created, 'missing_before': missing}
