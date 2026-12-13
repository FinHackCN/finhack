#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""把项目的采集库从 DuckDB 迁到 SQLite（数据逐表逐行搬过去，不改旧库文件）。

为什么要有这个脚本：2026-12-13 之前 `finhack project create` 新建的项目，`data/config/db.conf` 的
[tushare] 默认是 DuckDB 单文件；之后改回了与生产一致的 SQLite。DuckDB 做 finhack 的采集库有两个绕不过去的问题——
同一时间只允许一个进程打开库文件（采集在跑时 dashboard / 因子计算读不了），库文件格式不向下兼容
（2.x 写过的库 1.x 打不开）。已经用 DuckDB 建了库的项目，用这个脚本一次迁过来。

用法（在装好 finhack 的环境里，项目目录在哪儿都行）：
    python script/migrate_duckdb_to_sqlite.py <项目目录>                 # 迁移并改写 db.conf
    python script/migrate_duckdb_to_sqlite.py <项目目录> --dry-run       # 只列出会迁哪些表、各多少行
    python script/migrate_duckdb_to_sqlite.py <项目目录> --keep-config   # 只搬数据，db.conf 不动
    python script/migrate_duckdb_to_sqlite.py <项目目录> --connection=tushare --target=/path/to/x.sqlite

做了什么、不做什么：
  - 旧库只读打开，一个字节都不改；旧的 .duckdb 文件迁完也还在，确认没问题后自己删。
  - 目标 .sqlite 默认放在旧库旁边、同名换后缀；目标文件已经存在且不为空就停下来（不覆盖）。
  - 每张表搬完核对：行数、每列非空个数必须相等，数值列的和相对误差不超过 1e-9，否则按失败退出（退出码 2）。
  - 只给 ts_code / trade_date / end_date 建普通索引，不建唯一索引、不删重复行（和采集器的 set_index 不同，
    那个会顺带删重复数据——迁移不干这个）。
  - 改写 db.conf 之前先备份成 db.conf.bak-<时间戳>；只动指定连接那一段的 type / path 两行，注释原样保留。
"""
import argparse
import configparser
import datetime
import os
import re
import sys
import time

INDEX_COLUMNS = ('ts_code', 'trade_date', 'end_date')


def _say(msg):
    print(msg, flush=True)


def _quote(name):
    return '"' + str(name).replace('"', '""') + '"'


def read_conf_section(conf_path, connection):
    """返回 (该节的 {key: value}（键小写）, 文本)。"""
    if not os.path.isfile(conf_path):
        raise SystemExit(f"找不到 {conf_path}：请把项目目录（里面有 data/config/db.conf）作为参数")
    text = open(conf_path, encoding='utf-8').read()
    parser = configparser.ConfigParser()
    parser.read_string(text)
    if connection not in parser.sections():
        raise SystemExit(f"{conf_path} 里没有 [{connection}] 这一节")
    return {k.lower(): v.strip() for k, v in parser.items(connection)}, text


def resolve_source(project_dir, section):
    if section.get('type', '').lower() != 'duckdb':
        raise SystemExit(f"[{section.get('type')}] 这个连接的 type 是 {section.get('type')!r}，不是 duckdb，不用迁")
    path = section.get('path') or ''
    if not path or path in (':memory:', ''):
        raise SystemExit("db.conf 里这个连接没有 path，或者指向内存库：内存库退出进程就没了，没东西可迁")
    if not os.path.isabs(path):
        path = os.path.join(project_dir, path)          # finhack 运行时 cwd 是项目目录
    if not os.path.isfile(path):
        raise SystemExit(f"找不到 DuckDB 库文件 {path}")
    return path


def list_tables(src):
    rows = src.execute(
        "SELECT table_name FROM duckdb_tables() WHERE NOT internal AND schema_name = 'main' ORDER BY table_name").fetchall()
    return [r[0] for r in rows]


def column_info(src, table):
    rows = src.execute(
        "SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = ? ORDER BY column_index", [table]).fetchall()
    return rows


def _same_number(a, b):
    if a is None or b is None:
        return a is None and b is None
    if a != a and b != b:                                # 两边都是 NaN
        return True
    return abs(a - b) <= 1e-9 * max(1.0, abs(a), abs(b))


def verify(src, dst, table, columns):
    """两边行数、每列非空个数、数值列的和逐项比。返回不一致的说明列表（空列表 = 一致）。"""
    problems = []
    n_src = src.execute(f"SELECT count(*) FROM {_quote(table)}").fetchone()[0]
    # 目标库这边经 finhack 的 SQLite 适配器读：查询出错不抛、返回空列表（表没建出来就是这种情况）
    got = dst.select_to_list(f"SELECT count(*) AS n FROM {_quote(table)}")
    if not got:
        return [f"目标库里读不到表 {table}（没写进去，或查询出错，详见上面的日志）"]
    n_dst = got[0]['n']
    if n_src != n_dst:
        problems.append(f"行数不同：源 {n_src}，目标 {n_dst}")
        return problems
    numeric = {'TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT', 'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT',
               'FLOAT', 'DOUBLE', 'DECIMAL'}
    for name, typ in columns:
        name_q = _quote(name)
        c_src = src.execute(f"SELECT count({name_q}) FROM {_quote(table)}").fetchone()[0]
        got = dst.select_to_list(f"SELECT count({name_q}) AS n FROM {_quote(table)}")
        c_dst = got[0]['n'] if got else None
        if c_src != c_dst:
            problems.append(f"列 {name} 非空个数不同：源 {c_src}，目标 {c_dst}")
            continue
        if typ.upper() in numeric and c_src:
            s_src = src.execute(f"SELECT sum({name_q}) FROM {_quote(table)}").fetchone()[0]
            got = dst.select_to_list(f"SELECT sum({name_q}) AS s FROM {_quote(table)}")
            s_dst = got[0]['s'] if got else None
            if not _same_number(s_src, s_dst):
                problems.append(f"列 {name} 的和不同：源 {s_src}，目标 {s_dst}")
    return problems


def copy_table(src, dst, table, chunk_rows):
    columns = column_info(src, table)
    col_list = ", ".join(_quote(c) for c, _ in columns)
    try:
        top = src.execute(f"SELECT max(rowid) FROM {_quote(table)}").fetchone()[0]
        paged = top is not None
    except Exception:
        paged = False
    moved = 0
    if not paged:
        frames = [src.execute(f"SELECT {col_list} FROM {_quote(table)}").df()]
    else:
        frames = []
        lo = 0
        while lo <= top:                                  # rowid 的范围是 [0, max(rowid)]
            frame = src.execute(f"SELECT {col_list} FROM {_quote(table)} WHERE rowid >= ? AND rowid < ?",
                                [lo, lo + chunk_rows]).df()
            if not frame.empty:
                frames.append(frame)
            moved += len(frame)
            lo += chunk_rows
    for i, frame in enumerate(frames):
        if_exists = 'replace' if i == 0 else 'append'
        written = dst.safe_to_sql(frame, table, index=False, if_exists=if_exists, chunksize=5000)
        if written != len(frame):
            raise RuntimeError(f"表 {table}：这一批 {len(frame)} 行，适配器报告写了 {written} 行")
    return columns


def create_indexes(dst, table, columns):
    names = {c for c, _ in columns}
    made = []
    for col in INDEX_COLUMNS:
        if col in names:
            dst.exec_sql(f"CREATE INDEX IF NOT EXISTS idx_{table}_{col} ON {table}({col})")
            made.append(col)
    return made


def rewrite_conf(conf_path, text, connection, new_path_value):
    """只改 [connection] 这一段里的 type / path 两行；该段没有 path 行就在段末补一行。其它内容（含注释）原样保留。"""
    lines = text.splitlines(keepends=True)
    out, inside, done_type, done_path = [], False, False, False
    header = re.compile(r'^\s*\[[^\]]+\]\s*$')
    for line in lines:
        if header.match(line):
            if inside and not done_path:
                out.append(f"path={new_path_value}\n")
                done_path = True
            inside = line.strip().lower() == f"[{connection.lower()}]"
            out.append(line)
            continue
        if inside:
            stripped = line.lstrip()
            if not done_type and re.match(r'(?i)^type\s*=', stripped):
                indent = line[:len(line) - len(stripped)]
                out.append(f"{indent}type=sqlite\n")
                done_type = True
                continue
            if not done_path and re.match(r'(?i)^path\s*=', stripped):
                indent = line[:len(line) - len(stripped)]
                out.append(f"{indent}path={new_path_value}\n")
                done_path = True
                continue
        out.append(line)
    if inside and not done_path:
        out.append(f"path={new_path_value}\n")
    if not done_type:
        raise SystemExit(f"db.conf 的 [{connection}] 段里找不到 type= 这一行，没有改任何东西")
    if ''.join(out) == text:
        raise SystemExit("db.conf 本来就指向目标库，没有改任何东西")
    stamp = datetime.datetime.now().strftime('%Y%m%d-%H%M%S')
    backup = f"{conf_path}.bak-{stamp}"
    with open(backup, 'w', encoding='utf-8') as f:
        f.write(text)
    with open(conf_path, 'w', encoding='utf-8') as f:
        f.write(''.join(out))
    return backup


def main(argv=None):
    parser = argparse.ArgumentParser(description='把项目的 DuckDB 采集库迁到 SQLite')
    parser.add_argument('project_dir', help='项目目录（里面有 data/config/db.conf）')
    parser.add_argument('--connection', default='tushare', help='db.conf 里要迁的连接名（默认 tushare）')
    parser.add_argument('--target', default='', help='目标 .sqlite 文件路径（默认：旧库旁边、同名换后缀）')
    parser.add_argument('--chunk-rows', type=int, default=200_000, help='大表每批读多少行（默认 20 万）')
    parser.add_argument('--dry-run', action='store_true', help='只列出表和行数，不写任何东西')
    parser.add_argument('--keep-config', action='store_true', help='迁完不改写 db.conf')
    args = parser.parse_args(argv)

    try:
        import duckdb
        from finhack.library.db_adpter.sqlite_adapter import SQLiteAdapter
    except ImportError as e:
        raise SystemExit(f"缺少依赖（{e}）：请在装好 finhack 的 Python 环境里运行（pip install -e .）")

    project_dir = os.path.abspath(args.project_dir)
    conf_path = os.path.join(project_dir, 'data', 'config', 'db.conf')
    section, text = read_conf_section(conf_path, args.connection)
    source = resolve_source(project_dir, section)
    target = os.path.abspath(args.target) if args.target else \
        os.path.splitext(source)[0] + '.sqlite'
    if os.path.exists(target) and os.path.getsize(target) > 0:
        raise SystemExit(f"目标文件 {target} 已经有内容了，不覆盖：换个 --target，或先把它挪走")
    if os.path.normpath(target) == os.path.normpath(source):
        raise SystemExit("目标文件和源库是同一个文件")
    os.makedirs(os.path.dirname(target) or '.', exist_ok=True)

    _say(f"源库（只读）：{source}")
    _say(f"目标库：    {target}")
    src = duckdb.connect(source, read_only=True)
    try:
        tables = list_tables(src)
        if not tables:
            raise SystemExit("源库里没有表，没什么可迁的")
        total = 0
        for table in tables:
            n = src.execute(f"SELECT count(*) FROM {_quote(table)}").fetchone()[0]
            total += n
            _say(f"  {table:<48} {n:>12,} 行")
        _say(f"共 {len(tables)} 张表、{total:,} 行")
        if args.dry_run:
            _say("--dry-run：没有写任何东西")
            return 0

        t0 = time.time()
        dst = SQLiteAdapter({'path': target})
        failed = []
        for table in tables:
            try:
                columns = copy_table(src, dst, table, args.chunk_rows)
                problems = verify(src, dst, table, columns)
            except Exception as e:                    # 搬运中途出错：记为这张表失败，接着搬下一张
                problems = [f"搬运出错 {type(e).__name__}: {str(e)[:200]}"]
            if problems:
                failed.append(table)
                _say(f"  [失败] {table}：" + "；".join(problems))
                continue
            idx = create_indexes(dst, table, columns)
            _say(f"  [完成] {table}：{len(columns)} 列，索引 {', '.join(idx) if idx else '无'}")
        _say(f"搬完用时 {time.time() - t0:.1f} 秒")
    finally:
        src.close()

    if failed:
        _say(f"这些表两边对不上，数据没迁全：{', '.join(failed)}（目标库和 db.conf 都没动，排查后删掉 {target} 再跑）")
        return 2

    if args.keep_config:
        _say(f"--keep-config：db.conf 没改。要切到新库，把 [{args.connection}] 改成 type=sqlite、path={target}")
    else:
        rel = os.path.relpath(target, project_dir).replace(os.sep, '/')
        new_value = rel if not rel.startswith('..') else target
        backup = rewrite_conf(conf_path, text, args.connection, new_value)
        _say(f"已改写 {conf_path}（备份：{os.path.basename(backup)}）：[{args.connection}] → type=sqlite、path={new_value}")
    _say(f"旧库 {source} 没有动，确认新库没问题后可以自己删掉")
    return 0


if __name__ == '__main__':
    sys.exit(main())
