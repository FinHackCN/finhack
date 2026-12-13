# -*- coding: utf-8 -*-
"""script/migrate_duckdb_to_sqlite.py：把项目的 DuckDB 采集库迁到 SQLite（B88 第二步的配套）。

12-13 之前新建的项目默认库是 DuckDB，之后改回 SQLite；已经用 DuckDB 建了库的项目靠这个脚本迁过来。
这里用真实的命令行（子进程）跑：先造一个带各种类型、带 NULL、带中文的 DuckDB 库，迁完逐列比对，
再看 db.conf 改得对不对（注释保留、只动那一段、有备份）、旧库还在、dry-run 什么都不写、不覆盖已有文件。
不联网、不碰任何生产库。"""
import datetime
import os
import sqlite3
import subprocess
import sys

import numpy as np
import pandas as pd
import pytest

pytest.importorskip('duckdb', reason='只有从 DuckDB 迁出时才用得到；未装则整文件跳过')

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, 'script', 'migrate_duckdb_to_sqlite.py')

CONF = """# 数据库与缓存连接配置。这一行注释迁完必须还在
# [tushare] 是采集库
[tushare]
type=duckdb
db=tushare
charset=utf8mb4
path=data/db/tushare.duckdb

[finhack]
type=mysql
host=127.0.0.1
port=3307
user=root
password=finhack
db=finhack
path=should_not_change.duckdb
"""


def _frame(n=7, seed=11):
    rng = np.random.default_rng(seed)
    close = rng.uniform(2, 400, n).round(4)
    df = pd.DataFrame({
        'ts_code': [f'{600000 + i:06d}.SH' for i in range(n)],
        'trade_date': ['20241231'] * n,
        'close': close,
        'vol': rng.integers(1_000, 5_000_000_000, n).astype('int64'),
        'name': ['平安银行', None, '万 科Ａ', '浦发银行', None, '贵州茅台', '中国平安'][:n],
        'flag': [True, False, True, None, True, False, True][:n],
        'day': [datetime.date(2024, 12, 31), None] + [datetime.date(2024, 12, 29)] * (n - 2),
    })
    df.loc[df.index[2], 'close'] = np.nan
    return df


@pytest.fixture
def project(tmp_path):
    (tmp_path / 'data' / 'config').mkdir(parents=True)
    (tmp_path / 'data' / 'db').mkdir()
    conf = tmp_path / 'data' / 'config' / 'db.conf'
    conf.write_text(CONF, encoding='utf-8')
    import duckdb
    from finhack.library.db_adpter.duckdb_adapter import DuckDBAdapter
    path = str(tmp_path / 'data' / 'db' / 'tushare.duckdb')
    adapter = DuckDBAdapter({'path': path})
    assert adapter.safe_to_sql(_frame(), 'astock_price_daily', index=False, if_exists='append') == 7
    assert adapter.safe_to_sql(_frame(5, 3), 'astock_price_weekly', index=False, if_exists='append') == 5
    con = duckdb.connect(path)                           # 一张 DuckDB 侧手工建的表：只有 ts_code / trade_date
    con.execute('CREATE TABLE astock_basic (ts_code VARCHAR, trade_date VARCHAR, list_date VARCHAR)')
    con.execute("INSERT INTO astock_basic VALUES ('000001.SZ', '20240102', '19910403'), (NULL, NULL, NULL)")
    con.close()
    return tmp_path


def _run(project, *extra, expect=0):
    env = dict(os.environ, PYTHONPATH=ROOT, PYTHONUNBUFFERED='1', FINHACK_LOG_LEVEL='CRITICAL')
    proc = subprocess.run([sys.executable, SCRIPT, str(project), *extra], capture_output=True, text=True, env=env,
                          cwd=str(project), timeout=180)
    assert proc.returncode == expect, f"rc={proc.returncode}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr[-1500:]}"
    return proc.stdout + proc.stderr                 # 用法错误（SystemExit）走 stderr


def _sqlite_rows(path, sql):
    con = sqlite3.connect(path)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


class TestMigration:
    def test_tables_come_over_with_their_values(self, project):
        out = _run(project)
        target = project / 'data' / 'db' / 'tushare.sqlite'
        assert target.exists()
        assert 'astock_price_daily' in out and '7 行' in out.replace(',', '')
        assert '[失败]' not in out
        df = pd.read_sql('SELECT * FROM astock_price_daily ORDER BY ts_code', sqlite3.connect(target))
        assert len(df) == 7
        assert df['close'].round(4).tolist()[:2] == [round(x, 4) for x in _frame()['close'].tolist()[:2]]
        assert bool(pd.isna(df['close'][2]))                                 # DuckDB 的 NULL → SQLite 的 NULL
        assert [v for v in df['vol'].tolist() if not pd.isna(v)] == [v for v in _frame()['vol'].tolist() if not pd.isna(v)]
        assert df['vol'].dtype == object or str(df['vol'].dtype).startswith('int')   # 超过 21.47 亿的成交量原样
        assert df['name'].tolist()[2] == '万 科Ａ' and bool(pd.isna(df['name'][1]))
        assert df['ts_code'].tolist() == _frame()['ts_code'].tolist()
        assert _sqlite_rows(target, 'SELECT count(*) FROM astock_price_weekly')[0][0] == 5
        assert _sqlite_rows(target, 'SELECT * FROM astock_basic ORDER BY ts_code') == \
            [(None, None, None), ('000001.SZ', '20240102', '19910403')]      # SQLite 排序 NULL 在前
        idx = _sqlite_rows(target, "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='astock_price_daily'")
        assert sorted(n for (n,) in idx if n.startswith('idx_')) == ['idx_astock_price_daily_trade_date',
                                                                    'idx_astock_price_daily_ts_code']
        assert _sqlite_rows(target, "SELECT count(*) FROM sqlite_master WHERE type='index' AND sql LIKE 'CREATE UNIQUE%'")[0][0] == 0

    def test_conf_is_rewritten_with_a_backup_and_other_sections_untouched(self, project):
        out = _run(project)
        conf = project / 'data' / 'config' / 'db.conf'
        text = conf.read_text(encoding='utf-8')
        assert '这一行注释迁完必须还在' in text
        assert 'type=sqlite\n' in text and 'path=data/db/tushare.sqlite\n' in text
        assert 'tushare.duckdb' not in text.split('[finhack]')[0]
        assert 'type=mysql' in text and 'path=should_not_change.duckdb' in text   # 别的段一字不动
        backups = list((project / 'data' / 'config').glob('db.conf.bak-*'))
        assert len(backups) == 1 and backups[0].read_text(encoding='utf-8') == CONF
        assert 'db.conf.bak-' in out

    def test_the_old_database_file_stays(self, project):
        before = (project / 'data' / 'db' / 'tushare.duckdb').read_bytes()
        _run(project)
        assert (project / 'data' / 'db' / 'tushare.duckdb').read_bytes() == before

    def test_small_chunks_give_the_same_rows(self, project):
        _run(project, '--chunk-rows=2')
        target = project / 'data' / 'db' / 'tushare.sqlite'
        assert _sqlite_rows(target, 'SELECT count(*) FROM astock_price_daily')[0][0] == 7

    def test_the_new_project_can_use_the_new_database_right_away(self, project, monkeypatch):
        """迁完按 finhack 的方式读：配置指向的库就是新库，适配器是 SQLite，数据读得出来。"""
        import finhack.library.log as Log
        _run(project)
        from finhack.library.config import Config
        from finhack.library.db import DB
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()
        monkeypatch.chdir(project)
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(project / 'data' / 'config') + os.sep)
        assert Config.get_config('db', 'tushare')['type'] == 'sqlite'
        rows = DB.select_to_list("SELECT count(*) AS n, sum(vol) AS v FROM astock_price_daily WHERE close IS NOT NULL", 'tushare')
        assert rows == [{'n': 6, 'v': int(_frame()['vol'].drop([2]).sum())}]
        assert type(DbAdapterFactory.get_adapter('tushare')).__name__ == 'SQLiteAdapter'
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()

    def test_dry_run_writes_nothing(self, project):
        out = _run(project, '--dry-run')
        assert 'dry-run：没有写任何东西' in out and 'astock_price_daily' in out
        assert not (project / 'data' / 'db' / 'tushare.sqlite').exists()
        assert (project / 'data' / 'config' / 'db.conf').read_text(encoding='utf-8') == CONF

    def test_keep_config_leaves_the_conf_alone(self, project):
        out = _run(project, '--keep-config')
        assert '--keep-config' in out
        assert (project / 'data' / 'config' / 'db.conf').read_text(encoding='utf-8') == CONF
        assert (project / 'data' / 'db' / 'tushare.sqlite').exists()

    def test_an_existing_target_is_never_overwritten(self, project):
        target = project / 'data' / 'db' / 'tushare.sqlite'
        target.write_bytes(b'not empty')
        out = _run(project, expect=1)
        assert '已经有内容了，不覆盖' in out
        assert target.read_bytes() == b'not empty'

    def test_a_custom_target_path(self, project):
        custom = project / 'elsewhere' / 'mine.sqlite'
        _run(project, f'--target={custom}')
        assert custom.exists()
        assert 'path=elsewhere/mine.sqlite' in (project / 'data' / 'config' / 'db.conf').read_text(encoding='utf-8')

    def test_refuses_when_the_connection_is_not_duckdb(self, project):
        conf = project / 'data' / 'config' / 'db.conf'
        conf.write_text(CONF.replace('[tushare]', '[other]') + '\n[tushare]\ntype=sqlite\npath=data/db/x.sqlite\n',
                        encoding='utf-8')
        out = _run(project, expect=1)
        assert '不是 duckdb，不用迁' in out

    def test_a_mismatch_is_reported_as_failure(self, project, monkeypatch):
        """核对不是走过场：让搬运少写一批，脚本必须报失败、退出码 2、db.conf 不动。"""
        code = open(SCRIPT, encoding='utf-8').read()
        needle = "            if not frame.empty:\n                frames.append(frame)\n"
        patched = code.replace(needle, needle.replace("frames.append(frame)", "pass  # 【测试注入】这一批丢了"))
        assert patched != code
        broken = project / 'broken_migrate.py'
        broken.write_text(patched, encoding='utf-8')
        env = dict(os.environ, PYTHONPATH=ROOT, PYTHONUNBUFFERED='1', FINHACK_LOG_LEVEL='CRITICAL')
        proc = subprocess.run([sys.executable, str(broken), str(project)], capture_output=True, text=True, env=env,
                              cwd=str(project), timeout=180)
        assert proc.returncode == 2, proc.stdout + proc.stderr[-800:]
        assert '[失败]' in proc.stdout and 'astock_price_daily' in proc.stdout
        assert (project / 'data' / 'config' / 'db.conf').read_text(encoding='utf-8') == CONF
