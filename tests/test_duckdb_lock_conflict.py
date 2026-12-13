# -*- coding: utf-8 -*-
"""DuckDB 库文件被另一个进程占用时，适配器要快失败、说清楚（B99，2026-12-13 对比实测后修）。

DuckDB 同一时间只允许一个进程打开库文件——别的进程连只读都打不开，撞上是立即失败（约 3 毫秒）。
这是引擎固有的，改适配器救不回来；能改的是「撞上之后怎么表现」：

修之前：锁冲突的报错末尾带一个网址 …/connect/concurrency，dbMonitor 按 connect 这个词把它当成可重试错误，
等 1、2、4、8、16 秒共 31 秒，最后返回空结果 / None——调用方等了半分钟，还以为查询本身没有数据。
修之后：适配器自己先快速重试一小会儿（采集写一批只要几十毫秒，多半等得过去）；仍不行就立刻报出
「库文件正被另一个进程（PID …）打开」，按原语义返回空结果，不再拖 31 秒。
用真实的子进程持锁；不联网、不碰任何生产库。"""
import os
import subprocess
import sys
import time

import pandas as pd
import pytest

pytest.importorskip('duckdb', reason='DuckDB 是可选的采集库后端；未装则整文件跳过')

from finhack.library.db import DB  # noqa: E402
from finhack.library.db_adpter.adapter_factory import DbAdapterFactory  # noqa: E402
import finhack.library.log as Log  # noqa: E402

pytestmark = pytest.mark.timeout(120)

_HOLDER = r'''
import sys, time, duckdb
path, marker, hold = sys.argv[1], sys.argv[2], float(sys.argv[3])
con = duckdb.connect(path)
con.execute("CREATE TABLE IF NOT EXISTS held(i INTEGER)")
con.execute("INSERT INTO held VALUES (1)")
open(marker, "w").close()
time.sleep(hold)
con.close()
'''


@pytest.fixture
def duck(tmp_path, monkeypatch):
    cfg = tmp_path / 'config'
    cfg.mkdir()
    path = tmp_path / 't.duckdb'
    (cfg / 'db.conf').write_text(f'[tushare]\ntype=duckdb\ndb=tushare\npath={path}\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()
    yield str(path)
    DbAdapterFactory._adapters.clear()
    DB._adapters.clear()


@pytest.fixture
def logs():
    msgs = []
    hid = Log.logger.add(lambda m: msgs.append((m.record['level'].name, m.record['message'])), level='DEBUG')
    yield msgs
    Log.logger.remove(hid)


def _hold(path, seconds):
    """起一个子进程打开库并持有 seconds 秒；等它真的拿到锁（写出标记文件）后返回进程对象。"""
    marker = path + '.held'
    proc = subprocess.Popen([sys.executable, '-c', _HOLDER, path, marker, str(seconds)])
    deadline = time.time() + 30
    while not os.path.exists(marker):
        if proc.poll() is not None or time.time() > deadline:
            proc.kill()
            pytest.fail(f'子进程没能持有库文件（rc={proc.poll()}）')
        time.sleep(0.02)
    time.sleep(0.1)                       # 让 INSERT 也做完
    return proc


class TestWhileAnotherProcessHoldsTheFile:
    def test_a_query_fails_fast_and_says_why(self, duck, logs):
        holder = _hold(duck, 8)
        try:
            t = time.perf_counter()
            rows = DB.select_to_list('SELECT * FROM held', 'tushare')
            took = time.perf_counter() - t
            assert rows == []                                     # 历史语义不变：失败给空结果
            assert took < 4, f'撞锁后等了 {took:.1f} 秒才返回（修之前 31 秒）'
            assert took >= 0.9, '应该先快速重试约 1 秒再放弃'
            errors = [m for lvl, m in logs if lvl == 'ERROR']
            assert any('正被另一个进程' in m and 'PID' in m for m in errors), errors
            assert not any('达到最大重试次数' in m for m in errors)      # 没有再交给 dbMonitor 慢重试
        finally:
            holder.kill()
            holder.wait()

    def test_every_read_path_fails_the_same_way(self, duck, logs):
        holder = _hold(duck, 8)
        try:
            assert DB.select('SELECT * FROM held', 'tushare') == []
            assert DB.select_to_df('SELECT * FROM held', 'tushare').empty
            assert DB.select_one('SELECT * FROM held', 'tushare') is None
        finally:
            holder.kill()
            holder.wait()

    def test_it_goes_through_once_the_other_process_is_done(self, duck):
        holder = _hold(duck, 0.5)
        try:
            t = time.perf_counter()
            deadline = t + 10
            while True:
                rows = DB.select_to_list('SELECT * FROM held', 'tushare')
                if rows:
                    break
                assert time.perf_counter() < deadline, '子进程已经放开，查询还是一直失败'
                time.sleep(0.05)
            assert rows == [{'i': 1}]
        finally:
            holder.kill()
            holder.wait()

    def test_get_engine_raises_the_typed_error(self, duck):
        from finhack.library.db_adpter.duckdb_adapter import DuckDBAdapter, DuckDBLockConflictError
        adapter = DbAdapterFactory.get_adapter('tushare')
        holder = _hold(duck, 8)
        try:
            with pytest.raises(DuckDBLockConflictError, match='正被另一个进程'):
                adapter._connect()
            # 经 dbMonitor 的 get_engine：历史语义（失败返回 None）不变，但不再等 31 秒
            t = time.perf_counter()
            assert adapter.get_engine() is None
            assert time.perf_counter() - t < 4
        finally:
            holder.kill()
            holder.wait()

    def test_a_write_falls_back_to_zero_rows_and_nothing_is_left_behind(self, duck, logs):
        holder = _hold(duck, 8)
        try:
            n = DB.safe_to_sql(pd.DataFrame({'a': [1.0, 2.0]}), 'w', 'tushare', index=False, if_exists='append')
            assert n == 0
        finally:
            holder.kill()
            holder.wait()
        assert not DB.table_exists('w', 'tushare')
        assert any('正被另一个进程' in m for lvl, m in logs if lvl == 'ERROR')
