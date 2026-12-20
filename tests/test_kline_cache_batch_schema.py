# -*- coding: utf-8 -*-
"""kline cache 分批写入的 schema 一致性与失败信号（M3-14，2026-12-21）。

背景：finhack-dc 每晚 21:30 对 cn_stock / us_stock / hk_stock 的当年 1m parquet「先删后建」。12-20 起 cn_stock 与 us_stock
建不出来，而调度日志记成「✅ cn_stock 1m 2026 ()」：
① pyarrow 报 Table schema does not match——M3-9 / M3-12 加的行过滤让「丢过行的批次」index 变成 Int64Index，
   pa.Table.from_pandas 多带一列 __index_level_0__；没丢过行的批次仍是 RangeIndex、不带这一列。首批恰好没有坏行时，
   第二批一写入就不匹配，整个年份的 parquet 建不出来（cn_stock / us_stock 当年 1m 缓存因此缺失）。
② 建失败时 `finhack kline cache` 退出码仍是 0，调度脚本只看退出码。
全部用临时目录里的文件，不碰任何生产行情。"""
import importlib
import os
import subprocess
import sys
from types import SimpleNamespace

import pyarrow.parquet as pq

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GOOD = "2024-01-02 09:30:00+08:00,{c},1.0,1.1,0.9,1.0,100,100.0"
GOOD2 = "2024-01-03 09:30:00+08:00,{c},1.0,1.2,1.0,1.1,100,110.0"
ONLY_CLOSE = "2024-01-04 09:30:00+08:00,{c},NaN,NaN,NaN,1.2,100,120.0"      # 上游只给 close：会被丢


def _write_csv(source_dir, code, rows):
    os.makedirs(source_dir, exist_ok=True)
    with open(os.path.join(source_dir, f"{code}.csv"), 'w') as f:
        f.write('\n'.join(r.format(c=code) for r in rows) + '\n')


def _source(tmp_path, market='cn_stock', year=2024):
    return os.path.join(str(tmp_path), 'market', 'kline', 'codebased', market, '1d', str(year))


def _target(tmp_path, market='cn_stock', year=2024):
    return os.path.join(str(tmp_path), 'market', 'kline', 'codebased', market, '1d', f"{year}.parquet")


def _kline(tmp_path, monkeypatch, market):
    dk_mod = importlib.import_module('finhack.kline.default.default_kline')
    monkeypatch.setattr(dk_mod, 'DATA_DIR', str(tmp_path))
    monkeypatch.setattr(dk_mod.DefaultKline, '_setup_signal_handlers', lambda self: None)
    return dk_mod, dk_mod.DefaultKline(SimpleNamespace(market=market, freq='1d', year=2024, force=False, append=False))


def _cli(argv, cwd, env):
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=180)


def test_batches_with_and_without_dropped_rows_share_one_schema(tmp_path, monkeypatch):
    """首批 50 个文件没有坏行（index 还是 RangeIndex）、第二批丢过行：两批必须落进同一个 parquet。"""
    _, k = _kline(tmp_path, monkeypatch, 'cn_stock')
    sd = _source(tmp_path)
    for i in range(50):
        _write_csv(sd, f'{i:06d}.SZ', [GOOD, GOOD2])
    _write_csv(sd, '600000.SH', [GOOD, ONLY_CLOSE])
    assert k._process_year('cn_stock', '1d', 2024) is True, '第二批写入时 schema 不匹配，整个年份没有建出来'
    names = pq.read_schema(_target(tmp_path)).names
    assert '__index_level_0__' not in names, names          # 与历史 parquet 同一格式：不带 pandas 索引列
    t = pq.read_table(_target(tmp_path)).to_pandas()
    assert len(t) == 101 and set(t['code']) == {f'{i:06d}.SZ' for i in range(50)} | {'600000.SH'}
    assert not t[['open', 'high', 'low', 'close']].isna().any().any()


def test_batches_in_the_other_order_share_one_schema(tmp_path, monkeypatch):
    """反过来：首批丢过行、第二批没丢，同样要一致。"""
    _, k = _kline(tmp_path, monkeypatch, 'cn_stock')
    sd = _source(tmp_path)
    for i in range(50):
        _write_csv(sd, f'{i:06d}.SZ', [GOOD, ONLY_CLOSE])
    _write_csv(sd, '600000.SH', [GOOD, GOOD2])
    assert k._process_year('cn_stock', '1d', 2024) is True
    assert '__index_level_0__' not in pq.read_schema(_target(tmp_path)).names
    assert len(pq.read_table(_target(tmp_path))) == 52          # 50 个文件各剩 1 行 + 600000.SH 2 行


def test_cache_returns_none_when_nothing_to_do_or_done(tmp_path, monkeypatch):
    """「没事可做」（年份目录不存在 / 没有 CSV / 缓存已是最新）与「建成」都不算失败：返回 None、CLI rc=0
    （B11 裁决 A 的口径：没事可做 ≠ 失败）。"""
    _, k = _kline(tmp_path, monkeypatch, 'cn_stock')
    assert k.cache() is None                      # 年份目录不存在
    os.makedirs(_source(tmp_path))
    assert k.cache() is None                      # 没有 CSV
    _write_csv(_source(tmp_path), '000001.SZ', [GOOD])
    assert k.cache() is None                      # 建成
    assert os.path.exists(_target(tmp_path))
    assert k.cache() is None                      # 缓存已是最新（跳过）


def test_cache_returns_3_when_source_files_yield_no_parquet(tmp_path, monkeypatch):
    """有源文件却一行都没写进去（整年都是不完整行）：返回 3，不能当成功。"""
    _, k = _kline(tmp_path, monkeypatch, 'cn_stock')
    _write_csv(_source(tmp_path), '000001.SZ', [ONLY_CLOSE])
    assert k.cache() == 3
    assert not os.path.exists(_target(tmp_path))


def test_cache_returns_3_when_processing_raises(tmp_path, monkeypatch):
    """处理途中抛错（磁盘满 / schema 不匹配……）：返回 3。"""
    _, k = _kline(tmp_path, monkeypatch, 'cn_stock')
    _write_csv(_source(tmp_path), '000001.SZ', [GOOD])

    def boom(*a, **kw):
        raise RuntimeError('disk full')
    monkeypatch.setattr(k, '_create_parquet', boom)
    assert k.cache() == 3


def test_cli_cache_exits_nonzero_when_build_fails(tmp_path):
    """调度脚本只看退出码：有源文件却没建成时进程必须以 3 退出（原来是 0，日志记成 ✅）；
    合法但该年份没数据仍是 0（没事可做 ≠ 失败）。"""
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    proj = tmp_path / 'proj'
    r = _cli(['project', 'create', '-p', str(proj)], tmp_path, env)
    assert r.returncode == 0, r.stderr[-400:]
    _write_csv(os.path.join(str(proj), 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', '2024'), '000001.SZ', [ONLY_CLOSE])
    common = ['--project_path=' + str(proj)]
    r = _cli(['kline', 'cache', '--market=cn_stock', '--freq=1d', '--year=2024'] + common, proj, env)
    assert r.returncode == 3, (r.returncode, (r.stdout + r.stderr)[-500:])
    assert '没建成 parquet' in r.stdout + r.stderr
    r = _cli(['kline', 'cache', '--market=cn_stock', '--freq=1d', '--year=2025'] + common, proj, env)
    assert r.returncode == 0, (r.returncode, (r.stdout + r.stderr)[-500:])
