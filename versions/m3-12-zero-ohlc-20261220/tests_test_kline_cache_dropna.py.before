# -*- coding: utf-8 -*-
"""kline cache 与 collector save 导 CSV 的口径对齐：OHLC 不完整的行不进 parquet（M3-9，2026-12-19）。

背景：tushare 对一批指数 / 无成交的期货合约只返回 close（open/high/low 为空）。collector save 导 CSV 时
`dropna(subset=['open','high','low','close'])` 丢掉这些行，而 kline cache 直灌不丢——同一个市场
CSV 层干净、parquet 层 77% 是 NaN（生产实证：cn_index 1d 2026.parquet 1,283,360 行 OHL 全空）。
修之后：_create_parquet 写入前丢掉同一组列里有空值的行，重命名前校验的基准（行数、code 集合）按
丢完之后的数据算——整份都是空壳的 code 不会进 parquet，也不会让校验误判。append 模式合并时同样过滤。

全部用临时目录里的文件，不碰任何生产行情。"""
import importlib
import os
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

GOOD = "2024-01-02 09:30:00+08:00,{c},1.0,1.1,0.9,1.0,100,100.0"
GOOD2 = "2024-01-03 09:30:00+08:00,{c},1.0,1.2,1.0,1.1,100,110.0"
ONLY_CLOSE = "2024-01-04 09:30:00+08:00,{c},NaN,NaN,NaN,1.2,100,120.0"      # 上游只给 close
NO_CLOSE = "2024-01-05 09:30:00+08:00,{c},1.0,1.1,1.0,,100,120.0"            # close 空
NO_VOLUME = "2024-01-08 09:30:00+08:00,{c},1.1,1.2,1.0,1.15,,120.0"          # volume 空（不在过滤列内）


def _write_csv(source_dir, code, rows):
    os.makedirs(source_dir, exist_ok=True)
    with open(os.path.join(source_dir, f"{code}.csv"), 'w') as f:
        f.write('\n'.join(r.format(c=code) for r in rows) + '\n')


def _source(tmp_path, market='cn_index', year=2024):
    return os.path.join(str(tmp_path), 'market', 'kline', 'codebased', market, '1d', str(year))


def _target(tmp_path, market='cn_index', year=2024):
    return os.path.join(str(tmp_path), 'market', 'kline', 'codebased', market, '1d', f"{year}.parquet")


def _kline(tmp_path, monkeypatch, market, append=False):
    dk_mod = importlib.import_module('finhack.kline.default.default_kline')
    monkeypatch.setattr(dk_mod, 'DATA_DIR', str(tmp_path))
    monkeypatch.setattr(dk_mod.DefaultKline, '_setup_signal_handlers', lambda self: None)
    return dk_mod, dk_mod.DefaultKline(SimpleNamespace(
        market=market, freq='1d', year=2024, force=False, append=append))


def _table(target):
    return pq.read_table(target).to_pandas()


def test_create_skips_incomplete_rows_and_keeps_rename_check_consistent(tmp_path, monkeypatch):
    """混有只有 close 的行、close 为空的行：不完整的不写；OHLC 完整的（哪怕 volume 空）照写。"""
    _, k = _kline(tmp_path, monkeypatch, 'cn_index')
    sd = _source(tmp_path)
    _write_csv(sd, '000001.SH', [GOOD, GOOD2, ONLY_CLOSE, NO_CLOSE, NO_VOLUME])
    _write_csv(sd, '399001.SZ', [GOOD])
    _write_csv(sd, '931922.CSI', [ONLY_CLOSE, ONLY_CLOSE.replace('01-04', '01-05')])   # 整份都只有 close

    assert k._process_year('cn_index', '1d', 2024) is True, '有完整行就必须产出 parquet（不能被重命名前校验拦下）'

    t = _table(_target(tmp_path))
    assert len(t) == 4, f'应为 000001.SH 3 行 + 399001.SZ 1 行，实际 {len(t)} 行'
    assert set(t['code']) == {'000001.SH', '399001.SZ'}, '整份都是不完整行的 code 不应出现在 parquet 里'
    assert not t[['open', 'high', 'low', 'close']].isna().any().any()
    assert sorted(t[t.code == '000001.SH']['time'].astype(str).str[:10]) == ['2024-01-02', '2024-01-03', '2024-01-08']


def test_year_with_only_incomplete_rows_writes_no_parquet(tmp_path, monkeypatch):
    _, k = _kline(tmp_path, monkeypatch, 'cn_index')
    _write_csv(_source(tmp_path), '931922.CSI', [ONLY_CLOSE])
    assert k._process_year('cn_index', '1d', 2024) is False
    assert not os.path.exists(_target(tmp_path))
    assert not os.path.exists(_target(tmp_path) + '.tmp')


def test_all_complete_rows_unchanged(tmp_path, monkeypatch):
    """[guard] 没有不完整行时行为不变：行数、code 集合与 CSV 一致。"""
    _, k = _kline(tmp_path, monkeypatch, 'cn_index')
    _write_csv(_source(tmp_path), '000001.SH', [GOOD, GOOD2])
    _write_csv(_source(tmp_path), '399001.SZ', [GOOD, GOOD2])
    assert k._process_year('cn_index', '1d', 2024) is True
    t = _table(_target(tmp_path))
    assert len(t) == 4 and set(t['code']) == {'000001.SH', '399001.SZ'}


def test_append_filters_new_rows_and_cleans_legacy_ones(tmp_path, monkeypatch):
    """append 模式：新文件里不完整的行不追加；旧缓存里历史遗留的不完整行合并时一并清掉。"""
    dk_mod, k = _kline(tmp_path, monkeypatch, 'cn_index')
    sd = _source(tmp_path)
    _write_csv(sd, '000001.SH', [GOOD, GOOD2])
    assert k._process_year('cn_index', '1d', 2024) is True
    target = _target(tmp_path)
    # 模拟旧版本留下的缓存：里面有一条只有 close 的脏行
    legacy = _table(target)
    dirty = legacy.iloc[[0]].copy()
    dirty['time'] = dirty['time'] + pd.Timedelta(days=10)
    dirty[['open', 'high', 'low']] = None
    dirty['code'] = '801007.SI'
    pq.write_table(pa.Table.from_pandas(
        pd.concat([legacy, dirty], ignore_index=True), preserve_index=False), target)

    _write_csv(sd, '399001.SZ', [GOOD, ONLY_CLOSE])            # 新 code：1 行完整 + 1 行只有 close
    _write_csv(sd, '980142.CNI', [ONLY_CLOSE])                 # 新 code：整份只有 close
    _, k2 = _kline(tmp_path, monkeypatch, 'cn_index', append=True)
    k2._append_to_parquet(sd, target, ['000001.SH.csv', '399001.SZ.csv', '980142.CNI.csv'])

    t = _table(target)
    assert set(t['code']) == {'000001.SH', '399001.SZ'}, '只有 close 的新 code 不应被追加'
    assert not t[['open', 'high', 'low', 'close']].isna().any().any(), '旧缓存里的不完整行应被清掉'
    assert len(t[t.code == '399001.SZ']) == 1
    assert len(t[t.code == '000001.SH']) == 2


def test_append_when_every_new_file_is_incomplete_keeps_old_file(tmp_path, monkeypatch):
    _, k = _kline(tmp_path, monkeypatch, 'cn_index')
    sd = _source(tmp_path)
    _write_csv(sd, '000001.SH', [GOOD, GOOD2])
    assert k._process_year('cn_index', '1d', 2024) is True
    target = _target(tmp_path)
    before = _table(target)
    _write_csv(sd, '980142.CNI', [ONLY_CLOSE])
    _, k2 = _kline(tmp_path, monkeypatch, 'cn_index', append=True)
    k2._append_to_parquet(sd, target, ['000001.SH.csv', '980142.CNI.csv'])
    after = _table(target)
    assert len(after) == len(before) == 2 and set(after['code']) == {'000001.SH'}
    assert not os.path.exists(target + '.tmp') and not os.path.exists(target + '.merge.tmp')
