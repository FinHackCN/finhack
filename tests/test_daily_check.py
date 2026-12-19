# -*- coding: utf-8 -*-
"""每日数据体检（M3-4）回归守护——demo_project/scripts/daily_check.py。

体检脚本住在项目目录（运维脚本，同 build_index_stale_list.py / factor_timing_report.py），
不在 finhack 包内；这里按相对位置定位（源码树被拷贝/换挂载路径时仍指向本树），找不到则 skip。
两层：
  1) run_drill() 全套对赌（干净树零误报 + 逐项投放故障必检出 + 白名单/diff/滚动）；
  2) 关键纯函数细测（白名单匹配、滚动防误删、告警文本），失败时比 drill 布尔值更易定位。
"""
import datetime as dt
import importlib.util
import json
import os
import sys

import pytest

_PKG_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PKG_ROOT not in sys.path:
    sys.path.insert(0, _PKG_ROOT)

_SCRIPT = os.path.join(os.path.dirname(_PKG_ROOT), 'demo_project', 'scripts', 'daily_check.py')

if not os.path.exists(_SCRIPT):
    pytest.skip('demo_project/scripts/daily_check.py 不在本树旁（非开发机布局），跳过', allow_module_level=True)

_spec = importlib.util.spec_from_file_location('daily_check', _SCRIPT)
dc = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dc)


# ---------------------------------------------------------------- 1) 全套对赌
def test_drill_all_pass(capsys):
    """告警演练必须全过：任何一类检查失效（误报或漏报）都会在这里变红。"""
    ok = dc.run_drill(verbose=True)
    out = capsys.readouterr().out
    assert ok, 'daily_check 演练失败：\n' + '\n'.join(l for l in out.splitlines() if '❌' in l)


# ---------------------------------------------------------------- 2) 纯函数细测
def test_whitelist_matches_kind_market_freq_and_year():
    hit = dict(kind='year_gap', market='cn_option', freq='1d', year=2024)
    assert dc._is_whitelisted(hit) and 'convert_1m_to_1d' in dc._is_whitelisted(hit)
    # 白名单有年份限制：2023 不放行
    assert dc._is_whitelisted(dict(kind='year_gap', market='cn_option', freq='1d', year=2023)) is None
    # kind 不符不放行（同市场同年的 parquet_empty 是另一条规则，各自独立）
    assert dc._is_whitelisted(dict(kind='parquet_nan', market='cn_option', freq='1d', year=2024)) is None
    # 市场不符不放行
    assert dc._is_whitelisted(dict(kind='year_gap', market='cn_stock', freq='1d', year=2024)) is None
    # years=None 的条目对该市场该 kind 全年份放行（freshness_lag global_fx）
    assert dc._is_whitelisted(dict(kind='freshness_lag', market='global_fx', freq='1d'))


def test_rotate_only_removes_old_report_dirs(tmp_path):
    out = tmp_path / 'checks'
    today = dt.datetime(2026, 12, 19)
    d8 = lambda n: (today - dt.timedelta(days=n)).strftime('%Y%m%d')   # noqa: E731
    # 该删：31/40 天前的报告目录
    for n in (31, 40):
        (out / d8(n)).mkdir(parents=True)
        (out / d8(n) / 'report.json').write_text('{}')
    # 不该删：30 天前（保留期内）、今天的报告；以及任何非「8 位日期+report.json」形态的东西
    (out / d8(30)).mkdir(parents=True); (out / d8(30) / 'report.json').write_text('{}')
    (out / d8(0)).mkdir(parents=True); (out / d8(0) / 'report.json').write_text('{}')
    (out / 'notes').mkdir(); (out / 'notes' / 'x.txt').write_text('keep me')
    (out / d8(60)).mkdir()                                  # 老目录但没有 report.json（非自产形态）
    (out / 'latest.json').write_text('{}')
    removed = dc.rotate_reports(str(out), today.strftime('%Y%m%d'), 30)
    assert removed == sorted([d8(31), d8(40)])
    assert (out / 'notes' / 'x.txt').exists()
    assert (out / d8(60)).exists(), '非报告形态的目录不得删'
    assert (out / d8(30) / 'report.json').exists() and (out / d8(0) / 'report.json').exists()
    assert (out / 'latest.json').exists()


def test_format_alerts_renders_each_kind():
    rep = dict(date='20261219', report_path='/x/report.json',
               info={'duration_s': 1.5},
               new_alerts=[
                   dict(kind='year_gap', market='cn_future', freq='1d', year=2010, files=2, peer_median_files=600),
                   dict(kind='timebased_shell', market='cn_fund', freq='1d', year=2005, lines=1, file='a/b.csv'),
                   dict(kind='zero_byte', file='market/list/x.csv'),
                   dict(kind='freshness_lag', market='mb', freq='1d', latest='20261101', lag_days=18),
                   dict(kind='parquet_nan', market='us_stock', freq='1d', year=2026, nan_ratio=0.31),
                   dict(kind='parquet_missing_cols', market='x', freq='1d', year=2026, missing=['amount']),
               ],
               alerts=[], whitelisted=[])
    txt = dc.format_alerts(rep)
    for must in ('新增异常 6 项', 'year_gap｜年度断层 cn_future/1d 2010：仅 2 个文件（同侪中位 600）',
                 'timebased_shell｜日文件空壳 cn_fund/1d 2005：仅 1 行 a/b.csv',
                 'zero_byte｜空文件 market/list/x.csv',       # 无 market/freq 的项：不得渲染出孤立的「 / 」
                 'freshness_lag｜到货落后 mb/1d：最新 20261101，落后本机最新 18 天',
                 'parquet_nan｜parquet OHLC NaN 超阈 us_stock/1d 2026：0.31',
                 "parquet_missing_cols｜parquet 缺列 x/1d 2026：['amount']"):
        assert must in txt, must
    # 防回归：任何一行都不得出现「市场为空导致的孤立分隔符」
    assert not any(line.rstrip().endswith('/') or ' /' in line.split('｜', 1)[-1][:3]
                   for line in txt.splitlines() if line.startswith('  · ')), txt


def test_line_counter_matches_real_formats(tmp_path):
    p = tmp_path / 'day.csv'
    p.write_text('a,b\n' * 300)                     # 1m 日文件形态（多行，无尾部换行差异）
    assert dc._count_lines_fast(str(p)) == 300
    p.write_text('only,one\n')                      # 事故形态：仅 1 行
    assert dc._count_lines_fast(str(p)) == 1
    p.write_bytes(b'x\n' * 70000)                   # 超过 64KB 读窗：只需判定 ≥3，不必精确
    assert dc._count_lines_fast(str(p)) >= 3


# ---------------------------------------------------------------- 3) main 的退出码契约（夜链挂载依赖）
def test_main_exit_codes(tmp_path, monkeypatch):
    # 自身错误（root 不存在 → run 正常返回无异常；用非法 out 制造）——只需锁定契约：无新增=0
    root = tmp_path / 'data'
    rc = dc.main(['--root', str(root), '--out', str(tmp_path / 'checks')])
    assert rc == 0, '空数据根不应产生新增异常'
    rep = json.load(open(tmp_path / 'checks' / 'latest.json', encoding='utf-8'))
    assert rep['new_alerts'] == [] and 'duration_s' in rep['info']


def test_nan_ratio_big_file_row_group_sampling(tmp_path):
    """大 parquet 的有界抽样分支：必须走 row group 抽样（不全读），且 NaN 仍被检出。

    背景：1m 年度 parquet 单文件 ~680MB，整表 read_table 把体检进程吃到 28GB——此分支是防 OOM 的关键。
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    rows = [{'time': f'2026-01-{(i % 28) + 1:02d}', 'code': 'x', 'open': 1.0, 'high': 2.0,
             'low': 0.5, 'close': float('nan') if 50 <= i < 60 else 1.5, 'volume': 1, 'amount': 1.0}
            for i in range(200)]
    p = tmp_path / 'big.parquet'
    pq.write_table(pa.Table.from_pylist(rows), p, row_group_size=50)          # 4 个 row group（各 50 行）
    pf = pq.ParquetFile(p)
    md = pf.metadata
    assert md.num_row_groups == 4 and md.num_rows == 200

    # 触发大文件分支（阈值调到 50）：抽样组 = {首 rg0, 中 rg2(=4//2), 尾 rg3} → 150 行；
    # NaN 只放在 **未被抽中的 rg1**（i=50..59）→ 抽样看不到它（这正是抽样的固有盲区，如实用例固定下来）
    bad, n = dc._nan_ratio(pf, md, max_full_rows=50)
    assert n == 150 and n < md.num_rows, '必须走 row group 抽样，不得全读'
    assert bad == 0, 'NaN 在未抽中的 rg1，抽样组应看不到'

    # NaN 落在末组（rg3：i=190..199）→ 末组必抽 → 必被检出（夜链新追加的数据在尾部，这是最重要的保证）
    rows2 = [dict(r, close=float('nan') if 190 <= i < 200 else 1.5) for i, r in enumerate(rows)]
    pq.write_table(pa.Table.from_pylist(rows2), p, row_group_size=50)
    pf2, md2 = pq.ParquetFile(p), pq.ParquetFile(p).metadata
    bad2, n2 = dc._nan_ratio(pf2, md2, max_full_rows=50)
    assert bad2 == 10 and n2 == 150

    # 小文件全读分支：阈值内全量统计
    bad3, n3 = dc._nan_ratio(pf2, md2, max_full_rows=1000)
    assert bad3 == 10 and n3 == 200

    # 全读分支对 null 也计数（不只是 NaN）：从**干净行**出发，只把 open 前 5 行置 null
    clean = [dict(r, close=1.5) for r in rows]
    rows3 = [dict(r, open=None if i < 5 else 1.0) for i, r in enumerate(clean)]
    p3 = tmp_path / 'nulls.parquet'
    pq.write_table(pa.Table.from_pylist(rows3, schema=pa.schema([
        ('time', pa.string()), ('code', pa.string()), ('open', pa.float64()), ('high', pa.float64()),
        ('low', pa.float64()), ('close', pa.float64()), ('volume', pa.int64()), ('amount', pa.float64())])), p3)
    bad4, n4 = dc._nan_ratio(pq.ParquetFile(p3), pq.ParquetFile(p3).metadata)
    assert bad4 == 5 and n4 == 200
