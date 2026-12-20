# -*- coding: utf-8 -*-
"""M3-12（2026-12-20）：开/高/低/收任一 ≤ 0 的行不进 CSV / parquet——三处清洗同一口径。

背景：清洗规则原来只有「OHLC 任一为空就丢」。tushare 对当天没有成交的合约 / 可转债给的不是空值，而是
open=high=low=0、close=昨收、vol=0（futures_daily 18,475 行、cb_daily 11,732 行实测，如 ZC2708.ZCE 2026 年
库里 88 天、有成交 0 天）。这种行能过 dropna，原样进了 CSV / parquet / timebased 三层——get_klines 读出来
开高低就是 0；撮合层对 0 价订单是「价格无效跳过」，不会以 0 成交，但策略里用开/高/低的逻辑（止损、指标）会读到 0。
用户裁决（2026-12-20）：丢弃。三处生产清洗同步改：collector save 导 CSV、build_codebased_parquet 建 parquet、
kline cache（_create_parquet 与 append 合并）。

数据口径：null 仍然丢；任一 ≤ 0 也丢（含负价格的价差合约，按规则一并丢）；volume=0 / amount=0 但价格正常的行照留。
全部用临时目录 / 临时库，不碰生产行情。"""
import importlib.util
import os
import sqlite3
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

_PKG_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PKG_ROOT not in sys.path:
    sys.path.insert(0, _PKG_ROOT)

GOOD = ('A2601.DCE', '20240102', 10.0, 11.0, 9.5, 10.5, 100, 1000.0)        # 正常
NO_VOL = ('A2605.DCE', '20240103', 10.0, 10.2, 9.9, 10.1, 0, 0.0)          # 没成交但四个价都在 → 留
ZERO_OHL = ('ZC2708.ZCE', '20240102', 0.0, 0.0, 0.0, 801.4, 0, 0.0)        # 无成交日：开高低=0、收盘=昨收
LOW_ZERO = ('PB2602.SHF', '20240103', 10.0, 11.0, 0.0, 10.5, 5, 50.0)      # 只有 low = 0
NEG = ('SCTASL.INE', '20240103', 0.1, 0.1, -0.1, -0.1, 2, 196.72)          # 负价格的价差合约（按规则一并丢）
NULL_OHL = ('931922.CSI', '20240102', None, None, None, 1234.0, None, None)  # 上游只给 close（既有规则就丢）
COLS = ['ts_code', 'trade_date', 'open', 'high', 'low', 'close', 'vol', 'amount']
ROWS = [GOOD, ZERO_OHL, LOW_ZERO, NEG, NULL_OHL, NO_VOL]


def _frame(rows=ROWS, cols=COLS):
    return pd.DataFrame(rows, columns=cols)


def _assert_clean(t):
    ohlc = t[['open', 'high', 'low', 'close']]
    assert not ohlc.isna().any().any(), '不应有空值行'
    assert bool((ohlc > 0).all().all()), '不应有 ≤ 0 的价格行'


# ---------------------------------------------------------------- 1) collector save 导 CSV / timebased 的清洗

class TestCollectorSave:
    def test_zero_and_negative_price_rows_are_dropped(self):
        from finhack.collector.tushare.save import TushareSaver
        s = TushareSaver.__new__(TushareSaver)                 # 只用到纯函数方法，不走 __init__（不读配置）
        out = s._process_dataframe_batch(_frame(), s._get_column_mapping('futures_daily'), 'cn_future',
                                         '%Y-%m-%d 09:30:00+08:00')
        assert sorted(out.code) == ['A2601.DCE', 'A2605.DCE'], '开高低=0 / low=0 / 负价格 / 空值的行都要丢，价格正常的不受影响'
        _assert_clean(out)
        assert out.time.iloc[0] == '2024-01-02 09:30:00+08:00'   # 映射与时间格式不变
        assert len(_frame()) - len(out) == 4                      # 6 行进 → 2 行出：丢了 4 行


# ---------------------------------------------------------------- 2) build_codebased_parquet 建 parquet 的清洗

@pytest.fixture
def bcp():
    p = os.path.join(os.path.dirname(_PKG_ROOT), 'demo_project', 'scripts', 'build_codebased_parquet.py')
    if not os.path.exists(p):
        pytest.skip('demo_project/scripts/build_codebased_parquet.py 不在本树旁（非开发机布局），跳过')
    spec = importlib.util.spec_from_file_location('build_codebased_parquet', p)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestBuildParquet:
    def test_drop_incomplete_ohlc_drops_zero_and_negative(self, bcp, capsys):
        out = bcp.drop_incomplete_ohlc(_frame().rename(columns={'ts_code': 'code'}), 'futures_daily 2024')
        assert sorted(out.code) == ['A2601.DCE', 'A2605.DCE']
        _assert_clean(out)
        assert '丢弃 4 行' in capsys.readouterr().out

    def test_from_db_to_parquet_has_no_zero_price_rows(self, bcp, tmp_path, monkeypatch):
        sq = str(tmp_path / 't.sqlite')
        con = sqlite3.connect(sq)
        con.execute('CREATE TABLE futures_daily (ts_code TEXT, trade_date TEXT, open REAL, high REAL, low REAL, close REAL, vol REAL, amount REAL)')
        con.executemany('INSERT INTO futures_daily VALUES (?,?,?,?,?,?,?,?)', ROWS)
        con.commit()
        con.close()
        monkeypatch.setattr(bcp, 'DB', sq)
        monkeypatch.setattr(bcp, 'KLINE', str(tmp_path))
        d = bcp.from_db('futures_daily', '2024')
        assert sorted(d.code) == ['A2601.DCE', 'A2605.DCE'], '从 DB 建 parquet 时开高低=0 的行不应带进去'
        p = bcp.write_parquet('cn_future', 2024, d)
        _assert_clean(pq.read_table(p).to_pandas())

    def test_from_timebased_to_parquet_has_no_zero_price_rows(self, bcp, tmp_path, monkeypatch):
        dd = tmp_path / 'timebased' / 'global_cryptospot' / '1d' / '2024' / '01' / '02'
        dd.mkdir(parents=True)
        lines = [f'2024-01-02 09:30:00+08:00,{r[0]},{r[2]},{r[3]},{r[4]},{r[5]},{r[6]},{r[7]}' for r in ROWS]
        (dd / 'global_cryptospot_kline_merged.csv').write_text('\n'.join(lines) + '\n', encoding='utf-8')
        monkeypatch.setattr(bcp, 'KLINE', str(tmp_path))
        d = bcp.from_timebased('global_cryptospot', '2024')
        assert sorted(d.code) == ['A2601.DCE', 'A2605.DCE']
        _assert_clean(d)
