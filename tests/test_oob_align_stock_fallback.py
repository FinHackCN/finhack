# -*- coding: utf-8 -*-
"""数据源回归测试（2026-12-12，走查 B62）：参考 CSV 不在时，AStock.alignStockFactors 按 db= 参数从库里读表。

背景：alignStockFactors 只认 data/market/reference/cn_stock/<表>.csv，db= 参数是个死参数；而 collector/tushare/save.py 的
「表 → CSV」映射里没有 astock_price_moneyflow / astock_price_limit_list / stock_finhack_rim——模板里的
volumeprice.moneyflow / limit、mix_myfactors.rim 在任何项目里都算不出来（生产项目里这些指标的 pkl 一个都没有），
数据其实都在库里（tushare.sqlite 的资金流表 1448 万行、finhackcn 库的 RIM 表 151 万行）。
现在：CSV 不在就按 db 从库里读区间内的行，同一个进程同一区间只读一次，ts_code 补成 code。

全部合成数据：参考目录是空的临时目录；库接口是记录桩。
"""
import os

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

import finhack  # noqa: E402 —— 防呆：被测的 finhack 必须是本树
assert os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__))) == ROOT, finhack.__file__

CODES = ['000001.SZ', '600000.SH']
DAYS = pd.bdate_range('2024-01-02', periods=5)


def _frame():
    idx = pd.MultiIndex.from_product([DAYS, CODES], names=['time', 'code'])
    return pd.DataFrame({'close': np.linspace(10, 11, len(idx))}, index=idx)


def _table_rows():
    rows = []
    for code in CODES:
        for i, d in enumerate(DAYS):
            rows.append((code, int(d.strftime('%Y%m%d')), float(len(rows))))      # ts_code, trade_date, buy_sm_vol
    rows.append(('000001.SZ', 20231229, -1.0))                                     # 区间外的行（库接口的桩不过滤，引擎侧按交易日对齐）
    return pd.DataFrame(rows, columns=['ts_code', 'trade_date', 'buy_sm_vol'])


@pytest.fixture
def env(monkeypatch, tmp_path):
    import finhack.market.astock.tushare.astock as A
    from finhack.library.db import DB
    monkeypatch.setattr(A, 'DATA_DIR', str(tmp_path))            # 没有任何参考 CSV
    A._TABLE_CACHE.clear()
    state = {'calls': [], 'result': _table_rows()}

    def fake_select(sql, connection='default'):
        state['calls'].append((sql, connection))
        if isinstance(state['result'], Exception):
            raise state['result']
        return state['result']

    monkeypatch.setattr(DB, 'select_to_df', staticmethod(fake_select))
    yield A, state
    A._TABLE_CACHE.clear()


class TestAlignStockFactorsFromDb:
    def test_reads_window_from_db_when_csv_is_missing(self, env):
        A, state = env
        out = A.alignStockFactors(_frame(), 'astock_price_moneyflow', 'trade_date', filed='*', conv=0, db='tushare')
        assert list(out.index.names) == ['time', 'code']
        assert len(out) == len(DAYS) * len(CODES)
        assert sorted(out.columns) == ['buy_sm_vol', 'close', 'trade_date', 'ts_code']
        # 值按（标的, 交易日）对齐：第一只标的第一天的 buy_sm_vol 是表里它的第一行
        s = out.xs('000001.SZ', level='code').sort_index()
        assert s['buy_sm_vol'].iloc[0] == 0.0 and s['close'].notna().all()
        assert state['calls'] == [("SELECT * FROM astock_price_moneyflow WHERE trade_date >= '20240102' AND trade_date <= '20240108'", 'tushare')]

    def test_same_window_is_read_once_per_process(self, env):
        A, state = env
        A.alignStockFactors(_frame(), 'astock_price_moneyflow', 'trade_date', filed='*', conv=0, db='tushare')
        A.alignStockFactors(_frame(), 'astock_price_moneyflow', 'trade_date', filed='*', conv=0, db='tushare')
        assert len(state['calls']) == 1

    def test_filed_keeps_only_requested_columns(self, env):
        """RIM 表（finhackcn 库，日期列叫 date，代码列叫 code）：只取 filed 里的列，按交易日对齐。"""
        A, state = env
        rows = [(c, c, '名称', '行业', float(10 * j + i), int(d.strftime('%Y%m%d')))
                for j, c in enumerate(CODES) for i, d in enumerate(DAYS)]
        state['result'] = pd.DataFrame(rows, columns=['code', 'ts_code', 'name', 'industry', 'vp', 'date'])
        out = A.alignStockFactors(_frame(), 'stock_finhack_rim', 'date', filed='name,industry,vp', conv=1, db='finhackcn')
        assert state['calls'] == [("SELECT * FROM stock_finhack_rim WHERE date >= '20240102' AND date <= '20240108'", 'finhackcn')]
        assert {'name', 'industry', 'vp'} <= set(out.columns) and 'ts_code' not in out.columns
        s = out.xs('600000.SH', level='code').sort_index()
        assert list(s['vp']) == [10.0, 11.0, 12.0, 13.0, 14.0] and (s['name'] == '名称').all()

    def test_without_db_returns_original_frame_and_prints_hint(self, env, capsys):
        A, state = env
        df = _frame()
        out = A.alignStockFactors(df, 'astock_price_moneyflow', 'trade_date', filed='*', conv=0)
        assert state['calls'] == []
        assert 'buy_sm_vol' not in out.columns and len(out) == len(df)
        assert '既没有参考 CSV' in capsys.readouterr().out

    def test_illegal_table_name_never_reaches_the_db(self, env):
        A, state = env
        A.alignStockFactors(_frame(), 'astock_price_moneyflow; DROP TABLE x', 'trade_date', filed='*', conv=0, db='tushare')
        assert state['calls'] == []

    def test_db_error_or_empty_table_is_reported_not_raised(self, env, capsys):
        A, state = env
        state['result'] = RuntimeError('连不上库')
        out = A.alignStockFactors(_frame(), 'astock_price_moneyflow', 'trade_date', filed='*', conv=0, db='tushare')
        assert 'buy_sm_vol' not in out.columns and '没能从库' in capsys.readouterr().out
        A._TABLE_CACHE.clear()
        state['result'] = pd.DataFrame()
        out = A.alignStockFactors(_frame(), 'astock_price_moneyflow', 'trade_date', filed='*', conv=0, db='tushare')
        assert 'buy_sm_vol' not in out.columns and '没有读到行' in capsys.readouterr().out

    def test_csv_still_wins_when_present(self, env, tmp_path):
        """有参考 CSV 的表照旧读 CSV，不碰库。"""
        A, state = env
        d = tmp_path / 'market' / 'reference' / 'cn_stock'
        d.mkdir(parents=True)
        _table_rows().rename(columns={'ts_code': 'code'}).to_csv(d / 'astock_price_moneyflow.csv', index=False)
        out = A.alignStockFactors(_frame(), 'astock_price_moneyflow', 'trade_date', filed='*', conv=0, db='tushare')
        assert state['calls'] == [] and 'buy_sm_vol' in out.columns

    def test_dashed_dates_from_mysql_are_normalised(self, env):
        """MySQL 的 DATE 列读出来是 2026-01-05：要与行情的 20260105 对得上（生产实测 RIM 表整列空）。"""
        A, state = env
        rows = [(c, c, '行业', float(i), d.strftime('%Y-%m-%d')) for c in CODES for i, d in enumerate(DAYS)]
        state['result'] = pd.DataFrame(rows, columns=['code', 'ts_code', 'industry', 'vp', 'date'])
        out = A.alignStockFactors(_frame(), 'stock_finhack_rim', 'date', filed='vp', conv=1, db='finhackcn')
        s = out.xs('000001.SZ', level='code').sort_index()
        assert list(s['vp']) == [0.0, 1.0, 2.0, 3.0, 4.0]

    def test_code_without_suffix_and_numeric_strings(self, env):
        """生产实测：stock_finhack_rim 的 code 是 000001（不带后缀）、ts_code 才是 000001.SZ；vp / vep 在库里读成了字符串。"""
        A, state = env
        rows = [(c.split('.')[0], c, '行业', str(10 * i), int(d.strftime('%Y%m%d'))) for c in CODES for i, d in enumerate(DAYS)]
        state['result'] = pd.DataFrame(rows, columns=['code', 'ts_code', 'industry', 'vp', 'date'])
        out = A.alignStockFactors(_frame(), 'stock_finhack_rim', 'date', filed='vp', conv=1, db='finhackcn')
        s = out.xs('600000.SH', level='code').sort_index()
        assert list(s['vp']) == [0, 10, 20, 30, 40] and s['vp'].dtype.kind in 'if'      # 转回数值（整数串 → int，小数串 → float）

    def test_rows_without_a_table_row_keep_their_code(self, env):
        """生产实测：某些交易日对不上表里的行时 ts_code 是 NaN，原实现把 code 覆盖成 NaN → (time, code) 重复、指标模块赋值失败。"""
        A, state = env
        base = _table_rows()
        # 两只标的的第 1 天（区间第一天）都没有数据：向前填充填不了，原实现把这一天的 code 改成 NaN，
        # 两行 (同一天, NaN) 挤在一起 → (time, code) 重复（生产实测：资金流组全市场 270 行）
        state['result'] = base[base['trade_date'] != int(DAYS[0].strftime('%Y%m%d'))]
        out = A.alignStockFactors(_frame(), 'astock_price_moneyflow', 'trade_date', filed='*', conv=0, db='tushare')
        assert out.index.is_unique and len(out) == len(_frame())
        assert set(out.index.get_level_values('code').unique()) == set(CODES)
        # 表里 600000 的五天是 5,6,7,8,9，去掉第 1 天；第一天填不了是 NaN，之后照常 6,7,8,9
        s = out.xs('600000.SH', level='code').sort_index()
        assert pd.isna(s['buy_sm_vol'].iloc[0]) and list(s['buy_sm_vol'].iloc[1:]) == [6.0, 7.0, 8.0, 9.0]
