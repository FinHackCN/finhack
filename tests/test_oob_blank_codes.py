# -*- coding: utf-8 -*-
"""数据接口回归测试（2026-12-12，走查 B61）：标的清单里的空代码不再让因子加载整次失败。

背景：生产项目的 us_stock 合并清单里有 1 行代码为空（pandas 读成 NaN）。_load_matrix_factors 拿它拼路径，
整次加载抛 TypeError、返回空表；回退到直读行情时，与它同一批的标的整批比较失败——那一批标的的指标每晚
漏更新，日志里每天 100 多条 ERROR / WARNING。清单是数据，框架不该假设它没有脏行。

全部合成数据（tmp_path），无真实数据依赖。
"""
import os

import numpy as np
import pandas as pd
import pytest

from finhack.library.data import DataInterface

MARKET = 'us_stock'


@pytest.fixture
def di(tmp_path):
    interface = DataInterface(project_path=str(tmp_path))
    yield interface
    interface.thread_pool.shutdown(wait=False)


def _write_list(interface, rows):
    ref = os.path.join(interface.reference_data_dir, MARKET)
    os.makedirs(ref, exist_ok=True)
    pd.DataFrame(rows, columns=['code', 'name']).to_csv(os.path.join(ref, f'{MARKET}_list.csv'), index=False)


def _write_factor(interface, code, name='close', last_day='2024-03-29', n=20):
    d = os.path.join(interface.factors_data_dir, 'matrix', MARKET, '1d', '2024', code)
    os.makedirs(d, exist_ok=True)
    idx = pd.bdate_range(end=last_day, periods=n)
    idx.name = 'time'                      # save_factors 写出的 pkl：Series(index=time, name='time')
    pd.Series(np.linspace(10, 11, n), index=idx, name=name).to_pickle(os.path.join(d, f'{name}.pkl'))


def test_clean_codes_drops_blank_and_nan_and_keeps_other_types():
    assert DataInterface.clean_codes(['a', None, float('nan'), np.nan, '', '  ', 600000, ' b ']) == ['a', '600000', 'b']
    assert DataInterface.clean_codes([]) == [] and DataInterface.clean_codes(None) == []


def test_stock_list_drops_rows_with_blank_code(di):
    _write_list(di, [('AAPL', 'Apple'), ('', 'No Code Ltd'), ('MSFT', 'Microsoft')])
    lst = di.get_stock_list(MARKET, use_cache=False)
    assert lst['code'].tolist() == ['AAPL', 'MSFT']


def test_stock_list_without_code_column_is_untouched(di):
    ref = os.path.join(di.reference_data_dir, MARKET)
    os.makedirs(ref, exist_ok=True)
    pd.DataFrame([('a', 1), ('b', 2)], columns=['x', 'y']).to_csv(os.path.join(ref, f'{MARKET}_list.csv'), index=False)
    assert len(di.get_stock_list(MARKET, use_cache=False)) == 2


def test_get_factors_with_blank_code_in_stock_list_loads_the_rest(di):
    """生产的现场：清单里夹着一行空代码 → 修复前整次加载返回空表，修复后其余标的照常加载。"""
    _write_list(di, [('AAPL', 'Apple'), ('', 'No Code Ltd'), ('MSFT', 'Microsoft')])
    _write_factor(di, 'AAPL')
    _write_factor(di, 'MSFT')
    df = di.get_factors(['close'], None, MARKET, '1d', '2024-01-01', '2024-12-31', factor_type='matrix', use_cache=False)
    assert sorted(df.index.get_level_values('code').unique()) == ['AAPL', 'MSFT']


def test_get_factors_with_nan_in_explicit_codes(di):
    _write_factor(di, 'AAPL')
    _write_factor(di, 'MSFT')
    df = di.get_factors(['close'], ['AAPL', float('nan'), None, 'MSFT'], MARKET, '1d', '2024-01-01', '2024-12-31',
                        factor_type='matrix', use_cache=False)
    assert sorted(df.index.get_level_values('code').unique()) == ['AAPL', 'MSFT']


def test_iter_by_code_chunk_with_blank_code_in_stock_list(di):
    _write_list(di, [('AAPL', 'Apple'), ('', 'No Code Ltd'), ('MSFT', 'Microsoft')])
    _write_factor(di, 'AAPL')
    _write_factor(di, 'MSFT')
    chunks = list(di._iter_matrix_factors_by_code_chunk(['close'], None, MARKET, '1d', '2024-01-01', '2024-12-31', chunk_size=50))
    assert len(chunks) == 1
    assert sorted(chunks[0].index.get_level_values('code').unique()) == ['AAPL', 'MSFT']
