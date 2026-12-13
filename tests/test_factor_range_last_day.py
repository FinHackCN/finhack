# -*- coding: utf-8 -*-
"""走查 B82（2026-12-13，外部审稿「因子库缺年末最后一天」）：按日期区间加载因子时，结束日要整天包含。

生产因子库实测：基础字段 close.pkl 有 2024-12-31（242 天），指标 MA_0.pkl / 估值 pe_0.pkl 止于
2024-12-30（241 天）——只要 12-31 是交易日的年份都缺这一天。原因：加载函数把结束日统一成
'YYYY-MM-DD'，转成 datetime 是当天 00:00，按 `index <= end_dt` 过滤时最后一天 09:30 的 bar 被截掉，
指标在那天没有输入、算不出来。这里用临时因子库（一个 pkl）复现，不碰生产因子库。"""
import os
import pickle

import pandas as pd
import pytest


def _lib(tmp_path, times=None, freq='1d', code='000001.SZ', name='close'):
    d = tmp_path / 'data' / 'factors' / 'matrix' / 'cn_stock' / freq / '2024' / code
    d.mkdir(parents=True)
    with open(d / f'{name}.pkl', 'wb') as f:
        pickle.dump(pd.Series(range(1, len(times) + 1), index=pd.DatetimeIndex(times, name='time'), dtype=float), f)
    return tmp_path


def _times(df):
    if 'time' in (getattr(df.index, 'names', None) or []):
        return list(pd.DatetimeIndex(df.index.get_level_values('time')).unique())
    return list(pd.DatetimeIndex(df['time']).unique())


DAYS = ['2024-12-27 09:30', '2024-12-30 09:30', '2024-12-31 09:30']
LAST = pd.Timestamp('2024-12-31 09:30')


class TestLastDayIncluded:
    def test_matrix_daily_range_includes_the_last_trading_day(self, tmp_path):
        from finhack.library.data import DataInterface
        _lib(tmp_path, times=DAYS)
        out = DataInterface(project_path=str(tmp_path)).get_factors(
            ['close'], codes=['000001.SZ'], market='cn_stock', freq='1d',
            start_date='20241227', end_date='20241231')
        assert _times(out)[-1] == LAST                                  # 修复前：止于 12-30

    @pytest.mark.parametrize('start, end', [('2024-12-27', '2024-12-31'), ('20241227', '20241231')])
    def test_both_date_spellings(self, tmp_path, start, end):
        from finhack.library.data import DataInterface
        _lib(tmp_path, times=DAYS)
        out = DataInterface(project_path=str(tmp_path)).get_factors(
            ['close'], codes=['000001.SZ'], market='cn_stock', freq='1d', start_date=start, end_date=end)
        assert _times(out) == [pd.Timestamp(t) for t in DAYS]

    def test_start_bound_is_untouched(self, tmp_path):
        """只放宽结束日：开始日之后的照旧不含。"""
        from finhack.library.data import DataInterface
        _lib(tmp_path, times=DAYS)
        out = DataInterface(project_path=str(tmp_path)).get_factors(
            ['close'], codes=['000001.SZ'], market='cn_stock', freq='1d',
            start_date='20241230', end_date='20241231')
        assert _times(out) == [pd.Timestamp('2024-12-30 09:30'), LAST]

    def test_by_code_chunk_path_includes_the_last_minute_of_the_last_day(self, tmp_path):
        """高频按代码分块加载的那条路：结束日 23:59 的 bar 也要在。"""
        from finhack.library.data import DataInterface
        mins = ['2024-12-30 23:58', '2024-12-30 23:59', '2024-12-31 23:59']
        _lib(tmp_path, freq='1m', times=mins)
        frames = list(DataInterface(project_path=str(tmp_path))._iter_matrix_factors_by_code_chunk(
            ['close'], ['000001.SZ'], 'cn_stock', '1m', '20241230', '20241231'))
        assert frames and _times(frames[-1])[-1] == pd.Timestamp('2024-12-31 23:59')

    @pytest.mark.parametrize('time_value', ['20241231 09:30:00', '2024-12-31 09:30:00'])
    def test_vector_factors_with_clock_time_keep_the_last_day(self, tmp_path, time_value):
        """向量因子的 time 带时刻：原来整串比较 '20241231 09:30:00' <= '20241231' 为假，最后一天被滤掉。"""
        import numpy as np
        d = tmp_path / 'data' / 'factors' / 'vector' / 'cn_stock' / '1d'
        d.mkdir(parents=True)
        df = pd.DataFrame({'time': ['20241230 09:30:00', time_value], 'code': ['000001.SZ'] * 2,
                           'v': np.arange(2.0)})
        df.to_pickle(d / 'v.pkl')
        from finhack.library.data import DataInterface
        out = DataInterface(project_path=str(tmp_path)).get_factors(
            ['v'], codes=['000001.SZ'], market='cn_stock', freq='1d', factor_type='vector',
            start_date='20241230', end_date='20241231')
        assert len(out) == 2

    def test_vector_factors_with_date_only_time_still_work(self, tmp_path):
        """time 只有日期的旧落盘不受影响。"""
        import numpy as np
        d = tmp_path / 'data' / 'factors' / 'vector' / 'cn_stock' / '1d'
        d.mkdir(parents=True)
        df = pd.DataFrame({'time': ['20241230', '20241231'], 'code': ['000001.SZ'] * 2, 'v': np.arange(2.0)})
        df.to_pickle(d / 'v.pkl')
        from finhack.library.data import DataInterface
        out = DataInterface(project_path=str(tmp_path)).get_factors(
            ['v'], codes=['000001.SZ'], market='cn_stock', freq='1d', factor_type='vector',
            start_date='20241230', end_date='20241231')
        assert len(out) == 2
