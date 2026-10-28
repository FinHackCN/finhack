# -*- coding: utf-8 -*-
"""数据接口 reference API 单测（coverage 审计 P1 缺口收口，2026-10-29）。

对象：DataInterface 的 get_trading_calendar / get_stock_list / get_factors——
此前仓内零测试（coverage-summary.md P1：日历/因子/列表接口零覆盖）。
全部合成数据（tmp_path），无真实数据依赖。

契约要点（与停牌推断/预热等消费方的耦合面）：
  - get_trading_calendar 无日历文件时的默认生成：传统市场排周末 / 连续市场逐日
  - 日历文件存在：is_open=0 剔除 + [start, end] 闭区间过滤（YYYYMMDD 数值比较）
  - get_stock_list 文件不存在返回空 DataFrame（不炸）；替代文件名 *_lst.csv
  - get_factors 与 save_factors 的 matrix/vector 读写格式严格对称
"""
import os
from datetime import date

import pandas as pd
import pytest

from finhack.library.data import DataInterface

# global_cryptospot / global_cryptoswap 是仅有的 continuous=True 市场（7x24）
CONTINUOUS_MARKET = 'global_cryptospot'
TRADITIONAL_MARKET = 'cn_stock'


@pytest.fixture
def di(tmp_path):
    """空数据目录的 DataInterface（每次用例独立实例，避免全局单例串扰）。"""
    interface = DataInterface(project_path=str(tmp_path))
    yield interface
    interface.thread_pool.shutdown(wait=False)


def _write_calendar(interface, market, rows):
    """rows: [(cal_date_str, is_open)]"""
    ref = os.path.join(interface.reference_data_dir, market)
    os.makedirs(ref, exist_ok=True)
    pd.DataFrame(rows, columns=['cal_date', 'is_open']).to_csv(
        os.path.join(ref, f'{market}_calendar.csv'), index=False)


# ============ get_trading_calendar ============

def test_calendar_default_excludes_weekend(di):
    """无日历文件 + 传统市场：默认生成排周末（2024-01 周一~周五 5 天/周）。"""
    cal = di.get_trading_calendar(TRADITIONAL_MARKET, '2024-01-01', '2024-01-14',
                                  use_cache=False)
    assert len(cal) == 10  # 两周 × 5 个工作日
    assert all(d.weekday() < 5 for d in cal)
    assert cal[0] == date(2024, 1, 1) and cal[-1] == date(2024, 1, 12)


def test_calendar_continuous_market_includes_weekend(di):
    """无日历文件 + 连续市场（7x24）：逐日生成，周末包含。"""
    cal = di.get_trading_calendar(CONTINUOUS_MARKET, '2024-01-06', '2024-01-09',
                                  use_cache=False)  # 周六~周二
    assert [d.isoformat() for d in cal] == ['2024-01-06', '2024-01-07',
                                            '2024-01-08', '2024-01-09']


def test_calendar_csv_filters_holiday_and_range(di):
    """日历文件存在：is_open=0 剔除（元旦休市）+ 闭区间过滤。"""
    _write_calendar(di, TRADITIONAL_MARKET, [
        ('20240101', 0),   # 元旦休市
        ('20240102', 1),
        ('20240103', 1),
        ('20240104', 1),
        ('20240105', 1),
        ('20240108', 1),   # 区间外（end=0105）
    ])
    cal = di.get_trading_calendar(TRADITIONAL_MARKET, '2024-01-01', '2024-01-05',
                                  use_cache=False)
    assert [d.isoformat() for d in cal] == ['2024-01-02', '2024-01-03',
                                            '2024-01-04', '2024-01-05']


def test_calendar_cache_hit(di):
    """use_cache 缓存路径：首次读文件后，删除文件再查仍返回缓存（写入生效）。"""
    _write_calendar(di, TRADITIONAL_MARKET, [('20240102', 1), ('20240103', 1)])
    cal1 = di.get_trading_calendar(TRADITIONAL_MARKET, use_cache=True)  # 无区间=全量
    assert len(cal1) == 2
    os.remove(os.path.join(di.reference_data_dir, TRADITIONAL_MARKET,
                           f'{TRADITIONAL_MARKET}_calendar.csv'))
    cal2 = di.get_trading_calendar(TRADITIONAL_MARKET, use_cache=True)
    assert cal1 == cal2  # 缓存命中，未回源文件


# ============ get_stock_list ============

def test_stock_list_standard_file(di):
    ref = os.path.join(di.reference_data_dir, TRADITIONAL_MARKET)
    os.makedirs(ref, exist_ok=True)
    pd.DataFrame({'code': ['600000.SH', '000001.SZ'], 'name': ['浦发银行', '平安银行']}).to_csv(
        os.path.join(ref, f'{TRADITIONAL_MARKET}_list.csv'), index=False)
    lst = di.get_stock_list(TRADITIONAL_MARKET, use_cache=False)
    assert list(lst['code']) == ['600000.SH', '000001.SZ']


def test_stock_list_alternative_filename(di):
    """标准文件缺失时回退 *_lst.csv 替代命名。"""
    ref = os.path.join(di.reference_data_dir, 'cn_fund')
    os.makedirs(ref, exist_ok=True)
    pd.DataFrame({'code': ['510300.SH']}).to_csv(
        os.path.join(ref, 'cn_fund_lst.csv'), index=False)
    lst = di.get_stock_list('cn_fund', use_cache=False)
    assert list(lst['code']) == ['510300.SH']


def test_stock_list_missing_returns_empty(di):
    lst = di.get_stock_list('nonexistent_market', use_cache=False)
    assert isinstance(lst, pd.DataFrame) and lst.empty


# ============ get_factors（save/get 对称契约） ============

def _make_factor_df():
    idx = pd.MultiIndex.from_tuples(
        [(pd.Timestamp('2024-01-02'), '600000.SH'),
         (pd.Timestamp('2024-01-02'), '000001.SZ'),
         (pd.Timestamp('2024-01-03'), '600000.SH'),
         (pd.Timestamp('2024-01-03'), '000001.SZ')],
        names=['time', 'code'])
    return pd.DataFrame({'momentum': [0.1, 0.2, 0.3, 0.4]}, index=idx)


def test_factors_matrix_roundtrip(di):
    """save_factors(matrix) → get_factors 读回：格式严格对称。

    注：load 返回按 (time, code) 字典序排序（实测），非 save 时的插入序。
    """
    df = _make_factor_df()
    assert di.save_factors(df, ['momentum'], TRADITIONAL_MARKET, '1d', 'matrix')
    got = di.get_factors('momentum', codes=['600000.SH', '000001.SZ'],
                         market=TRADITIONAL_MARKET, freq='1d',
                         start_date='2024-01-01', end_date='2024-01-31',
                         factor_type='matrix', use_cache=False)
    assert not got.empty
    got2 = got.reset_index()
    assert list(got2['code']) == ['000001.SZ', '600000.SH',
                                  '000001.SZ', '600000.SH']
    assert list(got2['momentum']) == [0.2, 0.1, 0.4, 0.3]


def test_factors_vector_roundtrip(di):
    df = _make_factor_df()
    assert di.save_factors(df, ['momentum'], TRADITIONAL_MARKET, '1d', 'vector')
    got = di.get_factors('momentum', codes=['600000.SH'],
                         market=TRADITIONAL_MARKET, freq='1d',
                         start_date='2024-01-01', end_date='2024-01-31',
                         factor_type='vector', use_cache=False)
    assert not got.empty
    got2 = got.reset_index()
    assert 'momentum' in got2.columns
    assert (got2['momentum'].astype(float).tolist()[:2] == [0.1, 0.3])


def test_factors_invalid_type_rejected(di):
    with pytest.raises(ValueError, match='不支持的因子类型'):
        di.get_factors('momentum', factor_type='bogus', use_cache=False)
