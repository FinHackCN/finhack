# -*- coding: utf-8 -*-
"""`DataInterface.get_klines` 的复权分派（对赌回归，2026-12-20）。

背景：`get_klines(adj_type='front'/'back')` 一直调逐标的循环版 `_apply_adjustment`——每只标的都在
「本次查询的因子子表」上做一次全表字符串比较，再用 DataFrame.update 对齐回写，耗时与标的数的平方
成正比（500 只 × 90 天实测 55 秒，未复权 0.2 秒；默认策略按前复权取信号，等于每个交易日白等一分钟）。
整表版 `_apply_adjustment_fast`（B66，2026-12-12）算法相同、不逐标的循环，但此前只有因子基础字段在用。

修复：标的多的帧（≥ DataInterface._FAST_ADJ_MIN_CODES，与 factor/default/baseFields.py 的分派阈值一致）
走整表版；标的少的帧仍走逐标的版。

对赌：spy 两个复权入口被调了几次、拿到什么参数——修前 get_klines 只调逐标的版（多标的用例红）。
"""
import os

import numpy as np
import pandas as pd
import pytest

from finhack.library.data import DataInterface

DAYS = pd.bdate_range('2024-01-02', periods=30)


def _raw(codes):
    """get_klines 加载完、送进复权之前的帧：MultiIndex(time, code) 已排序，价格为原始价。"""
    idx = pd.MultiIndex.from_product([DAYS, codes], names=['time', 'code'])
    rng = np.random.default_rng(20241220)
    close = 10.0 + rng.random(len(idx))
    return pd.DataFrame({'open': close, 'high': close + 0.5, 'low': close - 0.5, 'close': close,
                         'volume': 1000.0, 'amount': close * 1000.0}, index=idx)


def _write_factors(interface, codes, change_on=DAYS[15]):
    """因子表：奇数标的窗口中途除权（因子 2.0 → 4.0），偶数标的全程 1.0。
    前复权的基准（最新因子：4.0 / 1.0）与后复权的基准（首个因子：2.0 / 1.0）都随标的而异——
    基准因子一旦按错误的行序取，两种复权都会算错。"""
    ref = os.path.join(interface.reference_data_dir, 'cn_stock')
    os.makedirs(ref, exist_ok=True)
    rows = []
    for i, c in enumerate(codes):
        for d in DAYS:
            if i % 2 == 1:
                val = 4.0 if d >= change_on else 2.0
            else:
                val = 1.0
            rows.append((c, int(d.strftime('%Y%m%d')), val))
    pd.DataFrame(rows, columns=['code', 'date', 'adj_factor']).to_csv(
        os.path.join(ref, 'cn_stock_adj.csv'), index=False)


class _Spy:
    """记录两个复权入口被调了几次、拿到什么参数：[(入口名, 标的数, 市场, 复权类型), ...]。"""

    def __init__(self):
        self.calls = []


@pytest.fixture
def interface(tmp_path):
    itf = DataInterface(project_path=str(tmp_path))
    yield itf
    itf.thread_pool.shutdown(wait=False)


def _get_klines(interface, codes, adj):
    interface._load_codebased_klines = lambda *a, **k: _raw(codes)
    return interface.get_klines(codes=list(codes), market='cn_stock', freq='1d',
                                start_date='2024-01-02', end_date='2024-02-12',
                                adj_type=adj, use_cache=False)


def _install(interface, spy, fail_on=None):
    """把两个复权入口换成记录器；fail_on 指定的入口一旦被调到就抛 AssertionError（证明没走它）。"""
    def make(name):
        def _rec(df, market, adj_type):
            spy.calls.append((name, df.index.get_level_values('code').nunique(), market, adj_type))
            if name == fail_on:
                raise AssertionError(f'不该走 {name}')
            return df
        return _rec
    interface._apply_adjustment = make('per_symbol')
    interface._apply_adjustment_fast = make('fast')
    return spy


# ---------------------------------------------------------------------------
# 对赌：多标的走整表版
# ---------------------------------------------------------------------------

def test_many_codes_use_fast_path(interface):
    codes = [f'{600000 + i:06d}.SH' for i in range(40)]
    spy = _install(interface, _Spy(), fail_on='per_symbol')
    _get_klines(interface, codes, 'front')
    assert [c[0] for c in spy.calls] == ['fast']
    assert spy.calls[0][1:] == (40, 'cn_stock', 'front')


def test_back_adjustment_with_many_codes_also_uses_fast_path(interface):
    codes = [f'{600000 + i:06d}.SH' for i in range(40)]
    spy = _install(interface, _Spy(), fail_on='per_symbol')
    _get_klines(interface, codes, 'back')
    assert [c[0] for c in spy.calls] == ['fast'] and spy.calls[0][3] == 'back'


def test_dispatch_threshold_matches_class_attribute(interface):
    n = DataInterface._FAST_ADJ_MIN_CODES
    assert n == 30                                            # 与 factor/default/baseFields.py 的分派阈值一致
    codes = [f'{600000 + i:06d}.SH' for i in range(n)]
    spy = _install(interface, _Spy(), fail_on='per_symbol')
    _get_klines(interface, codes, 'front')
    assert [c[0] for c in spy.calls] == ['fast']
    spy = _install(interface, _Spy(), fail_on='fast')
    _get_klines(interface, codes[:-1], 'front')
    assert [c[0] for c in spy.calls] == ['per_symbol']


# ---------------------------------------------------------------------------
# 对照：少标的仍走逐标的版；不复权 / 非复权市场两个入口都不走
# ---------------------------------------------------------------------------

def test_few_codes_keep_per_symbol_path(interface):
    codes = [f'{600000 + i:06d}.SH' for i in range(5)]
    spy = _install(interface, _Spy(), fail_on='fast')
    _get_klines(interface, codes, 'front')
    assert [c[0] for c in spy.calls] == ['per_symbol'] and spy.calls[0][1] == 5


def test_no_adjustment_calls_either_path(interface):
    codes = [f'{600000 + i:06d}.SH' for i in range(40)]
    spy = _install(interface, _Spy())
    out = _get_klines(interface, codes, 'none')
    assert spy.calls == []
    raw = _raw(codes)                                # get_klines 末尾的 dtype 优化（amount→float32 等）照常发生，与复权无关
    assert out.index.equals(raw.index)
    for c in ('open', 'high', 'low', 'close', 'volume'):
        assert np.array_equal(out[c].to_numpy(), raw[c].to_numpy())      # 价格原样


# ---------------------------------------------------------------------------
# 等价：多标的帧上整表版与逐标的版逐值相同（换入口不改结果）
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('adj', ['front', 'back'])
def test_fast_equals_per_symbol_on_many_codes_with_real_factors(interface, adj):
    codes = [f'{600000 + i:06d}.SH' for i in range(40)]
    _write_factors(interface, codes)
    df = _raw(codes)
    ref = DataInterface._apply_adjustment(interface, df.copy(), 'cn_stock', adj)
    got = DataInterface._apply_adjustment_fast(interface, df.copy(), 'cn_stock', adj)
    pd.testing.assert_frame_equal(ref, got, check_exact=True)
    # 抽查语义：奇数标的（窗口中途因子 1→2）前复权后前半段价格减半；偶数标的不变
    changed, unchanged = codes[1], codes[0]
    if adj == 'front':
        assert got.loc[(DAYS[0], changed), 'close'] == pytest.approx(df.loc[(DAYS[0], changed), 'close'] / 2)
        assert got.loc[(DAYS[29], changed), 'close'] == df.loc[(DAYS[29], changed), 'close']
    else:
        assert got.loc[(DAYS[0], changed), 'close'] == df.loc[(DAYS[0], changed), 'close']
        assert got.loc[(DAYS[29], changed), 'close'] == pytest.approx(df.loc[(DAYS[29], changed), 'close'] * 2)
    assert (got.xs(unchanged, level='code')['close'] == df.xs(unchanged, level='code')['close']).all()


# ---------------------------------------------------------------------------
# 整表版对「未按时间排序的输入」也要与逐标的版一致（1m 路径的帧是按代码成组的）
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('adj', ['front', 'back'])
def test_fast_equals_per_symbol_on_unsorted_frame(interface, adj):
    """对赌：整表版原来先按排序后的行序取基准因子、再按还原后的行序取当日因子——输入没按时间排序时两者错位，
    价格完全算错（真实 1m 子集实测 2.89 → 761.5）。日线帧本就按时间排序所以没暴露；get_klines 改走分派后
    ≥30 只票的 1m 复权查询也会进整表版，必须锁住。"""
    codes = [f'{600000 + i:06d}.SH' for i in range(40)]
    _write_factors(interface, codes)
    df = _raw(codes)
    shuffled = df.sample(frac=1.0, random_state=7)                 # 行序打乱：按代码成组 / 乱序都覆盖
    assert not shuffled.index.is_monotonic_increasing
    ref = DataInterface._apply_adjustment(interface, shuffled.copy(), 'cn_stock', adj)
    got = DataInterface._apply_adjustment_fast(interface, shuffled.copy(), 'cn_stock', adj)
    pd.testing.assert_frame_equal(ref, got, check_exact=True)
