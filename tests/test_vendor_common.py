# -*- coding: utf-8 -*-
"""vendor_common 单测：协议层核心逻辑（不依赖外部框架）。

跑法：pytest tests/test_vendor_common.py -q
"""
import pandas as pd
import pytest

from finhack.trader.vendor_common.base import (
    VendorContext, VendorResult, bind_strategy_apis, compute_summary,
    capability_matrix,
)
from finhack.trader.vendor_common.compare import compare_results, CompareOptions


class _FakeHost:
    """最小宿主：只实现两个 API。"""
    def get_klines(self, *a, **kw):
        return pd.DataFrame()

    def order_buy(self, context, symbol, volume, price=None):
        return f"ref-{symbol}-{volume}"


class _FakeStrategy:
    pass


def test_bind_strategy_apis_partial():
    host, strat = _FakeHost(), _FakeStrategy()
    bound = bind_strategy_apis(host, strat)
    assert 'get_klines' in bound and 'order_buy' in bound
    assert 'cancel_order' not in bound          # 未实现不绑定
    assert host.capability_gaps                 # 缺号记录
    assert strat.order_buy(None, '600519.SH', 100) == 'ref-600519.SH-100'


def test_compute_summary_basic():
    eq = pd.DataFrame({
        'date': ['2023-01-03', '2023-01-04', '2023-01-05'],
        'total': [1000000.0, 1010000.0, 990000.0],
        'returns': [0.0, 0.01, -0.0198],
    })
    tr = pd.DataFrame({'price': [10.0], 'volume': [100],
                       'commission': [5.0], 'tax': [0.1]})
    s = compute_summary(eq, tr)
    assert s['first_equity'] == 1000000.0
    assert s['final_equity'] == 990000.0
    assert s['total_return'] == pytest.approx(-1.0, abs=0.01)
    assert s['max_drawdown'] == pytest.approx(-1.98, abs=0.05)
    assert s['trades_count'] == 1
    assert s['commission_total'] == 5.0


def test_vendor_result_roundtrip(tmp_path):
    r = VendorResult()
    r.equity_df = pd.DataFrame({'date': ['2023-01-03'], 'total': [100.0],
                                'cash': [100.0], 'market_value': [0.0], 'returns': [0.0]})
    r.summary = {'total_return': 0.0}
    r.meta = {'ctx': {'market': 'cn_stock'}}
    p = r.save(str(tmp_path), name='t')
    r2 = VendorResult.load(p)
    assert len(r2.equity_df) == 1 and r2.meta['ctx']['market'] == 'cn_stock'


def test_compare_orders_flow_match_and_mismatch():
    a = VendorResult(meta={'ctx': {'market': 'cn_stock', 'freq': '1d',
                                   'start_time': 's', 'end_time': 'e',
                                   'strategy': 'x', 'cash': 1},
                           'order_log': [
                               {'symbol': '600519.SH', 'side': 'BUY', 'volume': 100},
                               {'symbol': '600519.SH', 'side': 'SELL', 'volume': 100}]})
    b_same = VendorResult(meta={'ctx': a.meta['ctx'],
                                'order_log': [
                                    {'symbol': '600519.SH', 'side': 'buy', 'volume': 100},
                                    {'symbol': '600519.SH', 'side': 'SELL', 'volume': 100}]})
    rep = compare_results(a, b_same, 'native', 'nautilus')
    assert rep.same_orders and rep.verdict in ('MATCH', 'KNOWN_DIFF')

    b_diff = VendorResult(meta={'ctx': a.meta['ctx'],
                                'order_log': [{'symbol': '600519.SH', 'side': 'BUY', 'volume': 200}]})
    rep2 = compare_results(a, b_diff, 'native', 'nautilus')
    assert not rep2.same_orders and rep2.verdict == 'MISMATCH'
    assert any('笔数' in d for d in rep2.order_diffs)


def test_capability_matrix():
    assert capability_matrix('nautilus')['modify'] is True
    assert capability_matrix('native')['entry_price'] if 'entry_price' in capability_matrix('native') else True
    assert capability_matrix('unknown-vendor') == {}


def test_vendor_context_from_args():
    import argparse
    args = argparse.Namespace(market='hk_stock', freq='1d', start_time='2024-01-01',
                              end_time='2024-06-30', strategy='x', cash='500000',
                              account_type='stock', project_path='/tmp/p')
    ctx = VendorContext.from_args(args, vendor='nautilus')
    assert ctx.market == 'hk_stock' and ctx.cash == 500000.0
    snap = ctx.snapshot()
    assert snap['vendor'] == 'nautilus' and snap['cash'] == 500000.0
