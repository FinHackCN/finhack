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
    # 双写：JSON 副本与 parquet 同落盘
    import os
    assert os.path.exists(p + '__equity_df.json')


def test_vendor_result_json_fallback_when_parquet_broken(tmp_path, monkeypatch):
    """跨 env pyarrow 错配降级：parquet 读抛错时回退 JSON 双写副本。"""
    r = VendorResult()
    r.equity_df = pd.DataFrame({'date': ['2024-03-01', '2024-03-04'],
                                'total': [100.0, 101.0], 'returns': [0.0, 0.01]})
    p = r.save(str(tmp_path), name='t')

    def boom(path, *a, **kw):
        raise RuntimeError('Repetition level histogram size mismatch')
    monkeypatch.setattr(pd, 'read_parquet', boom)
    r2 = VendorResult.load(p)
    assert len(r2.equity_df) == 2
    # date 列 dtype 恢复（iso 串 → datetime64）
    assert str(r2.equity_df['date'].dtype).startswith('datetime64')
    assert float(r2.equity_df['total'].iloc[-1]) == 101.0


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


def test_compare_rejected_orders_whitelist():
    """v2 白名单：提交数差异全部由未成交单解释且成交流一致 → KNOWN_DIFF（非 MISMATCH）。
    场景即 nautilus 首日 4 笔 MARKET_PRICE_UNAVAILABLE vs native 18↔18。"""
    def mk(order_log, orders_rows, final=990000.0):
        return VendorResult(
            orders_df=pd.DataFrame(orders_rows),
            meta={'ctx': {'market': 'cn_stock', 'freq': '1d', 'start_time': 's',
                          'end_time': 'e', 'strategy': 'x', 'cash': 1000000},
                  'order_log': order_log},
            summary={'final_equity': final})

    native = mk(
        [{'symbol': '600519.SH', 'side': 'BUY', 'volume': 100},
         {'symbol': '600519.SH', 'side': 'SELL', 'volume': 100}],
        [{'symbol': '600519.SH', 'side': 'BUY', 'volume': 100, 'filled_volume': 100,
          'avg_fill_price': 10.0, 'status': 'FILLED'},
         {'symbol': '600519.SH', 'side': 'SELL', 'volume': 100, 'filled_volume': 100,
          'avg_fill_price': 10.2, 'status': 'FILLED'}])
    nautilus = mk(
        [{'symbol': '600519.SH', 'side': 'BUY', 'volume': 100},
         {'symbol': '600519.SH', 'side': 'SELL', 'volume': 100},
         {'symbol': '000001.SZ', 'side': 'BUY', 'volume': 100}],   # 首日拒单 1 笔
        [{'symbol': '600519.SH', 'side': 'BUY', 'volume': 100, 'filled_volume': 100,
          'avg_fill_price': 10.05, 'status': 'FILLED'},
         {'symbol': '600519.SH', 'side': 'SELL', 'volume': 100, 'filled_volume': 100,
          'avg_fill_price': 10.18, 'status': 'FILLED'},
         {'symbol': '000001.SZ', 'side': 'BUY', 'volume': 100, 'filled_volume': 0,
          'avg_fill_price': 0.0, 'status': 'REJECTED'}],
        final=991000.0)   # 10bp 内 → 权益一致
    rep = compare_results(native, nautilus, 'native', 'nautilus')
    assert not rep.same_orders            # 提交流不一致（18 vs 22 类）
    assert rep.same_filled                # 成交流一致
    assert any('拒单语义白名单' in n for n in rep.notes)
    assert rep.verdict == 'KNOWN_DIFF'    # 而非 MISMATCH

    # 同价差超过容差（1%）：10.0 vs 10.5 → 价格超差 → MISMATCH
    nautilus_bad = mk(
        [{'symbol': '600519.SH', 'side': 'BUY', 'volume': 100},
         {'symbol': '600519.SH', 'side': 'SELL', 'volume': 100}],
        [{'symbol': '600519.SH', 'side': 'BUY', 'volume': 100, 'filled_volume': 100,
          'avg_fill_price': 10.5, 'status': 'FILLED'},
         {'symbol': '600519.SH', 'side': 'SELL', 'volume': 100, 'filled_volume': 100,
          'avg_fill_price': 10.2, 'status': 'FILLED'}],
        final=990500.0)
    rep2 = compare_results(native, nautilus_bad, 'native', 'nautilus')
    assert rep2.price_diffs and rep2.verdict == 'MISMATCH'


def test_compare_cascade_attribution():
    """v2.1 首分歧点归因：一侧冷启动窗口内拒单引发的永久级联 → KNOWN_DIFF（非 MISMATCH）。
    结构镜像真实 ma_cross 数据：首日两侧提交相同 5 单（提交流前缀一致），native 全成、
    nautilus 拒 4 成 1；首个流分歧出现在后续调仓（数量因基数不同而异）。"""
    ctx = {'market': 'cn_stock', 'freq': '1d', 'start_time': '2024-03-01',
           'end_time': '2024-06-30', 'strategy': 'x', 'cash': 1000000}

    def day1(sym, vol, filled, status, px=10.5):
        return {'symbol': sym, 'side': 'BUY', 'volume': vol,
                'filled_volume': vol if filled else 0,
                'avg_fill_price': px if filled else 0.0, 'status': status,
                'submit_ts': '2024-03-01T15:00:00'}

    day1_subs = [('000001.SZ', 18800), ('000858.SZ', 1400), ('600036.SH', 6200),
                 ('600519.SH', 100), ('601318.SH', 4600)]
    native = VendorResult(
        orders_df=pd.DataFrame(
            [day1(s, v, True, 'FILLED') for s, v in day1_subs] +
            [{'symbol': '000001.SZ', 'side': 'SELL', 'volume': 18800, 'filled_volume': 18800,
              'avg_fill_price': 10.27, 'status': 'FILLED', 'submit_ts': '2024-03-20T15:00:00'}]),
        meta={'ctx': ctx, 'order_log': (
            [{'symbol': s, 'side': 'BUY', 'volume': v} for s, v in day1_subs] +
            [{'symbol': '000001.SZ', 'side': 'SELL', 'volume': 18800}])},
        summary={'final_equity': 990000.0})
    nautilus = VendorResult(
        orders_df=pd.DataFrame(
            [day1('000001.SZ', 18800, False, 'DENIED'),
             day1('000858.SZ', 1400, False, 'DENIED'),
             day1('600036.SH', 6200, False, 'DENIED'),
             day1('600519.SH', 100, True, 'FILLED', px=1685.0),
             day1('601318.SH', 4600, False, 'DENIED'),
             {'symbol': '000001.SZ', 'side': 'SELL', 'volume': 15800, 'filled_volume': 15800,
              'avg_fill_price': 10.26, 'status': 'FILLED', 'submit_ts': '2024-03-20T15:00:00'}]),
        meta={'ctx': ctx, 'order_log': (
            [{'symbol': s, 'side': 'BUY', 'volume': v} for s, v in day1_subs] +
            [{'symbol': '000001.SZ', 'side': 'SELL', 'volume': 15800}])},
        summary={'final_equity': 992000.0})
    rep = compare_results(native, nautilus, 'native', 'nautilus')
    assert not rep.same_orders and not rep.same_filled
    assert rep.cascade_root and 'DENIED' in rep.cascade_root
    assert rep.verdict == 'KNOWN_DIFF'

    # 2026-10-30 wide_gap 闸门：级联归因合法但权益差超宽（>1000bp）时
    # branch 加 wide_gap 标记+人工复核提示（不阻断——尾部藏第二分歧显性化）
    rep_w = compare_results(native, nautilus, 'native', 'nautilus')
    assert rep_w.verdict == 'KNOWN_DIFF'
    assert '_wide_gap' not in (rep_w.branch or '')  # 本 fixture gap≈20bp 不触发

    nautilus_wide = VendorResult(
        orders_df=nautilus.orders_df,
        meta=nautilus.meta,
        summary={'final_equity': 1150000.0})  # gap=(1150000-990000)/990000≈1616bp
    rep_wide = compare_results(native, nautilus_wide, 'native', 'nautilus')
    assert rep_wide.verdict == 'KNOWN_DIFF'
    assert rep_wide.cascade_root  # 级联归因仍成立（形态不变）
    assert rep_wide.branch == 'cascade_attributed_wide_gap'
    assert any('超宽' in n for n in rep_wide.notes)

    # 首分歧点不在冷启动窗口（中段才拒单）→ 不归因，保持 MISMATCH
    late = VendorResult(
        orders_df=pd.DataFrame([
            day1('000001.SZ', 18800, True, 'FILLED'),
            {'symbol': '600519.SH', 'side': 'BUY', 'volume': 100, 'filled_volume': 0,
             'avg_fill_price': 0.0, 'status': 'DENIED', 'submit_ts': '2024-05-10T15:00:00'}]),
        meta={'ctx': ctx, 'order_log': [
            {'symbol': '000001.SZ', 'side': 'BUY', 'volume': 18800},
            {'symbol': '600519.SH', 'side': 'BUY', 'volume': 100}]},
        summary={'final_equity': 990500.0})
    rep2 = compare_results(native, late, 'native', 'nautilus')
    assert rep2.cascade_root is None and rep2.verdict == 'MISMATCH'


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


@pytest.mark.parametrize('project_path', [None, ''])
def test_vendor_context_project_path_fallback(project_path):
    """B13：args.project_path 为 None/''（不传 --project_path 时 argparse 的默认值）须兜底到
    当前目录——原写法 g('project_path', os.getcwd()) 只在属性缺失时生效，对 None 无效，
    下游 os.path.join(None, ...) 直接 TypeError。"""
    import argparse
    import os
    args = argparse.Namespace(market='cn_stock', project_path=project_path)
    ctx = VendorContext.from_args(args, vendor='backtest')
    assert ctx.project_path == os.getcwd()
    assert os.path.join(ctx.project_path, 'strategies', 'cn_stock').startswith(os.getcwd())


# ---------- native_host：CLI 子进程模式（不实际拉子进程，只测纯函数） ----------

def test_native_host_build_argv():
    import argparse
    from finhack.trader.vendor_common.native_host import _build_argv
    args = argparse.Namespace(
        market='cn_stock', freq='1d', start_time='2024-03-01',
        end_time='2024-06-30', strategy='ma_cross', cash=1000000,
        account_type='stock', project_path='/tmp/proj', vendor='backtest',
        benchmark='000300.SH')
    argv = _build_argv(args)
    assert argv[1] == '-m' and argv[2] == 'finhack.core.command.finhack'
    assert argv[3:6] == ['trader', 'run', '--vendor=backtest']
    assert '--project_path=/tmp/proj' in argv
    for kv in ('market=cn_stock', 'freq=1d', 'start_time=2024-03-01',
               'end_time=2024-06-30', 'strategy=ma_cross', 'cash=1000000',
               'account_type=stock', 'benchmark=000300.SH'):
        assert kv in argv, kv
    # 缺省字段：vendor 默认 backtest，空 universe 不传
    args2 = argparse.Namespace(market='hk_stock', project_path='/p')
    argv2 = _build_argv(args2)
    assert '--vendor=backtest' in argv2
    assert not any(a.startswith('universe=') for a in argv2)


def test_native_host_dump_hook_noop(monkeypatch):
    from finhack.trader.vendor_common import native_host
    monkeypatch.delenv(native_host.DUMP_ENV, raising=False)
    assert native_host.dump_hook(object()) is None   # 未设环境变量零开销


def test_rq_symbol_mapping():
    from finhack.trader.rqalpha.data_source import to_rq_symbol, from_rq_symbol
    assert to_rq_symbol('600519.SH') == '600519.XSHG'
    assert to_rq_symbol('000001.SZ') == '000001.XSHE'
    assert from_rq_symbol('600519.XSHG') == '600519.SH'
    assert from_rq_symbol('000001.XSHE') == '000001.SZ'
    # 往返一致
    for c in ('600036.SH', '601318.SH', '000858.SZ'):
        assert from_rq_symbol(to_rq_symbol(c)) == c


# ---------- matrix：多 vendor 投票归因（C 类判定） ----------

def _mk_matrix_result(order_log, orders_rows, final=990000.0, filled=True):
    return VendorResult(
        orders_df=pd.DataFrame(orders_rows),
        meta={'ctx': {'market': 'cn_stock', 'freq': '1d', 'start_time': '2024-03-01',
                      'end_time': '2024-06-30', 'strategy': 'x', 'cash': 1000000},
              'order_log': order_log},
        summary={'final_equity': final})


def _std_orders(vol=100):
    return [
        {'symbol': '600519.SH', 'side': 'BUY', 'volume': vol, 'filled_volume': vol,
         'avg_fill_price': 10.0, 'status': 'FILLED', 'submit_ts': '2024-03-05T15:00:00'},
        {'symbol': '600519.SH', 'side': 'SELL', 'volume': vol, 'filled_volume': vol,
         'avg_fill_price': 10.2, 'status': 'FILLED', 'submit_ts': '2024-04-01T15:00:00'},
    ]


def _std_log(vol=100):
    return [{'symbol': '600519.SH', 'side': 'BUY', 'volume': vol},
            {'symbol': '600519.SH', 'side': 'SELL', 'volume': vol}]


def test_matrix_all_known_diff_no_bug():
    """外部两引擎成交流一致（含 native）→ 无 C 类，native 属多数派。"""
    from finhack.trader.vendor_common.matrix import compare_matrix
    native = _mk_matrix_result(_std_log(), _std_orders(), final=990000.0)
    a = _mk_matrix_result(_std_log(), _std_orders(), final=991000.0)
    b = _mk_matrix_result(_std_log(), _std_orders(), final=989500.0)
    rep = compare_matrix(native, {'rqalpha': a, 'veighna': b})
    assert rep.native_in_majority is True
    assert rep.native_suspect is False
    assert len(rep.rows) == 3


def test_matrix_native_suspect_when_majority_differs():
    """两外部引擎成交流一致（vol=200），native 独异（vol=100）且全部 MISMATCH → C 类。
    分歧点置于窗口中段（避开冷启动级联归因，保证 verdict=MISMATCH）。"""
    from finhack.trader.vendor_common.matrix import compare_matrix
    mid = '2024-05-10T15:00:00'
    native = _mk_matrix_result(_std_log(100), _std_orders(100))
    a = _mk_matrix_result(
        _std_log(200),
        [{'symbol': '600519.SH', 'side': 'BUY', 'volume': 200, 'filled_volume': 200,
          'avg_fill_price': 10.0, 'status': 'FILLED', 'submit_ts': mid},
         {'symbol': '600519.SH', 'side': 'SELL', 'volume': 200, 'filled_volume': 200,
          'avg_fill_price': 10.2, 'status': 'FILLED', 'submit_ts': mid}],
        final=995000.0)
    b = _mk_matrix_result(
        _std_log(200),
        [{'symbol': '600519.SH', 'side': 'BUY', 'volume': 200, 'filled_volume': 200,
          'avg_fill_price': 10.0, 'status': 'FILLED', 'submit_ts': mid},
         {'symbol': '600519.SH', 'side': 'SELL', 'volume': 200, 'filled_volume': 200,
          'avg_fill_price': 10.2, 'status': 'FILLED', 'submit_ts': mid}],
        final=996000.0)
    rep = compare_matrix(native, {'rqalpha': a, 'veighna': b})
    assert rep.native_in_majority is False
    assert rep.majority == ['rqalpha', 'veighna']
    assert all(rep.reports[n].verdict == 'MISMATCH' for n in rep.majority)
    assert rep.native_suspect is True
    assert any('C 类候选' in n for n in rep.notes)


def test_matrix_whitelisted_divergence_not_bug():
    """外部多数派与 native 流不同，但可白名单归因（KNOWN_DIFF）→ 非 C 类。"""
    from finhack.trader.vendor_common.matrix import compare_matrix
    native = _mk_matrix_result(_std_log(100), _std_orders(100))
    # 首日冷启动拒单形态：外部首单未成交但提交流一致、后续成交一致
    ext_orders = [
        {'symbol': '600519.SH', 'side': 'BUY', 'volume': 100, 'filled_volume': 0,
         'avg_fill_price': 0.0, 'status': 'DENIED', 'submit_ts': '2024-03-01T15:00:00'},
        {'symbol': '600519.SH', 'side': 'SELL', 'volume': 100, 'filled_volume': 100,
         'avg_fill_price': 10.2, 'status': 'FILLED', 'submit_ts': '2024-04-01T15:00:00'},
    ]
    a = _mk_matrix_result(_std_log(), ext_orders, final=991000.0)
    b = _mk_matrix_result(_std_log(), ext_orders, final=992000.0)
    rep = compare_matrix(native, {'rqalpha': a, 'veighna': b})
    # 外部成交流（仅 SELL）与 native（BUY+SELL）不同 → native 独异；
    # 但拒单白名单使 verdict=KNOWN_DIFF → 判语义差异而非 bug
    assert rep.native_suspect is False
    assert any('语义差异' in n or '白名单' in n for n in rep.notes)


def test_matrix_zero_trades_no_vote_power():
    """S7：全零成交时流签名恒等（空=空），投票无检验力 → C 类不触发并注记。"""
    from finhack.trader.vendor_common.matrix import compare_matrix
    empty_log, empty_orders = [], []
    native = _mk_matrix_result(empty_log, empty_orders)
    a = _mk_matrix_result(empty_log, empty_orders, final=991000.0)
    b = _mk_matrix_result(empty_log, empty_orders, final=992000.0)
    rep = compare_matrix(native, {'rqalpha': a, 'veighna': b})
    assert rep.native_in_majority is True      # 空=空 空真一致
    assert rep.native_suspect is False
    assert any('无检验力' in n for n in rep.notes)


# ---------- 方法学复盘（2026-10-28）新增判定语义 ----------

def test_compare_no_trades_verdict():
    """S1：双零成交 → NO_TRADES 独立状态（零检验力，不得计入 MATCH/全通战绩）。"""
    ctx = {'market': 'cn_stock', 'freq': '1d', 'start_time': '2024-03-01',
           'end_time': '2024-06-30', 'strategy': 'x', 'cash': 1000000}
    a = VendorResult(meta={'ctx': ctx, 'order_log': []},
                     summary={'final_equity': 1000000.0})
    b = VendorResult(meta={'ctx': ctx, 'order_log': []},
                     summary={'final_equity': 1000000.0})
    rep = compare_results(a, b, 'native', 'backtrader')
    assert rep.verdict == 'NO_TRADES'
    assert rep.branch == 'zero_trades'
    assert any('检验力为零' in n for n in rep.notes)

    # 单侧零成交另一侧有成交 ≠ NO_TRADES（真分歧，走正常判定链）
    b2 = VendorResult(
        orders_df=pd.DataFrame([
            {'symbol': '600519.SH', 'side': 'BUY', 'volume': 100, 'filled_volume': 100,
             'avg_fill_price': 10.0, 'status': 'FILLED',
             'submit_ts': '2024-03-05T15:00:00'}]),
        meta={'ctx': ctx, 'order_log': [
            {'symbol': '600519.SH', 'side': 'BUY', 'volume': 100}]},
        summary={'final_equity': 1000000.0})
    rep2 = compare_results(a, b2, 'native', 'backtrader')
    assert rep2.verdict != 'NO_TRADES'


def test_compare_cascade_direction_check():
    """S2：形态二归因必须通过价差-数量差反向校验。

    - 价相同而数量不同（费率/现金核算错误形态）→ 不归因 → MISMATCH
    - 价高侧数量少（真 sizing 价基差）→ 归因 → KNOWN_DIFF
    """
    ctx = {'market': 'cn_stock', 'freq': '1d', 'start_time': '2024-03-01',
           'end_time': '2024-06-30', 'strategy': 'x', 'cash': 1000000}

    def res(vol, px, status='FILLED'):
        return VendorResult(
            orders_df=pd.DataFrame([{
                'symbol': '600519.SH', 'side': 'BUY', 'volume': vol,
                'filled_volume': vol if status == 'FILLED' else 0,
                'avg_fill_price': px if status == 'FILLED' else 0.0,
                'status': status, 'submit_ts': '2024-03-01T15:00:00'}]),
            meta={'ctx': ctx, 'order_log': [
                {'symbol': '600519.SH', 'side': 'BUY', 'volume': vol}]},
            summary={'final_equity': 990000.0})

    # ① 价相同（10.0 vs 10.0）数量不同（100 vs 200）：非价基差 → MISMATCH
    rep = compare_results(res(100, 10.0), res(200, 10.0), 'native', 'rqalpha')
    assert rep.cascade_root is None and rep.verdict == 'MISMATCH'

    # ② 价高侧量少（native 18800@10.10 vs rq 19000@10.00）→ 归因 KNOWN_DIFF
    rep2 = compare_results(res(18800, 10.10), res(19000, 10.00),
                           'native', 'rqalpha')
    assert rep2.cascade_root and 'sizing 价基差' in rep2.cascade_root
    assert rep2.verdict == 'KNOWN_DIFF' and rep2.branch == 'cascade_attributed'


def test_compare_mirror_rejected_requires_equity():
    """S3：镜像拒单白名单在权益缺失时不再放行（原 or equity_unknown 假阴性通道）。"""
    ctx = {'market': 'cn_stock', 'freq': '1d', 'start_time': '2024-03-01',
           'end_time': '2024-06-30', 'strategy': 'x', 'cash': 1000000}

    def mk(pairs):
        rows, logs = [], []
        for side, vol, filled, px in pairs:
            rows.append({'symbol': '600519.SH', 'side': side, 'volume': vol,
                         'filled_volume': vol if filled else 0,
                         'avg_fill_price': px,
                         'status': 'FILLED' if filled else 'DENIED',
                         'submit_ts': '2024-03-05T15:00:00'})
            logs.append({'symbol': '600519.SH', 'side': side, 'volume': vol})
        return rows, logs

    rows, logs = mk([('BUY', 100, True, 10.0), ('SELL', 100, True, 10.2)])
    native = VendorResult(orders_df=pd.DataFrame(rows),
                          meta={'ctx': ctx, 'order_log': logs},
                          summary={'final_equity': 990000.0})

    rows_b, logs_b = mk([('BUY', 100, False, 0.0), ('SELL', 100, True, 10.2)])
    # 权益齐备且在容差内 → 镜像拒单白名单放行
    with_eq = VendorResult(orders_df=pd.DataFrame(rows_b),
                           meta={'ctx': ctx, 'order_log': logs_b},
                           summary={'final_equity': 990500.0})
    rep = compare_results(native, with_eq, 'native', 'nautilus')
    assert rep.verdict == 'KNOWN_DIFF' and rep.branch == 'mirror_rejected'

    # 权益缺失（summary 空 → equity_unknown）→ 不再放行，MISMATCH 待人工
    no_eq = VendorResult(orders_df=pd.DataFrame(rows_b),
                         meta={'ctx': ctx, 'order_log': logs_b},
                         summary={})
    rep2 = compare_results(native, no_eq, 'native', 'nautilus')
    assert rep2.verdict == 'MISMATCH'


def test_cascade_signature_residual():
    """D4 级联尾部签名检验：归因成立后尾部出现 symbol/方向断裂 → notes 显性化
    （第二分歧候选），verdict 仍 KNOWN_DIFF（不阻断）但 order_diffs 留档断裂明细。"""
    import pandas as pd
    from finhack.trader.vendor_common.base import VendorResult
    from finhack.trader.vendor_common.compare import compare_results, CompareOptions
    from types import SimpleNamespace as NS
    from datetime import datetime
    ctx = {'market': 'cn_stock', 'freq': '1d', 'start_time': '2024-03-01',
           'end_time': '2024-06-30', 'strategy': 'x', 'cash': 1000000}
    def od(sym, side, vol, filled=True, status=None, ts='2024-03-01T15:00:00'):
        return {'order_id': f'o_{sym}_{side}', 'symbol': sym, 'side': side, 'volume': vol,
                'filled_volume': vol if filled else 0,
                'avg_fill_price': 10.5 if filled else 0.0,
                'status': 'FILLED' if filled else 'DENIED', 'submit_ts': ts}
    # 首日 native 全成 5 单、vendor 拒 4 成 1（冷启动级联根因）+ 尾部第2笔 symbol 断裂
    subs = [('000001.SZ', 18800), ('000858.SZ', 1400), ('600036.SH', 6200),
            ('600519.SH', 100), ('601318.SH', 4600)]
    native = VendorResult(
        orders_df=pd.DataFrame(
            [od(s, 'BUY', v) for s, v in subs] +
            [od('000001.SZ', 'SELL', 18800, ts='2024-03-20T15:00:00'),
             od('000858.SZ', 'BUY', 1200, ts='2024-04-01T15:00:00')]),
        meta={'ctx': ctx, 'order_log': (
            [{'symbol': s, 'side': 'BUY', 'volume': v} for s, v in subs] +
            [{'symbol': '000001.SZ', 'side': 'SELL', 'volume': 18800},
             {'symbol': '000858.SZ', 'side': 'BUY', 'volume': 1200}])},
        summary={'final_equity': 990000.0})
    vendor = VendorResult(
        orders_df=pd.DataFrame(
            [od('000001.SZ', 'BUY', 18800, filled=False),
             od('000858.SZ', 'BUY', 1400, filled=False),
             od('600036.SH', 'BUY', 6200, filled=False),
             od('600519.SH', 'BUY', 100),
             od('601318.SH', 'BUY', 4600, filled=False),
             # 尾部：第 6 笔位置 native 是 000858 BUY，vendor 是 600036 SELL —— symbol+side 双断裂
             od('600036.SH', 'SELL', 3000, ts='2024-04-01T15:00:00')]),
        meta={'ctx': ctx, 'order_log': (
            [{'symbol': s, 'side': 'BUY', 'volume': v} for s, v in subs] +
            [{'symbol': '600036.SH', 'side': 'SELL', 'volume': 3000}])},
        summary={'final_equity': 992000.0})
    rep = compare_results(native, vendor, 'native', 'vendor', opts=CompareOptions())
    assert rep.cascade_root and 'DENIED' in rep.cascade_root  # 冷启动级联归因成立
    assert rep.verdict == 'KNOWN_DIFF'                        # 不阻断
    assert any('签名断裂' in n for n in rep.notes)            # D4 显性化
    assert any('symbol' in str(d) or 'side' in str(d) for d in rep.order_diffs)


def test_compare_schedule_divergence_attribution():
    """调度模型差归因（2026-10-29 fx 实证形态）：base 首笔成交日在 other 无
    equity 点（无调度）之日 → KNOWN_DIFF / branch=schedule_divergence。
    判据独立于流前缀形态（fx 实测 9 vs 13 笔前缀三元组可全同）。"""
    def mk(trades_rows, equity_dates, final=1000000.0):
        orders = pd.DataFrame([{'symbol': r['symbol'], 'side': r['side'],
                                'volume': r['volume'], 'filled_volume': r['volume'],
                                'avg_fill_price': r['price'], 'status': 'FILLED'}
                               for r in trades_rows])
        trades = pd.DataFrame(trades_rows)
        eq = pd.DataFrame({'date': list(equity_dates), 'total': [final] * len(equity_dates)})
        return VendorResult(orders_df=orders, trades_df=trades, equity_df=eq,
                            meta={'ctx': {'market': 'global_fx', 'freq': '1d',
                                          'start_time': '2018-03-01',
                                          'end_time': '2018-05-31',
                                          'strategy': 'x', 'cash': 1000000}},
                            summary={'final_equity': final})

    # native：日历驱动，首单成交 03-02（周五）——bt 该日无 equity 点（数据驱动无调度）
    native = mk([{'symbol': 'AUDCAD.FXCM', 'side': 'BUY', 'volume': 1000,
                  'price': 1.0008, 'ts': '2018-03-02 00:05:00'},
                 {'symbol': 'AUDCAD.FXCM', 'side': 'SELL', 'volume': 1000,
                  'price': 1.0029, 'ts': '2018-03-08 00:05:00'}],
                ['2018-03-01', '2018-03-02', '2018-03-05', '2018-03-08'])
    # bt：数据驱动，无 03-02 点；首单顺延至次个数据日 03-03
    # 笔数不同（fx 真实形态 9 vs 13：调度差导致信号触发次数不同）
    bt = mk([{'symbol': 'AUDCAD.FXCM', 'side': 'BUY', 'volume': 1000,
              'price': 1.0002, 'ts': '2018-03-03 09:30:00'},
             {'symbol': 'AUDCAD.FXCM', 'side': 'SELL', 'volume': 1000,
              'price': 1.0049, 'ts': '2018-03-08 09:30:00'},
             {'symbol': 'AUDCAD.FXCM', 'side': 'BUY', 'volume': 1000,
              'price': 1.0101, 'ts': '2018-03-12 09:30:00'}],
            ['2018-03-01', '2018-03-03', '2018-03-05', '2018-03-08'])
    rep = compare_results(native, bt, 'native', 'backtrader')
    assert rep.verdict == 'KNOWN_DIFF'
    assert rep.branch == 'schedule_divergence'
    assert rep.schedule_divergence is True
    assert rep.cascade_root and '日历驱动' in rep.cascade_root

    # 防误归因 1：首笔成交日相同（无调度差证据）→ 不走本支（保持原 verdict 语义）
    bt2 = mk([{'symbol': 'AUDCAD.FXCM', 'side': 'BUY', 'volume': 1000,
               'price': 1.0008, 'ts': '2018-03-02 09:30:00'},
              {'symbol': 'AUDCAD.FXCM', 'side': 'SELL', 'volume': 1000,
               'price': 1.0049, 'ts': '2018-03-08 09:30:00'}],
             ['2018-03-01', '2018-03-02', '2018-03-05', '2018-03-08'])
    rep2 = compare_results(native, bt2, 'native', 'backtrader')
    assert rep2.schedule_divergence is False

    # 防误归因 2：other 首单日早于 base（非顺延方向）→ 不归因
    bt3 = mk([{'symbol': 'AUDCAD.FXCM', 'side': 'BUY', 'volume': 1000,
               'price': 1.0008, 'ts': '2018-03-01 09:30:00'}],
             ['2018-03-01', '2018-03-05'])
    rep3 = compare_results(native, bt3, 'native', 'backtrader')
    assert rep3.schedule_divergence is False


# ============================================================
# (symbol,side,vol) 按成交日桶集合对齐（2026-10-30 D4 首战缺口修复）
# 场景：buyhold_top 多标的组合卖出顺序两侧不同（native get_positions 序
# vs bt 提交序）→ 逐位置比对天然断裂，但两流是同一批成交的排列。
# ============================================================

def _sa_row(sym, side, vol, px, ts):
    return {'symbol': sym, 'side': side, 'volume': vol, 'filled_volume': vol,
            'avg_fill_price': px, 'status': 'FILLED',
            'submit_ts': ts, 'fill_ts': ts}


_SA_CTX = {'market': 'cn_stock', 'freq': '1d', 'start_time': '2024-02-01',
           'end_time': '2024-05-31', 'strategy': 'buyhold_top', 'cash': 1000000}


def _sa_mk(rows, final=1000000.0):
    return VendorResult(orders_df=pd.DataFrame(rows), meta={'ctx': dict(_SA_CTX)},
                        summary={'final_equity': final})


def test_compare_set_aligned_multi_symbol():
    """多标的顺序差 → 集合对齐成立 → KNOWN_DIFF / set_aligned_order（非 MISMATCH）。"""
    buys = [_sa_row(s, 'BUY', v, 10.0, '2024-02-05T15:00:00') for s, v in
            [('600519.SH', 100), ('000858.SZ', 200), ('601318.SH', 300)]]
    sells = [_sa_row(s, 'SELL', v, 10.2, '2024-03-08T15:00:00') for s, v in
             [('600519.SH', 100), ('000858.SZ', 200), ('601318.SH', 300)]]
    sells_reorder = [sells[2], sells[0], sells[1]]   # bt 提交序（顺序差）
    native = _sa_mk(buys + sells)
    bt = _sa_mk(buys + sells_reorder, final=1000100.0)   # 10bp 内
    rep = compare_results(native, bt, 'native', 'backtrader')
    assert not rep.same_filled            # 逐位置断裂（顺序差）
    assert rep.same_filled_set            # 集合对齐成立
    assert rep.set_aligned_swaps == 3     # 3 处卖出顺序差
    assert rep.verdict == 'KNOWN_DIFF'
    assert rep.branch == 'set_aligned_order'
    assert any('集合对齐成立' in n for n in rep.notes)
    assert not rep.price_diffs            # 配对比价（同 key 同价）无超差


def test_compare_set_align_rejects_content_diff():
    """桶内集合差（一侧少一标的）不吸收——集合对齐不是内容差吸尘器。"""
    buys = [_sa_row(s, 'BUY', v, 10.0, '2024-02-05T15:00:00') for s, v in
            [('600519.SH', 100), ('000858.SZ', 200), ('601318.SH', 300)]]
    sells = [_sa_row(s, 'SELL', v, 10.2, '2024-03-08T15:00:00') for s, v in
             [('600519.SH', 100), ('000858.SZ', 200), ('601318.SH', 300)]]
    sells_missing = [sells[1], sells[2]]   # bt 侧少 600519 一笔卖出
    native = _sa_mk(buys + sells)
    bt = _sa_mk(buys + sells_missing, final=1000100.0)
    rep = compare_results(native, bt, 'native', 'backtrader')
    assert not rep.same_filled_set
    assert any('集合对齐不成立' in n for n in rep.notes)
    assert rep.verdict == 'MISMATCH'       # 无级联/调度根因 → 不放行


def test_compare_set_align_rejects_cross_day():
    """跨日内容差不吸收（fx 调度差形态防护）：同批卖出顺延到另一日 +
    顺序差 → 桶集合不同 → 对齐失败（调度差语义走专门归因，不被顺序白名单吞）。"""
    buys = [_sa_row(s, 'BUY', v, 10.0, '2024-02-05T15:00:00') for s, v in
            [('600519.SH', 100), ('000858.SZ', 200)]]
    sells = [_sa_row(s, 'SELL', v, 10.2, '2024-03-08T15:00:00') for s, v in
             [('600519.SH', 100), ('000858.SZ', 200)]]
    sells_nextday = [_sa_row('000858.SZ', 'SELL', 200, 10.2, '2024-03-11T15:00:00'),
                     _sa_row('600519.SH', 'SELL', 100, 10.2, '2024-03-11T15:00:00')]
    native = _sa_mk(buys + sells)
    bt = _sa_mk(buys + sells_nextday, final=1000100.0)
    rep = compare_results(native, bt, 'native', 'backtrader')
    assert not rep.same_filled_set
    assert any('成交日桶集合不同' in n for n in rep.notes)


def test_compare_set_align_price_check():
    """集合对齐后仍过配对比价关：桶内配对价差超容差 → price_diffs → MISMATCH
    （顺序差白名单不豁免价格分歧）。"""
    buys = [_sa_row(s, 'BUY', v, 10.0, '2024-02-05T15:00:00') for s, v in
            [('600519.SH', 100), ('000858.SZ', 200)]]
    sells_b = [_sa_row('600519.SH', 'SELL', 100, 10.2, '2024-03-08T15:00:00'),
               _sa_row('000858.SZ', 'SELL', 200, 20.4, '2024-03-08T15:00:00')]
    # bt：顺序差 + 000858 卖价 24.5（+20% > 1% 容差；两 vendor 价基准能力同 → 白名单不吸收）
    sells_o = [_sa_row('000858.SZ', 'SELL', 200, 24.5, '2024-03-08T15:00:00'),
               _sa_row('600519.SH', 'SELL', 100, 10.2, '2024-03-08T15:00:00')]
    native = _sa_mk(buys + sells_b)
    bt = _sa_mk(buys + sells_o, final=1000100.0)
    rep = compare_results(native, bt, 'native', 'rqalpha')
    assert rep.same_filled_set                 # 集合对齐仍成立（内容一致）
    assert rep.price_diffs                     # 但配对比价抓到超差
    assert rep.verdict == 'MISMATCH'
    assert any('000858' in d for d in rep.price_diffs)


def test_compare_set_align_skips_signature_check():
    """D4 交互：集合对齐成立 + 级联归因成立时签名检验跳过（顺序表象非第二分歧）。"""
    # native：买入 3 标的 + 首日 1 笔拒单（冷启动形态，暖机 7 天内）+ 卖出顺序 A
    buys = [_sa_row(s, 'BUY', v, 10.0, '2024-02-05T15:00:00') for s, v in
            [('600519.SH', 100), ('000858.SZ', 200), ('601318.SH', 300)]]
    rejected = {'symbol': '000001.SZ', 'side': 'BUY', 'volume': 100,
                'filled_volume': 0, 'avg_fill_price': 0.0, 'status': 'REJECTED',
                'submit_ts': '2024-02-05T15:00:00', 'fill_ts': None}
    sells = [_sa_row(s, 'SELL', v, 10.2, '2024-03-08T15:00:00') for s, v in
             [('600519.SH', 100), ('000858.SZ', 200), ('601318.SH', 300)]]
    native = _sa_mk(buys + [rejected] + sells)
    bt = _sa_mk(buys + [sells[2], sells[0], sells[1]], final=1000100.0)
    rep = compare_results(native, bt, 'native', 'backtrader')
    assert rep.same_filled_set
    if rep.cascade_root:   # 冷启动归因成立时
        assert any('签名检验跳过' in n for n in rep.notes)
        assert not any('签名断裂' in n for n in rep.notes)


def test_norm_side_short_semantics():
    """做空向量化归一（2026-10-30 G1 做空用例首跑即抓）：SHORT_CLOSE=买入平空→BUY、
    LONG_CLOSE=卖出平多→SELL——原实现按字面 CLOSE/SHORT 归类致流伪断裂。"""
    from finhack.trader.vendor_common.compare import _norm_side
    assert _norm_side('SHORT_CLOSE') == 'BUY'      # 买入平空
    assert _norm_side('CLOSE_SHORT') == 'BUY'
    assert _norm_side('SHORT_OPEN') == 'SELL'      # 卖出开空
    assert _norm_side('OPEN_SHORT') == 'SELL'
    assert _norm_side('LONG_CLOSE') == 'SELL'      # 卖出平多
    assert _norm_side('CLOSE_LONG') == 'SELL'
    assert _norm_side('BUY') == 'BUY'
    assert _norm_side('SELL') == 'SELL'
    assert _norm_side('buy') == 'BUY'


def test_compare_signal_timing_attribution():
    """信号触发时点差归因（2026-11-01 data 2c0270a donchian 族实证形态）：
    一侧早入场 1-2 笔（同标的、首成交日差 ≤40 天）→ KNOWN_DIFF /
    branch=signal_timing。判据：早入场笔数≤2 + symbol ⊆ 对侧成交集 + 日期窗。"""
    def mk(trades_rows, final=1000000.0):
        orders = pd.DataFrame([{'symbol': r['symbol'], 'side': r['side'],
                                'volume': r['volume'], 'filled_volume': r['volume'],
                                'avg_fill_price': r['price'], 'status': 'FILLED'}
                               for r in trades_rows])
        trades = pd.DataFrame(trades_rows)
        eq = pd.DataFrame({'date': ['2026-01-05', '2026-03-31'],
                           'total': [1000000.0, final]})
        return VendorResult(orders_df=orders, trades_df=trades, equity_df=eq,
                            meta={'ctx': {'market': 'cn_future', 'freq': '1d',
                                          'start_time': '2026-01-01',
                                          'end_time': '2026-03-31',
                                          'strategy': 'x', 'cash': 1000000}},
                            summary={'final_equity': final})

    # cn_future donchian 真实形态：bt 早入场 2 笔（01-06 买/01-15 卖），
    # native 首笔 01-27（同一突破信号、触发时点差 21 天）
    native = mk([{'symbol': 'A.DCE', 'side': 'BUY', 'volume': 2, 'price': 4367.0,
                  'ts': '2026-01-27 09:35:00'},
                 {'symbol': 'A.DCE', 'side': 'SELL', 'volume': 2, 'price': 4690.0,
                  'ts': '2026-03-04 09:35:00'}])
    bt = mk([{'symbol': 'A.DCE', 'side': 'BUY', 'volume': 2, 'price': 4276.0,
              'ts': '2026-01-06 09:30:00'},
             {'symbol': 'A.DCE', 'side': 'SELL', 'volume': 2, 'price': 4333.0,
              'ts': '2026-01-15 09:30:00'},
             {'symbol': 'A.DCE', 'side': 'BUY', 'volume': 2, 'price': 4364.0,
              'ts': '2026-01-27 09:30:00'}], final=1008000.0)
    rep = compare_results(native, bt, 'native', 'backtrader')
    assert rep.verdict == 'KNOWN_DIFF'
    assert rep.branch == 'signal_timing'
    assert rep.signal_timing is True
    assert rep.cascade_root and '信号触发时点差' in rep.cascade_root

    # 防误归因 1：早入场笔数 3（超窗）→ 不归因（保持 MISMATCH 语义）
    bt2 = mk([{'symbol': 'A.DCE', 'side': 'BUY', 'volume': 2, 'price': 4276.0,
               'ts': '2026-01-06 09:30:00'},
              {'symbol': 'A.DCE', 'side': 'SELL', 'volume': 2, 'price': 4333.0,
               'ts': '2026-01-10 09:30:00'},
              {'symbol': 'A.DCE', 'side': 'BUY', 'volume': 2, 'price': 4290.0,
               'ts': '2026-01-15 09:30:00'},
              {'symbol': 'A.DCE', 'side': 'SELL', 'volume': 2, 'price': 4310.0,
               'ts': '2026-01-20 09:30:00'}], final=1010000.0)
    rep2 = compare_results(native, bt2, 'native', 'backtrader')
    assert rep2.signal_timing is False

    # 防误归因 2：日期差 45 天（超 40 窗）→ 不归因
    native3 = mk([{'symbol': 'A.DCE', 'side': 'BUY', 'volume': 2, 'price': 4367.0,
                   'ts': '2026-03-20 09:35:00'}])
    bt3 = mk([{'symbol': 'A.DCE', 'side': 'BUY', 'volume': 2, 'price': 4276.0,
               'ts': '2026-02-02 09:30:00'}], final=1002000.0)
    rep3 = compare_results(native3, bt3, 'native', 'backtrader')
    assert rep3.signal_timing is False
