# -*- coding: utf-8 -*-
"""三方费率对赌（F13 回归，2026-12-20）：内置引擎 == backtrader 宿主 == zipline 宿主。

背景：两个外部宿主的 _fees() 只读 self.args，拿不到费率就落 A 股默认（万 3 / 最低 5 / 印花 0.1%），
根本不读 MARKET_CONFIG——us/hk 下 bt 侧每边多收 5 美元最低佣金、佣金按万 3 而非千一 / 0，
也没有 adapter 规则表的监管费；对账 gap 里混着「费率不同源」这一项。

修复：费率优先级链（CLI 显式 > cn 系 conf > 市场默认）与监管费实现抽成纯函数
（library.market_context.resolve_market_fees / calculate_regulatory_fees），内置引擎与两个宿主共用。

对赌：对 hk/us × 买卖 × 一组金额（覆盖 us 监管费下限 / 上限夹逼），三方单边总费用逐项相等；
args 不带费率属性时宿主取市场默认；cn_stock 宿主的费率字典与修前逐键相同（零漂移对照）。

注：backtrader / zipline 只装在 conda finhack 环境（py3.12）——在 finhack-dev 下整文件 skip，
要真正跑：/root/anaconda3/envs/finhack/bin/python -m pytest tests/test_fee_parity_hosts.py
"""
import types
from argparse import Namespace

import pytest

import conftest  # noqa: F401  (runtime 桩)
from conftest import _make_context

AMOUNTS = [100.0, 763.0, 5000.0, 60000.0, 1000000.0]
BASE = dict(strategy='ma_cross', start_time='2024-01-02', end_time='2024-01-10', cash=100000,
            project_path='/tmp/x')


def _host_args(market, **extra):
    return types.SimpleNamespace(market=market, **BASE, **extra)


def _native_fee(market, amount, is_buy, cli=None):
    """内置引擎：走真实注入链（_apply_market_defaults → TradeCenter）的单边总费用。"""
    from finhack.trader.backtest.backtest_trader import BacktestTrader
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    from finhack.trader.backtest.models.enums import Side
    ctx = _make_context(market, '1d', 100000)
    for k, v in (cli or {}).items():        # 真实链路里 CLI 显式值由参数解析先写进 settings，回填只跳过不覆盖
        ctx['settings'][k] = v
    BacktestTrader._apply_market_defaults(
        Namespace(context=ctx, args=Namespace(_cmdline_args=dict(cli or {}))), market)
    tc = TradeCenter(ctx)
    side = Side.BUY if is_buy else Side.SELL
    return tc._calculate_commission(amount, side, 'X') + tc._calculate_tax(amount, side)


def _bt_fee(args, amount, is_buy):
    bt = pytest.importorskip('backtrader')
    import finhack.trader.backtrader.backtrader_trader as rt
    return rt.BacktraderTrader(args)._commission_info(bt).getcommission(1.0 if is_buy else -1.0, amount)


def _zp_fee(args, amount, is_buy):
    pytest.importorskip('zipline')
    import finhack.trader.zipline.zipline_trader as rt
    model = rt._make_fh_commission(rt.ZiplineTrader(args)._fees())
    return model.calculate(None, types.SimpleNamespace(amount=1.0 if is_buy else -1.0, price=amount))


@pytest.mark.parametrize('is_buy', [True, False], ids=['buy', 'sell'])
@pytest.mark.parametrize('amount', AMOUNTS)
@pytest.mark.parametrize('market', ['hk_stock', 'us_stock'])
def test_native_bt_zipline_charge_the_same_total_fee(market, amount, is_buy):
    """对赌主断言：三方单边总费用逐项相等（1 股 × amount，成交额 = amount）。"""
    native = _native_fee(market, amount, is_buy)
    assert _bt_fee(_host_args(market), amount, is_buy) == pytest.approx(native, rel=1e-12, abs=1e-9)
    assert _zp_fee(_host_args(market), amount, is_buy) == pytest.approx(native, rel=1e-12, abs=1e-9)


def test_hosts_take_market_defaults_when_args_carry_no_fees():
    """args 不带费率属性（cross_matrix.run_bt 就是这样构造的）→ 取 MARKET_CONFIG 的市场默认 + 监管费键。"""
    pytest.importorskip('backtrader')
    pytest.importorskip('zipline')
    import finhack.trader.backtrader.backtrader_trader as bt_rt
    import finhack.trader.zipline.zipline_trader as zp_rt
    from finhack.library.market_context import get_fees

    for market in ('hk_stock', 'us_stock'):
        want = get_fees(market)
        f_bt = bt_rt.BacktraderTrader(_host_args(market))._fees()
        f_zp = zp_rt.ZiplineTrader(_host_args(market))._fees()
        assert f_bt['commission'] == max(want['open_commission'], want['close_commission'])
        assert f_bt['stamp_tax'] == want['close_tax'] and f_bt['min_commission'] == want['min_commission']
        assert f_zp['open_commission'] == want['open_commission']
        assert f_zp['close_commission'] == want['close_commission']
        assert f_zp['close_tax'] == want['close_tax'] and f_zp['min_commission'] == want['min_commission']
        for k in ('trading_fee_rate', 'trading_levy_rate', 'clearing_fee_rate', 'clearing_fee_max',
                  'sec_fee', 'trading_activity_fee'):
            assert f_bt.get(k) == f_zp.get(k) == want.get(k)          # 两宿主带同样的监管费键


def test_cli_override_still_wins_in_hosts():
    """CLI 显式传参仍最高优先：三方的开仓佣金率同为 CLI 值。"""
    pytest.importorskip('backtrader')
    pytest.importorskip('zipline')
    import finhack.trader.backtrader.backtrader_trader as bt_rt
    import finhack.trader.zipline.zipline_trader as zp_rt
    cli = {'open_commission': 0.0005, 'close_commission': 0.0005}
    args = _host_args('hk_stock', open_commission=0.0005, close_commission=0.0005, _cmdline_args=cli)
    assert zp_rt.ZiplineTrader(args)._fees()['open_commission'] == 0.0005
    assert bt_rt.BacktraderTrader(args)._fees()['commission'] == 0.0005
    amount = 10000.0
    assert _bt_fee(args, amount, True) == pytest.approx(_native_fee('hk_stock', amount, True, cli=cli))
    assert _zp_fee(args, amount, True) == pytest.approx(_native_fee('hk_stock', amount, True, cli=cli))


def test_cn_stock_host_fee_dictionaries_are_unchanged():
    """对照（零漂移）：cn_stock 不带费率属性时，两宿主的费率字典与修前逐键相同、且没有监管费键。"""
    pytest.importorskip('backtrader')
    pytest.importorskip('zipline')
    import finhack.trader.backtrader.backtrader_trader as bt_rt
    import finhack.trader.zipline.zipline_trader as zp_rt
    assert bt_rt.BacktraderTrader(_host_args('cn_stock'))._fees() == {
        'commission': 0.0003, 'stamp_tax': 0.001, 'min_commission': 5.0, 'open_tax': 0.0, 'slip': 0.0}
    assert zp_rt.ZiplineTrader(_host_args('cn_stock'))._fees() == {
        'open_commission': 0.0003, 'close_commission': 0.0003, 'close_tax': 0.001, 'min_commission': 5.0}
    for amount in AMOUNTS:
        for is_buy in (True, False):
            assert _bt_fee(_host_args('cn_stock'), amount, is_buy) == pytest.approx(
                _native_fee('cn_stock', amount, is_buy), rel=1e-12, abs=1e-9)
            assert _zp_fee(_host_args('cn_stock'), amount, is_buy) == pytest.approx(
                _native_fee('cn_stock', amount, is_buy), rel=1e-12, abs=1e-9)
