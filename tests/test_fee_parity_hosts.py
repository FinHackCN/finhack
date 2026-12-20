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


# ============================================================ rqalpha / veighna / nautilus 宿主费率同源
#   2026-12-20 用户裁决「六个宿主全做」：逐笔费用 == 内置引擎 TradeCenter 佣金 + 税费（含监管费）。
#   rqalpha / veighna 跑在 finhack 环境（py3.12），nautilus 跑在 finhack-dev 环境——各自 importorskip。
_FH_MARKETS = ['cn_stock', 'hk_stock', 'us_stock', 'global_cryptospot']


def _trader_class(module):
    return next(v for k, v in vars(module).items() if isinstance(v, type) and k.endswith('Trader'))


@pytest.mark.parametrize('market', _FH_MARKETS)
@pytest.mark.parametrize('amount', AMOUNTS)
@pytest.mark.parametrize('is_buy', [True, False])
def test_split_trade_fee_equals_native_engine(market, amount, is_buy):
    """纯函数 split_trade_fee（三宿主共用）== 内置引擎逐笔费用"""
    from finhack.library.market_context import resolve_market_fees, split_trade_fee
    assert sum(split_trade_fee(amount, is_buy, resolve_market_fees(market))) == pytest.approx(
        _native_fee(market, amount, is_buy), rel=1e-12, abs=1e-9)


@pytest.mark.parametrize('market', _FH_MARKETS)
def test_rqalpha_veighna_nautilus_fee_schedule_follows_market_defaults(market):
    """三宿主的费率表与内置引擎 _apply_market_defaults 同源（含监管费键）；CLI 显式仍最高优先"""
    from finhack.library.market_context import resolve_market_fees
    import finhack.trader.rqalpha.rqalpha_trader as rq_rt
    import finhack.trader.veighna.veighna_trader as vn_rt
    import finhack.trader.nautilus.nautilus_trader as nt_rt
    eff = resolve_market_fees(market)
    for mod in (rq_rt, vn_rt, nt_rt):
        schedule = _trader_class(mod)(_host_args(market))._fee_schedule()
        assert set(schedule) >= {'open_commission', 'close_commission', 'close_tax', 'min_commission'}
        for k, v in schedule.items():
            assert v == pytest.approx(eff[k]), (mod.__name__, k)
        # CLI 显式 0 / 负不会被市场默认覆盖
        cli = _host_args(market, _cmdline_args={'open_commission': 0.0, 'min_commission': 7.5})
        s2 = _trader_class(mod)(cli)._fee_schedule()
        assert s2['open_commission'] == 0.0 and s2['min_commission'] == 7.5


def test_rqalpha_stock_decider_equals_native_engine():
    pytest.importorskip('rqalpha')
    from rqalpha.const import SIDE
    from rqalpha.interface import TransactionCostArgs
    import finhack.trader.rqalpha.rqalpha_trader as rt
    from finhack.library.market_context import resolve_market_fees
    for market in ('cn_stock', 'hk_stock', 'us_stock'):
        dec = rt._make_fh_stock_decider(resolve_market_fees(market))
        for amount in AMOUNTS:
            for is_buy in (True, False):
                cost = dec.calc(TransactionCostArgs(instrument=None, price=amount, quantity=1,
                                                    side=SIDE.BUY if is_buy else SIDE.SELL,
                                                    position_effect=None))
                assert float(cost.total) == pytest.approx(_native_fee(market, amount, is_buy), rel=1e-12, abs=1e-9), (market, amount, is_buy)
    # 修前行为对照：倍数制 decider 买卖同一佣金率、无监管费——hk 卖出少收监管费
    assert _native_fee('hk_stock', 60000.0, False) > 60000.0 * 0.001 * 2   # 佣金 + 印花税 + 监管费 > 两边千一


def test_veighna_host_trade_fee_equals_native_engine():
    pytest.importorskip('vnpy')
    from vnpy.trader.constant import Direction
    import finhack.trader.veighna.host as vh
    from finhack.library.market_context import resolve_market_fees
    self = types.SimpleNamespace()
    for market in ('cn_stock', 'hk_stock', 'us_stock'):
        self._fh_fees = resolve_market_fees(market)
        for amount in AMOUNTS:
            for is_buy in (True, False):
                t = types.SimpleNamespace(price=amount, volume=1.0,
                                          direction=Direction.LONG if is_buy else Direction.SHORT)
                assert sum(vh.VeighnaHost._trade_fee(self, t)) == pytest.approx(
                    _native_fee(market, amount, is_buy), rel=1e-12, abs=1e-9), (market, amount, is_buy)
    # 未注入费率（旧调用方）→ 0；修前宿主成交表佣金恒 0
    self._fh_fees = None
    assert vh.VeighnaHost._trade_fee(self, t) == (0.0, 0.0)


def test_nautilus_fee_model_equals_native_engine():
    pytest.importorskip('nautilus_trader')
    from nautilus_trader.model import Currency, OrderSide
    import finhack.trader.nautilus.nautilus_trader as nt
    from finhack.library.market_context import resolve_market_fees
    for market, ccy in (('cn_stock', 'CNY'), ('hk_stock', 'HKD'), ('us_stock', 'USD')):
        model = nt._make_fh_fee_model(resolve_market_fees(market))
        inst = types.SimpleNamespace(quote_currency=Currency.from_str(ccy))
        for amount in AMOUNTS:
            for is_buy in (True, False):
                order = types.SimpleNamespace(side=OrderSide.BUY if is_buy else OrderSide.SELL)
                money = model.get_commission(order, 100, amount / 100.0, inst)
                got = float(money.as_decimal()) if hasattr(money, 'as_decimal') else float(str(money).split()[0])
                # Money 按计价币精度取整（半分钱）；修前是零费模型
                assert got == pytest.approx(_native_fee(market, amount, is_buy), abs=0.0051), (market, amount, is_buy)
    zero = nt._make_fh_fee_model({'open_commission': 0.0, 'close_commission': 0.0, 'close_tax': 0.0, 'min_commission': 0.0})
    assert float(zero.get_commission(types.SimpleNamespace(side=OrderSide.SELL), 1, 100.0,
                                     types.SimpleNamespace(quote_currency=Currency.from_str('USD'))).as_decimal()) == 0.0
