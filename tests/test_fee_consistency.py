# -*- coding: utf-8 -*-
"""费率配置双源一致性（F10 回归，2026-12-12）。

背景：最低佣金有两套来源——
  ① MARKET_CONFIG.fees（library/market_context.py）经 backtest_trader._apply_market_defaults
     注入 settings，是撮合扣费（TradeCenter._calculate_commission）的**唯一实际来源**；
  ② 各市场 adapter 的规则表（*_adapter 默认配置 / *_trading_rules_versions）。
两源曾漂移：hk/us 的 MARKET_CONFIG=5.0 而 adapter=0.0 → us 回测买 1 股 AAPL（~200 USD）
单边被收 5 USD 最低佣金（万 3 应 0.06，高估 ~80 倍；探针净盈亏 -5.72 USD 实证），
adapter 规则表的 0.0 从未进过扣费路径。

本文件锁两件事：
  1. MARKET_CONFIG 每个市场的 min_commission 与 adapter 规则表一致（防双源再漂移）；
  2. 扣费链路（_apply_market_defaults → _calculate_commission）对 us/hk 小额订单不再
     套 5 元最低佣金；cn 系（券商惯例 5 元）不受影响；CLI 显式传参仍最高优先。
"""
from argparse import Namespace
from datetime import date, datetime

import pytest

from conftest import _make_context

ZERO_MIN_MARKETS = ('hk_stock', 'us_stock')


def _adapter_min_commissions(market):
    """adapter 规则表的各产品最低佣金 {product: min_commission}。"""
    from finhack.trader.backtest.markets import MARKET_ADAPTERS
    commission = MARKET_ADAPTERS[market]()._get_default_config()['trading_rules']['commission']
    return {product: rule['min_commission'] for product, rule in commission.items()}


def _configured_markets():
    """MARKET_CONFIG 与 adapter 映射的交集（已配置市场全集）。"""
    from finhack.library.market_context import MARKET_CONFIG
    from finhack.trader.backtest.markets import MARKET_ADAPTERS
    return sorted(set(MARKET_CONFIG) & set(MARKET_ADAPTERS))


@pytest.mark.parametrize('market', _configured_markets())
def test_min_commission_consistent_with_adapter_rules(market):
    """MARKET_CONFIG.fees.min_commission 与 adapter 规则表一致（全市场遍历）。"""
    from finhack.library.market_context import get_fees
    cfg_min = get_fees(market)['min_commission']
    rules = _adapter_min_commissions(market)
    assert rules, f'{market} adapter 规则表为空'
    if cfg_min > 0:
        # 市场默认有最低佣金：主产品（规则表首项）必须同值；
        # 个别产品豁免允许（如 cn_fund 货币 ETF 零佣金）。
        primary = next(iter(rules.values()))
        assert primary == cfg_min, f'{market} 双源漂移: MARKET_CONFIG={cfg_min} adapter={rules}'
    else:
        # 市场默认「无最低佣金」：adapter 任何产品都不得携带最低佣金
        assert set(rules.values()) == {0.0}, f'{market} 市场默认无最低佣金但 adapter={rules}'
    assert cfg_min in set(rules.values())


def _adapter_primary_commission_rates(market):
    """adapter 规则表主产品（首项）的开/平佣金率 (open, close)。"""
    from finhack.trader.backtest.markets import MARKET_ADAPTERS
    commission = MARKET_ADAPTERS[market]()._get_default_config()['trading_rules']['commission']
    primary = next(iter(commission.values()))
    return primary['open_commission'], primary['close_commission']


@pytest.mark.parametrize('market', _configured_markets())
def test_commission_rates_consistent_with_adapter_rules(market):
    """对赌（2026-12-19）：全市场 MARKET_CONFIG 开/平佣金率 == adapter 规则表主产品费率。

    两源任一漂移即红——此前 hk（万 3 vs 千一）/ us（万 3 vs 零佣金）漂了无人知晓，
    因为扣费只读 MARKET_CONFIG。cn_fund 主产品 stock_etf 万 3 与配置一致（货币 ETF
    零佣金属产品级例外，不在此断言范围）。
    """
    from finhack.library.market_context import get_fees
    fees = get_fees(market)
    open_rate, close_rate = _adapter_primary_commission_rates(market)
    assert fees['open_commission'] == open_rate, (
        f'{market} 开仓佣金率双源漂移: MARKET_CONFIG={fees["open_commission"]} adapter={open_rate}')
    assert fees['close_commission'] == close_rate, (
        f'{market} 平仓佣金率双源漂移: MARKET_CONFIG={fees["close_commission"]} adapter={close_rate}')


def _tc_after_market_defaults(market, cli=None):
    """走真实注入链：BacktestTrader._apply_market_defaults → TradeCenter。"""
    from finhack.trader.backtest.backtest_trader import BacktestTrader
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    ctx = _make_context(market, '1d', 100000)
    dummy = Namespace(context=ctx, args=Namespace(_cmdline_args=dict(cli or {})))
    BacktestTrader._apply_market_defaults(dummy, market)
    return TradeCenter(ctx), ctx['settings']


@pytest.mark.parametrize('market,amount,symbol', [
    ('us_stock', 200.0, 'AAPL'),          # 1 股 ~200 USD：零佣金 → 0（对齐 adapter 前 万 3 = 0.06）
    ('hk_stock', 4000.0, '00001.HK'),     # 千一 = 4 HKD（< 旧最低 5；对齐 adapter 前 万 3 按 16000 HKD 计 4.8）
])
def test_small_order_no_longer_hits_five_unit_minimum(market, amount, symbol):
    """F10 主断言：us/hk 小额订单佣金=费率×金额，不再被 5 元最低佣金兜底。"""
    from finhack.trader.backtest.models.enums import Side
    tc, settings = _tc_after_market_defaults(market)
    assert settings['min_commission'] == 0.0
    commission = tc._calculate_commission(amount, Side.BUY, symbol)
    assert commission == pytest.approx(amount * settings['open_commission'])
    assert commission < 5.0


def test_us_one_share_buy_commission_below_ten_cents():
    """审计实证场景：us 买 1 股 200 USD，佣金 < 0.1 USD（修前恒 5.0）。"""
    from finhack.trader.backtest.models.enums import Side
    tc, _ = _tc_after_market_defaults('us_stock')
    assert tc._calculate_commission(200.0, Side.BUY, 'AAPL') < 0.1


@pytest.mark.parametrize('market,amount,symbol,expected', [
    ('us_stock', 200.0, 'AAPL', 0.0),          # 零佣金：1 股 200 USD → 0（对齐前万 3 = 0.06）
    ('hk_stock', 16000.0, '00001.HK', 16.0),   # 千一：100 股长和 16000 HKD → 16 HKD（对齐前万 3 = 4.8）
])
def test_us_hk_commission_amount_follows_adapter_rate(market, amount, symbol, expected):
    """对赌（数值侧）：走真实注入链的佣金金额恰为 adapter 费率×金额；CLI 显式费率仍最高优先。"""
    from finhack.trader.backtest.models.enums import Side
    tc, settings = _tc_after_market_defaults(market)
    assert tc._calculate_commission(amount, Side.BUY, symbol) == pytest.approx(expected)
    assert tc._calculate_commission(amount, Side.SELL, symbol) == pytest.approx(expected)
    tc2, s2 = _tc_after_market_defaults(market, cli={'open_commission': 0.0003})
    assert s2['open_commission'] == 0.0003
    assert tc2._calculate_commission(amount, Side.BUY, symbol) == pytest.approx(amount * 0.0003)


def test_cn_family_keeps_broker_minimum_commission():
    """cn 系不受 F10 影响：小额仍按 5 元最低佣金，大额按费率。"""
    from finhack.trader.backtest.models.enums import Side
    tc, settings = _tc_after_market_defaults('cn_future')
    assert settings['min_commission'] == 5.0
    assert tc._calculate_commission(1000.0, Side.BUY, 'ZN2611.SHF') == 5.0
    assert tc._calculate_commission(100000.0, Side.BUY, 'ZN2611.SHF') == pytest.approx(10.0)


def test_cli_min_commission_overrides_market_default():
    """券商实有最低佣金：CLI 显式传参仍最高优先（_apply_market_defaults 优先级链）。"""
    from finhack.trader.backtest.models.enums import Side
    tc, settings = _tc_after_market_defaults('us_stock', cli={'min_commission': 5.0})
    assert settings['min_commission'] == 5.0
    assert tc._calculate_commission(200.0, Side.BUY, 'AAPL') == 5.0


# ---------------------------------------------------------------------------
# F10c（2026-12-19）：印花税与监管费同样以 adapter 规则表为单一真源
#   规则表本身没写的费种先登记、不自造；这里只锁「规则表有 → MARKET_CONFIG 同值 → 引擎扣得对」
# ---------------------------------------------------------------------------

_REGULATORY_KEYS = {
    'hk_stock': ['trading_fee_rate', 'trading_levy_rate', 'clearing_fee_rate', 'clearing_fee_max'],
    'us_stock': ['sec_fee', 'trading_activity_fee'],
}
_ADAPTER_CALCULATORS = {
    'hk_stock': ('finhack.trader.backtest.markets.hk_stock.hk_calculator', 'HKStockCommissionCalculator', '00001.HK'),
    'us_stock': ('finhack.trader.backtest.markets.us_stock.us_calculator', 'USCommissionCalculator', 'AAPL'),
}


def _adapter_primary_rule(market):
    """adapter 规则表主产品（首项）的完整费率规则。"""
    from finhack.trader.backtest.markets import MARKET_ADAPTERS
    commission = MARKET_ADAPTERS[market]()._get_default_config()['trading_rules']['commission']
    return next(iter(commission.values()))


def _engine_total_fee(market, amount, side):
    """走真实注入链的引擎单边总费用（佣金 + 税费）。"""
    tc, settings = _tc_after_market_defaults(market)
    symbol = _ADAPTER_CALCULATORS[market][2]
    return tc._calculate_commission(amount, side, symbol) + tc._calculate_tax(amount, side)


@pytest.mark.parametrize('market', ['hk_stock', 'us_stock'])
def test_stamp_tax_and_regulatory_fees_follow_adapter_rules(market):
    """对赌：印花税（open/close_tax ↔ stamp_tax_buy/sell）与已登记的监管费逐键等于 adapter 规则表。"""
    from finhack.library.market_context import get_fees
    fees = get_fees(market)
    rule = _adapter_primary_rule(market)
    # 规则表默认段的印花税键名是 open_tax / close_tax（版本表里叫 stamp_tax_buy / stamp_tax_sell）
    buy_tax = rule.get('open_tax', rule.get('stamp_tax_buy'))
    sell_tax = rule.get('close_tax', rule.get('stamp_tax_sell'))
    assert fees['open_tax'] == buy_tax, f'{market} 买入印花税双源漂移'
    assert fees['close_tax'] == sell_tax, f'{market} 卖出印花税双源漂移: {fees["close_tax"]} vs {sell_tax}'
    for key in _REGULATORY_KEYS[market]:
        assert key in fees, f'{market} 缺费种 {key}（adapter 规则表有）'
        assert fees[key] == rule[key], f'{market} {key} 双源漂移: {fees[key]} vs {rule[key]}'


@pytest.mark.parametrize('market', ['hk_stock', 'us_stock'])
@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('amount', [100.0, 200.0, 763.0, 5000.0, 60000.0, 1000000.0])
def test_engine_total_fee_equals_adapter_calculator(market, side, amount):
    """对赌（数值侧）：引擎「佣金 + 税费」== adapter 自带计算器的 total_fee。
    金额覆盖 us 监管费的下限夹逼（<763 触 0.01）、常规区间、上限夹逼（≥50,000 触 5.95）。"""
    import importlib
    from finhack.trader.backtest.models.enums import Side
    mod_name, cls_name, symbol = _ADAPTER_CALCULATORS[market]
    calc = getattr(importlib.import_module(mod_name), cls_name)
    expected = calc.calculate_commission(symbol, 1.0, amount, side, None)['total_fee']
    engine_side = Side.BUY if side == 'buy' else Side.SELL
    got = _engine_total_fee(market, amount, engine_side)
    assert got == pytest.approx(expected, rel=1e-12, abs=1e-9), f'{market} {side} {amount}: 引擎 {got} vs adapter {expected}'


def test_hk_clearing_fee_capped_like_adapter():
    """hk 交收费封顶 200 HKD：1 亿港元成交额时引擎与 adapter 计算器同为封顶值。"""
    import importlib
    from finhack.trader.backtest.models.enums import Side
    calc = getattr(importlib.import_module(_ADAPTER_CALCULATORS['hk_stock'][0]), 'HKStockCommissionCalculator')
    amount = 100_000_000.0
    assert _engine_total_fee('hk_stock', amount, Side.BUY) == pytest.approx(
        calc.calculate_commission('00001.HK', 1.0, amount, 'buy', None)['total_fee'])
    tc, _ = _tc_after_market_defaults('hk_stock')
    assert tc._calculate_regulatory_fees(amount, Side.BUY) == pytest.approx(
        amount * (0.00005 + 0.000027) + 200.0)


@pytest.mark.parametrize('market', ['cn_stock', 'cn_future', 'cn_fund', 'global_cryptospot'])
def test_markets_without_regulatory_fees_are_unchanged(market):
    """对照：规则表没写这些费种的市场，监管费恒 0，税费与修前逐位相同。"""
    from finhack.trader.backtest.models.enums import Side
    tc, settings = _tc_after_market_defaults(market)
    assert not any(k in settings for k in ('trading_fee_rate', 'trading_levy_rate', 'clearing_fee_rate',
                                           'sec_fee', 'trading_activity_fee'))
    assert tc._calculate_regulatory_fees(12345.6, Side.SELL) == 0.0
    assert tc._calculate_tax(12345.6, Side.SELL) == 12345.6 * settings['close_tax']


# ---------------------------------------------------------------------------
# 港股印花税：规则表是唯一真源（2026-12-20 用户裁决：v2000 基线回改 0.0013，
#   引擎 versioned 模式只读规则表，去掉引擎里的第二份时间表）。此前基线写 0.001、
#   与 2021-08-01 之前真实税率 0.0013 不一致，曾以 strict xfail 登记（60f455d）。
# ---------------------------------------------------------------------------

def _hk_engine_versioned_stamp_rate(d):
    """引擎 versioned 模式下、日期 d 的港股卖出印花税率（扣掉监管费后的税费 / 成交额）。"""
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    from finhack.trader.backtest.models.enums import Side
    ctx = _make_context('hk_stock', '1d', 100000)
    ctx['settings']['rule_mode'] = 'versioned'
    tc = TradeCenter(ctx)
    tc.context['current_dt'] = datetime(d.year, d.month, d.day, 10, 0)
    amount = 1_000_000.0
    return (tc._calculate_tax(amount, Side.SELL) - tc._calculate_regulatory_fees(amount, Side.SELL)) / amount


def _hk_rule_table_stamp_rate(d):
    import importlib
    calc = getattr(importlib.import_module(_ADAPTER_CALCULATORS['hk_stock'][0]), 'HKStockCommissionCalculator')
    return calc.get_commission_info('00005.HK', d)['stamp_tax_sell']


@pytest.mark.parametrize('d, want', [
    (date(2021, 7, 30), 0.0013), (date(2021, 7, 31), 0.0013),     # 下调前：0.13%
    (date(2021, 8, 1), 0.001), (date(2021, 8, 2), 0.001),          # 2021-08-01 起：0.10%
    (date(2024, 2, 1), 0.001),
])
def test_hk_stamp_tax_history_follows_rule_table(d, want):
    """规则表按日期给出历史真实税率：2021-07-31 → 0.0013、2021-08-01 → 0.001（经 adapter 计算器）。

    【A1】修前 v2000 基线写 0.001，2021-08-01 之前算成 0.10%（少收 0.03 个百分点）。
    """
    assert _hk_rule_table_stamp_rate(d) == want


@pytest.mark.parametrize('d, want', [(date(2021, 8, 2), 0.001), (date(2024, 2, 1), 0.001)])
def test_hk_stamp_tax_rule_table_equals_engine_from_2021_08(d, want):
    """对赌：2021-08-01 起，规则表给的港股卖出印花税率 == 引擎 versioned 模式的税率。"""
    assert _hk_rule_table_stamp_rate(d) == want
    assert _hk_engine_versioned_stamp_rate(d) == pytest.approx(want)


@pytest.mark.parametrize('d, rate', [(date(2021, 7, 31), 0.0013), (date(2021, 8, 2), 0.001)])
def test_hk_versioned_stamp_tax_amount_unchanged(d, rate):
    """回归锁：切到只读规则表后，versioned 模式的税额逐位不变（= 成交额×历史税率 + 监管费）。"""
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    from finhack.trader.backtest.models.enums import Side
    from finhack.library.market_context import get_fees, resolve_market_fees, calculate_regulatory_fees
    ctx = _make_context('hk_stock', '1d', 100000)
    ctx['settings']['rule_mode'] = 'versioned'
    ctx['settings'].update(resolve_market_fees('hk_stock'))      # 与真实回测同口径：市场默认费率（含监管费键）注入 settings
    tc = TradeCenter(ctx)
    tc.context['current_dt'] = datetime(d.year, d.month, d.day, 10, 0)
    amount = 123456.0
    reg = calculate_regulatory_fees(amount, False, get_fees('hk_stock'))
    assert tc._calculate_tax(amount, Side.SELL) == pytest.approx(amount * rate + reg)
    assert tc._calculate_tax(amount, Side.BUY) == pytest.approx(calculate_regulatory_fees(amount, True, get_fees('hk_stock')))


def test_hk_versioned_stamp_tax_reads_rule_table_only(monkeypatch):
    """单一真源对赌：把规则表基线改成别的值，引擎 versioned 模式的税率必须跟着变。

    【A2】修前引擎里另有一份硬编码时间表（2021-08-01 前 0.0013），改规则表引擎不跟随。
    """
    import finhack.trader.backtest.markets.hk_stock.hk_trading_rules_versions as hk_rules
    patched = []
    for v in hk_rules.COMMISSION_VERSIONS:
        v2 = dict(v)
        if v['version'] == 'v2000':
            v2['rules'] = {'stock': dict(v['rules']['stock'], stamp_tax_sell=0.002)}
        patched.append(v2)
    monkeypatch.setattr(hk_rules, 'COMMISSION_VERSIONS', patched)
    assert hk_rules.RuleVersion.get_applicable_rule(patched, 'stock', date(2021, 7, 30))['stamp_tax_sell'] == 0.002
    assert _hk_engine_versioned_stamp_rate(date(2021, 7, 30)) == pytest.approx(0.002)
    assert _hk_engine_versioned_stamp_rate(date(2021, 8, 2)) == pytest.approx(0.001)   # 增量段未动


@pytest.mark.parametrize('d', [date(2021, 7, 31), date(2024, 2, 1)])
def test_hk_default_mode_stamp_tax_is_date_invariant(d):
    """对照：默认模式（anachronistic）恒用 settings.close_tax，不随日期变。"""
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    from finhack.trader.backtest.models.enums import Side
    from finhack.library.market_context import get_fees, resolve_market_fees
    ctx = _make_context('hk_stock', '1d', 100000)
    ctx['settings'].update(resolve_market_fees('hk_stock'))
    tc = TradeCenter(ctx)
    tc.context['current_dt'] = datetime(d.year, d.month, d.day, 10, 0)
    amount = 1_000_000.0
    fees = get_fees('hk_stock')
    assert tc._calculate_tax(amount, Side.SELL) == pytest.approx(amount * fees['close_tax'] + tc._calculate_regulatory_fees(amount, Side.SELL))
    assert tc._calculate_tax(amount, Side.SELL) > amount * fees['close_tax']       # 监管费确实计入了
