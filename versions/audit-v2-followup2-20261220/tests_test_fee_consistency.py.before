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
