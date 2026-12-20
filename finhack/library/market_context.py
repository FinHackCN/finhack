#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
finhack 市场配置单一来源（唯一 source of truth）。

吸收并替代了原本散落三处的市场配置：
  - library/data.py:MarketConfig（freq_support / adj / continuous）
  - trader/backtest/backtest_trader.py:MARKET_DEFAULTS（currency / account_type / fees）
  - 原 market_context（calendar / benchmark / industry / tz）
+ 新增衍生品/交易规则字段（is_derivatives / margin_ratio / t_plus / funding / ...）+ adapter 类名。

**目标**：新加市场 = 在 MARKET_CONFIG 加一行 + 写一个 adapter 类，零改引擎/数据/分析代码。
所有市场属性只读这里；freq 感知只经 factorManager.loadFactorsAuto。

account_type 用字符串（'CASH'/'FUTURES'/'CRYPTO'），backtest 层用 AccountTypeEnum(account_type) 转换。
adapter 字段是 trader/backtest/markets/ 下 adapter 类名（由 MARKET_ADAPTERS 反查）。
"""
from typing import Dict, List, Optional

from finhack.library.user_error import UserFacingError


def _fees(open_tax=0.0, close_tax=0.0, open_commission=0.0003, close_commission=0.0003,
          min_commission=5.0, slip_value=0.001, **regulatory):
    """基础费率字典；regulatory 为 adapter 规则表里印花税/佣金之外的费种，只在传入时写入——
    未配置的市场费率字典与历史逐键相同（hk：trading_fee_rate / trading_levy_rate /
    clearing_fee_rate / clearing_fee_max；us：sec_fee / trading_activity_fee）。"""
    unknown = set(regulatory) - _REGULATORY_FEE_KEYS
    if unknown:
        raise ValueError(f'未登记的费种键: {sorted(unknown)}（规则表没有的费种不自造）')
    fees = {'open_tax': open_tax, 'close_tax': close_tax,
            'open_commission': open_commission, 'close_commission': close_commission,
            'min_commission': min_commission, 'slip_value': slip_value}
    fees.update(regulatory)
    return fees


# adapter 规则表里印花税/佣金之外、已登记带入的费种（口径见 TradeCenter._calculate_regulatory_fees）
_REGULATORY_FEE_KEYS = {'trading_fee_rate', 'trading_levy_rate', 'clearing_fee_rate', 'clearing_fee_max',
                        'sec_fee', 'trading_activity_fee'}


MARKET_CONFIG: Dict[str, dict] = {
    # —— 中国 A 股 ——
    'cn_stock': {
        'tz': 'Asia/Shanghai', 'currency': 'CNY', 'account_type': 'CASH',
        'calendar': 'csv', 'continuous': False, 'adj': True, 'freq_support': ['1d', '1m'],
        'fees': _fees(close_tax=0.001, open_commission=0.0003, close_commission=0.0003, min_commission=5.0, slip_value=0.001),
        't_plus': 1, 'lot_size': 100,
        'is_derivatives': False, 'margin_ratio': 1.0, 'has_funding_rate': False, 'funding': None,
        'has_delivery': False, 'tick_size_source': 'none',
        'daily_close_time': '15:00',
        'benchmark': '000300.SH', 'industry': 'astock', 'adapter': 'CnStockMarketAdapter',
    },
    # —— 中国基金/ETF ——
    'cn_fund': {
        'tz': 'Asia/Shanghai', 'currency': 'CNY', 'account_type': 'CASH',
        'calendar': 'csv', 'continuous': False, 'adj': True, 'freq_support': ['1d', '1m'],
        'fees': _fees(close_tax=0.0, min_commission=5.0, slip_value=0.001),
        't_plus': 1, 'lot_size': 100,
        'is_derivatives': False, 'margin_ratio': 1.0, 'has_funding_rate': False, 'funding': None,
        'has_delivery': False, 'tick_size_source': 'none',
        'daily_close_time': '15:00',
        'benchmark': 'skip', 'industry': 'skip', 'adapter': 'CnFundMarketAdapter',
    },
    # —— 中国指数（沿用 cn_stock 规则）——
    'cn_index': {
        'tz': 'Asia/Shanghai', 'currency': 'CNY', 'account_type': 'CASH',
        'calendar': 'csv', 'continuous': False, 'adj': False, 'freq_support': ['1d', '1m'],
        'fees': _fees(),
        't_plus': 1, 'lot_size': 1,
        'is_derivatives': False, 'margin_ratio': 1.0, 'has_funding_rate': False, 'funding': None,
        'has_delivery': False, 'tick_size_source': 'none',
        'daily_close_time': '15:00',
        'benchmark': 'skip', 'industry': 'skip', 'adapter': 'CnStockMarketAdapter',
    },
    # —— 中国可转债（沿用 cn_stock 规则）——
    'cn_cb': {
        'tz': 'Asia/Shanghai', 'currency': 'CNY', 'account_type': 'CASH',
        'calendar': 'csv', 'continuous': False, 'adj': False, 'freq_support': ['1d', '1m'],
        'fees': _fees(close_tax=0.0, min_commission=5.0, slip_value=0.001),
        't_plus': 0, 'lot_size': 10,
        'is_derivatives': False, 'margin_ratio': 1.0, 'has_funding_rate': False, 'funding': None,
        'has_delivery': False, 'tick_size_source': 'none',
        'daily_close_time': '15:00',
        'benchmark': 'skip', 'industry': 'skip', 'adapter': 'CnStockMarketAdapter',
    },
    # —— 中国期货 ——
    'cn_future': {
        'tz': 'Asia/Shanghai', 'currency': 'CNY', 'account_type': 'FUTURES',
        'calendar': 'csv', 'continuous': False, 'adj': False, 'freq_support': ['1d', '1m'],
        'fees': _fees(open_commission=0.0001, close_commission=0.0001, min_commission=5.0, slip_value=0.0005),
        't_plus': 0, 'lot_size': 1,
        'is_derivatives': True, 'margin_ratio': 0.12, 'has_funding_rate': False, 'funding': None,
        'has_delivery': True, 'tick_size_source': 'cn_future',
        'daily_close_time': '15:00',
        'benchmark': 'skip', 'industry': 'skip', 'adapter': 'CnFutureMarketAdapter',
    },
    # —— 港股 ——
    'hk_stock': {
        'tz': 'Asia/Hong_Kong', 'currency': 'HKD', 'account_type': 'CASH',
        'calendar': 'csv', 'continuous': False, 'adj': False, 'freq_support': ['1d'],
        # 【F10 2026-12-12】min_commission 5.0→0.0：与 adapter 规则表对齐（hk_trading_
        # rules_versions「无最低佣金（券商可能设置）」）。本表经 backtest_trader.
        # _apply_market_defaults 注入 settings，是撮合扣费（TradeCenter._calculate_
        # commission）的唯一实际来源——adapter 规则表的 0.0 从未进扣费路径，原 5.0 使
        # 小额回测每笔被收 5 HKD 最低佣金。券商实有最低佣金时 CLI min_commission=
        # 显式覆盖（优先级最高）。一致性由 tests/test_fee_consistency.py 锁定。
        # 【F10b 2026-12-19】open/close_commission 万 3 → 千一：同样与 adapter 规则表对齐
        # （HKStockMarketAdapter 默认 stock 0.001 / hk_trading_rules_versions「0.1%（千分之一）」）。
        # 原万 3 是 A 股口径的占位值，港股回测每边少收 2/3 佣金。CLI 显式费率仍最高优先；
        # 对赌测试 tests/test_fee_consistency.py::test_commission_rates_consistent_with_adapter_rules
        # 遍历全市场锁两源一致。
        # 【F10c 2026-12-19】印花税与交易费/征费/交收费同样以 adapter 规则表为单一真源：
        # stamp_tax_sell 0.001（原 0.0013 是 2021-08-01 之前的旧税率）、stock 双边
        # 0.00005 / 0.000027 / 0.00002（交收费封顶 200 HKD）。口径同 HKStockCommissionCalculator。
        'fees': _fees(close_tax=0.001, open_commission=0.001, close_commission=0.001,
                      min_commission=0.0, slip_value=0.001,
                      trading_fee_rate=0.00005, trading_levy_rate=0.000027,
                      clearing_fee_rate=0.00002, clearing_fee_max=200.0),
        't_plus': 0, 'lot_size': 100,
        'is_derivatives': False, 'margin_ratio': 1.0, 'has_funding_rate': False, 'funding': None,
        'has_delivery': False, 'tick_size_source': 'none',
        'daily_close_time': '16:00',
        # 【B125 2026-12-15】港股 / 美股默认写 HSI / SPX 只是「名义基准」：框架目前没有港股 / 美股指数的采集器
        # （也没有 hk_index / us_index 行情目录），回测会提示「无法获取基准数据」并跳过基准 / 跟踪误差 / 信息比率。
        # 加密市场的默认基准写成可取行情的代码 BTCUSDT（现货 / 永续库里常见的交易对），采了行情就能算。
        'benchmark': 'HSI', 'industry': 'skip', 'adapter': 'HKStockMarketAdapter',
    },
    # —— 美股 ——
    'us_stock': {
        'tz': 'America/New_York', 'currency': 'USD', 'account_type': 'CASH',
        'calendar': 'csv', 'continuous': False, 'adj': False, 'freq_support': ['1d'],
        # 【F10 2026-12-12】min_commission 5.0→0.0：与 adapter 规则表对齐（us_trading_
        # rules_versions 零佣金时代 min_commission=0.0）。原 5.0 使 us 回测买 1 股 AAPL
        # 单边被收 5 USD（万 3 应 0.06，高估 ~80 倍；F10 探针净盈亏 -5.72 实证）。
        # 券商实有最低佣金时 CLI min_commission= 显式覆盖。
        # 【F10b 2026-12-19】open/close_commission 万 3 → 0：与 adapter 规则表对齐
        # （USStockMarketAdapter 默认 stock/etf 0.0 / us_trading_rules_versions「零佣金」）。
        # 原万 3 使零佣金时代的 us 回测凭空多付佣金。
        # 【F10c 2026-12-19】监管费同样对齐 adapter 规则表（仅卖出）：sec_fee / trading_activity_fee，
        # 上下限同 USCommissionCalculator.calculate_commission（规则表未单列，登记在该方法）。
        'fees': _fees(close_tax=0.0, open_commission=0.0, close_commission=0.0,
                      min_commission=0.0, slip_value=0.001,
                      sec_fee=0.0000131, trading_activity_fee=0.000119),
        't_plus': 0, 'lot_size': 1,
        'is_derivatives': False, 'margin_ratio': 1.0, 'has_funding_rate': False, 'funding': None,
        'has_delivery': False, 'tick_size_source': 'none',
        'daily_close_time': '16:00',
        'benchmark': 'SPX', 'industry': 'skip', 'adapter': 'USStockMarketAdapter',
    },
    # —— 加密现货 ——
    'global_cryptospot': {
        'tz': 'UTC', 'currency': 'USD', 'account_type': 'CRYPTO',
        'calendar': '7x24', 'continuous': True, 'adj': False, 'freq_support': ['1d', '1m'],
        'fees': _fees(open_commission=0.001, close_commission=0.001, min_commission=0.0, slip_value=0.0005),
        't_plus': 0, 'lot_size': 1,
        'is_derivatives': False, 'margin_ratio': 1.0, 'has_funding_rate': False, 'funding': None,
        'has_delivery': False, 'tick_size_source': 'none',
        'daily_close_time': '23:59:59',
        'benchmark': 'BTCUSDT', 'industry': 'skip', 'adapter': 'GlobalCryptoSpotMarketAdapter',
    },
    # —— 加密永续合约 ——
    'global_cryptoswap': {
        'tz': 'UTC', 'currency': 'USD', 'account_type': 'CRYPTO',
        'calendar': '7x24', 'continuous': True, 'adj': False, 'freq_support': ['1d', '1m'],
        'fees': _fees(open_commission=0.0004, close_commission=0.0004, min_commission=0.0, slip_value=0.0005),
        't_plus': 0, 'lot_size': 1,
        'is_derivatives': True, 'margin_ratio': 0.10, 'has_funding_rate': True,
        'funding': {'mode': 'fixed', 'rate': 0.0001, 'interval_hours': 8},
        'has_delivery': False, 'tick_size_source': 'none',
        'daily_close_time': '23:59:59',
        'benchmark': 'BTCUSDT', 'industry': 'skip', 'adapter': 'GlobalCryptoSwapMarketAdapter',
    },
}

# 安全默认（未知市场）
_DEFAULT = {
    'tz': 'UTC', 'currency': 'USD', 'account_type': 'CASH',
    'calendar': 'csv', 'continuous': False, 'adj': False, 'freq_support': ['1d'],
    'fees': _fees(), 't_plus': 0, 'lot_size': 1,
    'is_derivatives': False, 'margin_ratio': 1.0, 'has_funding_rate': False, 'funding': None,
    'has_delivery': False, 'tick_size_source': 'none',
    'daily_close_time': '15:00',
    'benchmark': 'skip', 'industry': 'skip', 'adapter': None,
}


def get_market_config(market: str) -> dict:
    """返回指定市场的完整配置；未知市场返回安全默认。

    【M7-06 全面测试 2026-12-20】返回值与全局表彻底独立：fees / funding 子字典一并拷贝——
    此前是浅拷贝，调用方改返回值的 cfg['fees'][...] 会直接污染 MARKET_CONFIG（单一来源被改写）。
    """
    cfg = MARKET_CONFIG.get(market, _DEFAULT)
    out = dict(cfg)
    if isinstance(out.get('fees'), dict):
        out['fees'] = dict(out['fees'])
    if isinstance(out.get('funding'), dict):
        out['funding'] = dict(out['funding'])
    return out


def list_markets() -> List[str]:
    """枚举所有已配置市场。"""
    return list(MARKET_CONFIG.keys())


def is_freq_supported(market: str, freq: str) -> bool:
    return freq in get_market_config(market).get('freq_support', [])


def is_continuous(market: str) -> bool:
    return bool(get_market_config(market).get('continuous', False))


def supports_adj(market: str) -> bool:
    return bool(get_market_config(market).get('adj', False))


def get_fees(market: str) -> dict:
    """返回费率字典（open_tax/close_tax/open_commission/close_commission/min_commission/slip_value [+ 监管费键]）。"""
    return dict(get_market_config(market).get('fees', _fees()))


def resolve_market_fees(market, cmdline_args=None, conf_values=None) -> dict:
    """某市场「应写入 settings 的费率键」——内置引擎与外部宿主共用的同一条优先级链（费率同源）。

    优先级：CLI 显式传参（cmdline_args，slip_value 的 CLI 键名是 slip）> cn 系现货的 conf 默认
    （conf_values，向后兼容 A 股项目的 conf 费率习惯）> 市场默认（MARKET_CONFIG.fees）。
    只返回 cfg['fees'] 里存在的键：没被 CLI / conf 接管的键才出现，调用方 update 进自己的费率字典即可。
    【F13 2026-12-20】此前只有 BacktestTrader._apply_market_defaults 有这条链，backtrader / zipline 宿主
    只读 args、拿不到就落 A 股默认（万 3 / 最低 5 / 印花 0.1%）——us/hk 下与内置引擎不同源。
    """
    fees = get_market_config(market).get('fees', {})
    cmdline_args = cmdline_args or {}
    cn_family = str(market).startswith('cn_') and market != 'cn_future'
    out = {}
    for fee_key, value in fees.items():
        cli_key = 'slip' if fee_key == 'slip_value' else fee_key
        if cli_key in cmdline_args and cmdline_args.get(cli_key) is not None:
            continue                                  # CLI 显式传参最优先，不被覆盖
        if cn_family and conf_values and cli_key in conf_values and conf_values.get(cli_key) is not None:
            continue                                  # cn 系市场保留 conf 默认（向后兼容）
        out[fee_key] = value
    return out


# 监管费上下限：USCommissionCalculator.calculate_commission 里的实现常量（规则表未单列，登记在此）
SEC_FEE_MIN, SEC_FEE_MAX = 0.01, 5.9565
TAF_MIN, TAF_MAX = 0.0001, 5.95


def _fee_number(value, what: str) -> float:
    """费率 / 封顶 / 成交额统一转 float。

    conf 与命令行原样进来的数字是字符串（'0.001'）——以前直接拿去做乘法：float 金额时 TypeError，
    int 金额时更隐蔽（先做字符串重复再 float += str）。数字字符串按数字算；其余一律 UserFacingError。
    【全面测试第二轮 D2】
    """
    if isinstance(value, bool) or value is None:
        raise UserFacingError(f"{what}={value!r} 不是数字：请写成数字（如 0.001）")
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise UserFacingError(f"{what}={value!r} 不是数字：请写成数字（如 0.001）") from None
    if number != number or number in (float("inf"), float("-inf")):
        raise UserFacingError(f"{what}={value!r} 不是有限数字（NaN / inf）：请检查配置与成交额")
    return number


def calculate_regulatory_fees(amount, is_buy: bool, settings) -> float:
    """adapter 规则表里佣金/印花税之外的费种——内置引擎与外部宿主共用的唯一实现。

    hk（双边）：交易费 + 交易征费 + 交收费（交收费封顶 clearing_fee_max）
        —— HKStockCommissionCalculator.calculate_commission
    us（仅卖出）：SEC 费（夹在 [0.01, 5.9565]）+ 交易活动费（夹在 [0.0001, 5.95]）
        —— USCommissionCalculator.calculate_commission
    费率来自 settings（MARKET_CONFIG 经 resolve_market_fees 注入）；未配置（缺键 / 0）的市场为 0，
    与历史结果逐位一致。规则表没写的费种不在此自造。
    费率可以是数字或数字字符串；不是数字、成交额不是有限数字 → UserFacingError（【全面测试第二轮 D2】）。
    """
    settings = settings or {}
    amount = _fee_number(amount, "成交额 amount")
    fees = 0.0
    for key in ("trading_fee_rate", "trading_levy_rate"):
        rate = settings.get(key, 0.0)
        if rate:
            fees += amount * _fee_number(rate, f"费率 {key}")
    rate = settings.get("clearing_fee_rate", 0.0)
    if rate:
        cap = settings.get("clearing_fee_max", None)
        clearing = amount * _fee_number(rate, "费率 clearing_fee_rate")
        fees += clearing if cap is None else min(clearing, _fee_number(cap, "clearing_fee_max"))
    if not is_buy:
        rate = settings.get("sec_fee", 0.0)
        if rate:
            fees += max(min(amount * _fee_number(rate, "费率 sec_fee"), SEC_FEE_MAX), SEC_FEE_MIN)
        rate = settings.get("trading_activity_fee", 0.0)
        if rate:
            fees += max(min(amount * _fee_number(rate, "费率 trading_activity_fee"), TAF_MAX), TAF_MIN)
    return fees


def split_trade_fee(amount: float, is_buy: bool, fees: dict) -> tuple:
    """按费率表拆一笔现货成交的费用：(佣金, 税费)——与内置引擎 TradeCenter 同口径的纯函数。

    佣金 = max(成交额 × (买入 open_commission | 卖出 close_commission), 最低佣金)
        ——同 TradeCenter._calculate_commission（不拆平今/平昨）；
    税费 = 成交额 × (买入 open_tax | 卖出 close_tax) + 监管费（calculate_regulatory_fees）
        ——同 TradeCenter._calculate_tax 的默认（anachronistic）模式；versioned 模式按日期的历史
        印花税只在内置引擎里生效，宿主对账时算已知差异。
    【2026-12-20 用户裁决「六个宿主费率同源」】供 rqalpha / veighna / nautilus 宿主逐笔算费
    （backtrader / zipline 各自的 commission model 已直接调同一组纯函数）。只用标准库。
    """
    get = (fees or {}).get
    rate = get('open_commission' if is_buy else 'close_commission', 0.0003) or 0.0
    commission = max(amount * rate, get('min_commission', 5.0) or 0.0)
    tax_rate = get('open_tax' if is_buy else 'close_tax', 0.0) or 0.0
    return commission, amount * tax_rate + calculate_regulatory_fees(amount, is_buy, fees)


def calculate_trade_fee(amount: float, is_buy: bool, fees: dict) -> float:
    """一笔现货成交的总费用 = 佣金 + 税费（见 split_trade_fee）。"""
    return sum(split_trade_fee(amount, is_buy, fees))


def get_currency(market: str) -> str:
    return get_market_config(market).get('currency', 'USD')


def get_account_type(market: str) -> str:
    """返回账户类型字符串（'CASH'/'FUTURES'/'CRYPTO'）；backtest 层用 AccountTypeEnum() 转。"""
    return get_market_config(market).get('account_type', 'CASH')


def get_funding_config(market: str) -> Optional[dict]:
    """资金费率配置；返回独立副本（【R2-05】与 get_market_config 同口径，改返回值不污染全局表）。"""
    cfg = MARKET_CONFIG.get(market, _DEFAULT).get('funding', None)
    return dict(cfg) if isinstance(cfg, dict) else cfg


def benchmark_code(market: str):
    """基准指数代码；'skip' 表示该市场不适用基准。"""
    return get_market_config(market).get('benchmark', 'skip')


def industry_mode(market: str) -> str:
    """行业中性化模式：'astock'=用 AStock 行业数据，'skip'=跳过。"""
    return get_market_config(market).get('industry', 'skip')


def get_adapter_name(market: str) -> Optional[str]:
    """返回该市场 adapter 类名（供 trader/backtest/markets 反查 MARKET_ADAPTERS）。"""
    return get_market_config(market).get('adapter')
