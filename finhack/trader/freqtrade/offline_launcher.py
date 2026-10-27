#!/usr/bin/env python3
"""freqtrade 离线回测包装器 v2（CLI 子进程隔离 + 运行时 patch，不改源码）。

GPLv3 合规：freqtrade 以依赖方式引用、源码零修改。
离线策略：validate=False + Exchange._load_async_markets 短路为本地
最小 markets 元数据（精度/限额按 BTC/USDT 典型值）——彻底切断
reload_markets 的所有联网路径。
"""
import sys

import freqtrade.resolvers.exchange_resolver as ER
from freqtrade.exchange import Exchange

_orig_load = ER.ExchangeResolver.load_exchange


def _load_offline(config, *, exchange_config=None, validate=True,
                  load_leverage_tiers=False):
    return _orig_load(config, exchange_config=exchange_config,
                      validate=False, load_leverage_tiers=False)


ER.ExchangeResolver.load_exchange = staticmethod(_load_offline)

# 本地最小 markets（BTC/USDT spot 典型精度/限额；base/quote 精度与
# 现货 limit 结构满足回测撮合所需字段）
_MIN_MARKETS = {
    'BTC/USDT': {
        'symbol': 'BTC/USDT', 'id': 'BTCUSDT',
        'base': 'BTC', 'quote': 'USDT', 'spot': True,
        'future': False, 'swap': False, 'margin': False,
        'active': True, 'type': 'spot',
        'precision': {'amount': 1e-06, 'price': 0.01},
        'limits': {
            'amount': {'min': 1e-08, 'max': 1e9},
            'price': {'min': 0.01, 'max': 1000000.0},
            'cost': {'min': 0.0, 'max': None},
        },
        'info': {},
    },
}


def _markets_offline(self, reload=False):
    self._api.set_markets(list(_MIN_MARKETS.values()))
    self._markets = self._api.markets


def _reload_offline(self, force=False, *, load_leverage_tiers=True):
    """覆盖 Exchange.reload_markets：本地 markets 注入，零联网。"""
    self._markets_offline_call = True
    _markets_offline(self)


Exchange._load_async_markets = _markets_offline
Exchange.reload_markets = _reload_offline

from freqtrade.main import main  # noqa: E402

if __name__ == '__main__':
    sys.argv[0] = 'freqtrade'
    main()
