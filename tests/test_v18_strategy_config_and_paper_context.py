# -*- coding: utf-8 -*-
"""v18（2026-12-15）：策略拿到的 config 与 context 在「回测引擎 / 模拟盘」两个宿主下同构。

  B151  策略 config = params='{json}' + 命令行 key=value（后者覆盖前者）。README 承诺「finhack trader run ...
        top_n=10 universe=… 可以直接覆盖 config 里的参数」，修前回测引擎只认 params 的 JSON、unitrader 固定传 {}。
  B150  unitrader 宿主给策略回调的 context 原来只有 {current_dt, g}，get_quotes 返回的表不带 code 索引——
        按 README 写的策略在模拟盘每天 KeyError('settings')、0 委托、退出码 0。现在与 backtest_engine 同构。
"""
import types
from datetime import datetime

import pandas as pd


class TestB151StrategyConfig:
    def _args(self, params=None, cli=None):
        return types.SimpleNamespace(params=params, _cmdline_args=cli, model_id='m1', top_n='10')

    def test_cmdline_overrides_params_json(self):
        from finhack.trader.vendor_common.base import strategy_config_from_args
        cfg = strategy_config_from_args(self._args(params='{"top_n": 5, "hold_days": 3}', cli={'top_n': '10', 'universe': '600036.SH,000001.SZ'}))
        assert cfg == {'top_n': '10', 'hold_days': 3, 'universe': '600036.SH,000001.SZ'}   # 修前：只有 JSON 的两个键

    def test_params_json_only_when_no_cmdline(self):
        from finhack.trader.vendor_common.base import strategy_config_from_args
        assert strategy_config_from_args(self._args(params='{"a": 1}', cli={})) == {'a': 1}
        assert strategy_config_from_args(self._args(params=None, cli={})) == {}

    def test_non_dict_params_are_ignored_and_params_key_never_leaks(self):
        from finhack.trader.vendor_common.base import strategy_config_from_args
        assert strategy_config_from_args(self._args(params='[1, 2]', cli={'params': '{"x": 2}', 'k': 'v'})) == {'k': 'v'}


class TestB150UnitraderContext:
    def _host(self):
        from finhack.trader.unitrader.host import UnitraderHost
        h = UnitraderHost.__new__(UnitraderHost)
        h._current_dt = datetime(2025, 12, 1, 14, 50)
        h._g = types.SimpleNamespace()
        h.ctx = types.SimpleNamespace(market='cn_stock', freq='1d', strategy_name='ml_topn', start_time='2025-09-01', end_time='2025-12-31',
                                      strategy_config={'top_n': '3'}, extra={'model_id': 'abc', 'universe': '600036.SH,000001.SZ'})
        pos = {'600036.SH': {'volume': 1000.0, 'available': 1000.0, 'cost_price': 30.0, 'last_price': 32.0, 'symbol': '600036.SH'},
               '000001.SZ': {'volume': 0.0, 'available': 0.0, 'cost_price': 0.0, 'last_price': 0.0, 'symbol': '000001.SZ'}}
        h.channel = types.SimpleNamespace(
            positions=pos,
            get_account=lambda: {'cash': 968000.0, 'available': 968000.0, 'market_value': 32000.0, 'total': 1000000.0},
            get_positions=lambda: [dict(v, symbol=k) for k, v in pos.items() if v['volume'] > 0])
        h._klines = None
        return h

    def test_context_has_settings_account_positions(self):
        ctx = self._host()._fh_context()
        assert ctx['current_dt'] == datetime(2025, 12, 1, 14, 50) and 'g' in ctx
        assert ctx['settings']['market'] == 'cn_stock' and ctx['settings']['model_id'] == 'abc'      # 修前：KeyError('settings')
        assert ctx['settings']['top_n'] == '3' and ctx['settings']['universe'] == '600036.SH,000001.SZ'
        assert ctx['account']['cash_available'] == 968000.0 and ctx['account']['total_assets'] == 1000000.0
        assert set(ctx['positions']) == {'600036.SH'}                                             # 尘埃持仓不列；修前：键不存在
        p = ctx['positions']['600036.SH']
        assert p['volume'] == 1000.0 and p['avg_price'] == 30.0 and p['last_close'] == 32.0

    def test_quotes_are_indexed_by_code(self):
        h = self._host()
        q = h.get_quotes(['600036.SH', '000001.SZ'], fields=['close'])
        assert list(q.index) == ['600036.SH'] and list(q.columns) == ['close']                  # 修前：RangeIndex
        assert q.loc['600036.SH', 'close'] == 32.0
        assert h.get_quotes(['999999.SH']).empty

    def test_context_without_channel_still_works(self):
        h = self._host()
        h.channel = None
        ctx = h._fh_context()
        assert ctx['settings']['market'] == 'cn_stock' and 'account' not in ctx

    def test_quotes_without_position_use_the_bar_as_of_current_dt_not_the_future(self):
        """B154：没有持仓的标的原来取整段行情的最后一根（回测结束日的价格）——未来函数，按它算的买量当日撮合「资金不足」。"""
        h = self._host()
        h._current_dt = datetime(2025, 12, 10, 9, 35)
        days = pd.to_datetime(['2025-12-08 09:30', '2025-12-09 09:30', '2025-12-10 09:30', '2025-12-11 09:30', '2025-12-31 09:30'])
        kl = pd.DataFrame({'close': [10.0, 11.0, 12.0, 13.0, 99.0]},
                          index=pd.MultiIndex.from_product([days, ['601999.SH']], names=['time', 'code']))
        h._klines = kl
        h.channel = types.SimpleNamespace(positions={}, get_account=lambda: {}, get_positions=lambda: [])
        q = h.get_quotes(['601999.SH'], fields=['close'])
        assert q.loc['601999.SH', 'close'] == 12.0                        # 修前：99.0（12-31 的收盘价）
        q2 = h.get_quotes(['601999.SH'], time=datetime(2025, 12, 9, 14, 50), fields=['close'])
        assert q2.loc['601999.SH', 'close'] == 11.0
