# -*- coding: utf-8 -*-
"""r14 批次 C（2026-12-14）：回测侧的四处小修——修前红、修后绿。

  B20  TradeCenter：资金不足是预期内拒单（ERROR → WARNING），同 bar 同（标的, 方向）只打一次、其余计数
  B26  DataCenter：月末非交易日让「缓存自愈」每个回测日重载一次——按 cache_key 记 (tmax, query_end)，重载后没变就不再重载
  B18  get_data_interface：单例按项目路径分键（原来第二个项目拿到的还是第一个项目的实例），shutdown 关全部
  B93  默认基准统一到 MARKET_CONFIG：模板 args.conf 不再写死 000001.SH；基准行情缺失时明确提示
"""
import logging
from datetime import datetime

import pandas as pd
import pytest
from loguru import logger

from conftest import make_daily_bars

A, B = '000001.SZ', '600036.SH'


@pytest.fixture
def log_sink():
    records = []
    hid = logger.add(lambda msg: records.append((msg.record['level'].name, msg.record['message'])), level='DEBUG')
    yield records
    logger.remove(hid)


# ---------------------------------------------------------------- B20
class TestB20:
    def _tc(self, cash=1.0):
        from conftest import _make_context
        from finhack.trader.backtest.engine.backtest_engine import TradeCenter
        return TradeCenter(_make_context('cn_stock', '1d', cash))

    def _order(self, tc, symbol, side='BUY', oid='o'):
        from finhack.trader.backtest.models.enums import OrderStatus, OrderType, Side
        from finhack.trader.backtest.models.order import Order
        o = Order(account_id='test_account', symbol=symbol, side=Side(side), order_type=OrderType.MARKET,
                  volume=100, order_id=oid, status=OrderStatus.NEW)
        tc.orders[oid] = o
        tc.active_orders[oid] = o
        return o

    def test_insufficient_cash_is_warning_not_error_and_deduplicated(self, log_sink):
        from finhack.trader.backtest.models.enums import OrderStatus
        tc = self._tc(cash=10.0)
        o1 = self._order(tc, A, oid='o1')
        o2 = self._order(tc, A, oid='o2')              # 同 bar 同（标的, 方向）第二单
        o3 = self._order(tc, B, oid='o3')              # 同 bar 另一只
        tc.try_match_orders_sync({A: {'close': 10.0, 'volume': 1000}, B: {'close': 10.0, 'volume': 1000}})
        assert all(o.status == OrderStatus.REJECTED for o in (o1, o2, o3))
        msgs = [m for lv, m in log_sink if '资金不足' in m]
        warns = [m for lv, m in log_sink if lv == 'WARNING' and '资金不足' in m]
        errors = [m for lv, m in log_sink if lv == 'ERROR' and '资金不足' in m]
        assert not errors, errors                                    # 修前：每单一条 ERROR
        assert len(warns) == 2 and len(msgs) == 2, msgs               # A 一次、B 一次；A 的第二单只计数
        assert tc._insufficient_log['repeat'] == 1

    def test_next_bar_summarises_repeats(self, log_sink):
        tc = self._tc(cash=10.0)
        tc._log_insufficient_cash('2024-01-02', type('O', (), {'symbol': A, 'side': 'BUY'})(), '资金不足，成交被拒绝: 1')
        tc._log_insufficient_cash('2024-01-02', type('O', (), {'symbol': A, 'side': 'BUY'})(), '资金不足，成交被拒绝: 2')
        tc._log_insufficient_cash('2024-01-03', type('O', (), {'symbol': A, 'side': 'BUY'})(), '资金不足，成交被拒绝: 3')
        infos = [m for lv, m in log_sink if lv == 'INFO' and '另有 1 次同类拒单' in m and '2024-01-02' in m]
        assert len(infos) == 1
        assert tc._insufficient_log['bar'] == '2024-01-03' and tc._insufficient_log['repeat'] == 0


# ---------------------------------------------------------------- B26
class TestB26:
    def test_month_end_non_trading_days_do_not_reload_every_bar(self, dc_factory, caplog):
        """12-30 / 12-31 是非交易日：月末窗口的 query_end 永远比 tmax（12-29）晚。修前每个回测日都「自愈」重载一次。"""
        bars = make_daily_bars({
            A: [('2023-12-27', 1.0), ('2023-12-28', 1.0), ('2023-12-29', 1.0)],
            B: [('2023-12-27', 2.0), ('2023-12-28', 2.0), ('2023-12-29', 2.0)],
        })
        dc, fake = dc_factory(bars, current_dt=datetime(2024, 1, 2, 9, 0))
        caplog.set_level(logging.INFO, logger='finhack.trader.backtest.core.data_center')   # DataCenter 用标准 logging
        for day in (2, 3, 4, 5, 8, 9):                   # 六个回测日的盘前查询，窗口都是 2023-12 整月
            dc.context['current_dt'] = datetime(2024, 1, day, 9, 0)
            df = dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')
            assert not df.empty and str(df.index.get_level_values('time').max())[:10] == '2023-12-29'
        heals = [r.message for r in caplog.records if '[缓存自愈]' in r.message]
        # 修前：1 月 3 日起每个回测日各一次（6 天里 5 次）；修后：第一次自愈后 (tmax, query_end) 没变 → 已核实，不再重载
        assert len(heals) == 1, heals
        assert len(fake.calls) == 2, fake.calls         # 建缓存 1 次 + 自愈重载 1 次（修前 6 次）

    def test_reload_still_happens_when_new_data_arrives(self, dc_factory, caplog):
        """重载真的带来了新数据（tmax 变了）：下一次仍允许再触发，不会被「已核实」误挡。"""
        bars = make_daily_bars({
            A: [('2023-12-27', 1.0), ('2023-12-28', 1.0), ('2023-12-29', 1.0)],
            B: [('2023-12-27', 2.0), ('2023-12-28', 2.0), ('2023-12-29', 2.0)],
        })
        dc, fake = dc_factory(bars, current_dt=datetime(2024, 1, 2, 9, 0))
        caplog.set_level(logging.INFO, logger='finhack.trader.backtest.core.data_center')
        dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')
        dc.context['current_dt'] = datetime(2024, 1, 3, 9, 0)
        dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')   # 自愈 1：tmax 不变
        dc.context['current_dt'] = datetime(2024, 1, 4, 9, 0)
        dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')   # 已核实：不重载
        assert len([r.message for r in caplog.records if '[缓存自愈]' in r.message]) == 1
        # 模拟数据源补了 12-30 的数据：缓存里的 tmax 变了 → 签名变 → 允许再触发
        key = [k for k in dc.kline_cache if k.startswith('cn_stock_1d_2023-12')][0]
        extra = make_daily_bars({A: [('2023-12-30', 1.1)], B: [('2023-12-30', 2.1)]})
        dc.kline_cache[key] = pd.concat([dc.kline_cache[key], extra]).sort_index()
        dc._cache_heal_log.clear()
        dc.context['current_dt'] = datetime(2024, 1, 5, 9, 0)
        dc.get_klines([A, B], freq='1d', start_time='2023-12-01', end_time='2023-12-31')
        assert len([r.message for r in caplog.records if '[缓存自愈]' in r.message]) == 2


# ---------------------------------------------------------------- B18
class TestB18:
    def test_instances_are_keyed_by_project_path(self, monkeypatch, tmp_path):
        import finhack.library.data as data_mod
        made = []

        class FakeDI:
            def __init__(self, project_path, cache_config=None):
                self.project_path = project_path
                self.closed = False
                made.append(self)

            def shutdown(self):
                self.closed = True
        monkeypatch.setattr(data_mod, 'DataInterface', FakeDI)
        monkeypatch.setattr(data_mod, '_data_interfaces', {})
        a1 = data_mod.get_data_interface(str(tmp_path / 'proj_a'))
        a2 = data_mod.get_data_interface(str(tmp_path / 'proj_a'))            # 同一项目：同一实例
        b = data_mod.get_data_interface(str(tmp_path / 'proj_b'))             # 另一个项目：另一个实例
        assert a1 is a2 and b is not a1 and b.project_path.endswith('proj_b')
        assert a1.project_path.endswith('proj_a')                               # 修前：第二个项目拿到的还是第一个项目的实例
        rel = data_mod.get_data_interface(str(tmp_path / 'x' / '..' / 'proj_a'))   # 相对 / 带 .. 的写法也归一到同一实例
        assert rel is a1
        data_mod.shutdown_data_interface()
        assert all(d.closed for d in made) and data_mod._data_interfaces == {}

    def test_none_path_falls_back_to_runtime_base_dir(self, monkeypatch, tmp_path):
        import sys, types
        import finhack.library.data as data_mod

        class FakeDI:
            def __init__(self, project_path, cache_config=None):
                self.project_path = project_path

            def shutdown(self):
                pass
        monkeypatch.setattr(data_mod, 'DataInterface', FakeDI)
        monkeypatch.setattr(data_mod, '_data_interfaces', {})
        rc = sys.modules.get('runtime.constant') or types.ModuleType('runtime.constant')
        monkeypatch.setattr(rc, 'BASE_DIR', str(tmp_path), raising=False)
        sys.modules['runtime.constant'] = rc
        assert data_mod.get_data_interface().project_path == str(tmp_path)


# ---------------------------------------------------------------- B93
class TestB93:
    def _conf(self):
        import os
        from finhack.library.utils import Utils
        p = os.path.join(Utils.get_template_path(), 'data', 'config', 'args.conf')
        return open(p, encoding='utf-8').read()

    def test_template_trader_section_does_not_pin_benchmark(self):
        """模板原来写死 benchmark=000001.SH，覆盖了 MARKET_CONFIG 的 000300.SH（dashboard 的口径）。"""
        import configparser
        text = self._conf()
        cp = configparser.ConfigParser(strict=False, inline_comment_prefixes=('#',))
        cp.read_string(text)
        assert not cp['trader'].get('benchmark'), dict(cp['trader'])
        assert '#benchmark=' in text                                        # 以注释形式保留说明

    def test_cli_default_benchmark_comes_from_market_config(self):
        """backtest_trader 在 args 没给 benchmark 时取 MARKET_CONFIG（cn_stock=000300.SH），与 dashboard 一致。"""
        import inspect
        from finhack.library.market_context import benchmark_code
        from finhack.trader.backtest import backtest_trader as BT
        cls = next(v for k, v in vars(BT).items() if isinstance(v, type) and hasattr(v, 'run'))
        src = inspect.getsource(cls.init_context)
        assert "getattr(self.args, 'benchmark', None) or _bdef" in src      # args 没给才取 MARKET_CONFIG
        assert "get('benchmark', 'skip')" in src
        assert benchmark_code('cn_stock') == '000300.SH'

    def test_qmt_context_default_matches_market_config(self):
        from finhack.library.market_context import benchmark_code
        import os
        from finhack.library.utils import Utils
        p = os.path.join(Utils.get_template_path(), 'trader', 'miniqmt', 'context.py')
        src = open(p, encoding='utf-8').read()
        assert "'benchmark':'000001'" not in src and "_default_benchmark" in src
        assert benchmark_code('cn_stock') == '000300.SH'

    def test_missing_benchmark_warning_explains_consequence(self):
        import inspect
        from finhack.trader.backtest.engine import backtest_engine as BE
        src = inspect.getsource(BE.BacktestEngine._calculate_benchmark_performance)
        assert '跟踪误差' in src and 'factor init' in src
