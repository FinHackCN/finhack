# -*- coding: utf-8 -*-
"""v26（2026-12-17，逐个修外部引擎：backtrader）坐实的 backtrader 宿主缺陷——修前红、修后绿。

净室实测（修前，logs/v26/e2e/backtrader_before*.log）：`finhack trader run --vendor=backtrader strategy=ma_cross …` 退出码 0、
零报错，但 **零成交、收益 0.0%**——比崩溃更隐蔽：
  B189  取数主路径调 DataCenter.get_klines(codes=None) 必抛 TypeError，回退路径拿到 None 也什么都不读；
  B190  命令行 universe= / key=value 到不了策略（策略用空配置建实例，dry-run 探测出的股票池盖掉命令行）；
        get_quotes 返回 (time, code) 多级行情而不是「代码为索引的当日快照」（模板一只都买不进）；
        给策略的 context 没有 account / positions；策略在当根 bar 的时间戳就拿到收盘价；日权益比成交晚一天记；费率写死为零。
契约与 rqalpha 修后相同（tests/test_v25_external_hosts.py）。除「费率换算」一例需要 backtrader 包（没装则跳过）外都不依赖引擎。"""
import os
import types

import pandas as pd
import pytest

from conftest import *  # noqa: F401,F403  （runtime 桩：DataCenter 的 import 链需要）


def _mk_klines(codes, start='2024-01-02', n=3):
    days = pd.bdate_range(start, periods=n)
    rows = []
    for j, code in enumerate(codes):
        for i, d in enumerate(days):
            px = 10.0 * (j + 1) + 0.5 * i
            rows.append((d + pd.Timedelta(hours=9, minutes=30), code, px, px + 0.2, px - 0.2, px, 1000.0 + i))
    return pd.DataFrame(rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume']).set_index(['time', 'code']).sort_index()


def _ctx(tmp_path, **kw):
    from finhack.trader.vendor_common.base import VendorContext
    base = dict(vendor='backtrader', market='cn_stock', freq='1d', start_time='2024-01-02', end_time='2024-01-10',
                strategy_name='ma_cross', cash=1_000_000, account_type='stock', project_path=str(tmp_path))
    base.update(kw)
    return VendorContext(**base)


def _host(tmp_path):
    from finhack.trader.backtrader.host import BacktraderHost
    h = BacktraderHost()
    h.setup(_ctx(tmp_path))
    return h


class _FakeDataCenter:
    log = []

    def __init__(self, project_path, market, freq):
        self.market = market

    def get_klines(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        type(self).log.append((self.market, list(codes) if codes else codes, end_time))
        return _mk_klines(['000001.SZ', '000002.SZ', '600000.SH'])


class _Line:
    """backtrader 的 line 索引：[0] 当根、[-1] 上一根（data 按时间从旧到新）。"""

    def __init__(self, data):
        self.data = list(data)

    def __len__(self):
        return len(self.data)

    def __getitem__(self, i):
        return self.data[i - 1]


class _Feed:
    def __init__(self, closes):
        self.close = _Line(closes)

    def __len__(self):
        return len(self.close)


def _fake_bridge(h, cash=900.0, size=200, price=10.0, closes=(10.5,)):
    """假的 bt.Strategy 桥：宿主通过它查现金 / 持仓；getvalue 故意给一个错的数——修后不应被用到。"""
    state = {'cash': cash, 'size': size}
    feed = _Feed(closes)
    h._bridge = types.SimpleNamespace(
        broker=types.SimpleNamespace(getcash=lambda: state['cash'], getvalue=lambda: -1.0),
        getposition=lambda d: types.SimpleNamespace(size=state['size'], price=price))
    h._data_map = {'000001.SZ': feed}
    return state, feed


@pytest.fixture
def fake_dc(monkeypatch):
    _FakeDataCenter.log = []
    import finhack.trader.backtest.core.data_center as dcm
    monkeypatch.setattr(dcm, 'DataCenter', _FakeDataCenter)
    return _FakeDataCenter


def _fake_stock_list(monkeypatch, codes):
    import finhack.library.data as data_mod
    monkeypatch.setattr(data_mod, 'get_data_interface', lambda *a, **k: types.SimpleNamespace(
        get_stock_list=lambda market=None, use_cache=True: pd.DataFrame({'code': list(codes), 'name': ['x'] * len(codes)})))


# ============================================================ B189：取数
def test_full_market_load_passes_the_stock_list_to_data_center(tmp_path, monkeypatch, fake_dc):
    _fake_stock_list(monkeypatch, ['000001.SZ', '000002.SZ', '600000.SH'])
    h = _host(tmp_path)
    h._ensure_klines(None)
    market, codes, end_time = fake_dc.log[0]
    assert market == 'cn_stock' and end_time == '2024-01-10'
    assert codes == ['000001.SZ', '000002.SZ', '600000.SH']       # 修前：None（DataCenter 必抛 TypeError → 无数据）
    assert not h._klines.empty and h._klines.index.names == ['time', 'code']


# ============================================================ B190：策略契约
def test_context_carries_account_and_positions(tmp_path):
    h = _host(tmp_path)
    _fake_bridge(h)
    h._current_dt = pd.Timestamp('2024-01-02 14:50')
    c = h._fh_context()
    assert c['current_dt'] == h._current_dt
    assert c['account']['cash_available'] == 900.0              # 修前：KeyError
    assert c['account']['market_value'] == 2100.0               # 200 股 × 10.5（只有一根 bar：用当根收盘）
    assert c['account']['total_assets'] == 3000.0
    assert c['positions']['000001.SZ']['volume'] == 200
    assert c['settings']['freq'] == '1d' and c['settings']['start_date'] == '2024-01-02'
    assert c['g'] is h._g and c['scheduled_tasks'] is h._daily_tasks


def test_context_before_the_run_starts_has_the_initial_cash(tmp_path):
    """dry-run 跑 initialize 探测股票池时回测还没开始（没有桥）：context 要能构造，账户 = 初始资金。"""
    h = _host(tmp_path)                       # 没有桥
    c = h._fh_context()
    assert c['account']['cash_available'] == 1_000_000.0 and c['account']['total_assets'] == 1_000_000.0
    assert c['positions'] == {} and c['current_dt'] is None


def test_quotes_are_a_code_indexed_snapshot_without_future_rows(tmp_path):
    h = _host(tmp_path)
    h._klines = _mk_klines(['000001.SZ', '000002.SZ'])
    h._klines_loaded = True
    h._current_dt = pd.Timestamp('2024-01-03 14:50')            # 回测日 = 第 2 个交易日，收盘前
    q = h.get_quotes(['000001.SZ', '000002.SZ', '600000.SH'], time=pd.Timestamp('2024-01-03'), fields=['close'])
    assert q.index.name == 'code'                               # 修前：MultiIndex(time, code)
    assert list(q.index) == ['000001.SZ', '000002.SZ'] and list(q.columns) == ['close']
    closes = h._klines.xs('000001.SZ', level='code')['close']
    assert q.loc['000001.SZ', 'close'] == closes.iloc[0]         # 只看得到前一日
    h._current_dt = pd.Timestamp('2024-01-03 15:00')
    assert h.get_quotes(['000001.SZ'], time=pd.Timestamp('2024-01-03'), fields=['close']).loc['000001.SZ', 'close'] == closes.iloc[1]


def test_get_klines_honours_fields_and_the_close_guard(tmp_path):
    h = _host(tmp_path)
    h._klines = _mk_klines(['000001.SZ', '000002.SZ'])
    h._klines_loaded = True
    assert h._daily_close_time() == '15:00:00'
    h._current_dt = pd.Timestamp('2024-01-03 14:50')
    k = h.get_klines(['000001.SZ'], start_time='2024-01-02', end_time='2024-01-10', fields=['close'])
    assert list(k.columns) == ['close'] and len(k) == 1          # 修前：全部列 + 当根可见
    assert h.get_klines(['000001.SZ']).shape[1] == 5
    h._current_dt = pd.Timestamp('2024-01-03 15:00')
    assert len(h.get_klines(['000001.SZ'])) == 2                 # 收盘后当根可见


def test_next_runs_each_task_at_its_own_time_and_books_equity_after_fills(tmp_path):
    h = _host(tmp_path)
    h._klines = _mk_klines(['000001.SZ'])
    h._klines_loaded = True
    state, feed = _fake_bridge(h, cash=1_000_000.0, size=0, price=9.7, closes=(9.7,))
    seen = []

    def rebalance(context):
        acct = context['account']
        seen.append((context['current_dt'], acct['cash_available'], acct['total_assets']))

    h.run_daily(rebalance, time="14:50")
    bar1, bar2 = pd.Timestamp('2024-01-02 09:30'), pd.Timestamp('2024-01-03 09:30')
    h.on_bt_next(bar1)
    assert seen == [(pd.Timestamp('2024-01-02 14:50'), 1_000_000.0, 1_000_000.0)]   # 修前：拿到的是 09:30
    assert h._equity_rows == []                                        # 修前：当日权益在成交入账前就记了
    state['cash'], state['size'] = 990_300.0, 1000                     # 当日收盘成交 1000 股 @9.7
    feed.close.data.append(10.0)                                       # 第二根 bar 来临：当根收盘 10.0、上一根 9.7
    h.on_bt_next(bar2)
    assert [(r['date'], r['total']) for r in h._equity_rows] == [('2024-01-02', 1_000_000.0)]   # 上一日权益：按 9.7 估
    assert seen[1] == (pd.Timestamp('2024-01-03 14:50'), 990_300.0, 1_000_000.0)   # 14:50 看到的也按上一收盘价，不是 10.0
    assert h._current_dt == bar2
    h.on_bt_run_finished()
    assert [(r['date'], r['total']) for r in h._equity_rows][-1] == ('2024-01-03', 1_000_300.0)   # 最后一天按当根收盘 10.0


def test_stock_list_is_the_project_list(tmp_path, monkeypatch):
    _fake_stock_list(monkeypatch, ['000001.SZ', '000002.SZ', '600000.SH'])
    h = _host(tmp_path)
    h._klines = _mk_klines(['000001.SZ'])
    h._klines_loaded = True
    assert h.get_stock_list() == ['000001.SZ', '000002.SZ', '600000.SH']


def test_load_strategy_reuses_the_configured_instance(tmp_path):
    h = _host(tmp_path)

    class S:
        def __init__(self, config=None):
            self.config = config or {}

    a = S({'max_positions': 3})
    h.load_strategy(S, strategy_config={}, instance=a)
    assert h._strategy_impl is a and h._strategy_impl.config == {'max_positions': 3}


# ============================================================ 入口接线
_STRATEGY_SRC = '''
class DemoStrategy:
    def __init__(self, config=None):
        self.config = config or {}
        self.max_positions = int(self.config.get('max_positions', 10))
        u = self.config.get('universe', [])
        if isinstance(u, str):
            u = [c.strip() for c in u.split(',') if c.strip()]
        self.universe = list(u)

    def initialize(self, context):
        self.seen_cash = context['account']['cash_available']


__strategy__ = DemoStrategy
'''
_STRATEGY_INIT_POOL = _STRATEGY_SRC.replace(
    "        self.seen_cash = context['account']['cash_available']\n",
    "        self.seen_cash = context['account']['cash_available']\n"
    "        if not self.universe:\n"
    "            self.universe = list(self.get_stock_list())[:2]\n")


class _Res:
    summary = {'total_return': 1.0}
    trades_df = None
    equity_df = None
    meta = {}

    def save(self, out_dir, name=None):
        return out_dir


def _run_trader(tmp_path, monkeypatch, cmd_args, src=_STRATEGY_SRC):
    import finhack.trader.backtrader.backtrader_trader as rt
    import finhack.trader.backtrader.host as bhost
    proj = tmp_path / 'proj'
    (proj / 'strategies' / 'cn_stock').mkdir(parents=True)
    (proj / 'strategies' / 'cn_stock' / 'ma_cross.py').write_text(src, encoding='utf-8')
    made = []

    class _Host:
        def __init__(self):
            self.calls = []
            self._daily_tasks = []
            self._current_dt = None
            self._strategy_impl = None
            made.append(self)

        def setup(self, ctx):
            self.ctx = ctx

        def _ensure_klines(self, codes=None):
            self.calls.append(('klines', list(codes) if codes else codes))

        def _stock_universe(self, limit=10):
            return ['000333.SZ']

        def _fh_context(self):
            return {'account': {'cash_available': 1.0}, 'positions': {}, 'settings': {'freq': '1d'}}

        def get_stock_list(self, market=None, use_cache=True):
            return ['600000.SH', '600036.SH']

        def load_strategy(self, cls, strategy_config=None, instance=None):
            self.calls.append(('load', instance))
            self._strategy_impl = instance if instance is not None else cls(config=strategy_config or {})

    monkeypatch.setattr(bhost, 'BacktraderHost', _Host)
    args = types.SimpleNamespace(market='cn_stock', strategy='ma_cross', start_time='2024-01-02', end_time='2024-06-28',
                                 cash=1000000, project_path=str(proj), params=None, _cmdline_args=dict(cmd_args))
    t = rt.BacktraderTrader(args)
    monkeypatch.setattr(t, '_build_and_run', lambda ctx, host, universe: _Res())
    res = t.run()
    return made[0], res


def test_cli_key_value_and_universe_reach_the_strategy(tmp_path, monkeypatch):
    host, res = _run_trader(tmp_path, monkeypatch, {'max_positions': '3', 'universe': '600036.SH,000001.SZ'})
    assert res.summary['total_return'] == 1.0
    inst = host._strategy_impl
    assert inst.max_positions == 3                                       # 修前：空配置的第二个实例
    assert [c[1] for c in host.calls if c[0] == 'klines'] == [['600036.SH', '000001.SZ']]   # 修前：探测出的 30 只盖掉命令行


def test_pool_set_in_initialize_is_still_detected_and_instance_reused(tmp_path, monkeypatch):
    host, _ = _run_trader(tmp_path, monkeypatch, {}, src=_STRATEGY_INIT_POOL)
    kc = [c[1] for c in host.calls if c[0] == 'klines']
    assert kc == [['600000.SH', '600036.SH']]                             # initialize 里才设的股票池仍能探测到
    loads = [c for c in host.calls if c[0] == 'load']
    assert len(loads) == 1 and loads[0][1] is host._strategy_impl        # 只建一个正式实例


def test_falls_back_to_first_codes_with_data(tmp_path, monkeypatch):
    host, _ = _run_trader(tmp_path, monkeypatch, {}, src=_STRATEGY_SRC.replace('self.universe = list(u)', 'self.universe = []'))
    assert [c[1] for c in host.calls if c[0] == 'klines'] == [None, ['000333.SZ']]


# ============================================================ 费率
def test_fees_follow_the_cli_parameters_and_commission_is_computed(tmp_path):
    bt = pytest.importorskip('backtrader')
    import finhack.trader.backtrader.backtrader_trader as rt
    base = dict(market='cn_stock', strategy='ma_cross', start_time='2024-01-02', end_time='2024-06-28',
                cash=1000000, project_path='/tmp/x')
    t = rt.BacktraderTrader(types.SimpleNamespace(**base))
    f = t._fees()                                                        # 不给费率 → 与内置引擎相同的默认值
    assert f['commission'] == pytest.approx(expected=0.0003) and f['stamp_tax'] == pytest.approx(expected=0.001)
    assert f['min_commission'] == 5.0
    ci = t._commission_info(bt)
    assert ci.getcommission(100, 10.0) == pytest.approx(expected=5.0)             # 买：max(1000×0.0003, 5)
    assert ci.getcommission(-1000, 100.0) == pytest.approx(expected=130.0)        # 卖 10 万：佣金 30 + 印花税 100
    assert ci.getcommission(-100, 100.0) == pytest.approx(expected=15.0)          # 卖 1 万：佣金不足最低 → 5 + 印花税 10
    t0 = rt.BacktraderTrader(types.SimpleNamespace(**base, open_commission=0, close_commission=0, close_tax=0, min_commission=0))
    assert t0._fees()['commission'] == 0.0 and t0._fees()['stamp_tax'] == 0.0
    assert t0._commission_info(bt).getcommission(-1000, 100.0) == 0.0
