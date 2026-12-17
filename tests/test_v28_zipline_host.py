# -*- coding: utf-8 -*-
"""v28（2026-12-17，逐个修外部引擎：zipline）坐实的 zipline 宿主缺陷——修前红、修后绿。

净室实测（修前，logs/v26/e2e/zipline_before.log）：`finhack trader run --vendor=zipline strategy=ma_cross …` 在
bundle 摄入时就崩：`AssertionError: Got 112 rows … expected 117`——窗口里有一只股票真实停牌 5 天
（600584.SH 2024-03-20～03-26），zipline 要求每只股票在自身首末日之间覆盖全部会话，宿主没补。
  B189  取数主路径只读整年 parquet 分片（按文档新建的项目没有分片 → 无数据）；
  B190  命令行 universe= / key=value 到不了策略（getattr(probe, 'config', {}) 恒为空）；bundle 装的是全部 100 只
        而不是 universe；给策略的 context 没有 account / positions；get_quotes 返回 (time, code) 多级行情；
        成交表用「订单 = 成交、价格 = 提交价、佣金 0」近似；撮合用 T+1 收盘价（zipline 默认 slippage）。
契约与 rqalpha / backtrader 修后相同（tests/test_v25_external_hosts.py / test_v26_backtrader_host.py）。
除「费率模型」两例需要 zipline 包（没装则跳过）外都不依赖引擎。"""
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
    base = dict(vendor='zipline', market='cn_stock', freq='1d', start_time='2024-01-02', end_time='2024-01-10',
                strategy_name='ma_cross', cash=1_000_000, account_type='stock', project_path=str(tmp_path))
    base.update(kw)
    return VendorContext(**base)


def _host(tmp_path):
    from finhack.trader.zipline.zipline_trader import _Host
    h = _Host()
    h.setup(_ctx(tmp_path))
    return h


class _FakeDataCenter:
    log = []

    def __init__(self, project_path, market, freq):
        self.market = market

    def get_klines(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        type(self).log.append((self.market, list(codes) if codes else codes, end_time))
        return _mk_klines(['000001.SZ', '000002.SZ', '600000.SH'])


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


def _fake_portfolio(h, cash=900.0, positions=None, total=None):
    """假的 zipline context.portfolio：positions 是 {sid: position}，宿主用 _code_by_sid 把 sid 换回代码。"""
    positions = positions or {7: types.SimpleNamespace(amount=200, cost_basis=10.0)}
    total = total if total is not None else cash + 200 * 10.5
    pf = types.SimpleNamespace(cash=cash, portfolio_value=total,
                               positions=types.SimpleNamespace(items=lambda: list(positions.items())))
    h._ctx_api = types.SimpleNamespace(portfolio=pf)
    h._code_by_sid = {7: '000001.SZ'}
    return pf


# ============================================================ B189：取数
def test_full_market_load_passes_the_stock_list_to_data_center(tmp_path, monkeypatch, fake_dc):
    _fake_stock_list(monkeypatch, ['000001.SZ', '000002.SZ', '600000.SH'])
    h = _host(tmp_path)
    h._ensure_klines(None)
    market, codes, end_time = fake_dc.log[0]
    assert market == 'cn_stock' and end_time == '2024-01-10'
    assert codes == ['000001.SZ', '000002.SZ', '600000.SH']       # 修前：只读 parquet 分片，DataCenter 根本没被调
    assert not h._klines.empty and h._klines.index.names == ['time', 'code']


def test_falls_back_to_parquet_shards_when_data_center_is_unavailable(tmp_path, monkeypatch, fake_dc):
    """守卫：DataCenter 挂了仍能从整年 parquet 分片读（跑过 kline cache 的项目）。"""
    import finhack.trader.backtest.core.data_center as dcm

    class _Broken:
        def __init__(self, *a, **k):
            raise RuntimeError('boom')

    monkeypatch.setattr(dcm, 'DataCenter', _Broken)
    base = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d'
    base.mkdir(parents=True)
    _mk_klines(['000001.SZ'], start='2023-12-01', n=30).reset_index().to_parquet(base / '2023.parquet')
    _mk_klines(['000001.SZ'], start='2024-01-02', n=5).reset_index().to_parquet(base / '2024.parquet')
    h = _host(tmp_path)
    h._ensure_klines(['000001.SZ'])
    assert list(h._klines.index.get_level_values('code').unique()) == ['000001.SZ']
    assert h._klines.index.get_level_values('time').min() >= pd.Timestamp('2023-09-29')     # 95 天暖机


def test_no_data_raises_a_clear_error(tmp_path, monkeypatch, fake_dc):
    _fake_stock_list(monkeypatch, [])
    monkeypatch.setattr(_FakeDataCenter, 'get_klines', lambda self, **kw: pd.DataFrame())   # 经 monkeypatch 还原，不污染后面的用例
    h = _host(tmp_path)
    with pytest.raises(RuntimeError, match='无数据'):
        h._ensure_klines(None)


# ============================================================ B190：策略契约
def test_context_carries_account_and_positions(tmp_path):
    h = _host(tmp_path)
    _fake_portfolio(h)
    h._current_dt = pd.Timestamp('2024-01-03 15:00')
    c = h._fh_context()
    assert c['current_dt'] == h._current_dt
    assert c['account']['cash_available'] == 900.0              # 修前：KeyError（context 只有 current_dt / g / scheduled_tasks）
    assert c['account']['market_value'] == pytest.approx(2100.0)
    assert c['account']['total_assets'] == pytest.approx(3000.0)
    assert c['positions']['000001.SZ']['volume'] == 200
    assert c['positions']['000001.SZ']['cost_price'] == 10.0
    assert c['settings']['freq'] == '1d' and c['settings']['start_date'] == '2024-01-02'
    assert c['g'] is h._g and c['scheduled_tasks'] is h._daily_tasks


def test_context_before_the_run_starts_has_the_initial_cash(tmp_path):
    h = _host(tmp_path)
    c = h._fh_context()
    assert c['account']['cash_available'] == 1_000_000 and c['positions'] == {}


def test_quotes_are_a_code_indexed_snapshot_cut_at_t_minus_1(tmp_path, fake_dc):
    """T 日的 handle_data 里：get_quotes 是「截至 T-1 收盘」的快照（防未来：T 日收盘不能用来定 T 日要下的单），
    index 是代码（修前是 (time, code) 行 → 模板 `c in quotes.index` 全 False）。"""
    h = _host(tmp_path)
    h._ensure_klines(['000001.SZ', '000002.SZ'])
    h._current_dt = pd.Timestamp('2024-01-04 15:00')          # 第三根 bar（01-02 / 01-03 / 01-04）
    q = h.get_quotes(['000001.SZ', '000002.SZ', '999999.SZ'], fields=['close', 'volume'])
    assert list(q.index) == ['000001.SZ', '000002.SZ'] and q.index.name == 'code'
    assert q.loc['000001.SZ', 'close'] == 10.5                 # 01-03 的收盘（第三根是 11.0：不可见）
    assert list(q.columns) == ['close', 'volume']


def test_kline_view_hides_the_current_bar(tmp_path, fake_dc):
    h = _host(tmp_path)
    h._ensure_klines(['000001.SZ'])
    h._current_dt = pd.Timestamp('2024-01-04 15:00')
    k = h.get_klines(['000001.SZ'])
    assert k.index.get_level_values('time').max() == pd.Timestamp('2024-01-03 09:30')
    assert h.get_current_price(None, '000001.SZ') == 10.5      # 参考价 = T-1 收盘


def test_kline_view_before_the_first_bar_shows_the_warmup(tmp_path, fake_dc):
    h = _host(tmp_path)
    h._ensure_klines(['000001.SZ'])
    assert h._current_dt is None
    k = h.get_klines(['000001.SZ'])
    assert len(k) == 3                                       # 回测没开始：全部可见（供 initialize 里的策略用）


def test_stock_list_is_the_project_list(tmp_path, monkeypatch):
    _fake_stock_list(monkeypatch, ['000001.SZ', '000002.SZ', '600000.SH'])
    h = _host(tmp_path)
    assert h.get_stock_list() == ['000001.SZ', '000002.SZ', '600000.SH']


def test_get_klines_fields(tmp_path, fake_dc):
    h = _host(tmp_path)
    h._ensure_klines(['000001.SZ'])
    assert list(h.get_klines(['000001.SZ'], fields=['close']).columns) == ['close']


def test_load_strategy_reuses_the_instance(tmp_path):
    loads = []

    class S:
        def __init__(self, config=None):
            loads.append(config)

    h = _host(tmp_path)
    s = S(config={'a': 1})
    h.load_strategy(S, {'a': 1}, instance=s)
    assert loads == [{'a': 1}] and h._strategy_impl is s


# ============================================================ trader 入口：配置与 universe
def test_trader_reads_universe_and_config_from_cli(tmp_path, monkeypatch, fake_dc):
    """命令行 universe= / key=value 进策略；bundle 只装 universe（修前：getattr(probe, 'config', {}) 恒为空、bundle 装 100 只）。"""
    import finhack.trader.zipline.zipline_trader as rt
    src = """
class DemoStrategy:
    def __init__(self, config=None):
        self.config = config or {}
        self.max_positions = int(self.config.get('max_positions', 10))
        self.universe = [c for c in str(self.config.get('universe', '')).split(',') if c]
    def initialize(self, context):
        self.initialized_with = context['settings']
__strategy__ = DemoStrategy
"""
    (tmp_path / 'strategies' / 'cn_stock').mkdir(parents=True)
    (tmp_path / 'strategies' / 'cn_stock' / 'ma_cross.py').write_text(src, encoding='utf-8')
    calls = {}

    def fake_ensure_bundle(win, market, freq, start=None, end=None):
        calls['codes'] = sorted(set(win.index.get_level_values('code')))
        return 'fake_bundle'

    # run() 里是 `from finhack.trader.zipline.bundle_io import ensure_bundle`：查的是 bundle_io 模块属性
    import finhack.trader.zipline.bundle_io as bio
    monkeypatch.setattr(bio, 'ensure_bundle', fake_ensure_bundle)
    seen = {}

    def fake_run(self, ctx, host, universe, bundle):
        seen['universe'] = list(universe)
        seen['config'] = dict(host._strategy_impl.config)
        seen['settings'] = getattr(host._strategy_impl, 'initialized_with', None)
        res = types.SimpleNamespace(meta={}, summary={'total_return': 0.0, 'final_equity': ctx.cash, 'orders_submitted': 0},
                                    trades_df=None, equity_df=None)
        res.save = lambda out_dir, name=None: '/tmp/x'
        return res

    monkeypatch.setattr(rt.ZiplineTrader, '_build_and_run', fake_run)
    args = types.SimpleNamespace(market='cn_stock', strategy='ma_cross', start_time='2024-01-02', end_time='2024-06-28',
                                 cash=1000000, project_path=str(tmp_path), freq='1d', vendor='zipline',
                                 _cmdline_args={'universe': '000001.SZ,000002.SZ', 'max_positions': '5'})
    t = rt.ZiplineTrader(args)
    t.run()
    assert seen['universe'] == ['000001.SZ', '000002.SZ']
    assert seen['config']['max_positions'] == '5'
    assert calls['codes'] == ['000001.SZ', '000002.SZ']         # bundle 只装 universe


def test_trader_probes_the_universe_from_initialize(tmp_path, monkeypatch, fake_dc):
    """策略在 initialize() 里才圈池子（模板 ma_cross = 项目股票列表前 30 只）：bundle 要装这个池子，不是「行情里前 10 只」。
    探测期注册的 run_daily 不能带进正式跑（_daily_tasks 还原）。"""
    import finhack.trader.zipline.zipline_trader as rt
    import finhack.trader.zipline.bundle_io as bio
    _fake_stock_list(monkeypatch, ['000001.SZ', '000002.SZ', '600000.SH'])
    src = """
class DemoStrategy:
    def __init__(self, config=None):
        self.universe = []
    def initialize(self, context):
        self.universe = list(self.get_stock_list())[:2]
        self.run_daily(self.rebalance)
    def rebalance(self, context):
        pass
__strategy__ = DemoStrategy
"""
    (tmp_path / 'strategies' / 'cn_stock').mkdir(parents=True)
    (tmp_path / 'strategies' / 'cn_stock' / 'ma_cross.py').write_text(src, encoding='utf-8')
    seen = {}

    def fake_ensure_bundle(win, market, freq, start=None, end=None):
        seen['bundle_codes'] = sorted(set(win.index.get_level_values('code')))
        return 'fake_bundle'
    monkeypatch.setattr(bio, 'ensure_bundle', fake_ensure_bundle)

    def fake_run(self, ctx, host, universe, bundle):
        seen['universe'] = list(universe)
        seen['tasks_after_probe'] = list(host._daily_tasks)       # 正式实例还没 initialize：应为空
        res = types.SimpleNamespace(meta={}, summary={'total_return': 0.0, 'final_equity': ctx.cash, 'orders_submitted': 0},
                                    trades_df=None, equity_df=None)
        res.save = lambda out_dir, name=None: '/tmp/x'
        return res
    monkeypatch.setattr(rt.ZiplineTrader, '_build_and_run', fake_run)
    args = types.SimpleNamespace(market='cn_stock', strategy='ma_cross', start_time='2024-01-02', end_time='2024-01-10',
                                 cash=1000000, project_path=str(tmp_path), freq='1d', vendor='zipline', _cmdline_args={})
    rt.ZiplineTrader(args).run()
    assert seen['universe'] == ['000001.SZ', '000002.SZ']          # initialize 圈的池子（修前：行情里前 10 只 = 假 DC 的 3 只）
    assert seen['bundle_codes'] == ['000001.SZ', '000002.SZ']
    assert seen['tasks_after_probe'] == []                          # 探测期注册的任务没带进正式跑


# ============================================================ 成交表与权益
def test_fills_come_from_perf_transactions_with_commission(tmp_path):
    """成交表从 run_algorithm 的 perf 取真实成交与佣金（修前：订单 = 成交、价格 = 提交价、佣金 0）。"""
    h = _host(tmp_path)
    h._code_by_sid = {3: '000333.SZ', 9: '000099.SZ'}
    perf = pd.DataFrame({
        'orders': [[{'id': 'a', 'commission': 99.9}, {'id': 'b', 'commission': 447.17}], []],
        'transactions': [[{'sid': 3, 'amount': 6100, 'price': 54.59, 'order_id': 'a', 'dt': pd.Timestamp('2024-01-03 21:00', tz='UTC')},
                          {'sid': 9, 'amount': -37800, 'price': 9.1, 'order_id': 'b', 'dt': pd.Timestamp('2024-01-24 21:00', tz='UTC')}], []],
    })
    h._fees_used = {'close_tax': 0.001}
    h.collect_fills(perf)
    f = h._fills
    # zipline 的 commission 是一个数（佣金 + 税）：按费率把印花税拆出来，与内置引擎的成交表同列（买入无税）
    tax = round(37800 * 9.1 * 0.001, 4)
    assert [(x['symbol'], x['side'], x['volume'], x['price'], x['commission'], x['tax']) for x in f] == [
        ('000333.SZ', 'BUY', 6100, 54.59, 99.9, 0.0), ('000099.SZ', 'SELL', 37800, 9.1, round(447.17 - tax, 4), tax)]
    # zipline 的 dt 是「当日 21:00 UTC」：取日期用 tz_localize(None)（= 当日 09:30）；tz_convert 会多算一天
    assert f[0]['ts'] == '2024-01-03T09:30:00' and f[1]['ts'] == '2024-01-24T09:30:00'


def test_handle_data_converts_the_utc_bar_time_to_the_trading_day(tmp_path):
    """context.datetime = 当日 21:00 UTC → 回测时刻 = 当日 15:00（不是次日）。"""
    h = _host(tmp_path)
    _fake_portfolio(h)
    _fake_portfolio(h)                                             # handle_data 一进来就要记权益（读 portfolio）
    h._strategy_impl = types.SimpleNamespace(initialize=lambda c: None)
    h.on_zp_handle_data(types.SimpleNamespace(datetime=pd.Timestamp('2024-03-15 21:00', tz='UTC'),
                                              portfolio=types.SimpleNamespace(cash=900.0, portfolio_value=3000.0,
                                                                             positions=types.SimpleNamespace(items=lambda: []))), None)
    assert h._current_dt == pd.Timestamp('2024-03-15 15:00')
    assert h._visible_until() == pd.Timestamp('2024-03-14 23:59:59')


def test_equity_rows_use_portfolio_and_market_value(tmp_path):
    h = _host(tmp_path)
    _fake_portfolio(h, cash=2016.69, total=998824.69)
    h._current_dt = pd.Timestamp('2024-01-03 15:00')
    h._record_equity()
    row = h._equity_rows[0]
    assert row['date'] == '2024-01-03' and row['cash'] == pytest.approx(2016.69)
    assert row['market_value'] == pytest.approx(998824.69 - 2016.69)   # 修前恒 0（zipline portfolio 没有 market_value）
    assert row['total'] == pytest.approx(998824.69)


def test_build_result_does_not_duplicate_the_first_day(tmp_path):
    h = _host(tmp_path)
    _fake_portfolio(h, cash=1_000_000.0, positions={}, total=1_000_000.0)
    h._current_dt = pd.Timestamp('2024-01-02 15:00')
    h._record_equity()                                            # 第一根 bar：账户 = 初始资金
    r = h.build_result()
    assert list(r.equity_df['date']) == ['2024-01-02']           # 修前：01-02 两行
    assert r.summary['orders_submitted'] == 0 and r.meta['fills_semantics']['entry_price'].startswith('next_bar_open')


# ============================================================ bundle：缺日按停牌补齐
def test_bundle_fills_missing_sessions_as_suspended(tmp_path, monkeypatch):
    """zipline 要求每只股票在自身首末日之间覆盖全部会话；窗口里缺的交易日按停牌补齐（价格沿用上一根、量 0）。"""
    import finhack.trader.zipline.bundle_io as bio
    sessions = pd.bdate_range('2024-01-02', periods=6)              # 01-02 … 01-09
    # 让 600584.SH 缺 01-04、01-05（像真实停牌）
    df = _mk_klines(['000001.SZ', '600584.SH'], n=6).reset_index()
    df = df[~((df.code == '600584.SH') & df.time.isin([sessions[2] + pd.Timedelta(hours=9, minutes=30),
                                                       sessions[3] + pd.Timedelta(hours=9, minutes=30)]))]
    ing = bio.make_ingest(df.set_index(['time', 'code']).sort_index(), 'cn_stock')
    captured = {}
    eq_writer = types.SimpleNamespace(write=lambda **kw: captured.update(eq=kw))
    db_writer = types.SimpleNamespace(write=eq_writer.write)
    adj_writer = types.SimpleNamespace(write=lambda **kw: None)
    bar_writer = types.SimpleNamespace(write=lambda it, show_progress=False: captured.update(bars=dict(iter(it))))
    ing(None, db_writer, None, bar_writer, adj_writer, types.SimpleNamespace(sessions_in_range=lambda a, b: sessions),
        sessions[0], sessions[-1], None, False, None)
    bars = captured['bars']
    assert len(bars[1]) == 6                                        # 600584.SH 补齐后 6 根
    assert list(bars[1].index.normalize()) == list(sessions.normalize())
    # 补出来的两根：收盘 = 上一根收盘（第 3 根的 21.0），开高低 = 收，量 0
    filled = bars[1].loc[[sessions[2], sessions[3]]]                    # 补齐 bar 的 index = 会话日（00:00）
    last = df[(df.code == '600584.SH') & (df.time == sessions[1] + pd.Timedelta(hours=9, minutes=30))].iloc[0]   # 01-03（缺日前最后一根）
    assert (filled[['open', 'high', 'low', 'close']] == last[['open', 'high', 'low', 'close']].astype(float).values).all().all()   # 价格沿用上一根
    assert (filled['volume'] == 0.0).all()
    # 没缺日的 000001.SZ 原样 6 根、价格不变
    assert len(bars[0]) == 6 and bars[0]['close'].iloc[-1] == 12.5                # 10.0 + 0.5×5


# ============================================================ B193：bundle 缓存复用陷阱
def test_bundle_name_carries_a_data_fingerprint():
    """同窗口、不同 universe 的两次回测不能共用 bundle 名（修前：名字只带窗口 → 第二次复用第一次摄入的数据，
    实测先跑 10 只、再跑默认 30 只，第二次跑的还是 10 只的 bundle）。指纹 = 代码集合 + 行数。"""
    import finhack.trader.zipline.bundle_io as bio
    a = _mk_klines(['000001.SZ', '000002.SZ'], n=3)
    b = _mk_klines(['000001.SZ', '000002.SZ'], n=3)
    c = _mk_klines(['000001.SZ', '000002.SZ', '600000.SH'], n=3)
    d = _mk_klines(['000001.SZ', '000002.SZ'], n=4)             # 多一天 = 行数变
    fa, fb, fc, fd = bio.data_fingerprint(a), bio.data_fingerprint(b), bio.data_fingerprint(c), bio.data_fingerprint(d)
    assert fa == fb and len(fa) == 8
    assert fa != fc and fa != fd                                   # 换股票池 / 换数据 → 换名字
    assert bio.data_fingerprint(None) == '' and bio.data_fingerprint(pd.DataFrame()) == ''
    n1 = bio.bundle_name('cn_stock', '1d', '2024-01-02', '2024-06-28', fa)
    n2 = bio.bundle_name('cn_stock', '1d', '2024-01-02', '2024-06-28', fc)
    assert n1.startswith('finhack_cn_stock_1d_20240102-20240628_') and n1 != n2
    assert bio.bundle_name('cn_stock', '1d', '2024-01-02', '2024-06-28') == 'finhack_cn_stock_1d_20240102-20240628'   # 不给指纹 = 旧名


def test_ensure_bundle_uses_the_fingerprinted_name(monkeypatch):
    import finhack.trader.zipline.bundle_io as bio
    calls = {}

    class _Bundles:
        def register(self, name, fn, calendar_name=None):
            calls['register'] = (name, calendar_name)

        def ingest(self, name, environ=None):
            calls['ingest'] = name

        def ingestions_for_bundle(self, name, environ=None):
            calls['lookup'] = name
            return iter([])

    import sys
    monkeypatch.setitem(sys.modules, 'zipline.data.bundles', _Bundles())
    monkeypatch.setitem(sys.modules, 'zipline.data', types.SimpleNamespace(bundles=_Bundles()))
    monkeypatch.setenv('ZIPLINE_ROOT', str('/tmp/zp-root-test'))
    k = _mk_klines(['000001.SZ'], n=3)
    name = bio.ensure_bundle(k, 'cn_stock', '1d', start='2024-01-02', end='2024-01-10')
    assert name.endswith('_' + bio.data_fingerprint(k))
    assert calls['lookup'] == calls['register'][0] == calls['ingest'] == name
    assert calls['register'][1] == 'XSHG'


# ============================================================ 费率模型（需要 zipline）
def test_fees_follow_the_cli_parameters():
    t = _trader()
    f = t._fees()
    assert f['open_commission'] == pytest.approx(expected=0.0003) and f['close_commission'] == pytest.approx(expected=0.0003)
    assert f['close_tax'] == pytest.approx(expected=0.001) and f['min_commission'] == 5.0
    t0 = _trader(open_commission=0, close_commission=0, close_tax=0, min_commission=0)
    assert t0._fees() == {'open_commission': 0.0, 'close_commission': 0.0, 'close_tax': 0.0, 'min_commission': 0.0}


def test_commission_model_matches_the_native_formula():
    pytest.importorskip('zipline')
    import finhack.trader.zipline.zipline_trader as rt
    fees = {'open_commission': 0.0003, 'close_commission': 0.0003, 'close_tax': 0.001, 'min_commission': 5.0}
    m = rt._make_fh_commission(fees)
    buy = types.SimpleNamespace(amount=6100, price=54.59)
    assert m.calculate(None, buy) == pytest.approx(expected=99.8997)                 # 332,999 × 0.0003
    sell = types.SimpleNamespace(amount=-37800, price=9.1)
    assert m.calculate(None, sell) == pytest.approx(expected=103.194 + 343.98)      # 佣金 + 印花税（实跑 447.174）
    small = types.SimpleNamespace(amount=-500, price=9.16)
    assert m.calculate(None, small) == pytest.approx(expected=5.0 + 4.58)            # 不足最低 → 5 + 税
    zero = rt._make_fh_commission({'open_commission': 0, 'close_commission': 0, 'close_tax': 0, 'min_commission': 0})
    assert zero.calculate(None, sell) == 0.0


def test_slippage_model_fills_at_next_open():
    pytest.importorskip('zipline')
    import finhack.trader.zipline.zipline_trader as rt
    m = rt._make_next_open_slippage()
    data = types.SimpleNamespace(current=lambda asset, field: {'open': 12.0, 'close': 12.2}[field])
    assert m.process_order(data, types.SimpleNamespace(asset='A', amount=100)) == (12.0, 100)   # 开盘价，不是收盘价


def _trader(**kw):
    import finhack.trader.zipline.zipline_trader as rt
    base = dict(market='cn_stock', strategy='ma_cross', start_time='2024-01-02', end_time='2024-06-28',
                cash=1000000, project_path='/tmp/x')
    base.update(kw)
    return rt.ZiplineTrader(types.SimpleNamespace(**base))
