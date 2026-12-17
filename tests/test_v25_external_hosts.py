# -*- coding: utf-8 -*-
"""v25（2026-12-17，用户问「所有流程和功能都验证过了吗」之后的补验）坐实的外部引擎宿主缺陷——修前红、修后绿。

背景：README / docs/回测与策略.md 写「finhack trader run --vendor=rqalpha 直接用它」，净室实测跑不通
（logs/v24/rq/）：

  B188  七个外部引擎的引擎包都不在默认依赖里，又是在函数里懒加载——没装时宿主打一遍 traceback、
        CLI 顶层再打一遍、退出码 1，没有「缺什么、怎么办」。→ 开跑前查一次：退出码 2 + pip 命令。
  B189  rqalpha 宿主的取数：主路径调 DataCenter.get_klines(codes=None) 必抛 TypeError（缓存键 sorted(None)），
        每次静默退回「只认整年 parquet 分片」的私有加载器；指数更是只读分片——按文档新建的项目里
        指数是「年份目录 + 每只一个 CSV」，恒为空，rqalpha 一开跑就 InstrumentNotFound: 000300.XSHG。
        → 先换项目的股票列表再走 DataCenter；指数也走 DataCenter（三种布局都认），读不到再退回分片。
  B190  策略契约：宿主给的 context 没有 account / positions / settings（B148 在原生引擎修的同一缺口）；
        get_quotes 返回 (time, code) 行而不是「代码为索引的当日快照」（模板的 `c in quotes.index` 全 False → 不买）；
        get_stock_list 退化成已加载的 10 只；策略用 getattr(probe, 'config', {}) 实例化（恒为空），
        命令行 key=value 与 universe= 到不了策略。→ vendor_common.strategy_context 统一构造；
        rqalpha 宿主照原生形态实现 get_quotes / get_klines(fields) / get_stock_list；策略只实例化一次。
        本文件只把 rqalpha 一条修到能跑；其余六个宿主同样的问题已登记，另批处理。

全部零网络、不装任何引擎包；子进程用例用临时项目。"""
import importlib.util
import os
import shutil
import subprocess
import sys
import types

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

ENGINE_VENDORS = {'rqalpha', 'backtrader', 'zipline', 'veighna', 'freqtrade', 'nautilus', 'lean'}


def _run(argv, cwd, timeout=240):
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout)


def _mk_klines(codes, start='2024-01-02', n=3):
    """MultiIndex(time, code) 的日线：每日 09:30（与 DataCenter.get_klines 同形态），各只收盘价不同。"""
    days = pd.bdate_range(start, periods=n)
    rows = []
    for j, code in enumerate(codes):
        for i, d in enumerate(days):
            px = 10.0 * (j + 1) + 0.5 * i
            rows.append((d + pd.Timedelta(hours=9, minutes=30), code, px, px + 0.2, px - 0.2, px, 1000.0 + i))
    df = pd.DataFrame(rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume'])
    return df.set_index(['time', 'code']).sort_index()


def _ctx(tmp_path, **kw):
    from finhack.trader.vendor_common.base import VendorContext
    base = dict(vendor='rqalpha', market='cn_stock', freq='1d', start_time='2024-01-02', end_time='2024-01-10',
                strategy_name='ma_cross', cash=1_000_000, account_type='stock', project_path=str(tmp_path))
    base.update(kw)
    return VendorContext(**base)


# ============================================================ B188：引擎没装
class TestEngineMissing:
    def test_registry_covers_the_seven_engine_vendors(self):
        from finhack.core import cli_spec
        reg = cli_spec.EXTERNAL_ENGINES['trader']
        assert set(reg) == ENGINE_VENDORS
        assert reg['zipline'][:2] == ('zipline', 'zipline-reloaded')      # pip 包名与 import 名不同
        assert reg['veighna'][:2] == ('vnpy', 'vnpy')
        assert reg['nautilus'][:2] == ('nautilus_trader', 'nautilus_trader')
        assert reg['rqalpha'][:2] == ('rqalpha', 'rqalpha')
        assert reg['lean'][0] is None                                   # 不是 pip 包：dotnet 命令

    def test_missing_engine_is_detected_and_installed_or_builtin_is_not(self, monkeypatch):
        from finhack.core import cli_spec
        seen = []

        def fake_find_spec(name, package=None):
            seen.append(name)
            return None if name == 'rqalpha' else object()

        monkeypatch.setattr(importlib.util, 'find_spec', fake_find_spec)
        info = cli_spec.missing_engine('trader', 'rqalpha')
        assert info is not None and info['pip'] == 'rqalpha' and seen == ['rqalpha']
        assert cli_spec.missing_engine('trader', 'backtrader') is None            # 装了
        assert cli_spec.missing_engine('trader', 'backtest') is None              # 内置引擎不查
        assert cli_spec.missing_engine('trader', 'unitrader') is None
        assert cli_spec.missing_engine('trader', None) is None
        assert cli_spec.missing_engine('collector', 'akshare') is None            # 没登记的模块不查

    def test_project_owned_vendor_and_undetectable_probe_never_block(self, tmp_path, monkeypatch):
        from finhack.core import cli_spec
        monkeypatch.setattr(importlib.util, 'find_spec', lambda name, package=None: None)
        proj = tmp_path / 'proj'
        (proj / 'trader' / 'rqalpha').mkdir(parents=True)
        (proj / 'trader' / 'rqalpha' / 'rqalpha_trader.py').write_text('# 项目自带的宿主\n', encoding='utf-8')
        assert cli_spec.missing_engine('trader', 'rqalpha', str(proj)) is None    # 项目自带宿主：由它自己决定
        assert cli_spec.missing_engine('trader', 'rqalpha', str(tmp_path / 'nope'))['pip'] == 'rqalpha'

        def boom(name, package=None):
            raise ValueError('探测不了')

        monkeypatch.setattr(importlib.util, 'find_spec', boom)
        assert cli_spec.missing_engine('trader', 'rqalpha') is None               # 探测不了就不拦

    def test_lean_is_checked_by_the_dotnet_command(self, tmp_path, monkeypatch):
        from finhack.core import cli_spec
        monkeypatch.setattr(shutil, 'which', lambda cmd: None)      # 打标准库的 which，不依赖实现怎么 import
        info = cli_spec.missing_engine('trader', 'lean')
        assert info is not None and info['pip'] is None and 'dotnet' in info['note']
        monkeypatch.setattr(shutil, 'which', lambda cmd: '/usr/bin/dotnet')
        assert cli_spec.missing_engine('trader', 'lean') is None

    def test_message_names_the_pip_command(self):
        from finhack.core import cli_spec
        text = cli_spec.missing_engine_message('trader', {'vendor': 'rqalpha', 'pip': 'rqalpha', 'note': ''})
        assert text.startswith('【finhack】')
        assert 'pip install rqalpha' in text and '--vendor=backtest' in text
        assert 'Traceback' not in text and 'B188' not in text                 # 帮助文案不泄露内部编号
        text2 = cli_spec.missing_engine_message('trader', {'vendor': 'lean', 'pip': None, 'note': '需要 dotnet'})
        assert '需要 dotnet' in text2 and 'pip install' not in text2

    def test_cli_without_the_engine_exits_2_with_guidance_and_no_traceback(self, tmp_path):
        if importlib.util.find_spec('rqalpha') is not None:
            pytest.skip('这个环境装了 rqalpha，测不了「没装」的路径')
        p = tmp_path / 'proj'
        r = _run(['project', 'create', '-p', str(p)], tmp_path)
        assert r.returncode == 0, r.stderr[-800:]
        r = _run(['trader', 'run', '--vendor=rqalpha', 'strategy=ma_cross',
                  'start_time=2024-01-02', 'end_time=2024-06-28'], p)
        out = r.stdout + r.stderr
        assert r.returncode == 2, out[-800:]
        assert 'pip install rqalpha' in out and "No module named 'rqalpha'" not in out
        assert 'Traceback' not in out

    def test_other_actions_are_not_gated_by_the_engine(self, monkeypatch):
        """只有 run 需要引擎：trader list / show / stop 不该因为没装引擎被拦。"""
        from finhack.core.core import Core
        calls = []

        class _L:
            def __init__(self, args):
                self.klass = None

            def list(self):
                calls.append('list')

        monkeypatch.setattr(importlib.util, 'find_spec', lambda name, package=None: None)
        core = Core.__new__(Core)
        core.project_path = ''
        core.args = types.SimpleNamespace(module='trader', action='list', vendor='rqalpha')
        core.action = 'list'
        core.module = types.SimpleNamespace(TraderLoader=_L)
        core.class_name = 'TraderLoader'
        core.do_action()                                   # 不抛 SystemExit
        assert calls == ['list']                           # 守卫用例：修前修后都应绿


# ============================================================ B189：取数路径
class _FakeDataCenter:
    """记录宿主怎么调 DataCenter；按市场返回 MultiIndex(time, code) 的行情。"""
    log = []
    raise_for = ()

    def __init__(self, project_path, market, freq):
        self.market = market

    def get_klines(self, codes=None, freq=None, start_time=None, end_time=None, **kw):
        type(self).log.append((self.market, codes, start_time, end_time))
        if self.market in type(self).raise_for:
            raise RuntimeError('boom')
        codes_in = ['000001.SZ', '000002.SZ'] if self.market == 'cn_stock' else ['000001.SH', '000300.SH']
        return _mk_klines(codes_in, '2024-01-02', 3)


@pytest.fixture
def fake_dc(monkeypatch):
    _FakeDataCenter.log = []
    _FakeDataCenter.raise_for = ()
    import finhack.trader.backtest.core.data_center as dcm
    monkeypatch.setattr(dcm, 'DataCenter', _FakeDataCenter)
    return _FakeDataCenter


def _fake_stock_list(monkeypatch, codes):
    import finhack.library.data as data_mod
    monkeypatch.setattr(data_mod, 'get_data_interface', lambda *a, **k: types.SimpleNamespace(
        get_stock_list=lambda market=None, use_cache=True: pd.DataFrame({'code': list(codes), 'name': ['x'] * len(codes)})))


class TestRqalphaDataPath:
    def test_full_market_load_passes_the_stock_list_to_data_center(self, tmp_path, monkeypatch, fake_dc):
        from finhack.trader.rqalpha.host import RqalphaHost
        _fake_stock_list(monkeypatch, ['000001.SZ', '000002.SZ', '600000.SH'])
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        h._ensure_klines(None)
        market, codes, start_time, end_time = fake_dc.log[0]
        assert market == 'cn_stock'
        assert codes == ['000001.SZ', '000002.SZ', '600000.SH']      # 修前是 None（DataCenter 必抛 TypeError）
        assert end_time == '2024-01-10' and start_time == '2023-09-29'
        assert not h._klines.empty and h._klines.index.names == ['time', 'code']

    def test_index_goes_through_data_center_not_only_parquet_shards(self, tmp_path, monkeypatch, fake_dc):
        from finhack.trader.rqalpha.host import RqalphaHost
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        df = h._ensure_index_klines()
        markets = [entry[0] for entry in fake_dc.log]
        assert 'cn_index' in markets                                    # 修前只读分片 → 空 DataFrame
        entry = [e for e in fake_dc.log if e[0] == 'cn_index'][0]
        assert entry[1] == ['000001.SH', '000300.SH'] and entry[3] == '2024-01-10'
        assert {'time', 'code'} <= set(df.columns)                      # build_data_source 要的是列不是索引
        assert set(df['code']) == {'000001.SH', '000300.SH'}
        assert 'timezone' not in str(df['time'].dtype)

    def test_parquet_shards_are_still_the_fallback(self, tmp_path, monkeypatch, fake_dc):
        """DataCenter 读不到时沿用原来的整年 parquet 分片路径（老项目不回退）。"""
        from finhack.trader.rqalpha.host import RqalphaHost
        _fake_stock_list(monkeypatch, ['000001.SZ'])
        base = tmp_path / 'data' / 'market' / 'kline' / 'codebased'
        for market, codes in (('cn_stock', ['000001.SZ']), ('cn_index', ['000300.SH'])):
            d = base / market / '1d'
            d.mkdir(parents=True)
            _mk_klines(codes).reset_index().to_parquet(d / '2024.parquet')
        fake_dc.raise_for = ('cn_stock', 'cn_index')
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        h._ensure_klines(None)
        assert list(h._klines.index.get_level_values('code').unique()) == ['000001.SZ']
        df = h._ensure_index_klines()
        assert list(df['code'].unique()) == ['000300.SH']

    def test_nothing_anywhere_is_an_empty_frame_not_a_crash(self, tmp_path, monkeypatch, fake_dc):
        from finhack.trader.rqalpha.host import RqalphaHost
        _fake_stock_list(monkeypatch, [])
        fake_dc.raise_for = ('cn_stock', 'cn_index')
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        assert h._ensure_index_klines().empty
        with pytest.raises(RuntimeError, match='无数据'):
            h._ensure_klines(None)


# ============================================================ B190：策略契约
class TestStrategyContract:
    def test_shared_helper_builds_the_native_shape(self):
        from finhack.trader.vendor_common.base import VendorContext, strategy_context

        class _P:
            symbol = '000001.SZ'
            volume = 200.0
            avg_price = 10.0
            cost_price = 10.0

        class _A:
            cash_available = 500.0
            total_assets = 2500.0
            market_value = 2000.0

        class _H:
            ctx = _ctx('/tmp/x')
            _g = {'x': 1}
            _daily_tasks = []

            def get_account(self, context=None, **kw):
                return _A()

            def get_positions(self, context=None, symbol=None, **kw):
                return [_P()]

        c = strategy_context(_H(), pd.Timestamp('2024-01-02 15:00'))
        assert c['current_dt'] == pd.Timestamp('2024-01-02 15:00')
        assert c['g'] is _H._g and c['scheduled_tasks'] is _H._daily_tasks
        assert c['account']['cash_available'] == 500.0 and c['account']['total_assets'] == 2500.0
        pos = c['positions']['000001.SZ']
        assert pos['volume'] == 200.0 and pos['cost_price'] == 10.0 and pos['side'] == 'LONG'
        assert c['portfolio']['positions'] is c['positions']
        s = c['settings']
        assert (s['market'], s['freq'], s['strategy_name']) == ('cn_stock', '1d', 'ma_cross')
        assert (s['start_date'], s['end_date'], s['initial_capital']) == ('2024-01-02', '2024-01-10', 1_000_000.0)

    def test_rqalpha_context_carries_account_and_positions(self, tmp_path):
        from finhack.trader.rqalpha.host import RqalphaHost
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        h._env = types.SimpleNamespace(portfolio=types.SimpleNamespace(
            cash=900.0, total_value=1100.0, market_value=200.0,
            positions={'000001.XSHE': types.SimpleNamespace(quantity=200, avg_price=10.0),
                       '000002.XSHE': types.SimpleNamespace(quantity=0, avg_price=0)}))
        h._current_dt = pd.Timestamp('2024-01-02 15:00')
        c = h._fh_context()
        assert c['current_dt'] == h._current_dt
        assert c['account']['cash_available'] == 900.0            # 修前：KeyError
        assert c['account']['total_assets'] == 1100.0
        assert list(c['positions']) == ['000001.SZ']              # 尘埃持仓不列
        assert c['positions']['000001.SZ']['volume'] == 200
        assert c['settings']['freq'] == '1d' and c['settings']['start_date'] == '2024-01-02'
        # 同一个 g / 任务表对象：策略在 initialize 里存的变量之后还在
        assert c['g'] is h._g and c['scheduled_tasks'] is h._daily_tasks

    def test_quotes_are_a_code_indexed_snapshot_without_future_rows(self, tmp_path):
        from finhack.trader.rqalpha.host import RqalphaHost
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        h._klines = _mk_klines(['000001.SZ', '000002.SZ'])
        h._klines_loaded = True
        h._current_dt = pd.Timestamp('2024-01-03 14:50')            # 第 2 个交易日 14:50（策略任务时刻，收盘前）
        q = h.get_quotes(['000001.SZ', '000002.SZ', '600000.SH'], freq='1d',
                         time=pd.Timestamp('2024-01-03'), fields=['close'])
        assert q.index.name == 'code'                              # 修前：MultiIndex(time, code)
        assert list(q.index) == ['000001.SZ', '000002.SZ']         # 没行情的 600000.SH 不出现
        assert list(q.columns) == ['close']
        closes = h._klines.xs('000001.SZ', level='code')['close']
        prev, today = closes.iloc[0], closes.iloc[1]                  # 回测日 = 第 2 个交易日
        assert q.loc['000001.SZ', 'close'] == prev and today != prev
        full = h.get_quotes('000002.SZ', time=pd.Timestamp('2024-01-03'))
        assert list(full.columns) == ['open', 'high', 'low', 'close', 'volume']
        h._current_dt = pd.Timestamp('2024-01-03 15:00')            # 收盘起当日 bar 可见（撮合 / 收盘事件）
        after = h.get_quotes(['000001.SZ'], time=pd.Timestamp('2024-01-03'), fields=['close'])
        assert after.loc['000001.SZ', 'close'] == today

    def test_get_klines_honours_fields_and_the_time_guard(self, tmp_path):
        from finhack.trader.rqalpha.host import RqalphaHost
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        h._klines = _mk_klines(['000001.SZ', '000002.SZ'])
        h._klines_loaded = True
        h._current_dt = pd.Timestamp('2024-01-03 14:50')
        k = h.get_klines(['000001.SZ'], freq='1d', start_time='2024-01-02', end_time='2024-01-10',
                         fields=['close'])
        assert list(k.columns) == ['close'] and k.index.names == ['time', 'code']
        assert len(k) == 1                                           # 收盘前：当日 bar 不给，只剩前一日
        assert h.get_klines(['000001.SZ']).shape[1] == 5             # 不指定 fields → 全部列
        h._current_dt = pd.Timestamp('2024-01-03 15:00')
        assert len(h.get_klines(['000001.SZ'])) == 2                 # 收盘后当根可见

    def test_daily_close_guard_follows_the_market_close_time(self, tmp_path):
        """日线收盘守卫（与原生同口径）：回测时刻早于市场收盘时刻，当日 bar 不可见；收盘起可见。"""
        from finhack.trader.rqalpha.host import RqalphaHost
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        h._klines = _mk_klines(['000001.SZ'])
        h._klines_loaded = True
        assert h._daily_close_time() == '15:00:00'                   # cn_stock，与原生同一来源（MARKET_CONFIG）
        closes = h._klines.xs('000001.SZ', level='code')['close']
        prev, today = closes.iloc[0], closes.iloc[1]
        for t in ('09:35', '14:50', '14:59:59'):                     # 收盘前：只见前一日
            h._current_dt = pd.Timestamp(f'2024-01-03 {t}')
            assert h.get_klines(['000001.SZ'])['close'].iloc[-1] == prev, t
        for t in ('15:00:00', '15:30:00'):                           # 收盘起：当根可见
            h._current_dt = pd.Timestamp(f'2024-01-03 {t}')
            assert h.get_klines(['000001.SZ'])['close'].iloc[-1] == today, t

    def test_handle_bar_runs_each_task_at_its_own_time(self, tmp_path):
        """策略任务在它登记的时刻跑（与原生调度一致）：14:50 的任务看不到当日收盘价。"""
        from finhack.trader.rqalpha.host import RqalphaHost
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        h._klines = _mk_klines(['000001.SZ'])
        h._klines_loaded = True
        seen = []

        def last_close():
            return h.get_quotes(['000001.SZ'], fields=['close']).loc['000001.SZ', 'close']

        def late(context):
            seen.append(('late', context['current_dt'], last_close()))

        def early(context):
            seen.append(('early', context['current_dt'], last_close()))

        h.run_daily(late, time="14:50")                               # 故意先登记晚的
        h.run_daily(early, time="09:35")
        h._env = types.SimpleNamespace(calendar_dt=pd.Timestamp('2024-01-03 15:00:00'),
                                       portfolio=types.SimpleNamespace(cash=1e6, total_value=1e6,
                                                                       market_value=0.0, positions={}))
        h._rq_handle_bar(None, None)
        prev = h._klines.xs('000001.SZ', level='code')['close'].iloc[0]
        assert [s[0] for s in seen] == ['early', 'late']              # 按登记时刻排序执行
        assert seen[0][1] == pd.Timestamp('2024-01-03 09:35:00')      # 修前：两个任务拿到的都是 15:00
        assert seen[1][1] == pd.Timestamp('2024-01-03 14:50:00')
        assert seen[0][2] == prev and seen[1][2] == prev             # 都只看得到前一日收盘
        assert h._current_dt == pd.Timestamp('2024-01-03 15:00:00')   # 任务跑完回到收盘时刻（权益按收盘记）

    def test_stock_list_is_the_project_list_not_the_loaded_subset(self, tmp_path, monkeypatch):
        from finhack.trader.rqalpha.host import RqalphaHost
        _fake_stock_list(monkeypatch, ['000001.SZ', '000002.SZ', '600000.SH'])
        h = RqalphaHost()
        h.setup(_ctx(tmp_path))
        h._klines = _mk_klines(['000001.SZ'])
        h._klines_loaded = True
        assert h.get_stock_list() == ['000001.SZ', '000002.SZ', '600000.SH']   # 修前只有 1 只

    def test_context_universe_is_parsed_from_args(self):
        from finhack.trader.vendor_common.base import VendorContext
        ns = types.SimpleNamespace(market='cn_stock', universe='600036.SH, 000001.SZ')
        assert VendorContext.from_args(ns, 'rqalpha').universe == ['600036.SH', '000001.SZ']
        assert VendorContext.from_args(types.SimpleNamespace(universe=['600036.SH']), 'rqalpha').universe == ['600036.SH']
        assert VendorContext.from_args(types.SimpleNamespace(universe=''), 'rqalpha').universe is None
        assert VendorContext.from_args(types.SimpleNamespace(), 'rqalpha').universe is None


_STRATEGY_SRC = '''
import pandas as pd


class DemoStrategy:
    def __init__(self, config=None):
        self.config = config or {}
        self.max_positions = int(self.config.get('max_positions', 10))
        u = self.config.get('universe', [])
        if isinstance(u, str):
            u = [c.strip() for c in u.split(',') if c.strip()]
        self.universe = list(u)

    def initialize(self, context):
        self.seen = (context['account']['cash_available'], list(context['positions']), context['settings']['freq'])


__strategy__ = DemoStrategy
'''


class TestTraderRunWiring:
    """finhack trader run --vendor=rqalpha：命令行参数要进策略、策略只建一次、universe 的优先级。"""

    def _run_trader(self, base, monkeypatch, cmd_args, strategy_src=_STRATEGY_SRC):
        """真跑 RqalphaTrader.run()，只把宿主与引擎换成记录器；返回 (宿主, 结果)。"""
        import finhack.trader.rqalpha.rqalpha_trader as rt
        import finhack.trader.rqalpha.host as rhost
        proj = base / 'proj'
        (proj / 'strategies' / 'cn_stock').mkdir(parents=True)
        (proj / 'strategies' / 'cn_stock' / 'ma_cross.py').write_text(strategy_src, encoding='utf-8')

        class _Res:
            summary = {'total_return': 1.0}
            trades_df = None
            equity_df = None

            def save(self, out_dir, name=None):
                return out_dir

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

            def load_strategy(self, cls, strategy_config=None, instance=None):
                self.calls.append(('load', cls, strategy_config, instance))
                self._strategy_impl = instance if instance is not None else cls(config=strategy_config or {})

        monkeypatch.setattr(rhost, 'RqalphaHost', _Host)
        args = types.SimpleNamespace(market='cn_stock', strategy='ma_cross', start_time='2024-01-02',
                                     end_time='2024-06-28', cash=1000000, project_path=str(proj), params=None,
                                     _cmdline_args=dict(cmd_args))
        t = rt.RqalphaTrader(args)
        monkeypatch.setattr(t, '_build_and_run', lambda ctx, host: _Res())
        res = t.run()
        return made[0], res

    def test_cli_key_value_reaches_the_strategy_built_once(self, tmp_path, monkeypatch):
        host, res = self._run_trader(tmp_path, monkeypatch,
                                     {'max_positions': '3', 'universe': '600036.SH,000001.SZ'})
        assert getattr(res, 'summary', {}).get('total_return') == 1.0
        load_calls = [c for c in host.calls if c[0] == 'load']
        assert len(load_calls) == 1                                          # 策略只建一次
        inst = host._strategy_impl
        assert inst is load_calls[0][3]
        assert inst.config.get('max_positions') == '3'                       # 命令行 key=value 进了配置
        assert inst.max_positions == 3                                       # 修前：第二个实例、配置恒为 {}
        assert inst.universe == ['600036.SH', '000001.SZ']
        klines_calls = [c[1] for c in host.calls if c[0] == 'klines']
        assert klines_calls == [['600036.SH', '000001.SZ']]                             # 策略属性优先

    def test_transaction_cost_follows_the_cli_fee_parameters(self):
        """费率与原生同一来源：args.conf / 命令行的费率 → rqalpha 的倍数；默认值两边相同。"""
        import finhack.trader.rqalpha.rqalpha_trader as rt
        base = dict(market='cn_stock', strategy='ma_cross', start_time='2024-01-02', end_time='2024-06-28',
                    cash=1000000, project_path='/tmp/x')
        from finhack.trader.vendor_common.base import VendorContext
        ctx = VendorContext.from_args(types.SimpleNamespace(**base), 'rqalpha')

        def fees(args):
            return rt.RqalphaTrader(args)._config(ctx)['mod']['sys_transaction_cost']

        f = fees(types.SimpleNamespace(**base))                              # 不给费率 → 原生默认值
        assert f['stock_commission_multiplier'] == pytest.approx(expected=0.375)      # 0.0003 / 0.0008
        assert (f['stock_min_commission'], f['tax_multiplier']) == (5.0, 2.0)  # 0.001 / 0.0005
        assert f['pit_tax'] is False and f['enabled'] is True
        assert 'commission_multiplier' not in rt.RqalphaTrader(types.SimpleNamespace(**base))._config(ctx)['base']
        f0 = fees(types.SimpleNamespace(**base, open_commission=0, close_commission=0, close_tax=0, min_commission=0))
        assert (f0['stock_commission_multiplier'], f0['stock_min_commission'], f0['tax_multiplier']) == (0.0, 0.0, 0.0)
        f2 = fees(types.SimpleNamespace(**base, open_commission='0.0003', close_commission='0.0008', close_tax='0.0005'))
        assert f2['stock_commission_multiplier'] == pytest.approx(expected=1.0) and f2['tax_multiplier'] == pytest.approx(expected=1.0)
        assert f2['stock_min_commission'] == 5.0

    def test_universe_falls_back_to_cli_then_to_first_codes_with_data(self, tmp_path, monkeypatch):
        src = _STRATEGY_SRC.replace('self.universe = list(u)', 'self.universe = []')
        host, _ = self._run_trader(tmp_path, monkeypatch, {'universe': '600036.SH'}, strategy_src=src)
        assert [c[1] for c in host.calls if c[0] == 'klines'] == [['600036.SH']]                      # 命令行 universe=

        host2, _ = self._run_trader(tmp_path / 'b', monkeypatch, {}, strategy_src=src)
        assert [c[1] for c in host2.calls if c[0] == 'klines'] == [None, ['000333.SZ']]  # 都没给 → 行情里前 10 只
