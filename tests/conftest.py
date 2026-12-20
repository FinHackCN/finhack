"""Fixtures for backtest engine tests.

Solves the import problem: the __init__.py chain imports DataCenter -> runtime.constant
which only exists in demo_project. We add the package root to sys.path and stub
runtime.constant so the full import chain works.
"""
import os
import sys
import types
import pytest
import pandas as pd
from datetime import datetime

# Add finhack package root BEFORE any finhack imports
# 相对本文件定位仓库根（tests/conftest.py 的上上级）：源码树被拷贝/换挂载路径时，
# 被测对象仍是「本树」而非硬编码的生产树。
_PKG_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PKG_ROOT not in sys.path:
    sys.path.insert(0, _PKG_ROOT)

# Stub runtime.constant (required by finhack.library.data -> data_center.py)
if 'runtime' not in sys.modules:
    sys.modules['runtime'] = types.ModuleType('runtime')
# 让 `import runtime.global_var`（trainer/server 等模块的写法）也能工作：runtime 需要像包一样带 __path__
if not hasattr(sys.modules['runtime'], '__path__'):
    sys.modules['runtime'].__path__ = []
if 'runtime.global_var' not in sys.modules:
    _gv = types.ModuleType('runtime.global_var')
    for _attr in ('args', 'hash', 'pid', 'module_name', 'action_name'):
        setattr(_gv, _attr, None)
    _gv.g = {}
    sys.modules['runtime.global_var'] = _gv
if 'runtime.constant' not in sys.modules:
    _rt = types.ModuleType('runtime.constant')
    for _attr in ['FRAMEWORK_DIR', 'BASE_DIR', 'DATA_DIR', 'CACHE_DIR', 'KLINE_DIR',
                  'REPORTS_DIR', 'BACKTEST_DIR', 'CONFIG_DIR', 'MODELS_DIR', 'PREDS_DIR',
                  'LOGS_DIR', 'USER_DIR', 'RUNNING_DIR', 'FACTORS_DIR', 'FACTORS_CACHE_DIR',
                  'PRICE_CACHE_DIR', 'CHOICE_CACHE_DIR', 'KV_CACHE_DIR', 'INDICATORS_DIR',
                  'CHECKPOINT_DIR', 'STRATEGIES_DIR']:
        setattr(_rt, _attr, '/tmp/dummy')
    sys.modules['runtime.constant'] = _rt


def _make_context(market='cn_stock', freq='1d', cash=1000000.0):
    return {
        'account': {
            'account_id': 'test_account',
            'platform': 'BACKTEST',
            'account_type': 'CASH',
            'currency': 'CNY',
            'total_assets': cash,
            'cash_available': cash,
        },
        'settings': {
            'market': market,
            'freq': freq,
            'slip_type': 'pricerelated',
            'slip_value': 0.001,
            'open_commission': 0.0003,
            'close_commission': 0.0003,
            'min_commission': 5.0,
            'open_tax': 0.0,
            'close_tax': 0.001,
        },
        'current_dt': datetime(2024, 1, 15, 10, 0, 0),
    }


@pytest.fixture
def cn_stock_tc():
    """TradeCenter with cn_stock context."""
    from finhack.trader.backtest.engine.backtest_engine import TradeCenter
    return TradeCenter(_make_context('cn_stock', '1d', 1000000))


@pytest.fixture
def cn_future_tc():
    """TradeCenter with cn_future context."""
    from finhack.trader.backtest.engine.backtest_engine import TradeCenter
    ctx = _make_context('cn_future', '1d', 1000000)
    ctx['settings']['close_tax'] = 0.0
    return TradeCenter(ctx)


@pytest.fixture
def cn_future_1m_tc():
    """TradeCenter with cn_future 1m context."""
    from finhack.trader.backtest.engine.backtest_engine import TradeCenter
    ctx = _make_context('cn_future', '1m', 1000000)
    ctx['settings']['close_tax'] = 0.0
    return TradeCenter(ctx)


@pytest.fixture
def buy_order():
    """A simple BUY MARKET order."""
    from finhack.trader.backtest.models.order import Order
    from finhack.trader.backtest.models.enums import Side, OrderType
    return Order(
        account_id='test_account', symbol='600000.SH', side=Side.BUY,
        order_type=OrderType.MARKET, volume=100, order_id='test_order_001',
    )


@pytest.fixture
def limit_buy_order():
    """A BUY LIMIT order."""
    from finhack.trader.backtest.models.order import Order
    from finhack.trader.backtest.models.enums import Side, OrderType
    return Order(
        account_id='test_account', symbol='600000.SH', side=Side.BUY,
        order_type=OrderType.LIMIT, volume=100, order_id='test_limit_001',
        price=10.0,
    )


# ---------------------------------------------------------------------------
# DataCenter 单测基建：假数据接口 + 构造夹具（零磁盘、零生产配置）
# ---------------------------------------------------------------------------

def make_daily_bars(closes, at='09:30'):
    """生成日线 bar（与真实数据同构：MultiIndex(time, code)，时间戳为当日 at 时刻）。

    Args:
        closes: {code: [(date, close), ...]}，日期可重复于不同 code；
                代表「磁盘上的全部 bar」，含回测时刻之后的（可见性由被测代码把关）。
    """
    rows = []
    for code, series in closes.items():
        for day, close in series:
            t = pd.Timestamp(f"{day} {at}")
            rows.append((t, code, close, close, close, close, 1000.0, close * 1000.0))
    df = pd.DataFrame(
        rows, columns=['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount'])
    return df.set_index(['time', 'code']).sort_index()


class FakeDataInterface:
    """DataCenter 的假数据接口：内存持有全量 bar，按窗口切片返回。

    复权用固定倍率缩放价格列（后复权 ×ADJ_SCALE / 前复权 ÷ADJ_SCALE），仅对
    cn_stock / cn_fund 生效——与 finhack.library.data.DataInterface.get_klines 的
    复权生效条件一致。每次调用记入 self.calls，供断言「重载了几次、什么口径」。
    """

    ADJ_SCALE = 10.0
    adjustable_markets = ('cn_stock', 'cn_fund')

    def __init__(self, bars):
        self.bars = bars
        self.calls = []  # [{'codes', 'market', 'freq', 'adj_type'}]
        self.market_data_dir = '/tmp/dummy/market'
        self.project_path = '/tmp/dummy'

    def get_klines(self, codes, market='cn_stock', freq='1d', start_date=None,
                   end_date=None, fields=None, adj_type='none', use_cache=True):
        if isinstance(codes, str):
            codes = [codes]
        codes = list(codes)
        self.calls.append({'codes': codes, 'market': market, 'freq': freq,
                           'adj_type': adj_type or 'none',
                           'start': str(start_date), 'end': str(end_date)})
        df = self.bars
        if df.empty or freq != '1d':
            return df.iloc[0:0].copy()
        df = df[df.index.get_level_values('code').isin(codes)]
        if start_date is not None:
            df = df[df.index.get_level_values('time') >= pd.to_datetime(start_date)]
        if end_date is not None:
            df = df[df.index.get_level_values('time') <= pd.to_datetime(end_date)]
        df = df.copy()
        if adj_type in ('front', 'back') and market in self.adjustable_markets:
            k = self.ADJ_SCALE if adj_type == 'back' else 1.0 / self.ADJ_SCALE
            for col in ('open', 'high', 'low', 'close'):
                if col in df.columns:
                    df[col] = df[col] * k
        if fields:
            df = df[[f for f in fields if f in df.columns]]
        return df

    def get_quotes(self, codes, market='cn_stock', freq=None, time=None, fields=None,
                   adj_type='none', use_cache=True):
        df = self.get_klines(codes, market, freq or '1d', '1900-01-01', time,
                             fields, adj_type, use_cache)
        if df.empty:
            return df
        tail = df.groupby(level='code').tail(1).reset_index(level='time', drop=True)
        return tail

    def get_trading_calendar(self, market='cn_stock', start_date=None, end_date=None, **kw):
        days = sorted({t.date() for t in self.bars.index.get_level_values('time')})
        lo = pd.to_datetime(start_date).date() if start_date else days[0]
        hi = pd.to_datetime(end_date).date() if end_date else days[-1]
        return [d for d in days if lo <= d <= hi]

    def get_stock_list(self, market='cn_stock', use_cache=False):
        return pd.DataFrame({'code': sorted(set(self.bars.index.get_level_values('code')))})

    def get_adj_factors(self, market='cn_stock', codes=None, start_date=None,
                        end_date=None, use_cache=True):
        return pd.DataFrame(columns=['code', 'date', 'adj_factor'])


@pytest.fixture
def dc_factory(monkeypatch):
    """构造 DataCenter（假数据接口）。

    用法::

        dc, fake = dc_factory(bars, market='cn_stock', current_dt=datetime(2024, 1, 16, 15, 0))
    """
    import finhack.trader.backtest.core.data_center as dc_mod
    created = []

    def _make(bars, market='cn_stock', freq='1d', current_dt=None):
        fake = FakeDataInterface(bars)
        monkeypatch.setattr(dc_mod, 'get_data_interface', lambda project_path: fake)
        dc = dc_mod.DataCenter('/tmp/dummy-project', market, freq)
        created.append(dc)
        dc.set_context({'settings': {'market': market, 'freq': freq}, 'current_dt': current_dt})
        return dc, fake

    yield _make
    for dc in created:
        dc.close()


# ---------------------------------------------------------------------------
# 【全面测试第二轮 2026-12-20】MySQL 测试硬闸：仓内所有真 MySQL 测试都写死连 127.0.0.1:3307 的测试容器，
# 但一直没有闸门——3307 一旦被转发到生产实例（3306）、或有人在 3307 起了真库，夹具里的 DROP DATABASE 照样执行。
# 这里在收集前把 pymysql.connect 换成带闸的版本：连上后查 @@port，不是 3307 就断开并抛错；
# 每次连接把 host / port / user / 库名 / 对方 @@port 记到 FINHACK_TEST_DB_PROBE_LOG（不记密码）。
# 闸门装不上就 fail-closed：把 FINHACK_TEST_MYSQL 置 0，真 MySQL 测试整段跳过，而不是无闸运行。
# ---------------------------------------------------------------------------
_tests_dir = os.path.dirname(os.path.abspath(__file__))
if _tests_dir not in sys.path:
    sys.path.insert(0, _tests_dir)
try:
    import pymysql as _pymysql
except ImportError:                      # 没装 pymysql：没有真 MySQL 测试，不需要闸门
    _pymysql = None
if _pymysql is not None:
    try:
        from mysql_test_gate import install_mysql_test_gate
        install_mysql_test_gate(_pymysql, log_path=os.environ.get('FINHACK_TEST_DB_PROBE_LOG') or None)
    except Exception as _gate_error:     # noqa: BLE001
        os.environ['FINHACK_TEST_MYSQL'] = '0'
        import warnings as _warnings
        _warnings.warn(f'MySQL 测试硬闸未装上（{_gate_error!r}）：已置 FINHACK_TEST_MYSQL=0，真 MySQL 测试本轮跳过',
                       RuntimeWarning)
# 【fulltest-m3 2026-12-20】数据库硬闸：测试进程只许连临时目录 / 本测试树之下的文件库
# 上面的夹具把 runtime.constant 全部指向 /tmp/dummy，缺 db 配置时工厂抛 ValueError——默认路径
# 不会连到项目库。但通道没有封死：环境里带着 FINHACK_CONFIG_DIR（或真实的 runtime 被先导入）
# 就能解析出项目的 db.conf，而 path 是相对 cwd 的。这里在 sqlite3 / duckdb 的 connect 上加硬闸：
# 目标文件不在临时目录或本测试树之下，直接抛错（不是静默改道）。设 FT_DB_GUARD=0 可关，只用于对照复跑。
# ---------------------------------------------------------------------------
def _ft_install_db_guard():
    import os as _os
    import tempfile as _tf

    if _os.environ.get('FT_DB_GUARD', '1').strip().lower() in ('0', 'false', 'no', 'off'):
        return
    roots = []
    for p in (_tf.gettempdir(), '/dev/shm', _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))):
        try:
            roots.append(_os.path.realpath(p) + _os.sep)
        except Exception:
            pass

    def _ft_check(target, kind):
        s = '' if target is None else str(target)
        if s in ('', ':memory:') or 'mode=memory' in s:
            return
        path = s[5:].split('?', 1)[0] if s.startswith('file:') else s
        real = _os.path.realpath(_os.path.abspath(path))
        if not real.startswith(tuple(roots)):
            raise RuntimeError(
                f'[fulltest db guard] 测试试图连接临时目录之外的 {kind} 库: {real}；'
                f'只允许 {roots}。测试库必须强制指向临时库，不允许落到项目 / 生产数据目录。')

    import sqlite3 as _sqlite3

    # Python 3.13 起 sqlite3.connect 是包里的 Python 包装，sqlite3.dbapi2.connect 才是 C 函数本体；
    # SQLAlchemy 的 pysqlite 方言绑的是后者——只换前者会被绕过（fulltest-m3 探针 2026-12-20 实测）。
    _ft_seen = set()
    _ft_targets = []
    for _mod in (_sqlite3, getattr(_sqlite3, 'dbapi2', None)):
        if _mod is not None and id(_mod) not in _ft_seen:
            _ft_seen.add(id(_mod))
            _ft_targets.append((_mod, _mod.connect))

    def _ft_make_sqlite_guard(orig):
        def _ft_sqlite_guard(database, *args, **kwargs):
            _ft_check(database, 'SQLite')
            return orig(database, *args, **kwargs)
        return _ft_sqlite_guard

    for _mod, _orig in _ft_targets:
        _mod.connect = _ft_make_sqlite_guard(_orig)
    try:
        import duckdb as _duckdb
    except Exception:
        _duckdb = None
    if _duckdb is not None:
        _ft_duck_connect = _duckdb.connect

        def _ft_duck_guard(database, *args, **kwargs):
            _ft_check(database, 'DuckDB')
            return _ft_duck_connect(database, *args, **kwargs)

        _duckdb.connect = _ft_duck_guard
    try:
        import pymysql as _pymysql
    except Exception:
        _pymysql = None
    if _pymysql is not None:
        _ft_my_connect = _pymysql.connect

        def _ft_mysql_guard(*args, **kwargs):
            host = str(args[0]) if args else str(kwargs.get('host', 'localhost'))
            if host not in ('127.0.0.1', 'localhost', '::1') and not host.startswith('/'):
                raise RuntimeError(
                    f'[fulltest db guard] 测试试图连接非本机 MySQL: {host}；只允许 127.0.0.1 上的测试容器。')
            return _ft_my_connect(*args, **kwargs)

        _pymysql.connect = _ft_mysql_guard


_ft_install_db_guard()
