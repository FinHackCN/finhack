# -*- coding: utf-8 -*-
"""引擎 / 模板回归测试（2026-12-12，走查 B57）：基础字段的口径只定义一次，factor init 与 factor run 写出来的是同一口径。

背景：框架里「行情 → 基础字段」有两份实现、口径不同：
  · `finhack factor init`（baseFields.py）写 close.pkl = 前复权（另存 close_hfq 后复权）；
  · `factor run` 的基础字段组（模板 indicators/_common/x1d/mix_ohlcv.py）写 close_0.pkl = 原始价，而且写死 cn_stock、
    直接读 cn_stock 的日线与 cn_stock_adj.csv，别的市场一律「mix 模块暂不支持」。
加载字段 close 时「有 close.pkl 读它、没有就读 close_0.pkl」——同一个字段在「做过 factor init」和「只跑过 factor run」
的项目里口径不一样。生产项目里 close / close_0 / close_hfq 三种口径并存。
现在：口径函数 baseFields.embellish 只有一份，两处都调它；基础字段组走数据接口（市场 / 频率由引擎传 p[2] / p[3]）。

这里守五件事：
  1. embellish：vwap（A 股 ×10）、前复权、*_hfq、returns 的列齐全，口径与 factor init 原来的实现逐值相同；
  2. 模板基础字段组：对同一份行情，close / vwap / returns 与 factor init 的 build_base_fields 落盘值逐值相同；
     adj_factor 列对齐到交易日；输入帧只借用标的清单（不被它的价格影响）；
  3. 市场与频率来自 p[2] / p[3]：us_stock 也能算（修复前报「暂不支持」）；p 只有两位时回退 cn_stock / 1d；
  4. 引擎：mix 函数拿到 4 个参数；基础字段组不受「mix 模块只支持 cn 市场」的拦截，其它 mix 模块照旧被拦；
  5. 加载器按 {名}_0.pkl 回退读取时在日志里说明口径。

零网络、不碰生产配置：runtime 用 conftest 的桩；行情接口、复权因子都是记录桩。
"""
import importlib.util
import logging
import os

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')
IND = os.path.join(TEMPLATE, 'indicators')

import finhack  # noqa: E402 —— 防呆：被测的 finhack 必须是本树
assert os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__))) == ROOT, finhack.__file__

CODES = ['000001.SZ', '600000.SH']
DAYS = pd.bdate_range('2024-01-02', periods=120)


def _raw(market_codes=CODES):
    """原始行情帧（未复权）：索引 (time, code)。"""
    rng = np.random.default_rng(20261212)
    blocks = []
    for i, code in enumerate(market_codes):
        close = 10 * (1 + i) + np.cumsum(rng.normal(0, 0.05, len(DAYS)))
        volume = rng.integers(1e4, 1e6, len(DAYS)).astype(float)
        blocks.append(pd.DataFrame({'open': close * 0.99, 'high': close * 1.01, 'low': close * 0.98, 'close': close,
                                    'volume': volume, 'amount': volume * close, 'time': DAYS, 'code': code}))
    return pd.concat(blocks, ignore_index=True).set_index(['time', 'code'])[['open', 'high', 'low', 'close', 'volume', 'amount']]


class _FakeDI:
    """数据接口的替身：行情按标的从面板里切；复权因子按「代码 × 交易日」给；复权 = 价格 × 当日因子 / 最后一天的因子。"""

    def __init__(self, panel, factors, market='cn_stock'):
        self.panel = panel
        self.factors = factors          # DataFrame(code, date=int, adj_factor)
        self.market = market
        self.calls = []

    def get_stock_list(self, market=None, use_cache=False):
        return pd.DataFrame({'code': sorted(self.panel.index.get_level_values('code').unique())})

    def get_klines(self, codes=None, market=None, freq=None, start_date=None, end_date=None, use_cache=False, **kw):
        codes = [codes] if isinstance(codes, str) else list(codes or [])
        self.calls.append(('get_klines', tuple(codes), market, freq, str(start_date), str(end_date)))
        t = self.panel.index.get_level_values('time')
        sd = pd.to_datetime(str(start_date)[:8])
        ed = pd.to_datetime(str(end_date)[:8])
        out = self.panel[(t >= sd) & (t <= ed)]
        out = out[out.index.get_level_values('code').isin(codes)]
        return out.reset_index().set_index(['time', 'code'])

    def get_adj_factors(self, market=None, codes=None, start_date=None, end_date=None, use_cache=True):
        f = self.factors
        if codes:
            f = f[f['code'].isin(list(codes))]
        return f.reset_index(drop=True)

    def _apply_adjustment(self, df, market, adj_type):
        if df.empty:
            return df
        adj_type = {'front': 'front', 'qfq': 'front', 'back': 'back', 'hfq': 'back'}.get(str(adj_type).lower())
        out = df.copy()
        f = self.factors[self.factors['code'].isin(out.index.get_level_values('code').unique())].copy()
        f['time'] = pd.to_datetime(f['date'].astype(str), format='%Y%m%d')
        cols = [c for c in ('open', 'high', 'low', 'close', 'vwap') if c in out.columns]
        for code, grp in out.groupby(level='code'):
            fc = f[f['code'] == code].set_index('time')['adj_factor'].sort_index()
            if fc.empty:
                continue
            g = grp.reset_index()
            g['time'] = pd.to_datetime(g['time']).dt.tz_localize(None).dt.normalize()
            m = pd.merge_asof(g.sort_values('time'), fc.rename('factor').reset_index().sort_values('time'), on='time', direction='backward')
            ratio = m['factor'].to_numpy() / (float(fc.iloc[-1]) if adj_type == 'front' else float(fc.iloc[0]))
            for c in cols:
                out.loc[grp.index, c] = grp[c].to_numpy() * ratio
        return out


def _factors(codes=CODES):
    """两只标的各自的复权因子：600000 在第 60 天除权（因子跳变），000001 全程不变。"""
    rows = []
    for code in codes:
        base = 3.0 if code.endswith('SH') else 1.0
        for d in DAYS:
            f = base * (1.5 if (code.endswith('SH') and d >= DAYS[60]) else 1.0)
            rows.append((code, int(d.strftime('%Y%m%d')), f))
    return pd.DataFrame(rows, columns=['code', 'date', 'adj_factor'])


def _load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def di():
    import finhack.library.data as D
    fake = _FakeDI(_raw(), _factors())
    return fake


class TestEmbellish:
    def test_columns_and_adjustment(self, di):
        from finhack.factor.default import baseFields as B
        out = B.embellish(di, _raw(), 'cn_stock', '1d')
        for c in ('open', 'high', 'low', 'close', 'volume', 'amount', 'vwap', 'returns', 'close_hfq', 'open_hfq'):
            assert c in out.columns, c
        raw = _raw()
        # vwap = amount / volume × 10（A 股行情的量是手），并随价格同口径前复权（000001 因子不变；600000 除权前 ×1/1.5）
        vwap_raw = raw['amount'] / raw['volume'] * 10
        assert np.allclose(out.xs('000001.SZ', level='code')['vwap'].to_numpy(), vwap_raw.xs('000001.SZ', level='code').to_numpy())
        v600 = out.xs('600000.SH', level='code')['vwap'].to_numpy()
        r600 = vwap_raw.xs('600000.SH', level='code').to_numpy()
        assert np.allclose(v600[:60], r600[:60] / 1.5) and np.allclose(v600[60:], r600[60:])
        # 000001 因子全程不变：前复权 = 原始价；600000 第 60 天除权：前复权把之前的价缩小 1/1.5、后复权把之后的价放大 1.5
        a = out.xs('000001.SZ', level='code')
        assert np.allclose(a['close'].to_numpy(), raw.xs('000001.SZ', level='code')['close'].to_numpy())
        b, rb = out.xs('600000.SH', level='code'), raw.xs('600000.SH', level='code')
        assert np.allclose(b['close'].to_numpy()[:60], rb['close'].to_numpy()[:60] / 1.5)
        assert np.allclose(b['close'].to_numpy()[60:], rb['close'].to_numpy()[60:])
        assert np.allclose(b['close_hfq'].to_numpy()[:60], rb['close'].to_numpy()[:60])
        assert np.allclose(b['close_hfq'].to_numpy()[60:], rb['close'].to_numpy()[60:] * 1.5)
        # returns 在除权日不跳变（前复权口径下连续）
        assert abs(b['returns'].iloc[61]) < 0.2

    def test_same_values_as_before_refactor(self, di):
        """口径与 factor init 原来的内联实现逐值相同（这里把原来的那几行原样抄一遍当参照）。"""
        from finhack.factor.default import baseFields as B
        df = _raw()
        df['vwap'] = df['amount'] / df['volume'].replace(0, np.nan) * B.VWAP_SCALE.get('cn_stock', 1.0)
        raw = df.copy()
        df = di._apply_adjustment(df, 'cn_stock', B.ADJ)
        hfq = di._apply_adjustment(raw, 'cn_stock', 'back')
        for c in ('open', 'high', 'low', 'close', 'vwap'):
            df[f'{c}_hfq'] = hfq[c]
        df['returns'] = df.groupby('code')['close'].pct_change()
        ref = df[[c for c in B.FIELDS + B.HFQ_FIELDS if c in df.columns]]
        got = B.embellish(di, _raw(), 'cn_stock', '1d')
        assert list(got.columns) == list(ref.columns)
        pd.testing.assert_frame_equal(got, ref)

    def test_market_without_adjustment_keeps_raw_prices(self):
        from finhack.factor.default import baseFields as B
        fake = _FakeDI(_raw(), _factors().iloc[0:0])
        out = B.embellish(fake, _raw(), 'us_stock', '1d')
        assert 'close_hfq' not in out.columns
        assert np.allclose(out['close'].to_numpy(), _raw()['close'].to_numpy())


class TestBaseGroupTemplate:
    @pytest.fixture
    def mod(self, monkeypatch, di):
        import finhack.library.data as D
        monkeypatch.setattr(D, 'get_data_interface', lambda *a, **k: di)
        return _load(os.path.join(IND, '_common', 'x1d', 'mix_ohlcv.py'), 'mix_ohlcv_b57')

    def test_matches_factor_init_values(self, mod, di):
        from finhack.factor.default import baseFields as B
        saved = {}

        def save(df, cols, market=None, freq=None, factor_type=None):
            for c in cols:
                saved.setdefault(c, []).append(df[c])

        di.save_factors = save
        for code in CODES:
            B.build_base_fields(di, code, 'cn_stock', '1d', '20240102', '20240628')
        out = mod.ohlcv(pd.DataFrame(), ['20240102', '20240628', 'cn_stock', '1d']).set_index(['time', 'code'])
        for c in ('open', 'high', 'low', 'close', 'volume', 'amount'):
            ref = pd.concat(saved[c]).sort_index()
            assert len(ref) == len(out) and np.allclose(out[c].sort_index().to_numpy(), ref.to_numpy(), equal_nan=True), c

    def test_adj_factor_aligned_to_trade_dates(self, mod, di):
        out = mod.ohlcv(pd.DataFrame(), ['20240102', '20240628', 'cn_stock', '1d'])
        out = out[out['code'] == '600000.SH'].sort_values('time')
        assert out['adj_factor'].notna().all()
        assert out['adj_factor'].iloc[0] == 3.0 and out['adj_factor'].iloc[-1] == 4.5

    def test_market_and_freq_come_from_engine_not_hardcoded(self, mod, di):
        mod.ohlcv(pd.DataFrame(), ['20240102', '20240628', 'us_stock', '1d'])
        kinds = {c[0] for c in di.calls}
        assert 'get_klines' in kinds
        assert all(c[2] == 'us_stock' and c[3] == '1d' for c in di.calls if c[0] == 'get_klines')

    def test_short_params_fall_back_to_cn_stock_1d(self, mod, di):
        mod.ohlcv(pd.DataFrame(), ['20240102', '20240628'])
        assert all(c[2] == 'cn_stock' and c[3] == '1d' for c in di.calls if c[0] == 'get_klines')

    def test_codes_taken_from_input_frame_not_its_prices(self, mod, di):
        """引擎传进来的帧可能是已经复过权的（来自因子库）：只借用标的清单，价格必须重新从行情接口取原始价。"""
        src = _raw(['600000.SH'])
        src['close'] = 999.0
        out = mod.ohlcv(src, ['20240102', '20240628', 'cn_stock', '1d'])
        assert set(out['code']) == {'600000.SH'}
        raw_close = _raw().xs('600000.SH', level='code')['close'].to_numpy()
        assert not np.allclose(out['close'].to_numpy(), 999.0)
        assert np.allclose(out.sort_values('time')['close'].to_numpy()[60:], raw_close[60:])     # 第 60 天后前复权 = 原始价

    def test_no_data_gives_empty_frame_with_expected_columns(self, mod, di):
        out = mod.ohlcv(pd.DataFrame(), ['20300101', '20301231', 'cn_stock', '1d'])
        assert out.empty and list(out.columns) == mod.BASE_COLS

    def test_engine_can_still_parse_which_fields_the_module_outputs(self, monkeypatch):
        import finhack.factor.default.indicatorEngine as E
        monkeypatch.setattr(E, 'INDICATORS_DIR', IND + '/')
        E.indicatorEngine.getIndicatorInfo.cache_clear()
        for name, fn in (('close_0', 'ohlcv'), ('adj_factor_0', 'ohlcv'), ('amount_0', 'ohlcv'), ('open_0', 'ohlcv')):
            info = E.indicatorEngine.getIndicatorInfo(name, 'cn_stock', '1d')
            assert info[0] == 'mix_ohlcv' and info[1] == fn, (name, info[:2])
            assert name.rsplit('_', 1)[0] in info[3] and info[4] == [], (name, info[3], info[4])


class TestEngine:
    def test_mix_guard_lets_base_group_through_and_keeps_blocking_others(self):
        import finhack.factor.default.indicatorEngine as E
        assert E.indicatorEngine._isBaseGroup(['close_0', 'high_0', 'low_0', 'open_0', 'volume_0']) is True
        assert E.indicatorEngine._isBaseGroup(['adj_factor_0', 'amount_0', 'close_0']) is True
        assert E.indicatorEngine._isBaseGroup(['basic_0']) is False
        assert E.indicatorEngine._isBaseGroup(['close_0', 'peTtm_0']) is False
        assert E.indicatorEngine._isBaseGroup([]) is False
        assert E.indicatorEngine._isBaseGroup(['close_1']) is False

    def test_mix_function_gets_four_params_end_to_end(self, monkeypatch, tmp_path):
        """引擎真的把 market / freq 追加到 p 里：用一个把 p 写进输出列的 mix 模块验证。"""
        import finhack.factor.default.indicatorEngine as E
        ind = tmp_path / 'indicators' / '_common' / 'x1d'
        ind.mkdir(parents=True)
        (ind / 'mix_demo.py').write_text(
            "import pandas as pd\n\n\ndef demo(df, p):\n"
            "    df = pd.DataFrame({'time': df.index.get_level_values('time'), 'code': df.index.get_level_values('code')})\n"
            "    df['DEMO'] = float(len(p))\n    df['NPARAM'] = '|'.join(str(x) for x in p)\n    return df\n", encoding='utf-8')
        monkeypatch.setattr(E, 'INDICATORS_DIR', str(tmp_path / 'indicators') + '/')
        monkeypatch.setattr(E, 'CONFIG_DIR', str(tmp_path) + '/')
        E.indicatorEngine.getIndicatorInfo.cache_clear()
        panel = _raw()
        monkeypatch.setattr(E.indicatorEngine, '_load_inputs', staticmethod(lambda *a, **k: iter([panel.copy()])))
        seen = {}
        monkeypatch.setattr(E.factorManager, 'saveFactors', staticmethod(lambda df, names, *a, **k: seen.update(df=df, names=list(names)) or df))
        E.indicatorEngine.computeIndicator('cn_stock', '1d', ['DEMO_0'], 1, '20240102', '20240628', [], True)
        assert seen['names'] == ['DEMO_0'] and seen['df']['DEMO_0'].iloc[0] == 4.0
        got = seen['df']['NPARAM'].iloc[0].split('|')
        assert got[2:] == ['cn_stock', '1d'] and got[1] == '20240628' and len(got) == 4, got

    def test_loader_logs_fallback_to_zero_suffix_files(self, tmp_path, caplog):
        from finhack.library.data import DataInterface
        interface = DataInterface(project_path=str(tmp_path))
        try:
            d = os.path.join(interface.factors_data_dir, 'matrix', 'cn_stock', '1d', '2024', '000001.SZ')
            os.makedirs(d)
            idx = pd.bdate_range('2024-01-02', periods=5)
            idx.name = 'time'
            pd.Series(1.0, index=idx, name='close').to_pickle(os.path.join(d, 'close_0.pkl'))
            pd.Series(2.0, index=idx, name='high').to_pickle(os.path.join(d, 'high.pkl'))
            with caplog.at_level(logging.INFO, logger='finhack.library.data'):
                df = interface.get_factors(['close', 'high'], ['000001.SZ'], 'cn_stock', '1d', '2024-01-01', '2024-12-31',
                                           factor_type='matrix', use_cache=False)
            assert sorted(df.columns) == ['close', 'high'] and len(df) == 5
            msgs = [r.getMessage() for r in caplog.records]
            assert any('close' in m and '_0.pkl' in m for m in msgs), msgs
            assert not any('high' in m and '_0.pkl' in m for m in msgs), msgs
        finally:
            interface.thread_pool.shutdown(wait=False)


class TestFastAdjustment:
    def test_fast_adjustment_equals_per_symbol_version(self, tmp_path):
        """【B66】整表向量化的 _apply_adjustment_fast 与逐标的的 _apply_adjustment 逐值相同（真实的 DataInterface + 复权因子 CSV）。"""
        from finhack.library.data import DataInterface
        interface = DataInterface(project_path=str(tmp_path))
        try:
            ref = os.path.join(interface.reference_data_dir, 'cn_stock')
            os.makedirs(ref)
            days = pd.bdate_range('2024-01-02', periods=40)
            rows = [(c, int(d.strftime('%Y%m%d')), (6.0 if (c.endswith('SH') and d >= days[20]) else 2.0) if c.endswith('SH') else 1.0)
                    for c in ('000001.SZ', '600000.SH') for d in days[10:]]                 # 前十天没有因子
            pd.DataFrame(rows, columns=['code', 'date', 'adj_factor']).to_csv(os.path.join(ref, 'cn_stock_adj.csv'), index=False)
            idx = pd.MultiIndex.from_product([days, ['000001.SZ', '600000.SH', '300001.SZ']], names=['time', 'code'])
            df = pd.DataFrame({'open': 1.0, 'high': 2.0, 'low': 0.5, 'close': 1.5, 'vwap': 1.2, 'volume': 10.0}, index=idx)
            slow = interface._apply_adjustment
            for t in ('front', 'back', 'qfq', 'hfq', 'none'):
                ref = slow(df.copy(), 'cn_stock', t)
                # 整表版出任何错都会退回逐标的版——这里把退路堵死，确认它真的是自己算出来的
                def _no_fallback(*a, **k):
                    raise AssertionError('整表版退回了逐标的版')
                interface._apply_adjustment = _no_fallback
                got = interface._apply_adjustment_fast(df.copy(), 'cn_stock', t)
                interface._apply_adjustment = slow
                pd.testing.assert_frame_equal(ref, got, check_exact=True)
            f = interface._apply_adjustment_fast(df.copy(), 'cn_stock', 'front')
            assert f.loc[(days[9], '000001.SZ'), 'close'] == 1.5 and f.loc[(days[10], '000001.SZ'), 'close'] == 1.5   # 首个因子日之前：保持原价（与逐标的版相同）
            assert f.loc[(days[15], '600000.SH'), 'close'] == 1.5 * 2.0 / 6.0 and f.loc[(days[30], '600000.SH'), 'close'] == 1.5
            assert (f.xs('300001.SZ', level='code')['close'] == 1.5).all()
            b = interface._apply_adjustment_fast(df.copy(), 'cn_stock', 'back')
            assert b.loc[(days[15], '600000.SH'), 'close'] == 1.5 and b.loc[(days[30], '600000.SH'), 'close'] == 1.5 * 3.0
        finally:
            interface.thread_pool.shutdown(wait=False)
