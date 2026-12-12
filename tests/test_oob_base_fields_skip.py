# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，走查 B52）：基础字段已是最新时，指标引擎不再每次重算「虚拟基础字段组」。

背景：indicatorEngine.computeIndicatorBatch 每次都会把被依赖的基础字段（close / high / low / open / volume…）
当成一组「虚拟指标」重算一遍，最后一个时间区间不管存不存在都算——全市场行情加载一遍。只入库了几只股票的
新用户每跑一次 factor run 都要白等几分钟（实测 282～376 秒、峰值 3.9GB）；生产每日指标任务也要每天多花 40 秒。
现在这一层先判断「请求的区间内是不是已经最新」，是就整层跳过；缺字段、pkl 落后于行情、取不到行情……都照原样算
（每天第一次运行、新项目、自愈场景的行为不变）。

零网络、不碰生产配置：runtime 用 conftest 的桩；因子库是临时目录；行情接口是记录桩。
"""
import datetime as _dt
import os
import types

import numpy as np
import pandas as pd
import pytest

FIELDS = ['close', 'high', 'low', 'open', 'volume']
CODES = ['000001.SZ', '600000.SH']


def _days(end, n):
    return pd.bdate_range(end=end, periods=n)


def _write_fields(root, year, codes, last_day, fields=FIELDS, skip=()):
    """在临时因子库里给若干标的写基础字段 pkl（索引到最后一天 last_day）。"""
    idx = _days(last_day, 60)
    for c in codes:
        d = root / 'factors' / 'matrix' / 'cn_stock' / '1d' / str(year) / c
        d.mkdir(parents=True, exist_ok=True)
        for f in fields:
            if (c, f) in skip:
                continue
            pd.Series(np.linspace(10, 11, len(idx)), index=idx, name=f + '_0').to_pickle(d / (f + '_0.pkl'))


class _FakeDI:
    """假行情接口：按请求的 end_date 返回该标的在这之前的最后一个交易日（没有就返回空表）。"""

    def __init__(self, bars_by_code, raise_for=()):
        self.bars_by_code = {k: sorted(pd.Timestamp(v) for v in (vals if isinstance(vals, (list, tuple)) else [vals]))
                             for k, vals in bars_by_code.items()}
        self.raise_for = set(raise_for)
        self.calls = []

    def get_klines(self, codes=None, market=None, freq=None, start_date=None, end_date=None, use_cache=False, **kw):
        code = codes[0]
        self.calls.append(code)
        if code in self.raise_for:
            raise RuntimeError('行情接口不可用')
        end = pd.Timestamp(str(end_date)[:10])
        bars = [b for b in self.bars_by_code.get(code, []) if b <= end]
        if not bars:
            return pd.DataFrame()
        return pd.DataFrame({'close': [1.0]}, index=pd.MultiIndex.from_arrays([[bars[-1]], [code]], names=['time', 'code']))


@pytest.fixture
def fm(monkeypatch, tmp_path):
    import finhack.factor.default.factorManager as F
    monkeypatch.setattr(F, 'DATA_DIR', str(tmp_path))
    holder = {'di': None}

    def _get_di(*a, **k):
        return holder['di']

    monkeypatch.setattr(F, 'get_data_interface', _get_di)
    return F, tmp_path, holder


class TestBaseFieldsUpToDate:
    def test_empty_library_is_not_up_to_date(self, fm):
        F, _root, holder = fm
        holder['di'] = _FakeDI({'000001.SZ': '2024-03-29'})
        assert F.factorManager.baseFieldsUpToDate(['close_0', 'high_0'], 'cn_stock', '1d', '20240101', '20240331') is False

    def test_up_to_date_when_pkl_reaches_the_last_bar(self, fm):
        F, root, holder = fm
        _write_fields(root, 2024, CODES, '2024-03-29')
        holder['di'] = _FakeDI({c: '2024-03-29' for c in CODES})
        assert F.factorManager.baseFieldsUpToDate([f + '_0' for f in FIELDS], 'cn_stock', '1d', '20240101', '20240331') is True
        assert sorted(holder['di'].calls) == sorted(CODES), '每只抽样标的取一次行情'

    def test_pkl_behind_the_last_bar_is_not_up_to_date(self, fm):
        """每天第一次运行：行情到了 03-29，pkl 还停在 03-28 → 照原来的方式重算。"""
        F, root, holder = fm
        _write_fields(root, 2024, CODES, '2024-03-28')
        holder['di'] = _FakeDI({c: '2024-03-29' for c in CODES})
        assert F.factorManager.baseFieldsUpToDate([f + '_0' for f in FIELDS], 'cn_stock', '1d', '20240101', '20240331') is False

    def test_missing_field_or_missing_stock_is_not_up_to_date(self, fm):
        F, root, holder = fm
        _write_fields(root, 2024, CODES, '2024-03-29', skip=(('000001.SZ', 'volume'),))
        holder['di'] = _FakeDI({c: '2024-03-29' for c in CODES})
        assert F.factorManager.baseFieldsUpToDate([f + '_0' for f in FIELDS], 'cn_stock', '1d', '20240101', '20240331') is False
        _write_fields(root, 2023, ['000001.SZ'], '2023-12-29')
        _write_fields(root, 2023, ['600000.SH'], '2023-12-29', fields=['close'])          # 这一只只入库了 close
        holder['di'] = _FakeDI({c: ['2023-12-29', '2024-03-29'] for c in CODES})
        assert F.factorManager.baseFieldsUpToDate(['close_0', 'high_0'], 'cn_stock', '1d', '20230101', '20231231') is False
        assert F.factorManager.baseFieldsUpToDate(['close_0'], 'cn_stock', '1d', '20230101', '20231231') is True, '只查 close 时两只都齐'

    def test_suspended_stock_is_judged_by_its_own_bars(self, fm):
        """长期停牌的标的这一年没有行情：只要 pkl 在就不算「落后」，不因为它天天触发全量重算。"""
        F, root, holder = fm
        _write_fields(root, 2024, CODES, '2024-03-29')
        holder['di'] = _FakeDI({'000001.SZ': '2024-03-29', '600000.SH': '2023-12-29'})     # 后一只 2024 年没有行情
        assert F.factorManager.baseFieldsUpToDate([f + '_0' for f in FIELDS], 'cn_stock', '1d', '20240101', '20240331') is True

    def test_klines_failure_or_bad_dates_fall_back_to_recompute(self, fm):
        F, root, holder = fm
        _write_fields(root, 2024, CODES, '2024-03-29')
        holder['di'] = _FakeDI({c: '2024-03-29' for c in CODES}, raise_for={'000001.SZ'})
        assert F.factorManager.baseFieldsUpToDate([f + '_0' for f in FIELDS], 'cn_stock', '1d', '20240101', '20240331') is False
        holder['di'] = _FakeDI({c: '2024-03-29' for c in CODES})
        for sd, ed in (('', ''), ('2024-01-01', ''), ('now', ''), ('20240101', 'now')):
            assert F.factorManager.baseFieldsUpToDate(['close_0'], 'cn_stock', '1d', sd, ed) is False, (sd, ed)

    def test_every_year_in_range_must_be_up_to_date(self, fm):
        F, root, holder = fm
        _write_fields(root, 2023, CODES, '2023-12-29')
        bars = {c: ['2023-12-29', '2024-03-29'] for c in CODES}
        holder['di'] = _FakeDI(bars)
        assert F.factorManager.baseFieldsUpToDate(['close_0'], 'cn_stock', '1d', '20230101', '20240331') is False, '2024 年还没有'
        _write_fields(root, 2024, CODES, '2024-03-28')
        assert F.factorManager.baseFieldsUpToDate(['close_0'], 'cn_stock', '1d', '20230101', '20240331') is False, '2024 年落后一天'
        _write_fields(root, 2024, CODES, '2024-03-29')
        assert F.factorManager.baseFieldsUpToDate(['close_0'], 'cn_stock', '1d', '20230101', '20240331') is True
        holder['di'] = _FakeDI({'000001.SZ': ['2023-12-29', '2024-03-29'], '600000.SH': ['2023-12-29']})   # 后一只 2024 年停牌
        assert F.factorManager.baseFieldsUpToDate(['close_0'], 'cn_stock', '1d', '20230101', '20240331') is True
        _write_fields(root, 2024, ['600000.SH'], '2024-03-28', fields=['close'])
        holder['di'] = _FakeDI({'000001.SZ': ['2023-12-29', '2024-03-29'], '600000.SH': ['2023-12-29', '2024-03-29']})
        assert F.factorManager.baseFieldsUpToDate(['close_0'], 'cn_stock', '1d', '20230101', '20240331') is False, '有一只标的的 pkl 落后于它自己的行情 → 重算'

    def test_blank_end_date_means_today(self, fm):
        F, root, holder = fm
        today = _dt.date.today().strftime('%Y-%m-%d')
        # 「昨天」若是周末 / 没有 bar 的日子，_write_fields（bdate_range）写不到那一天，会和假行情的最后一根对不上
        # ——12-13（周日）全量回归时这条红过；取「昨天（含）之前最近的一个工作日」（2026-12-13）
        last = _days((pd.Timestamp(today) - pd.Timedelta(days=1)).strftime('%Y-%m-%d'), 1)[0]
        y = last.year
        _write_fields(root, y, CODES, last.strftime('%Y-%m-%d'), fields=['close'])
        holder['di'] = _FakeDI({c: last.strftime('%Y-%m-%d') for c in CODES})
        assert F.factorManager.baseFieldsUpToDate(['close_0'], 'cn_stock', '1d', '%d0101' % y, '') is True


class TestEngineSkipsFreshBaseFields:
    @pytest.fixture
    def engine(self, monkeypatch):
        import finhack.factor.default.indicatorEngine as E
        monkeypatch.setattr(E, 'INDICATORS_DIR', os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                                              'finhack', 'widgets', 'templates', 'empty_project', 'indicators') + '/')
        E.indicatorEngine.getIndicatorInfo.cache_clear()
        E.indicatorEngine.getIndicatorList.cache_clear()
        state = {'levels': [], 'uptodate_calls': []}

        def by_level(market, freq, parallel_group, *a, **k):
            state['levels'].append([list(g) for g in parallel_group])

        monkeypatch.setattr(E.indicatorEngine, 'computeIndicatorByLevelGroup', by_level)
        yield E, state
        E.indicatorEngine.getIndicatorInfo.cache_clear()
        E.indicatorEngine.getIndicatorList.cache_clear()

    def test_fresh_base_fields_layer_is_skipped(self, engine, monkeypatch):
        import finhack.factor.default.factorManager as F
        E, state = engine
        calls = []
        monkeypatch.setattr(F.factorManager, 'baseFieldsUpToDate',
                            staticmethod(lambda names, market, freq, start_date, end_date: calls.append((tuple(names), start_date, end_date)) or True))
        stats = E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', ['EMA_90_0', 'RSI_0'], process_num=1,
                                                        start_date='20240101', end_date='20241231', code_list=[])
        assert stats['base_fields_skipped'] is True
        assert len(calls) == 1
        assert sorted(n.rsplit('_', 1)[0] for n in calls[0][0]) == ['close', 'high', 'low', 'open', 'volume']
        assert calls[0][1:] == ('20240101', '20241231')
        base_layers = [lv for lv in state['levels'] if all(n.endswith('_0') and n.rsplit('_', 1)[0] in ('close', 'high', 'low', 'open', 'volume') for g in lv for n in g)]
        assert base_layers == [], '基础字段已是最新时不应再提交这一层：%s' % state['levels']
        assert state['levels'], '真正的指标层照常提交'

    def test_stale_base_fields_layer_is_still_computed(self, engine, monkeypatch):
        import finhack.factor.default.factorManager as F
        E, state = engine
        monkeypatch.setattr(F.factorManager, 'baseFieldsUpToDate', staticmethod(lambda *a, **k: False))
        stats = E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', ['EMA_90_0', 'RSI_0'], process_num=1,
                                                        start_date='20240101', end_date='20241231', code_list=[])
        assert stats['base_fields_skipped'] is False
        assert len(state['levels']) == stats['levels'] == 2, state['levels']
        assert sorted(state['levels'][0][0]) == sorted(f + '_0' for f in FIELDS)

    def test_no_date_range_keeps_old_behaviour(self, engine, monkeypatch):
        """不带起始日期（或写法不对）时不做判断，照原来的方式算。"""
        import finhack.factor.default.factorManager as F
        E, state = engine
        calls = []
        monkeypatch.setattr(F.factorManager, 'baseFieldsUpToDate',
                            staticmethod(lambda *a, **k: calls.append(a) or True))
        stats = E.indicatorEngine.computeIndicatorBatch('cn_stock', '1d', ['EMA_90_0'], process_num=1,
                                                        start_date='', end_date='', code_list=[])
        assert calls == [] and stats['base_fields_skipped'] is False and len(state['levels']) == 2
