# -*- coding: utf-8 -*-
"""因子输入的预热段补全（F12 对赌回归，2026-12-20）。

背景：`indicatorEngine._load_inputs` 是「因子库优先，库里只要有一条就不再回退 K 线」（461981c，12-10）。
us_stock 的因子库只入库了 2026 一年，而指标窗口从上一年起算（预热一年）：库里没有 2025 → 预热段
静默丢失 → 默认周期 90 的 RSI / MA / ATR 等在 2026 开头约 90 根全是 NaN（13,060 只标的同病；
对账用例 factorrsius_us_1d 自 12-13 起零成交——12-12 那份 pkl 是库里为空时走 K 线直算的，带 2025 预热）。

修复：库里最早的 bar 距窗口起点超过 10 天时，窗口前段用 get_klines 补上（库里有的时间段仍以库为准）。
对赌：库只给 2026、K 线有 2025+2026 → 输出必须含 2025 的行，且 K 线只取 [起点, 库最早日前一天]。
"""
import pandas as pd
import pytest

import conftest  # noqa: F401  (runtime 桩)

CODES = ['AAPL', 'MSFT']


def _frame(days, codes=CODES):
    idx = pd.MultiIndex.from_product([days, codes], names=['time', 'code'])
    return pd.DataFrame({'close': [100.0 + i for i in range(len(idx))]}, index=idx)


class _FakeDI:
    """假数据接口：内存持有 K 线，按 codes / 日期切片，并记录每次调用的参数。"""

    def __init__(self, klines):
        self.klines = klines
        self.calls = []

    def get_klines(self, codes=None, market=None, freq=None, start_date=None, end_date=None, use_cache=False):
        self.calls.append((codes, start_date, end_date))
        df = self.klines
        if codes:
            df = df[df.index.get_level_values('code').isin(codes)]
        days = df.index.get_level_values('time')
        lo, hi = pd.Timestamp(start_date), pd.Timestamp(end_date)
        return df[(days >= lo) & (days <= hi)].copy()


def _engine(monkeypatch, lib_frames, di):
    import finhack.factor.default.factorManager as fm
    import finhack.factor.default.indicatorEngine as ie
    import finhack.library.data as data_mod
    monkeypatch.setattr(fm.factorManager, 'loadFactorsAuto', staticmethod(lambda **kw: iter(lib_frames)))
    monkeypatch.setattr(data_mod, 'get_data_interface', lambda *a, **k: di)
    return ie.indicatorEngine


def _collect(eng, **kw):
    frames = list(eng._load_inputs(kw.pop('load_fields', ['close']), 'ts', kw.pop('code_list', None),
                                   'us_stock', '1d', **kw))
    return pd.concat(frames) if frames else pd.DataFrame()


def test_library_covering_only_later_year_gets_leading_warmup_from_klines(monkeypatch):
    """对赌主断言：库里只有 2026、窗口从 2025-01-02 起 → 输出含 2025 的行，且 K 线只补到 2026-01-01。"""
    lib = _frame(pd.bdate_range('2026-01-02', '2026-02-13'))
    di = _FakeDI(_frame(pd.bdate_range('2025-01-02', '2026-02-13')))
    eng = _engine(monkeypatch, [lib], di)

    out = _collect(eng, start_date='20250102', end_date='20260213')

    years = set(out.index.get_level_values('time').year)
    assert years == {2025, 2026}, f'预热段丢失: 年份={years}'
    n_2025 = int((out.index.get_level_values('time').year == 2025).sum())
    assert n_2025 == len(pd.bdate_range('2025-01-02', '2025-12-31')) * len(CODES)
    lead = out[out.index.get_level_values('time') < pd.Timestamp('2026-01-02')]
    assert lead['close'].notna().all() and len(lead) == n_2025 + 1 * len(CODES)   # 含 2026-01-01 一根
    assert di.calls == [(CODES, '20250102', '20260101')]                          # 只取 [起点, 库最早日前一天]
    assert not out.index.duplicated().any()


def test_library_starting_at_window_start_does_not_touch_klines(monkeypatch):
    """对照：库从窗口起点就有数据（cn_stock 这类整库在的市场）→ 不多打一次 K 线。"""
    di = _FakeDI(_frame(pd.bdate_range('2025-01-02', '2026-02-13')))
    eng = _engine(monkeypatch, [_frame(pd.bdate_range('2025-01-02', '2026-02-13'))], di)

    out = _collect(eng, start_date='20250102', end_date='20260213')

    assert di.calls == []
    assert len(out) == len(pd.bdate_range('2025-01-02', '2026-02-13')) * len(CODES)


def test_empty_library_still_falls_back_to_whole_window_klines(monkeypatch):
    """对照：库里什么都没有 → 整窗 K 线直读（原回退路径不变）。"""
    di = _FakeDI(_frame(pd.bdate_range('2025-01-02', '2026-02-13')))
    eng = _engine(monkeypatch, [None, pd.DataFrame()], di)

    out = _collect(eng, start_date='20250102', end_date='20260213')

    assert di.calls == [(None, '20250102', '20260213')]
    assert set(out.index.get_level_values('time').year) == {2025, 2026}


def test_leading_fill_uses_the_codes_of_the_library_chunk(monkeypatch):
    """库里按代码分块产出时，补预热只取本块的代码（不全市场拉一遍）。"""
    lib = _frame(pd.bdate_range('2026-01-02', '2026-02-13'), codes=['MSFT'])
    di = _FakeDI(_frame(pd.bdate_range('2025-01-02', '2026-02-13')))
    eng = _engine(monkeypatch, [lib], di)

    out = _collect(eng, start_date='20250102', end_date='20260213')

    assert di.calls == [(['MSFT'], '20250102', '20260101')]
    assert set(out.index.get_level_values('code')) == {'MSFT'}


def test_missing_leading_klines_degrades_to_library_only(monkeypatch):
    """K 线也补不出预热段（上一年没行情）→ 只给库里的数据，不抛异常。"""
    lib = _frame(pd.bdate_range('2026-01-02', '2026-02-13'))
    di = _FakeDI(_frame(pd.bdate_range('2026-01-02', '2026-02-13')))      # K 线也只有 2026
    eng = _engine(monkeypatch, [lib], di)

    out = _collect(eng, start_date='20250102', end_date='20260213')

    assert di.calls == [(CODES, '20250102', '20260101')]
    assert set(out.index.get_level_values('time').year) == {2026}


def test_leading_fill_is_merged_with_library_into_one_frame(monkeypatch):
    """对赌（F12b，2026-12-20 晚）：补段与库段必须是**同一帧**。

    消费端（computeIndicator）对 `_load_inputs` 每个 yield 的帧独立算指标。F12 首版先 yield 补段、再 yield 库段
    → 2025 段单独算一份，2026 段又单独算一份（默认周期 90 的滚动指标在 2026 开头 89 根仍 NaN，且后者落盘
    覆盖前者）——us_stock 全市场强制重算后 AAPL RSI_0 的 2026-01~04 仍 81/81 NaN 的直接原因。
    上面的 `_collect` 把所有帧 concat 后再断言，恰好把这个缺口盖住了。
    """
    days_2026 = pd.bdate_range('2026-01-02', '2026-06-30')
    lib = pd.concat([_frame(days_2026, codes=CODES[:1]), _frame(days_2026, codes=CODES[1:])])   # 库分两块给
    di = _FakeDI(_frame(pd.bdate_range('2025-01-02', '2026-06-30')))
    eng = _engine(monkeypatch, [lib.iloc[:len(lib) // 2], lib.iloc[len(lib) // 2:]], di)

    frames = list(eng._load_inputs(['close'], 'ts', None, 'us_stock', '1d',
                                   start_date='20250102', end_date='20260630'))

    assert len(frames) == 1, f'补段与库段被拆成 {len(frames)} 帧——指标会在库段开头丢预热'
    df = frames[0]
    assert set(df.index.get_level_values('code')) == set(CODES) and not df.index.duplicated().any()
    assert df.index.equals(df.index.sort_values())
    s = df.xs(CODES[0], level='code')['close']
    ma90 = s.rolling(90).mean()                      # 任意「默认周期 90」的指标语义
    first_lib_day = pd.Timestamp('2026-01-02')
    assert pd.notna(ma90.loc[first_lib_day]), '库段第一天拿不到 2025 的预热'
    assert not ma90.loc[first_lib_day:].isna().any()


def test_without_leading_fill_frames_still_stream_per_chunk(monkeypatch):
    """对照：库覆盖了窗口起点（不需要补段）→ 仍逐帧流式，不合并（1m 按需 / 大库内存行为不变）、不碰 K 线。"""
    days = pd.bdate_range('2026-01-02', '2026-02-13')
    di = _FakeDI(_frame(days))
    chunks = [_frame(days, codes=CODES[:1]), _frame(days, codes=CODES[1:])]
    eng = _engine(monkeypatch, chunks, di)

    frames = list(eng._load_inputs(['close'], 'ts', None, 'us_stock', '1d',
                                   start_date='20260102', end_date='20260213'))

    assert len(frames) == 2 and all(len(f) == len(c) for f, c in zip(frames, chunks))
    assert di.calls == []
