# -*- coding: utf-8 -*-
"""v18（2026-12-15）：factor analys / analys_all 透传分析区间；alphalens 样本过少不再抛 traceback。

  B147  DefaultFactor.analys / analys_all 原来不把 start_date / end_date 传给 factorAnalyzer.analys，
        命令行与 args.conf 的日期被丢掉、恒用函数默认的 2010～2020；现在缺省近三年（end_date='now'，
        与 factor show 的 B17 同口径），给了就原样透传。
  B147  factorAnalyzer.alphalens：alphalens 因样本大量丢弃抛 MaxLossExceededError 时，
        原来一路冒到命令行（整条 traceback + 退出码 1）；现在说明原因、返回 False，
        前面已算完入库的 IC / IR / Sharpe 不受影响。
"""
import datetime as dt
import types

import numpy as np
import pandas as pd
import pytest


class TestB147Dates:
    def _factor(self, monkeypatch, **extra):
        from finhack.factor.default import default_factor as DF, factorAnalyzer as FA, factorManager as FM
        seen = {'analys': [], 'alphalens': []}
        monkeypatch.setattr(FA.factorAnalyzer, 'analys', staticmethod(lambda **kw: seen['analys'].append(kw) or True))
        monkeypatch.setattr(FA.factorAnalyzer, 'alphalens', staticmethod(lambda **kw: seen['alphalens'].append(kw)))
        monkeypatch.setattr(FM.factorManager, 'list_factors', staticmethod(lambda **kw: ['a_1', 'a_2']))
        f = DF.DefaultFactor.__new__(DF.DefaultFactor)
        f.args = types.SimpleNamespace(market='cn_stock', freq='1d', factor='alpha101_001', stock300='', **extra)
        return f, seen

    def test_analys_forwards_explicit_dates_to_both_phases(self, monkeypatch):
        f, seen = self._factor(monkeypatch, start_date='20230101', end_date='20251231')
        f.analys()
        assert len(seen['analys']) == 1 and len(seen['alphalens']) == 1
        assert (seen['analys'][0]['start_date'], seen['analys'][0]['end_date']) == ('20230101', '20251231')   # 修前：函数默认 20100101/20200101
        assert (seen['alphalens'][0]['start_date'], seen['alphalens'][0]['end_date']) == ('20230101', '20251231')
        assert seen['analys'][0]['factor_name'] == 'alpha101_001'

    def test_analys_default_is_last_three_years(self, monkeypatch):
        f, seen = self._factor(monkeypatch)
        f.analys()
        today = dt.date.today()
        assert seen['analys'][0]['start_date'] == (today - dt.timedelta(days=3 * 365)).strftime('%Y%m%d')
        assert seen['analys'][0]['end_date'] == 'now'

    def test_analys_all_forwards_dates_to_every_factor(self, monkeypatch):
        f, seen = self._factor(monkeypatch, start_date='20240101', end_date='20241231')
        f.analys_all()
        assert [k['factor_name'] for k in seen['analys']] == ['a_1', 'a_2']
        assert {(k['start_date'], k['end_date']) for k in seen['analys']} == {('20240101', '20241231')}


class TestB147MaxLoss:
    def _frame(self):
        idx = pd.MultiIndex.from_product([pd.to_datetime(['2024-01-02', '2024-01-03', '2024-01-04']),
                                          ['600000.SH', '600001.SH']], names=['time', 'code'])
        return pd.DataFrame({'close': 10.0, 'f_1': 1.0}, index=idx)      # 因子整段常数 → alphalens 分箱会丢光样本

    def test_max_loss_is_reported_not_raised(self, monkeypatch, capsys):
        al = pytest.importorskip('alphalens')
        from alphalens.utils import MaxLossExceededError
        from finhack.factor.default import factorAnalyzer as FA

        def boom(**kw):
            raise MaxLossExceededError('max_loss (35.0%) exceeded 98.8%, consider increasing it.')
        monkeypatch.setattr(al.utils, 'get_clean_factor_and_forward_returns', boom)
        monkeypatch.setattr(FA, 'industry_mode', lambda m: 'none')
        from finhack.factor.default import factorManager as FM
        frame = self._frame()
        monkeypatch.setattr(FM.factorManager, 'loadFactors',
                            staticmethod(lambda **kw: frame[['close']].copy()))      # 传了 df：引擎只补 close
        out = FA.factorAnalyzer.alphalens('f_1', df=frame[['f_1']], market='us_stock', start_date='20240101', end_date='20240131')
        assert out is False                                           # 修前：异常冒出来、命令行退出码 1
        assert 'alphalens 全景跳过' in capsys.readouterr().out

    def test_tie_heavy_factor_falls_back_to_equal_width_bins(self, monkeypatch, capsys):
        """排名类因子每天大量并列：默认等频分箱（pd.qcut）整日落空 → MaxLoss；应自动改等宽 5 档分箱重试成功。"""
        al = pytest.importorskip('alphalens')
        from finhack.factor.default import factorAnalyzer as FA, factorManager as FM
        from alphalens.utils import get_clean_factor_and_forward_returns
        days = pd.bdate_range('2024-01-02', periods=40)
        codes = [f'{600000 + i}.SH' for i in range(30)]
        rng = np.random.default_rng(0)
        idx = pd.MultiIndex.from_product([days, codes], names=['time', 'code'])
        # 每天只有 3 种取值（并列 ~93%），且与次日收益正相关：分组 2 涨、0 跌
        grp = pd.Series([i % 3 for _ in days for i in range(30)], index=idx)
        ret = (grp - 1) * 0.01 + rng.normal(0, 0.001, len(idx))
        # 价格按分组次日收益走：close[t+1] = close[t] * (1 + ret[t])
        prices_wide = pd.DataFrame(10.0, index=days, columns=codes)
        r = ret.unstack('code').shift(-1).fillna(0)
        for k in range(1, len(days)):
            prices_wide.iloc[k] = prices_wide.iloc[k - 1] * (1 + r.iloc[k - 1])
        frame = pd.DataFrame({'time': idx.get_level_values(0), 'code': idx.get_level_values(1),
                              'close': prices_wide.stack().reindex(idx).values,
                              'f_tie': (grp - 1) * 0.5})
        monkeypatch.setattr(FA, 'industry_mode', lambda m: 'none')
        monkeypatch.setattr(FM.factorManager, 'loadFactors', staticmethod(lambda **kw: frame.set_index(['time', 'code']).copy()))
        seen = []
        real = get_clean_factor_and_forward_returns

        def spy(**kw):
            seen.append((kw.get('quantiles', 'default'), kw.get('bins')))
            return real(**kw)
        monkeypatch.setattr(al.utils, 'get_clean_factor_and_forward_returns', spy)
        out = FA.factorAnalyzer.alphalens('f_tie', market='us_stock')
        assert out is None                                          # 走完整个全景（没有「跳过」）
        assert seen == [('default', None), (None, 5)]               # 第一次等频失败，第二次等宽 5 档
        assert '已改用等宽 5 档分箱' in capsys.readouterr().out

    def test_loadfactors_receives_dates_when_loading_itself(self, monkeypatch):
        from finhack.factor.default import factorAnalyzer as FA, factorManager as FM
        pytest.importorskip('alphalens')
        seen = {}

        def fake_load(**kw):
            seen.update(kw)
            return pd.DataFrame()
        monkeypatch.setattr(FM.factorManager, 'loadFactors', staticmethod(fake_load))
        FA.factorAnalyzer.alphalens('f_1', market='cn_stock', start_date='20230101', end_date='20251231')
        assert (seen['start_date'], seen['end_date']) == ('20230101', '20251231')   # 修前：不收日期、全量加载
        monkeypatch.setattr(FM.factorManager, 'loadFactors', staticmethod(fake_load))
        seen.clear()
        FA.factorAnalyzer.alphalens('f_1', market='cn_stock')
        assert 'start_date' not in seen and 'end_date' not in seen             # 不给日期 = 原行为（不限）

    def test_factor_and_price_dates_are_aligned_before_alphalens(self, monkeypatch):
        """引擎加载出来的帧：OHLCV 行的时间戳是 09:30（带时区）、因子行是 00:00（无时区），同 code 同日各占一行。
        修前 alphalens() 不归一 → 价格表与因子表的日期对不上 → 分箱阶段丢掉 97.7% 样本 → MaxLossExceededError。"""
        al = pytest.importorskip('alphalens')
        from finhack.factor.default import factorAnalyzer as FA, factorManager as FM
        days = pd.to_datetime(['2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05', '2024-01-08'])
        rows = []
        rng = np.random.default_rng(0)
        for d in days:
            for code in ['600000.SH', '600001.SH']:
                rows.append((d.tz_localize('Asia/Shanghai') + pd.Timedelta(hours=9, minutes=30), code, 10.0, np.nan))
                rows.append((d.tz_localize('Asia/Shanghai'), code, np.nan, float(rng.normal())))   # 指标行 00:00（同时区）
        mixed = pd.DataFrame(rows, columns=['time', 'code', 'close', 'f_1']).set_index(['time', 'code'])
        seen = {}

        def capture(**kw):
            seen['factor'] = kw['factor']
            seen['prices'] = kw['prices']
            raise al.utils.MaxLossExceededError('stop here')
        monkeypatch.setattr(al.utils, 'get_clean_factor_and_forward_returns', capture)
        monkeypatch.setattr(FA, 'industry_mode', lambda m: 'none')
        monkeypatch.setattr(FM.factorManager, 'loadFactors', staticmethod(lambda **kw: mixed.copy()))
        FA.factorAnalyzer.alphalens('f_1', market='us_stock')
        fidx = seen['factor'].index.get_level_values(0)
        assert len(seen['factor']) == 10                                  # 5 天 × 2 只，合并后一行一个 (日, code)
        assert fidx.tz is None and fidx.unique().equals(seen['prices'].index)   # 修前：00:00 对 09:30+08:00，日期对不上
        assert seen['factor'].index.get_level_values(1).nunique() == 2
        assert seen['prices'].notna().all().all()
