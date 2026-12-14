# -*- coding: utf-8 -*-
"""r14 批次 B（2026-12-14）：因子与训练侧的小修——每条对应台账一项，修前红、修后绿。

  B118  indicatorEngine._load_inputs：调用方指定了 load_fields 且不要 vwap / returns 时不再派生（两根自带 NaN 的列）
  B22   indicatorEngine：close_0 / open_0 这类基础字段名「找不到指标信息」不再记 ERROR（降 DEBUG）
  B23   process_num=auto：指标 / alpha 引擎统一走 baseFields.auto_process_num（2～8，按可用内存封顶），不再「核数 - 1」
  B17   factor show：读 start_date / end_date（缺省近一年），不再落 loadFactors 的默认区间 2020 年
  B92   evaluate._daily_cs：截面不足 10 只算不出 IC 时打一次 WARNING 说明模型与 pred 已生成
  B15   trainer.getTrainData：预测段原始特征整行缺失 >50% 时告警「ffill 将产生冻结预测」
  B16   taskRunner：alpha 公式失败按原因类别汇总到 stderr，全部失败退出码 3
"""
import inspect
import sys
import types

import numpy as np
import pandas as pd
import pytest


# ---------------------------------------------------------------- B118
class TestB118:
    def _run(self, monkeypatch, load_fields, cols=('open', 'high', 'low', 'close', 'volume', 'amount')):
        from finhack.factor.default import indicatorEngine as E, factorManager as FM
        from finhack.library import data as data_mod

        def no_factors(**kw):
            return iter([])                                  # 因子库没有 → 走 get_klines 回退
        monkeypatch.setattr(FM.factorManager, 'loadFactorsAuto', staticmethod(no_factors))
        idx = pd.MultiIndex.from_product([pd.to_datetime(['2024-01-02', '2024-01-03']), ['A', 'B']], names=['time', 'code'])
        kl = pd.DataFrame({'open': 1.0, 'high': 1.0, 'low': 1.0, 'close': [1.0, 1.0, 1.0, 2.0], 'volume': [0, 10, 10, 10],
                           'amount': 100.0}, index=idx)[list(cols)]
        di = types.SimpleNamespace(get_klines=lambda **kw: kl.reset_index().set_index(['time', 'code']),
                                   get_stock_list=lambda **kw: pd.DataFrame({'code': ['A', 'B']}))
        monkeypatch.setattr(data_mod, 'get_data_interface', lambda *a, **k: di)
        out = list(E.indicatorEngine._load_inputs(load_fields, 'x1d', ['A', 'B'], 'us_stock', '1d', '20240101', '20240131'))
        assert len(out) == 1
        return out[0]

    def test_unwanted_derived_columns_are_not_created(self, monkeypatch):
        df = self._run(monkeypatch, ['close', 'volume'])
        assert list(df.columns) == ['close', 'volume']        # 修前：帧里先派生 vwap / returns 再 keep——缺失率规则曾被它们误伤

    def test_wanted_derived_columns_still_created(self, monkeypatch):
        df = self._run(monkeypatch, ['close', 'vwap', 'returns'])
        assert list(df.columns) == ['close', 'vwap', 'returns']
        assert df['vwap'].isna().sum() == 1 and df['returns'].isna().sum() == 2   # 零成交那根 / 每只首根：NaN 如实保留

    def test_empty_load_fields_still_derives_everything(self, monkeypatch):
        df = self._run(monkeypatch, [])
        assert {'vwap', 'returns'} <= set(df.columns)          # 函数自己决定要什么：照旧派生


# ---------------------------------------------------------------- B22
class TestB22:
    def test_base_field_names_are_recognised(self):
        from finhack.factor.default.indicatorEngine import indicatorEngine as E
        for n in ('close', 'close_0', 'open_5_0', 'volume_0', 'amount', 'vwap_0', 'pe_0'):
            assert E._looks_like_base_field(n), n
        for n in ('RSI_14_0', 'MACD_0', 'ATR_0', 'MA_20_0', 'close_ratio_0'):
            assert not E._looks_like_base_field(n), n

    def test_base_field_probe_is_debug_not_error(self, monkeypatch, tmp_path):
        from finhack.factor.default import indicatorEngine as E
        import finhack.library.log as Log
        errors = []
        monkeypatch.setattr(Log.logger, 'error', lambda *a, **k: errors.append(a[0] if a else k))
        monkeypatch.setattr(E.indicatorEngine, 'getIndicatorInfo', staticmethod(lambda *a, **k: (False, False, False, [], [])))
        monkeypatch.setattr(E.indicatorEngine, '_getIndicatorListPath', lambda *a, **k: None, raising=False)
        # computeIndicator 在「找不到指标信息」处 return；只要走到那一行即可（save=False 不落盘）
        monkeypatch.setattr(E.indicatorEngine, 'getIndicatorList', lambda *a, **k: ['close_0'], raising=False)
        try:
            E.indicatorEngine.computeIndicator('cn_stock', '1d', ['close_0'], process_num=1, start_date='20240101',
                                               end_date='20240102', code_list=['A'], save=False)
        except Exception:
            pass
        assert not [e for e in errors if '无法获取指标信息' in str(e)], errors


# ---------------------------------------------------------------- B23
class TestB23:
    def test_auto_process_num_bounds(self):
        from finhack.factor.default.baseFields import auto_process_num
        n = auto_process_num()
        assert 1 <= n <= 8
        assert auto_process_num(per_proc_gb=10 ** 9) == 1          # 可用内存再少也至少 1 个进程
        assert auto_process_num(per_proc_gb=10 ** -9) <= 8         # 内存再多也不超过 8

    def test_engines_no_longer_use_core_count_minus_one(self):
        from finhack.factor.default import alphaEngine as A, indicatorEngine as E
        src_a = inspect.getsource(A.alphaEngine.computeAlphaBatch)
        src_i = inspect.getsource(E.indicatorEngine.computeIndicatorByLevelGroup)
        assert 'cpu_count()' not in src_a and 'cpu_count()' not in src_i
        assert 'auto_process_num' in src_a and '_auto_process_num' in src_i

    def test_indicator_engine_auto_delegates(self, monkeypatch):
        from finhack.factor.default import baseFields, indicatorEngine as E
        monkeypatch.setattr(baseFields, 'auto_process_num', lambda *a, **k: 3)
        assert E.indicatorEngine._auto_process_num() == 3


# ---------------------------------------------------------------- B17
class TestB17:
    def test_show_passes_dates_default_last_year(self, monkeypatch):
        import datetime as dt
        from finhack.factor.default import default_factor as DF, factorManager as FM
        seen = {}

        def fake_load(**kw):
            seen.update(kw)
            return pd.DataFrame()
        monkeypatch.setattr(FM.factorManager, 'loadFactors', staticmethod(fake_load))
        f = DF.DefaultFactor.__new__(DF.DefaultFactor)
        f.args = types.SimpleNamespace(market='cn_stock', freq='1d', factor='MA_5_0')
        f.show()
        today = dt.date.today()
        assert seen['start_date'] == (today - dt.timedelta(days=365)).strftime('%Y%m%d')
        assert seen['end_date'] == 'now'
        assert seen['matrix_list'] == ['MA_5_0']

    def test_show_honours_explicit_dates(self, monkeypatch):
        from finhack.factor.default import default_factor as DF, factorManager as FM
        seen = {}

        def fake_load(**kw):
            seen.update(kw)
            return pd.DataFrame()
        monkeypatch.setattr(FM.factorManager, 'loadFactors', staticmethod(fake_load))
        f = DF.DefaultFactor.__new__(DF.DefaultFactor)
        f.args = types.SimpleNamespace(market='cn_stock', freq='1d', factor='MA_5_0', start_date='20230101', end_date='20231231')
        f.show()
        assert (seen['start_date'], seen['end_date']) == ('20230101', '20231231')


# ---------------------------------------------------------------- B92
class TestB92:
    def _frame(self, n_codes, days=3):
        idx = pd.MultiIndex.from_product([pd.to_datetime([f'2024-01-0{d}' for d in range(2, 2 + days)]),
                                          [f'{600000 + i}.SH' for i in range(n_codes)]], names=['time', 'code'])
        return pd.DataFrame({'pred': np.random.default_rng(0).standard_normal(len(idx)),
                             'ret': np.random.default_rng(1).standard_normal(len(idx))}, index=idx).reset_index()

    def test_small_cross_section_warns_once(self, monkeypatch):
        from finhack.trainer import evaluate as EV
        import finhack.library.log as Log
        warns = []
        monkeypatch.setattr(Log.logger, 'warning', lambda *a, **k: warns.append(str(a[0]) if a else ''))
        out = EV._daily_cs(self._frame(3), 'pred', 'ret', 'rank')
        assert out.empty and len(warns) == 1 and '截面' in warns[0] and '模型与预测值已生成' in warns[0]

    def test_enough_codes_no_warning(self, monkeypatch):
        from finhack.trainer import evaluate as EV
        import finhack.library.log as Log
        warns = []
        monkeypatch.setattr(Log.logger, 'warning', lambda *a, **k: warns.append(str(a[0]) if a else ''))
        out = EV._daily_cs(self._frame(30), 'pred', 'ret', 'rank')
        assert len(out) == 3 and not warns


# ---------------------------------------------------------------- B15
class TestB15:
    def _frame(self):
        t = pd.to_datetime(['2023-12-29', '2024-01-02', '2024-01-03'] * 2)
        idx = pd.MultiIndex.from_arrays([t, ['A', 'A', 'A', 'B', 'B', 'B']], names=['time', 'code'])
        df = pd.DataFrame({'f1': [1.0, np.nan, np.nan, 1.0, np.nan, np.nan], 'close': 1.0}, index=idx)
        return df

    def test_ratio(self):
        from finhack.trainer.trainer import Trainer
        df = self._frame()
        r = Trainer.pred_segment_barren_ratio(df, ['f1'], '20231231')
        assert r == (1.0, 4)                                        # 2024 年 4 行原始特征整行缺失
        assert Trainer.pred_segment_barren_ratio(df, ['f1'], '20241231') is None   # 没有预测段
        assert Trainer.pred_segment_barren_ratio(df, [], '20231231') is None

    def test_get_train_data_warns_on_barren_prediction_segment(self, monkeypatch):
        from finhack.trainer.trainer import Trainer
        from finhack.factor.default import factorManager as FM
        import finhack.library.log as Log
        df = self._frame()
        # 让 ffill 之后的 label 能算：close 常数即可；pred_date 默认 = end_date + 3 年 → 整帧都算预测段
        monkeypatch.setattr(FM.factorManager, 'loadFactors', staticmethod(lambda **kw: df.copy()))
        warns = []
        monkeypatch.setattr(Log.logger, 'warning', lambda *a, **k: warns.append(str(a[0]) if a else ''))
        monkeypatch.setattr('finhack.trainer.labels.get_label_fn', lambda name: (lambda d, shift, m, f: pd.Series(0.0, index=d.index)),
                            raising=False)
        tr = Trainer.__new__(Trainer)
        try:
            tr.getTrainData(start_date='20230101', end_date='20231231', matrix_list=['f1'], code_list=['A', 'B'])
        except Exception:
            pass                                                    # 下游标签 / 切分不是本用例的重点
        assert any('冻结预测' in w for w in warns), warns


# ---------------------------------------------------------------- B16
class TestB16:
    def test_classify(self):
        from finhack.factor.default.taskRunner import classify_alpha_error
        assert classify_alpha_error("NameError: name 'indneutralize' is not defined") == '未实现算子/未知函数(indneutralize)'
        assert classify_alpha_error("SyntaxError: invalid syntax") == '公式语法错误'
        assert classify_alpha_error("ValueError: Can only compare identically-labeled Series objects") \
            == '带索引的 Series 直接比较（公式里要用 .values）'
        assert classify_alpha_error(None) == '未知'

    def test_summarize_partial_failure_exit_zero(self, capsys):
        from finhack.factor.default.taskRunner import summarize_alpha
        res = [{'name': 'a_001', 'status': 'ok', 'result': pd.DataFrame()},
               {'name': 'a_007', 'status': 'empty', 'error': "NameError: name 'indneutralize' is not defined"},
               {'name': 'a_079', 'status': 'empty', 'error': 'SyntaxError: invalid syntax'}]
        code, bad = summarize_alpha(res, ['a_001', 'a_007', 'a_079'])
        assert code == 0 and len(bad) == 2
        err = capsys.readouterr().err
        assert '成功 1、失败 2' in err and '未实现算子/未知函数(indneutralize)：1 条  a_007' in err and '公式语法错误：1 条  a_079' in err

    def test_summarize_all_failed_exit_three(self, capsys):
        from finhack.factor.default.taskRunner import summarize_alpha
        res = [{'name': 'a_007', 'status': 'empty', 'error': "NameError: name 'cap' is not defined"},
               {'name': 'a_023', 'status': 'error', 'error': "NameError: name 'cap' is not defined"}]
        code, bad = summarize_alpha(res, ['a_007', 'a_023'])
        assert code == 3 and len(bad) == 2 and '退出码 3' in capsys.readouterr().err

    def test_summarize_all_ok_is_quiet(self, capsys):
        from finhack.factor.default.taskRunner import summarize_alpha
        code, bad = summarize_alpha([{'name': 'a', 'status': 'ok'}], ['a'])
        assert code == 0 and bad == [] and capsys.readouterr().err == ''

    def test_empty_result_carries_last_error(self):
        """computeAlpha 的 "empty" 返回带 error 字段（源码契约：汇总靠它归类）。"""
        from finhack.factor.default import alphaEngine as A
        src = inspect.getsource(A.alphaEngine.computeAlpha)
        assert '"status": "empty", "result": pd.DataFrame(), "error": last_error' in src
        assert 'last_error = f"{type(e).__name__}' in src
