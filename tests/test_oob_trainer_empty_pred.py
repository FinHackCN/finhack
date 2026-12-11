# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，多 Python 版本 / 跨平台走查中发现）。

B44：训练成功但预测段没有数据时明确告警（原来只在 stdout 冒一句 "…_pred.pkl not found!"，退出码 0）。


全部零网络、零生产配置：需要 runtime 的地方用 conftest 的桩，需要配置目录的用临时目录。
"""
import os
import subprocess
import sys
import types

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TestEmptyPredHint:
    def _args(self, monkeypatch, end_date):
        import runtime.global_var as gv
        monkeypatch.setattr(gv, 'args', types.SimpleNamespace(end_date=end_date), raising=False)

    def test_hint_names_the_window_and_the_fix(self, monkeypatch, capsys):
        from finhack.trainer.trainer import warn_empty_pred
        self._args(monkeypatch, '2024-03-31')
        warn_empty_pred('cn_stock', '1d', '预测段里一行数据都没有')
        err = capsys.readouterr().err
        assert err.startswith('【finhack】警告：模型已训练并保存')
        assert '[20240331, 20270331)' in err            # 预测段 = [end_date, end_date+3 年)
        assert 'factor init market=cn_stock freq=1d' in err and 'factor run  market=cn_stock freq=1d' in err

    def test_hint_without_args_is_still_readable(self, monkeypatch, capsys):
        from finhack.trainer.trainer import warn_empty_pred
        self._args(monkeypatch, None)
        warn_empty_pred('cn_stock', '1d', 'x')
        assert '【finhack】警告' in capsys.readouterr().err

    @pytest.mark.parametrize('trainer_path', ['finhack.trainer.lightgbm.lightgbm_trainer', 'finhack.trainer.sklearn.sklearn_trainer'])
    def test_pred_warns_only_when_saving(self, monkeypatch, capsys, trainer_path):
        mod = __import__(trainer_path, fromlist=['*'])
        cls = mod.LightgbmTrainer if 'lightgbm' in trainer_path else mod.SklearnTrainer
        self._args(monkeypatch, '20240331')
        meta = cls().pred(pd.DataFrame(), save=True)
        assert isinstance(meta, pd.DataFrame) and meta.empty
        assert '【finhack】警告' in capsys.readouterr().err
        assert cls().pred(pd.DataFrame(), save=False).empty      # 只是取数（不落盘）不告警
        assert capsys.readouterr().err == ''


