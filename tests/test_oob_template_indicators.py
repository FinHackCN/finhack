# -*- coding: utf-8 -*-
"""开箱即用修复的回归测试（2026-12-12，多 Python 版本 / 跨平台走查中发现）。

B45 / B46：模板自带的指标模块命名对齐指标引擎的类型推断约定。
（原来 ta_lib.py / myfactors.py / ohlcv.py / QIML365.py 被推断成「未知指标类型」：新项目算不了技术指标，
  每次 factor run 还刷几十行 ERROR。）


全部零网络、零生产配置：需要 runtime 的地方用 conftest 的桩，需要配置目录的用临时目录。
"""
import os
import subprocess
import sys
import types

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')


def _engine_type(module):
    """与 indicatorEngine.computeIndicator 里的类型推断同口径。"""
    t = module.split('_')[0]
    if t == 'basics':
        t = 'ts'
    if t == 'extend':
        t = 'ts'
    if module in ('financial', 'volumeprice', 'member'):
        t = 'mix'
    return t


class TestTemplateIndicatorNaming:
    def test_every_template_module_has_a_known_type(self):
        """指标引擎按文件名前缀判断 ts/cs/mix；模板里原来是 ta_lib.py / myfactors.py / ohlcv.py / QIML365.py，
        推断出 'ta' / 'myfactors' / 'ohlcv' / 'QIML365' → 全部落进「未知指标类型」分支。"""
        bad = []
        for dp, _d, fs in os.walk(os.path.join(TEMPLATE, 'indicators')):
            if os.sep + 'old' + os.sep in dp + os.sep:
                continue
            for f in fs:
                if f.endswith('.py') and f != '__init__.py':
                    if _engine_type(f[:-3]) not in ('ts', 'cs', 'mix'):
                        bad.append(os.path.relpath(os.path.join(dp, f), TEMPLATE))
        assert bad == [], '这些模板指标模块引擎不认识： %s' % bad

    def test_engine_resolves_ta_indicator_and_base_field(self, monkeypatch):
        """用模板的 indicators 目录实测引擎的解析：TA-Lib 指标要能找到 ts_ 模块；
        factor run 每次都会顺带「计算」的虚拟基础字段组以 close_0 为代表，它也要落在认识的类型上
        （high_0/low_0/open_0/volume_0 在模板和生产项目里本来就解析不到实现，引擎会跳过）。"""
        import finhack.factor.default.indicatorEngine as E
        monkeypatch.setattr(E, 'INDICATORS_DIR', os.path.join(TEMPLATE, 'indicators') + '/')
        E.indicatorEngine.getIndicatorInfo.cache_clear()
        try:
            for name in ('EMA_90_0', 'UPPER_0', 'MACD_0', 'close_0'):
                module, func = E.indicatorEngine.getIndicatorInfo(name, 'cn_stock', '1d')[:2]
                assert module, '指标 %s 在模板里找不到实现' % name
                assert _engine_type(module) in ('ts', 'cs', 'mix'), (name, module)
            assert E.indicatorEngine.getIndicatorInfo('EMA_90_0', 'cn_stock', '1d')[1] == 'EMA'
            assert E.indicatorEngine.getIndicatorInfo('close_0', 'cn_stock', '1d')[0].startswith('mix_')
        finally:
            E.indicatorEngine.getIndicatorInfo.cache_clear()


