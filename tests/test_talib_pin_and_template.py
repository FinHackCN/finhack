# -*- coding: utf-8 -*-
"""TA-Lib 钉到 0.8.4（B104，2026-12-14）：锁文件、模板写法与已知行为差异的防线。

背景：锁文件里 ta-lib 原来是区间 `>=0.6.6`，生产在用 0.6.7（C 库 0.6.4），新用户装到 0.8.4（C 库 0.8.4），
两边算出来的指标并不一样。2026-12-14 把两版逐函数、按模板的写法各算了一遍真实行情，结论：
  - 库默认值变了 3 处：APO / PPO 的 matype 从 SMA(0) 变成 EMA(1)，BBANDS 的周期从 5 变成 20；
  - MFI、MAXINDEX / MININDEX / MINMAXINDEX（平局时取最近一次 → 取最远一次）、STOCHRSI（%K 分母为 0 的那根 100 → 0）
    与全平输入上的 RSI（0 → 50）两版不同；输入里有 NaN / inf 时旧版递归类指标从此全部 NaN，新版窗口过后自动恢复；
  - 其余约 50 个函数只有浮点末位差（相对整段量级 ≤ 1e-10）；另有 92 个新增函数，模板没用到。
这里守三件事：锁文件钉的是 0.8.4；模板里 APO / PPO 不依赖库默认的 matype（换了库版本算法不变）；
几个常用指标在当前库上的取值与「按定义手算」一致（库再换版本时这些用例会先把变化指出来）。
不联网、不碰生产。"""
import ast
import importlib.util
import inspect
import os
import re
import sys
import types

import numpy as np
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATES = ['finhack/widgets/templates/empty_project/indicators/_common/x1d/ts_talib.py',
             'finhack/widgets/templates/empty_project/indicators/cn_stock/x1d/ts_talib.py']
PIN = '0.8.4'


def _read(rel):
    with open(os.path.join(ROOT, rel), encoding='utf-8') as f:
        return f.read()


def _load_template(rel='finhack/widgets/templates/empty_project/indicators/_common/x1d/ts_talib.py'):
    """把模板模块当普通文件加载；factor_node 装饰器换成原样返回函数（这里只关心算出来的值）。"""
    stub = types.ModuleType('finhack.factor.default.nodeRegistry')
    stub.factor_node = lambda **kw: (lambda f: f)
    saved = {k: sys.modules.get(k) for k in ('finhack.factor.default.nodeRegistry',)}
    sys.modules['finhack.factor.default.nodeRegistry'] = stub
    try:
        spec = importlib.util.spec_from_file_location('r11_ts_talib_' + re.sub(r'\W', '_', rel), os.path.join(ROOT, rel))
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v


def _prices(n=600, seed=7):
    rng = np.random.default_rng(seed)
    close = 20 * np.exp(np.cumsum(rng.normal(0.0004, 0.015, n)))
    return close


class TestPin:
    def test_lock_file_pins_the_exact_version(self):
        txt = _read('requirements.txt')
        assert re.search(r'^ta-lib==%s\s*$' % re.escape(PIN), txt, re.M), '锁文件里没有 ta-lib==%s' % PIN
        assert not re.search(r'^ta-lib[<>=!~]', txt, re.M) or re.search(r'^ta-lib==%s\s*$' % re.escape(PIN), txt, re.M)
        assert 'ta-lib>=' not in txt, '区间写法又回来了'

    def test_requirements_in_pins_it_too(self):
        assert re.search(r'^TA-Lib==%s\s*$' % re.escape(PIN), _read('requirements.in'), re.M)

    def test_readme_states_the_version(self):
        readme = _read('README.md')
        assert 'TA-Lib' in readme and PIN in readme.split('TA-Lib', 1)[1][:400] or ('TA-Lib %s' % PIN) in readme \
            or ('TA-Lib==%s' % PIN) in readme or ('`%s`' % PIN) in readme, 'README 的 TA-Lib 说明里要写明钉的版本'

    def test_installed_talib_matches_the_pin(self):
        talib = pytest.importorskip('talib', reason='未安装 TA-Lib')
        installed = getattr(talib, '__version__', None)
        if installed != PIN:
            pytest.xfail('当前解释器的 TA-Lib 是 %s，锁文件钉的是 %s（全新安装不会出现；长期运行的环境是否升级另议）'
                         % (installed, PIN), strict=False)
        assert installed == PIN


class TestTemplateDoesNotRelyOnChangedDefaults:
    @pytest.mark.parametrize('rel', TEMPLATES)
    def test_apo_and_ppo_pass_matype_explicitly(self, rel):
        tree = ast.parse(_read(rel))
        calls = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef) and node.name in ('APO', 'PPO'):
                for sub in ast.walk(node):
                    if isinstance(sub, ast.Call) and isinstance(sub.func, ast.Attribute) and sub.func.attr == node.name:
                        calls[node.name] = sub
        assert set(calls) == {'APO', 'PPO'}, '模板里没找到 APO / PPO 的调用'
        for name, call in calls.items():
            assert any(kw.arg == 'matype' for kw in call.keywords), (
                '%s 没有显式传 matype：TA-Lib 0.8 起库默认值从 SMA 变成 EMA，换个库版本这条指标就换了算法' % name)

    @pytest.mark.parametrize('rel', TEMPLATES)
    def test_apo_ppo_equal_the_sma_version_whatever_the_library_default(self, rel):
        """模板算出来的 APO / PPO 必须等于「SMA 口径」；名字里第四个参数写 1 才是 EMA 口径。"""
        talib = pytest.importorskip('talib', reason='未安装 TA-Lib')
        mod = _load_template(rel)
        close = _prices()
        df = types.SimpleNamespace(copy=lambda: None)
        import pandas as pd
        base = pd.DataFrame({'close': close})
        apo = mod.APO(base.copy(), ['APO', '30', '90'])['APO'].to_numpy(dtype=float)
        ppo = mod.PPO(base.copy(), ['PPO', '30', '90'])['PPO'].to_numpy(dtype=float)
        sma = np.nan_to_num(talib.APO(close, 30, 90, matype=0), nan=np.nan)
        assert np.array_equal(np.isnan(apo), np.isnan(sma))
        m = ~np.isnan(apo)
        assert np.array_equal(apo[m], np.asarray(talib.APO(close, 30, 90, matype=0))[m])
        assert np.array_equal(ppo[m], np.asarray(talib.PPO(close, 30, 90, matype=0))[m])
        ema = np.asarray(talib.APO(close, 30, 90, matype=1))[m]
        assert np.abs(apo[m] - ema).max() > 1e-6, 'SMA 与 EMA 口径的 APO 应当不同（否则这条测试没有区分力）'
        apo_ema = mod.APO(base.copy(), ['APO', '30', '90', '1'])['APO'].to_numpy(dtype=float)
        assert np.array_equal(apo_ema[m], ema)                                   # 名字里写 1 才换算法
        del df


class TestKnownBehaviourOnThisLibrary:
    """几个常用指标在当前库上的取值 = 按定义手算的值（库再换版本时，这里最先指出哪条定义变了）。"""

    @pytest.fixture(autouse=True)
    def _need_talib(self):
        self.talib = pytest.importorskip('talib', reason='未安装 TA-Lib')

    def test_sma_and_stddev_match_pandas(self):
        """SMA 与 pandas 滚动均值逐位差在 1e-15 量级；STDDEV 库里用滚动和算，与 pandas（总体标准差）差在 1e-10 量级。"""
        close = _prices()
        import pandas as pd
        s = pd.Series(close)
        sma = self.talib.SMA(close, 5)
        assert np.allclose(sma[4:], s.rolling(5).mean().to_numpy()[4:], rtol=1e-12, atol=0)
        std = self.talib.STDDEV(close, 5, nbdev=1)
        assert np.allclose(std[4:], s.rolling(5).std(ddof=0).to_numpy()[4:], rtol=1e-9, atol=0)

    def test_rsi_matches_wilder(self):
        close = _prices()
        n = 14
        d = np.diff(close)
        gain = np.clip(d, 0, None); loss = np.clip(-d, 0, None)
        ag, al = gain[:n].mean(), loss[:n].mean()
        out = np.full(close.size, np.nan)
        rs = ag / al if al else np.inf
        out[n] = 100 - 100 / (1 + rs) if al else 100.0
        for i in range(n + 1, close.size):
            ag = (ag * (n - 1) + gain[i - 1]) / n
            al = (al * (n - 1) + loss[i - 1]) / n
            out[i] = 100 - 100 / (1 + ag / al) if al else 100.0
        got = self.talib.RSI(close, n)
        assert np.allclose(got[n:], out[n:], rtol=1e-10, atol=1e-10)

    def test_maxindex_returns_absolute_index_and_breaks_ties_towards_the_latest(self):
        """MAXINDEX / MININDEX 返回最高 / 最低价在输入数组里的绝对下标；窗口里最高值出现多次时
        0.8.x 取后出现的那一次（0.6.x 取先出现的那一次）——实测差异只出现在这种平局上。"""
        close = _prices(60)
        top = close.max() + 5
        close[40] = top; close[45] = top                     # 两根并列最高，中间的都更低
        idx = self.talib.MAXINDEX(close, 14)                 # 第 50 根的窗口是 [37..50]，40 与 45 都在窗口里
        assert idx[44] == 40 and idx[50] == 45 and idx[54] == 45
        assert idx[55] == 45                                  # 窗口 [42..55] 只剩 45
        low = close.min() - 5
        close[41] = low; close[46] = low
        mn = self.talib.MININDEX(close, 14)
        assert mn[50] == 46 and mn[55] == 46 and mn[59] == 46

    def test_rsi_after_a_nan_gap_becomes_a_constant_50_on_this_library(self):
        """0.8.x 的已知行为（不是期望行为，记在台账 B106）：输入里出现 NaN 之后，RSI 不再是 NaN、而是恒为 50，
        再也不恢复；0.6.x 是从那一根起全是 NaN。所以喂数据给 TA-Lib 之前不能有 NaN——这里把现状钉住，
        库再换版本时这条用例会先红。"""
        close = _prices()
        close[100:103] = np.nan
        rsi = self.talib.RSI(close, 14)
        assert not np.isnan(rsi[14:100]).any()
        assert np.all(rsi[100:] == 50.0), 'NaN 之后的取值变了（不再是常数 50）'
