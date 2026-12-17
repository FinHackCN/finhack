"""v27（B191）：typing-extensions 不再被钉死在 4.12.2；外部回测引擎进 extras。

修前事实（2026-12-17）：requirements.txt 钉 typing-extensions==4.12.2，而 rqalpha 等引擎依赖的版本更新，
`pip install rqalpha` 会把它顶到 4.16.0 并报「dependency conflicts」；七个外部引擎都不在 setup.py 的 extras 里，
文档只写「pip install rqalpha，冲突不影响回测」。

这组测试只读仓库里的清单文件与 setup.py（不联网、不装包）：
  - 锁文件给 typing-extensions 留出区间（下限 4.12.2 = 当前锁定的版本，上限 <5），而不是精确钉死；
  - setup.py 提供 engines（全部）与每个引擎单项的 extras，pip 名与 cli_spec.EXTERNAL_ENGINES 登记的一致；
  - 文档写的是 extras 安装方式，且不再把 typing-extensions 的版本冲突说成「装的时候会出现」。
"""
import os
import re
import runpy

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read(rel):
    with open(os.path.join(ROOT, rel), encoding='utf-8') as f:
        return f.read()


def _setup_kwargs(monkeypatch):
    setuptools = pytest.importorskip('setuptools', reason='当前解释器未安装 setuptools')
    captured = {}
    monkeypatch.setattr(setuptools, 'setup', lambda **kw: captured.update(kw))
    monkeypatch.chdir(ROOT)
    runpy.run_path(os.path.join(ROOT, 'setup.py'), run_name='__main__')
    return captured


def _lock_spec(name):
    """锁文件里某个包的版本约束（去掉「# via」注释后的那一行）；没有 → None。"""
    m = re.search(r'^%s\s*((?:==|>=|<=|~=|!=|>|<)[^\s#]+(?:\s*,\s*(?:==|>=|<=|~=|!=|>|<)[^\s#]+)*)' % re.escape(name),
                  _read('requirements.txt'), re.M | re.I)
    return m.group(1) if m else None


class TestTypingExtensionsRange:
    def test_lock_file_allows_newer_4_x(self):
        """下限 >= 4.12.2（与当前锁定的版本一致），上限 < 5：引擎依赖的 4.16.0 落在区间里，pip 不再报冲突。"""
        spec = _lock_spec('typing-extensions')
        assert spec, 'requirements.txt 里没有 typing-extensions'
        assert '==' not in spec, f'typing-extensions 仍被精确钉死：{spec}'
        assert '>=' in spec and '<5' in spec.replace(' ', ''), spec
        assert '4.12.2' in spec, '下限必须与当前锁定的版本一致'

    def test_lock_file_is_still_a_single_line_entry(self):
        """放宽后仍是一行一个包（setup.py 的 _requirements 与 tests/test_fresh_env.py 都按行读）。"""
        lines = [l.strip() for l in _read('requirements.txt').splitlines()
                 if l.strip().startswith('typing-extensions')]
        assert len(lines) == 1 and lines[0].count(',') <= 1 and '\t' not in lines[0]

    def test_install_requires_carries_the_range(self, monkeypatch):
        kw = _setup_kwargs(monkeypatch)
        reqs = [r for r in kw['install_requires'] if r.lower().startswith('typing-extensions')]
        assert len(reqs) == 1 and '==' not in reqs[0] and '>=' in reqs[0] and '<5' in reqs[0].replace(' ', '')

    def test_every_other_entry_is_still_pinned_exactly(self):
        """只放宽这一个：其余条目仍必须是 ==（锁文件的作用不能丢）。"""
        others = [l.strip() for l in _read('requirements.txt').splitlines()
                  if l.strip() and not l.strip().startswith('#') and not l.strip().startswith('typing-extensions')]
        loose = [l for l in others if '==' not in l]
        assert not loose, f'除 typing-extensions 外还有没钉版本的条目：{loose}'


class TestEngineExtras:
    EXPECTED = {  # extras 名 → pip 包名（lean 不是 pip 包，不进 extras）
        'rqalpha': 'rqalpha',
        'backtrader': 'backtrader',
        'zipline': 'zipline-reloaded',
        'veighna': 'vnpy',
        'freqtrade': 'freqtrade',
        'nautilus': 'nautilus_trader',
    }

    def test_each_engine_has_an_extra(self, monkeypatch):
        kw = _setup_kwargs(monkeypatch)
        extras = kw['extras_require']
        for extra, pip_name in self.EXPECTED.items():
            assert extra in extras, f'setup.py 没有 extras[{extra!r}]'
            assert pip_name in extras[extra], f'extras[{extra!r}] 里没有 {pip_name}'
            assert all('==' not in r for r in extras[extra]), '引擎包不钉死（它们各自迭代，按最新兼容版装）'

    def test_engines_extra_installs_all(self, monkeypatch):
        extras = _setup_kwargs(monkeypatch)['extras_require']
        assert 'engines' in extras
        for pip_name in self.EXPECTED.values():
            assert pip_name in extras['engines'], pip_name
        assert not any('lean' in r.lower() for r in extras['engines']), 'lean 需要 .NET SDK，不是 pip 包'
        assert not any('dotnet' in r.lower() for r in extras['engines'])

    def test_veighna_extra_brings_portfoliostrategy(self, monkeypatch):
        """宿主另需 vnpy_portfoliostrategy（cli_spec 里登记的补充说明）；装了 extras[veighna] 就不用再手装。"""
        extras = _setup_kwargs(monkeypatch)['extras_require']
        assert 'vnpy_portfoliostrategy' in extras['veighna']

    def test_extras_names_match_cli_spec(self):
        """extras 名 = `--vendor=` 的名字；pip 名 = EXTERNAL_ENGINES 登记的安装名（两处不能漂移）。"""
        from finhack.core import cli_spec
        trader = cli_spec.EXTERNAL_ENGINES['trader']
        for extra, pip_name in self.EXPECTED.items():
            assert extra in trader, f'cli_spec 没登记 {extra}'
            assert trader[extra][1] == pip_name, (extra, trader[extra])
        assert 'lean' not in self.EXPECTED and trader['lean'][1] is None

    def test_existing_extras_untouched(self, monkeypatch):
        extras = _setup_kwargs(monkeypatch)['extras_require']
        assert {'dev', 'xgboost', 'optuna', 'akshare', 'yfinance', 'baostock', 'datasources'} <= set(extras)
        assert 'pytest' in extras['dev'] and 'xgboost' in extras['xgboost'] and 'optuna' in extras['optuna']


class TestDocs:
    DOCS = ('README.md', 'docs/回测与策略.md', 'docs/常见问题.md')

    @pytest.mark.parametrize('rel', DOCS)
    def test_engine_install_mentions_extras(self, rel):
        """每个外部引擎的安装说明里给出 extras 写法（单装 rqalpha / backtrader；「全装 engines」在 README 与 docs 讲）。"""
        txt = _read(rel)
        if rel != 'docs/常见问题.md':                 # 常见问题是排错条目：写单装就够
            assert 'pip install -e ".[engines]"' in txt, f'{rel} 没写 engines extras'
        assert 'pip install -e ".[rqalpha]"' in txt, f'{rel} 没写 rqalpha extras'
        assert 'pip install -e ".[backtrader]"' in txt, f'{rel} 没写 backtrader extras'

    @pytest.mark.parametrize('rel', DOCS)
    def test_no_more_conflict_warning(self, rel):
        """typing-extensions 已放宽，不再告诉用户「装的时候会提示冲突」。"""
        txt = _read(rel)
        assert not re.search(r'typing-extensions[^。\n]{0,40}(冲突|顶到|顶掉)', txt), f'{rel} 仍把 typing-extensions 写成会冲突'
        # 「为什么留区间」只在 docs/回测与策略.md 讲一处（下面 TypingExtensionsExplained 守着）；README / 常见问题只要求不再说会冲突

    def test_lean_still_documented_as_not_pip(self):
        """lean 不是 pip 包：文档写清需要 .NET SDK（dotnet 命令）与源码，extras 里也没有它。"""
        txt = _read('docs/回测与策略.md')
        assert '.NET' in txt and 'dotnet' in txt and 'QuantConnect Lean 源码' in txt


class TestTypingExtensionsExplained:
    def test_docs_explain_the_range(self):
        """docs/回测与策略.md 讲清三件事：下限 = 锁定版、上限 <5、finhack 自己只用 4.12 就有的特性。"""
        txt = _read('docs/回测与策略.md')
        assert '>=4.12.2,<5' in txt and '4.16' in txt and '4.12 就有的特性' in txt
