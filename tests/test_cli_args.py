# -*- coding: utf-8 -*-
"""命令行参数三种写法的一致性（B12 回归）+ 调试输出开关（B19）。

B12：只有裸 key=value 会进 args._cmdline_args。带 -- 的写法 argparse 能解析，却不进这个
字典——下游（回测的配置覆盖判定、费率回填）据此认定「不是命令行显式传参」，再用配置值
盖回去（--market=crypto 被配置改回 cn_stock）；未声明的键带 -- 被静默丢弃；保留参数用裸
写法（vendor=backtest）则 add_argument 冲突直接崩。

修复：collect_cli_overrides / build_namespace 把三种写法按出现顺序统一进 cmdline_args，
并以最高优先级落到 args；已注册的保留参数不重复注册。
"""
import argparse
import sys
import types

import pytest

from finhack.core.core import (
    CLI_FLAG_OPTIONS, Core, _cli_debug_enabled, build_namespace, collect_cli_overrides,
    registered_value_options, split_bare_kv)

# 模拟 args.conf [trader] 的配置键（叠加顺序）
CFG = [('market', 'cn_stock'), ('strategy', 'buyhold'), ('freq', '1d'), ('cash', '1000000')]
DEFAULTS = dict(CFG)

OVERRIDE = {'vendor': 'backtest', 'market': 'crypto', 'strategy': 'ma_cross'}
FINAL = dict(DEFAULTS, **OVERRIDE)


def _core_parser(argv):
    """用真实的 Core.generate_args 建 parser（与命令行入口逐字一致）。"""
    core = Core.__new__(Core)
    core.project_path = ''
    core.usage = ''
    old, sys.argv = sys.argv, ['finhack'] + list(argv)
    try:
        core.generate_args()
    finally:
        sys.argv = old
    return core.parser


def _namespace(argv, cfg=CFG):
    args, cmdline = build_namespace(_core_parser(argv), list(argv), list(cfg))
    return vars(args), cmdline


# ---------- 纯函数 ----------

@pytest.mark.parametrize('argv,exp_overrides,exp_rest', [
    (['trader', 'run', 'market=cn_stock', '--vendor=backtest'], {'market': 'cn_stock'},
     ['trader', 'run', '--vendor=backtest']),
    (['x=1', 'x=2', 'a=b=c'], {'x': '2', 'a': 'b=c'}, []),
    (['cash=-5', '-p', 'run'], {'cash': '-5'}, ['-p', 'run']),
])
def test_split_bare_kv(argv, exp_overrides, exp_rest):
    assert split_bare_kv(argv) == (exp_overrides, exp_rest)


@pytest.mark.parametrize('argv,value_keys,expected', [
    (['--market=crypto'], set(), [(0, 'market', 'crypto')]),                 # 等号写法：任何键都收
    (['--task_list=alpha101'], set(), [(0, 'task_list', 'alpha101')]),       # 未声明的键不再静默丢弃
    (['--market', 'crypto'], {'market'}, [(0, 'market', 'crypto')]),         # --key value：已知取值键
    (['--market', 'crypto'], set(), []),                                     # 未知键不成对吞 token
    (['--market', '-x'], {'market'}, []),                                    # 下一个 token 是选项
    (['--market'], {'market'}, []),                                          # 结尾无值
    (['--background', 'trader'], {'background'}, []),                         # 开关不成对
    (['-h'], set(), []),
    (['market=a', '--market=b', '--market', 'c'], {'market'},
     [(0, 'market', 'a'), (1, 'market', 'b'), (2, 'market', 'c')]),          # 位置升序
    (['--cash=-5'], set(), [(0, 'cash', '-5')]),
])
def test_collect_cli_overrides(argv, value_keys, expected):
    assert collect_cli_overrides(argv, value_keys) == expected


def test_registered_value_options_excludes_flags():
    p = argparse.ArgumentParser(add_help=False)
    p.add_argument('module')
    p.add_argument('--background', action='store_true')
    p.add_argument('--vendor', metavar='')
    p.add_argument('-p', '--project_path', metavar='')
    assert registered_value_options(p) == {'vendor', 'project_path'}
    assert '--background' in CLI_FLAG_OPTIONS


# ---------- 三种写法一致性（表驱动） ----------

FORMS = {
    'bare': ['trader', 'run', 'vendor=backtest', 'market=crypto', 'strategy=ma_cross'],
    'dash_eq': ['trader', 'run', '--vendor=backtest', '--market=crypto', '--strategy=ma_cross'],
    'dash_space': ['trader', 'run', '--vendor', 'backtest', '--market', 'crypto', '--strategy', 'ma_cross'],
}


@pytest.mark.parametrize('form', sorted(FORMS))
def test_all_forms_give_identical_namespace(form):
    ns, cmdline = _namespace(FORMS[form])
    assert cmdline == OVERRIDE
    for key, value in FINAL.items():
        assert ns[key] == value, key
    assert ns['module'] == 'trader' and ns['action'] == 'run'
    assert ns['project_path'] is None and ns['background'] is False


def test_three_forms_are_interchangeable():
    ref = None
    for form, argv in FORMS.items():
        ns, cmdline = _namespace(argv)
        ns = {k: v for k, v in ns.items() if k != '_cmdline_args'}
        if ref is None:
            ref = (ns, cmdline)
        assert (ns, cmdline) == ref, form


def test_no_override_uses_config_values():
    ns, cmdline = _namespace(['trader', 'run'])
    assert cmdline == {}
    for key, value in DEFAULTS.items():
        assert ns[key] == value


@pytest.mark.parametrize('argv,expected', [
    # 后出现者覆盖先出现者（跨写法也按真实出现顺序）
    (['trader', 'run', 'freq=1m', '--freq=30m'], {'freq': '30m'}),
    (['trader', 'run', '--freq=30m', 'freq=1m'], {'freq': '1m'}),
    (['trader', 'run', '--freq', '30m', 'freq=1m'], {'freq': '1m'}),
])
def test_last_occurrence_wins(argv, expected):
    ns, cmdline = _namespace(argv)
    assert cmdline == expected
    for key, value in expected.items():
        assert ns[key] == value


def test_unknown_option_does_not_swallow_positional():
    ns, cmdline = _namespace(['--background', 'trader', 'run', '--nope', 'value'])
    assert ns['module'] == 'trader' and ns['action'] == 'run'
    assert ns['background'] is True
    assert cmdline == {}


def test_reserved_key_from_config_is_honoured_without_conflict():
    """配置里给了保留键（vendor）而命令行没给：沿用配置值，不再 add_argument 冲突。"""
    cfg = CFG + [('vendor', 'rqalpha')]
    ns, cmdline = _namespace(['trader', 'run'], cfg)
    assert ns['vendor'] == 'rqalpha' and 'vendor' not in cmdline
    ns, cmdline = _namespace(['trader', 'run', 'vendor=backtest'], cfg)
    assert ns['vendor'] == 'backtest' and cmdline == {'vendor': 'backtest'}


def test_cmdline_value_reaches_args_even_when_not_in_config():
    """未声明的键：等号写法直接落到 args（下游 getattr 不再 AttributeError）。"""
    ns, cmdline = _namespace(['trader', 'run', '--factor=close', 'task_list=alpha101'])
    assert cmdline == {'factor': 'close', 'task_list': 'alpha101'}
    assert ns['factor'] == 'close' and ns['task_list'] == 'alpha101'


def test_core_append_args_real_method(monkeypatch, tmp_path):
    """走真实的 Core.append_args（含 runtime.global_var 回填）。"""
    gv = types.ModuleType('runtime.global_var')
    monkeypatch.setitem(sys.modules, 'runtime.global_var', gv)
    monkeypatch.setattr(sys, 'argv', ['finhack', 'trader', 'run', 'vendor=backtest', '--market=crypto'])
    core = Core.__new__(Core)
    core.project_path = str(tmp_path)
    core.usage = ''
    core.generate_args()
    core.append_args()
    assert core.args.vendor == 'backtest' and core.args.market == 'crypto'
    assert core.args._cmdline_args == {'vendor': 'backtest', 'market': 'crypto'}
    assert gv.args is core.args


# ---------- B19：调试输出开关 ----------

@pytest.mark.parametrize('env,expected', [('', False), ('0', False), ('off', False), (None, False),
                                          ('1', True), ('true', True), ('DEBUG', True)])
def test_cli_debug_switch(monkeypatch, env, expected):
    if env is None:
        monkeypatch.delenv('FINHACK_CLI_DEBUG', raising=False)
    else:
        monkeypatch.setenv('FINHACK_CLI_DEBUG', env)
    assert _cli_debug_enabled() is expected


def test_no_debug_output_on_stdout_by_default(monkeypatch, capsys, tmp_path):
    monkeypatch.delenv('FINHACK_CLI_DEBUG', raising=False)
    monkeypatch.setattr(sys, 'argv', ['finhack', 'trader', 'run', 'market=crypto'])
    monkeypatch.setitem(sys.modules, 'runtime.global_var', types.ModuleType('runtime.global_var'))
    core = Core.__new__(Core)
    core.project_path = str(tmp_path)
    core.usage = ''
    core.generate_args()
    core.append_args()
    out = capsys.readouterr().out
    assert '[append_args]' not in out and '[core] project_path' not in out
    monkeypatch.setenv('FINHACK_CLI_DEBUG', '1')
    core.generate_args()
    core.append_args()
    assert '[append_args] cmdline_args' in capsys.readouterr().out


# ---------- vendor 的写法不得影响「选哪一段配置」(2026-12-10) ----------

@pytest.mark.parametrize('vendor_argv', ['vendor=qmt', '--vendor=qmt', ['--vendor', 'qmt']])
def test_vendor_spelling_does_not_change_which_config_section_applies(monkeypatch, tmp_path, vendor_argv):
    """回归：裸写法 vendor=qmt 曾被 split_bare_kv 摘走，append_args 预解析到 args.vendor=None，
    于是按 'default' 选段 → [trader-qmt] 静默失效，纸货用户拿到的是 [trader] 的回测初始资金 100 万
    而不是 1 万。--vendor / -v 写法一直正常，所以潜伏至今。三种写法必须选到同一段。"""
    cfg = tmp_path / 'data' / 'config'
    cfg.mkdir(parents=True)
    (cfg / 'args.conf').write_text('[trader]\ncash=1000000\nstrategy=buyhold\n\n[trader-qmt]\ncash=10000\n'
                                   'strategy=buyhold\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg))
    monkeypatch.setitem(sys.modules, 'runtime.global_var', types.ModuleType('runtime.global_var'))
    argv = ['finhack', 'trader', 'run'] + (vendor_argv if isinstance(vendor_argv, list) else [vendor_argv])
    monkeypatch.setattr(sys, 'argv', argv)
    core = Core.__new__(Core)
    core.project_path, core.usage = str(tmp_path), ''
    core.generate_args()
    core.append_args()
    assert core.args.vendor == 'qmt'
    assert str(core.args.cash) == '10000', '应取 [trader-qmt] 段的 cash=10000，而不是 [trader] 的 1000000'
