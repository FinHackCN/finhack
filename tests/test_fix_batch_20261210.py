# -*- coding: utf-8 -*-
"""2026-12-10 全面修复批次（bool 根治 / daily processors 回放 / recorder JSON）回归锁。

覆盖：
  G1 append_args 布尔字符串转换（_coerce_bool_like / build_namespace 三写法）
  G2 daily._extract_processors（config_json 提取容错）
  G3 recorder JSON 无损序列化（ensure_ascii=True 含单引号内容不破 SQL）
"""
import argparse
import json
import sys, os

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from finhack.core.core import _coerce_bool_like, build_namespace  # noqa: E402
from finhack.trainer.daily import _extract_processors  # noqa: E402
from finhack.trainer import recorder  # noqa: E402


# ---------------------------------------------------------------- G1 bool
def test_coerce_bool_like_basic():
    assert _coerce_bool_like('false') is False
    assert _coerce_bool_like('False') is False
    assert _coerce_bool_like(' FALSE ') is False
    assert _coerce_bool_like('true') is True
    assert _coerce_bool_like('True') is True
    # 非布尔值原样返回（字符串/数字/None）
    assert _coerce_bool_like('cn_stock') == 'cn_stock'
    assert _coerce_bool_like('1000000') == '1000000'
    assert _coerce_bool_like(0) == 0
    assert _coerce_bool_like(None) is None


def _mk_parser():
    p = argparse.ArgumentParser()
    p.add_argument('module')
    p.add_argument('action')
    p.add_argument('--vendor', default=None)
    return p


CFG = [('append', 'false'), ('force', 'false'), ('market', 'cn_stock'),
       ('freq', '1d'), ('year', '')]


def test_build_namespace_conf_bool_false_is_false():
    """配置 append=false 必须落到 args.append=False（旧：'false' 字符串恒真）。"""
    args, _ = build_namespace(_mk_parser(), ['kline', 'cache'], list(CFG))
    assert args.append is False
    assert args.force is False
    assert args.market == 'cn_stock'          # 非布尔键不受影响


def test_build_namespace_cli_bool_override():
    """CLI 显式 append=true 覆盖配置 false；三种写法一致。"""
    for argv in (['kline', 'cache', 'append=true'],
                 ['kline', 'cache', '--append=true'],
                 ['kline', 'cache', '--append', 'true']):
        args, cmd = build_namespace(_mk_parser(), argv, list(CFG))
        assert args.append is True, argv
        assert cmd['append'] is True


def test_build_namespace_cli_false_wins_over_conf_true():
    args, _ = build_namespace(_mk_parser(), ['kline', 'cache', 'append=false'],
                              [('append', 'true'), ('market', 'cn_stock')])
    assert args.append is False


# ---------------------------------------------------------------- G2 daily
def test_extract_processors_from_config_json():
    cfg = json.dumps({'processors': ['cs_mad', 'cs_zscore'], 'loss': 'ds'},
                     ensure_ascii=True)
    assert _extract_processors(cfg) == ['cs_mad', 'cs_zscore']


def test_extract_processors_none_cases():
    assert _extract_processors(None) is None
    assert _extract_processors('') is None
    assert _extract_processors('nan') is None
    assert _extract_processors(json.dumps({'loss': 'ds'})) is None          # 无 processors 键
    assert _extract_processors(json.dumps({'processors': []})) is None      # 空链
    assert _extract_processors('not-json{') is None                         # 损坏降级不抛


# ---------------------------------------------------------------- G3 recorder
def test_recorder_json_sql_safe():
    """_json_sql_safe：含单引号/中文内容 → 序列化无裸单引号（SQL 安全）且还原无损。"""
    from finhack.trainer.recorder import _json_sql_safe
    cfg = {"note": "策略'alpha'混合; 中文密钥", "processors": ["cs_mad"]}
    s = _json_sql_safe(cfg)
    assert "'" not in s, 'SQL 字面量内不应含裸单引号'
    assert json.loads(s) == cfg, '序列化-还原应无损（单引号内容不被改写）'
    # 无单引号的普通配置也往返一致
    cfg2 = {"loss": "ds", "shift": 10, "processors": None}
    assert json.loads(_json_sql_safe(cfg2)) == cfg2


# ---------------------------------------------------------------- G4 C1 下游兼容（验证阶段补）
def test_c1_converted_keys_downstream_compat():
    """C1 真实转换的键（动态实测）= append/force/replace：下游消费必须兼容真 bool。"""
    # default_kline 风格：直接 truthy（getattr 默认 False）
    class _A: pass
    a = _A(); a.append = _coerce_bool_like('false'); a.force = _coerce_bool_like('false')
    assert getattr(a, 'append', False) is False and getattr(a, 'force', False) is False

    # trainer 风格：not replace 分支（bool 与旧字符串真值相反——这正是修复点）
    replace = _coerce_bool_like('False')
    assert (not replace) is True            # 修复后：命中缓存（旧 'False' truthy → 恒重训）


def test_tushare_auto_bool_compat(monkeypatch, capsys):
    """tushare _handle_quality_warnings：args.auto 为真 bool 时不得 AttributeError。"""
    from finhack.collector.tushare.tushare_collector import TushareCollector
    tc = TushareCollector.__new__(TushareCollector)
    warnings = [{'date': '20240101', 'prev_count': 10, 'current_count': 0,
                 'change_percent': -100.0, 'prev_date': '20231229'}]

    class _Args: auto = True                 # C1 转换后的真 bool（CLI auto=true）
    tc.args = _Args()
    # auto=True 路径不进 input()，直接返回 True
    assert tc._handle_quality_warnings('cn_stock', 'tst', warnings) is True

    class _Args2: auto = False               # C1 转换后的真 bool（conf auto=false）
    tc.args = _Args2()
    monkeypatch.setattr('builtins.input', lambda *a: 'n')
    assert tc._handle_quality_warnings('cn_stock', 'tst', warnings) is False
    capsys.readouterr()


def test_default_trader_replace_bool_compat():
    """default_trader run() 的 replace 判断：bool/str 同语义（旧 `.lower()` 对 bool 崩）。"""
    # 复刻 default_trader.py:157-158 的兼容表达式，锁住语义
    def _rep_yes(args):
        _rep = args.get('replace', False) if hasattr(args, 'get') else getattr(args, 'replace', False)
        return _rep if isinstance(_rep, bool) else str(_rep).strip().lower()[0:1] == "t"
    assert _rep_yes({'replace': False}) is False
    assert _rep_yes({'replace': True}) is True
    assert _rep_yes({'replace': 'false'}) is False
    assert _rep_yes({'replace': 'True'}) is True
    assert _rep_yes({'replace': 'true'}) is True
    assert _rep_yes({}) is False
