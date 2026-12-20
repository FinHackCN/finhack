# -*- coding: utf-8 -*-
"""kline cache 显式参数拼错不得假成功（全面测试 2026-12-20 第二轮 B11，用户裁决 A：报错 + 非零退出）。

修前：`finhack kline cache year=abcd` / `freq=5t` / `market=cn_stok` 只打 WARNING「没有处理任何数据」，然后 rc=0
「K线数据缓存完成」——经 /api/run/kline_cache 触发时任务显示成功，拼错年份无人知晓（独立进程实测，见
artifacts/fulltest/20261220-2003-finhack-m1-r2/logs/cli_run.log）。
修后：显式给出的 market / freq / year 不合法 → UserFacingError（CLI 原样打印消息、退出码 4、不出 traceback）。
all / 不给 / 磁盘上确实没有数据 → 行为不变（那是「没事可做」，不是参数错）。
全部用临时目录；CLI 用例是 env 白名单子进程，不碰生产行情、不连库。"""
import importlib
import os
import site
import subprocess
import sys
from types import SimpleNamespace

import pytest

import finhack
from finhack.library.user_error import UserFacingError


def _kline(tmp_path, monkeypatch, **kw):
    dk_mod = importlib.import_module('finhack.kline.default.default_kline')
    monkeypatch.setattr(dk_mod, 'DATA_DIR', str(tmp_path))
    monkeypatch.setattr(dk_mod.DefaultKline, '_setup_signal_handlers', lambda self: None)
    ns = dict(market='all', freq='all', year=None, force=False, append=False)
    ns.update(kw)
    return dk_mod.DefaultKline(SimpleNamespace(**ns))


@pytest.mark.parametrize('kw,needle', [
    (dict(market='cn_stock', freq='1d', year='abcd'), "year='abcd'"),
    (dict(market='cn_stock', freq='1d', year='20261'), 'year='),
    (dict(market='cn_stock', freq='1d', year='20a6'), 'year='),
    (dict(market='cn_stock', freq='5t'), "freq='5t'"),
    (dict(market='cn_stok', freq='1d'), "market='cn_stok'"),
])
def test_explicit_bad_args_raise_user_facing_error(tmp_path, monkeypatch, kw, needle):
    """显式给错 → UserFacingError（CLI 退出码 4），消息里点名是哪个参数、值是什么。"""
    k = _kline(tmp_path, monkeypatch, **kw)
    with pytest.raises(UserFacingError) as ei:
        k.cache()
    assert needle in str(ei.value), str(ei.value)
    assert ei.value.exit_code == 4


def test_legit_nothing_to_do_is_still_not_an_error(tmp_path, monkeypatch):
    """已登记市场、合法频率、磁盘上没数据 / 该年份没数据 → 不抛（WARNING 语义保留）；年份给 int 也行。"""
    k = _kline(tmp_path, monkeypatch, market='cn_stock', freq='1d', year=2026)
    assert k.cache() is None
    k = _kline(tmp_path, monkeypatch, market='all', freq='all')
    assert k.cache() is None


def test_unregistered_market_on_disk_is_allowed(tmp_path, monkeypatch):
    """用户自定义市场（磁盘上有目录、框架市场表里没有）：显式指定也不拦——频率无法对照，跳过校验。"""
    os.makedirs(tmp_path / 'market/kline/codebased/my_market/1d')
    k = _kline(tmp_path, monkeypatch, market='my_market', freq='7x')
    assert k.cache() is None


def test_known_market_supports_only_listed_freqs(tmp_path, monkeypatch):
    """已登记市场 + 磁盘上有目录：拼错频率照样拦（不能因为「磁盘上有这个市场」就放过）。"""
    os.makedirs(tmp_path / 'market/kline/codebased/cn_stock/1d')
    k = _kline(tmp_path, monkeypatch, market='cn_stock', freq='1h')
    with pytest.raises(UserFacingError):
        k.cache()


def test_registered_market_freq_dir_on_disk_is_allowed(tmp_path, monkeypatch):
    """已登记市场的频率不在市场表 freq_support 里，但磁盘上有该频率的数据目录：不拦（M3-14 跟进 2026-12-24）。

    us_stock / hk_stock 在市场表里只登记 1d，生产上却一直有 1m 数据，finhack-dc 每晚 21:30 显式 `--freq=1m`
    重建当年 parquet——B11 合入后这一步被当成拼错拒掉（退出码 4），脚本先删后建，两个市场当年 1m 缓存自 12-21 起缺失。
    修前：本例 UserFacingError；修后：按「磁盘上有什么」处理（这里年份目录里没有 CSV → 没事可做，返回 None）。"""
    os.makedirs(tmp_path / 'market/kline/codebased/us_stock/1m/2026')
    k = _kline(tmp_path, monkeypatch, market='us_stock', freq='1m')
    assert k.cache() is None


def test_cli_exit_code_and_message(tmp_path):
    """独立进程：finhack kline cache year=abcd → rc=4，stderr 有「【finhack】…year='abcd'…」，无 traceback。"""
    root = os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__)))
    pp = [root] + ([site.getusersitepackages()] if os.path.isdir(site.getusersitepackages()) else [])
    env = {'PATH': os.environ.get('PATH', '/usr/bin:/bin'), 'HOME': str(tmp_path), 'PYTHONPATH': os.pathsep.join(pp),
           'PYTHONIOENCODING': 'utf-8'}
    main = 'import sys; from finhack.core.command.finhack import main; sys.argv=["finhack"]+sys.argv[1:]; main()'
    cp = subprocess.run([sys.executable, '-c', main, 'project', 'create'], cwd=str(tmp_path), env=env,
                        capture_output=True, text=True, timeout=180)
    assert cp.returncode == 0, cp.stderr[-500:]
    proj = os.path.join(str(tmp_path), sorted(d for d in os.listdir(tmp_path) if d.startswith('project_'))[-1])
    assert os.path.exists(os.path.join(proj, '.proj'))

    def run(*args):
        return subprocess.run([sys.executable, '-c', main, 'kline', 'cache', *args, '--project_path=' + proj],
                              cwd=root, env=env, capture_output=True, text=True, timeout=180)
    cp = run('year=abcd')
    assert cp.returncode == 4, (cp.returncode, cp.stderr[-400:])
    assert "year='abcd'" in cp.stderr and '【finhack】' in cp.stderr, cp.stderr[-400:]
    assert 'Traceback' not in cp.stderr, cp.stderr[-400:]
    cp = run('freq=5t', 'market=cn_stock')
    assert cp.returncode == 4 and "freq='5t'" in cp.stderr, cp.stderr[-400:]
    # 合法但没数据：仍然 rc=0（没事可做 ≠ 参数错）
    cp = run('year=2026', 'market=cn_stock', 'freq=1d')
    assert cp.returncode == 0, (cp.returncode, cp.stderr[-400:])
