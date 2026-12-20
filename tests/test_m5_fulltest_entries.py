# -*- coding: utf-8 -*-
"""全面测试班 20261220（finhack-m5，代码负责会话自测）：finhack/trainer 入口的畸形输入——修前红、修后绿。

  F1  HTTP：/api/model/evaluate、/api/model/daily_toggle 对非法 model_id（非 32 位小写 hex）回 500——客户端输入错误应是 400；
      n_quantiles=abc 的 int() 在 try 外 → 未处理 500。
  F2  recorder 写路径（new_run / finish_run / sync_model_row / record_window）把 model_id 直接拼进 SQL，不过白名单
      （12-19 审查修复只在外部入口加了 assert_model_id，写路径漏了）；非法 model_id 应在碰库前抛 ValueError。
  F3  pred_daily(dry_run=True) 仍写生产状态文件 data/logs/preds_daily_status.json（WebUI 日更状态卡读它）——dry_run 不该改状态。
  F4  evaluate._daily_cs 未知 method（拼写错）静默返回空 Series——应报错。
  F5  rolling._daily_rank_ic(None) AttributeError——应返回空 Series。
  F6  getPredData / pred_daily 的日期入参畸形（'abcdef'、'2026-13-45'）静默返回空结果——应报错。
  D1  仓外 test/m5/test_m5_units.py::test_recorder 直连生产 MySQL 做 DDL——worktree 副本加硬闸（连到的不是临时库直接抛错）。

零网络、不碰生产库：所有用例把 finhack.library.db.DB 的 exec/select_to_df 换成 guard（exec 抛错、select 返回空表）。"""
import os
import re
import sys
import types

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROJ_CACHE = '/mnt/ssd2/finhack-dev/demo_project/data/cache'          # runtime 常量（只读）


@pytest.fixture(scope='module', autouse=True)
def _proj_cache_on_path():
    """只在本次模块内把 runtime 常量目录放进 sys.path，结束即移除。
    【全面测试补收 20261220】原来在模块 import 时 sys.path.insert——会污染同进程后续所有测试
    （tests/test_fresh_env.py::test_no_runtime_warns_once_and_reads_nothing 断言 sys.path 里不得有
    demo_project，于是按文件顺序跑到它就红：显式 `pytest 本文件 tests/test_fresh_env.py::…` 可稳定复现）。"""
    added = [p for p in (ROOT, PROJ_CACHE) if p not in sys.path]
    for p in added:
        sys.path.insert(0, p)
    yield
    for p in added:
        sys.path.remove(p)


class GuardedDB(RuntimeError):
    pass


@pytest.fixture
def db_guard(monkeypatch):
    """exec 抛错（任何写库/DDL 立即暴露），select_to_df 返回空表（走到读库分支也不碰生产）。"""
    from finhack.library import db as _db
    calls = []

    def _exec(sql, *a, **k):
        calls.append(str(sql)[:200])
        raise GuardedDB('DB.exec blocked by test guard')

    def _select(sql, *a, **k):
        calls.append(str(sql)[:200])
        return pd.DataFrame()

    monkeypatch.setattr(_db.DB, 'exec', staticmethod(_exec))
    monkeypatch.setattr(_db.DB, 'select_to_df', staticmethod(_select))
    import finhack.trainer.recorder as rec
    monkeypatch.setattr(rec, 'DB', _db.DB, raising=False)
    return calls


# ------------------------------------------------------------------ F1 HTTP

@pytest.fixture(scope='module')
def client():
    from flask import Flask
    from finhack.server.default import api as A
    app = Flask('ft_m5', static_folder='/tmp/ft-m5-home/static')
    app.register_blueprint(A.api_bp)
    app.config['TESTING'] = True
    return app.test_client()


@pytest.mark.parametrize('url', ['/api/model/evaluate?model_id=x&horizons=abc',
                                 '/api/model/evaluate?model_id=%E6%A8%A1%E5%9E%8B',      # 模型
                                 '/api/model/evaluate?model_id=' + 'a' * 33,
                                 '/api/model/evaluate?model_id=' + 'a' * 32 + '&n_quantiles=abc',
                                 '/api/model/evaluate?model_id=' + 'a' * 32 + '&n_quantiles=0',
                                 '/api/model/evaluate?model_id=' + 'a' * 32 + '&n_quantiles=-3'])
def test_evaluate_bad_input_is_400_not_500(client, db_guard, url):
    r = client.get(url)
    assert r.status_code == 400, (r.status_code, r.get_data(as_text=True)[:200])
    assert 'error' in r.get_json()


def test_daily_toggle_bad_model_id_is_400(client, db_guard):
    r = client.post('/api/model/daily_toggle', json={'model_id': 'a' * 33, 'on': True})
    assert r.status_code == 400, (r.status_code, r.get_data(as_text=True)[:200])
    r2 = client.post('/api/model/daily_toggle', json={'model_id': "' or 1=1 --", 'on': True})
    assert r2.status_code == 400


def test_monitor_refresh_bad_today_is_400(client, db_guard):
    r = client.get('/api/model/monitor?refresh=1&today=2026-13-45')
    assert r.status_code == 400, (r.status_code, r.get_data(as_text=True)[:200])


# ------------------------------------------------------------------ F2 recorder 白名单

BAD = ["' or 1=1 --", 'x', 'A' * 32, '../x', '模型', 'a"b', 'a' * 33]      # '' = 训练开始时模型未知，合法


@pytest.mark.parametrize('mid', BAD)
def test_new_run_rejects_bad_model_id_before_db(db_guard, mid):
    from finhack.trainer import recorder
    with pytest.raises(ValueError):
        recorder.new_run(run_type='unittest', model_id=mid)
    assert db_guard == [], db_guard            # 没碰到库


def test_new_run_accepts_valid_or_none(db_guard):
    from finhack.trainer import recorder
    for mid in ('a' * 32, None, ''):            # 合法 / 未知 / 空：都走到 INSERT（guard 拦下后被 new_run 自己降级吞掉）
        before = len(db_guard)
        rid = recorder.new_run(run_type='unittest', model_id=mid)
        assert isinstance(rid, str) and rid
        assert len(db_guard) > before and 'INSERT INTO train_runs' in db_guard[-1] and (mid or '') in db_guard[-1], db_guard[-1:]


def test_finish_sync_window_reject_bad_model_id(db_guard):
    from finhack.trainer import recorder
    for call in (lambda: recorder.finish_run('r1', model_id="' or 1=1 --"),
                 lambda: recorder.sync_model_row("' or 1=1 --", run_id='r1'),
                 lambda: recorder.record_window('r1', 0, 'a', 'b', 'c', 'd', 'e', 'f', '../wm')):
        with pytest.raises(ValueError):
            call()
    assert db_guard == []


# ------------------------------------------------------------------ F3 dry_run 不写状态文件

def test_pred_daily_dry_run_does_not_write_status(db_guard, monkeypatch, tmp_path):
    from finhack.trainer import daily
    writes = []
    monkeypatch.setattr(daily, '_write_status', lambda *a, **k: writes.append(a))
    monkeypatch.setattr(daily, '_status_file', lambda: str(tmp_path / 'preds_daily_status.json'))
    out = daily.pred_daily(only_models=['a' * 32], market='cn_stock', today='20261218', dry_run=True)
    assert writes == [], writes
    assert out['ok'] == 0 and out['skip'] == 0
    daily.pred_daily(only_models=['a' * 32], market='cn_stock', today='20261218', dry_run=False)
    assert len(writes) == 1                       # 非 dry_run 照旧写（对照）


# ------------------------------------------------------------------ F4 / F5 / F6

def test_daily_cs_unknown_method_raises():
    from finhack.trainer.evaluate import _daily_cs
    df = pd.DataFrame({'time': ['20240101'] * 3, 'p': [1, 2, 3], 'r': [1, 2, 3]})
    for m in ('foo', None, 'RANK', ''):
        with pytest.raises(ValueError):
            _daily_cs(df, 'p', 'r', m)
    assert len(_daily_cs(df, 'p', 'r', 'rank', min_codes=3, warn=False)) == 1     # 合法值不变


def test_rolling_daily_rank_ic_none_is_empty_series():
    from finhack.trainer.rolling import _daily_rank_ic
    out = _daily_rank_ic(None)
    assert isinstance(out, pd.Series) and len(out) == 0
    assert len(_daily_rank_ic(pd.DataFrame())) == 0
    assert len(_daily_rank_ic(pd.DataFrame({'time': ['20240101'] * 3, 'pred': [1, 2, 3], 'label': [1, 2, 3]}), min_n=3)) == 1


@pytest.mark.parametrize('bad', ['abcdef', '2026-13-45', '20260230', '00000000', '2026/01/01', 'abc\x00'])
def test_get_pred_data_bad_date_raises_before_db(db_guard, bad):
    from finhack.trainer.trainer import Trainer
    with pytest.raises(ValueError):
        Trainer.getPredData('cn_stock', '1d', 'a' * 32, bad, '20261218')
    with pytest.raises(ValueError):
        Trainer.getPredData('cn_stock', '1d', 'a' * 32, '20261201', bad)
    assert db_guard == []


def test_get_pred_data_good_dates_reach_db(db_guard):
    from finhack.trainer.trainer import Trainer
    for s, e in (('20261201', '20261218'), ('2026-12-01', '2026-12-18'), ('20261201093000', '')):
        out = Trainer.getPredData('cn_stock', '1d', 'a' * 32, s, e)    # 走到读库 → 空表 → 空 DataFrame
        assert isinstance(out, pd.DataFrame) and out.empty
    assert db_guard                                               # 三次都读库了


def test_pred_daily_bad_today_raises(db_guard, monkeypatch, tmp_path):
    from finhack.trainer import daily
    monkeypatch.setattr(daily, '_write_status', lambda *a, **k: None)
    for bad in ('abcdef', '2026-13-45', '00000000'):
        with pytest.raises(ValueError):
            daily.pred_daily(only_models=['a' * 32], market='cn_stock', today=bad, dry_run=True)


# ------------------------------------------------------------------ D1 测试隔离硬闸（静态检查 worktree 副本）

def test_m5_units_recorder_test_has_temp_db_gate():
    p = os.path.join(ROOT, 'test_m5', 'test_m5_units.py')
    if not os.path.exists(p):                  # test_m5/ 是仓外测试的副本，只在测试班 worktree 里存在
        pytest.skip('test_m5 副本不在仓内（仓外 /mnt/ssd2/finhack-dev/test/m5 的硬闸见 OUT/patch/test_m5_units_isolation.patch）')
    src = open(p, encoding='utf-8').read()
    i_gate = src.find('    _assert_temp_db()')          # 调用点（缩进 4 格），不是 def 行
    i_ensure = src.find('recorder.ensure_tables()')
    assert i_gate != -1 and i_ensure != -1 and i_gate < i_ensure, 'test_recorder 必须先过硬闸再 ensure_tables'
    assert 'test_recorder 拒绝运行' in src and 'raise RuntimeError' in src
