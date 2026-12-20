# -*- coding: utf-8 -*-
"""全面测试 2026-12-20 · M1 数据供应入口扫描 + 关键逻辑深测（在 worktree 里跑，不碰生产）。

入口：POST /api/run/collector、POST /api/run/kline_cache（Flask 蓝图直调，stub runtime.constant 与 _cli_task）；
关键逻辑：BaseCollector.write_kline（路径拼接用了 market/code——坏数据文件里的 code 带 ../ 或 / 时不能写出目录外、
也不能让一行坏数据把整批写入炸掉）、_to_int_date（日期解析契约 + 1200 次随机输入不变量）。
"""
import random
import sys
import types

import pandas as pd
import pytest

from finhack.collector.baseCollector import BaseCollector, _to_int_date


# ---------------------------- 关键逻辑：write_kline ----------------------------
def _df(codes=('000001.SZ',), day='2026-03-04'):
    return pd.DataFrame({'time': [day] * len(codes), 'code': list(codes), 'open': [10.0] * len(codes),
                        'high': [11.0] * len(codes), 'low': [9.5] * len(codes), 'close': [10.5] * len(codes),
                        'volume': [100.0] * len(codes), 'amount': [1000.0] * len(codes)})


def _collector(tmp_path):
    return BaseCollector(args=None, project_path=str(tmp_path), source='tushare')


def test_write_kline_ok_baseline(tmp_path):
    res = _collector(tmp_path).write_kline('cn_stock', '1d', _df())
    assert res.ok, res.errors
    assert (tmp_path / 'data/market/kline/codebased/cn_stock/1d/2026/000001.SZ.csv').exists()


def test_write_kline_path_unsafe_code_is_rejected_not_raised(tmp_path):
    """坏数据文件：code 带 ../ 或 /。期望：不抛异常、校验结果里有 error、目录外/市场目录外没有任何文件。"""
    victim = tmp_path.parent / 'victim_outside'
    df = _df(codes=('000001.SZ', '../../../victim_outside/evil', 'A/B'))
    try:
        res = _collector(tmp_path).write_kline('cn_stock', '1d', df)
    except Exception as e:  # noqa: BLE001
        pytest.fail('一行坏 code 让整批写入抛异常: %r' % (e,))
    assert res.ok is False and any('code' in e for e in res.errors), res.errors
    assert not victim.exists()
    assert not list(tmp_path.glob('data/market/kline/codebased/**/evil*'))
    assert not (tmp_path / 'data/market/kline/codebased/cn_stock/1d/2026/000001.SZ.csv').exists(), '有 error 的批次现行语义是整批不写'


def test_write_kline_path_unsafe_market_is_rejected(tmp_path):
    """market 来自 CLI/配置，带 ../ 时不能把目录建到项目外，也不应是 FileNotFoundError。"""
    with pytest.raises(ValueError):
        _collector(tmp_path).write_kline('../escape', '1d', _df())
    assert not (tmp_path.parent / 'escape').exists()


def test_write_kline_good_codes_with_dots_pass(tmp_path):
    """合法 code（.SH/.SZ/.BRK.B/USDT）不能被误伤。"""
    res = _collector(tmp_path).write_kline('cn_stock', '1d', _df(codes=('000001.SZ', '600000.SH', 'BRK.B', 'BTCUSDT')))
    assert res.ok, res.errors


# ---------------------------- 关键逻辑：_to_int_date ----------------------------
def test_to_int_date_contract():
    s = pd.Series(['20240102', '20240102.0', 20240102, '2024-01-02', None, float('nan'), '', '  20240102  ', '1.5', 20240102.5])
    out = _to_int_date(s)
    assert out.iloc[0] == 20240102 and out.iloc[1] == 20240102 and out.iloc[2] == 20240102
    assert out.iloc[3] == 20240102, out.iloc[3]
    assert out.iloc[4:6].isna().all() and pd.isna(out.iloc[6]) and out.iloc[7] == 20240102
    assert pd.isna(out.iloc[8]) and pd.isna(out.iloc[9]), '非整数不是日期，应为 NaN'


def test_to_int_date_fuzz_1200_no_exception():
    rnd = random.Random(20261220)
    alphabet = '0123456789-. / eE+年月日\t,'
    vals = [''.join(rnd.choice(alphabet) for _ in range(rnd.randint(0, 12))) for _ in range(1000)]
    vals += [rnd.choice([None, float('nan'), rnd.randint(0, 10 ** rnd.randint(1, 10)), 1e8, True, 1.5]) for _ in range(200)]
    out = _to_int_date(pd.Series(vals, dtype=object))
    assert len(out) == len(vals)
    ok = out.dropna()
    assert all(float(x).is_integer() for x in ok)      # 不变量：非空结果都是整数，绝无异常


# ---------------------------- 入口：HTTP 路由（蓝图直调） ----------------------------
def _api(monkeypatch, tmp_path):
    runtime = types.ModuleType('runtime')
    constant = types.ModuleType('runtime.constant')
    constant.BASE_DIR = str(tmp_path)
    constant.REPORTS_DIR = str(tmp_path / 'reports')
    runtime.constant = constant
    monkeypatch.setitem(sys.modules, 'runtime', runtime)
    monkeypatch.setitem(sys.modules, 'runtime.constant', constant)
    from flask import Flask
    import finhack.server.default.api as api
    app = Flask(__name__)
    app.register_blueprint(api.api_bp)
    calls = []
    monkeypatch.setattr(api, '_cli_task', lambda argv, cwd, tag: calls.append(argv) or 'tid-1')
    return app, calls


def _call(app, endpoint, body):
    with app.test_request_context(endpoint, method='POST', json=body):
        r = app.view_functions['api.run_' + endpoint.rsplit('/', 1)[1]]()
    return (r if isinstance(r, tuple) else (r, 200))


BAD_DATES = ['../x', '--project_path=/etc', ['a'], '2026-13-99', '20260304;rm -rf /', 12345, 'a' * 500, '２０２６０３０４',
             '2026-03-04 ', True, '20260304\n', '２0260304']


@pytest.mark.parametrize('bad', BAD_DATES)
def test_run_collector_rejects_malformed_dates(monkeypatch, tmp_path, bad):
    """start_date/end_date 原样拼进 argv、无任何校验：非 ASCII YYYYMMDD 应 400，且不得创建后台任务。"""
    app, calls = _api(monkeypatch, tmp_path)
    resp, code = _call(app, '/api/run/collector', {'action': 'fix', 'start_date': bad})
    assert code == 400, '畸形 start_date=%r 被接受 → argv=%r' % (bad, calls)
    assert calls == []


def test_run_collector_accepts_valid_dates_and_passes_thru(monkeypatch, tmp_path):
    app, calls = _api(monkeypatch, tmp_path)
    resp, code = _call(app, '/api/run/collector', {'action': 'fix', 'start_date': '20260304', 'end_date': '20260311', 'auto': True})
    assert code == 200 and 'start_date=20260304' in calls[0] and 'end_date=20260311' in calls[0] and 'auto=true' in calls[0]
    assert '--vendor=tushare' in calls[0]


@pytest.mark.parametrize('bad', ['../../x', 'a b', 'a;b'])
def test_run_kline_cache_rejects_path_chars(monkeypatch, tmp_path, bad):
    app, calls = _api(monkeypatch, tmp_path)
    resp, code = _call(app, '/api/run/kline_cache', {'market': bad})
    assert code == 400 and calls == [], (code, calls)


def test_run_kline_cache_empty_means_default(monkeypatch, tmp_path):
    app, calls = _api(monkeypatch, tmp_path)
    resp, code = _call(app, '/api/run/kline_cache', {'market': 'cn_stock', 'freq': ''})
    assert code == 200 and 'market=cn_stock' in calls[0] and not any(a.startswith('freq=') for a in calls[0])


def test_run_collector_missing_or_bad_action(monkeypatch, tmp_path):
    app, calls = _api(monkeypatch, tmp_path)
    for body in ({}, {'action': 'rm'}, {'action': None}):
        resp, code = _call(app, '/api/run/collector', body)
        assert code == 400 and calls == []


# ====================== 第二轮（2026-12-20 r2）：复核上一班修复的同类入口 + 收尾 =====================
def _ref_frames():
    return {
        'write_list': pd.DataFrame({'code': ['000001.SZ'], 'name': ['x']}),
        'write_adj': pd.DataFrame({'code': ['000001.SZ'], 'date': ['20260304'], 'adj_factor': [1.0]}),
        'write_calendar': pd.DataFrame({'exchange': ['SSE'], 'cal_date': ['20260304'], 'is_open': [1],
                                        'pretrade_date': ['20260303']}),
    }


@pytest.mark.parametrize('meth', ['write_list', 'write_adj', 'write_calendar'])
def test_reference_writers_reject_path_unsafe_market(tmp_path, meth):
    """同类入口复核（上一班只修了 write_kline）：reference 三件套的 market 同样拼进落盘路径。
    market='..' 时目录已存在 → 修前成功写到 data/market/.._xxx.csv（reference 之外）；'../escape' 时修前 FileNotFoundError。"""
    df = _ref_frames()[meth]
    with pytest.raises(ValueError):
        getattr(_collector(tmp_path), meth)('..', df)
    assert not list((tmp_path / 'data/market').glob('.._*')), '写到了 reference 目录之外'
    assert not list((tmp_path / 'data/market/reference').glob('*')), '有 error 时不应落盘'
    with pytest.raises(ValueError):
        getattr(_collector(tmp_path), meth)('../escape', df)
    assert not (tmp_path.parent / 'escape').exists()


def test_reference_writers_good_market_still_work(tmp_path):
    """合法市场名不误伤：三件套照常落盘。"""
    for meth, df in _ref_frames().items():
        res = getattr(_collector(tmp_path), meth)('cn_stock', df)
        assert res.ok, (meth, res.errors)
    assert (tmp_path / 'data/market/reference/cn_stock/cn_stock_list.csv').exists()
    assert (tmp_path / 'data/market/reference/cn_stock/cn_stock_adj.csv').exists()
    assert (tmp_path / 'data/market/reference/cn_stock/cn_stock_calendar.csv').exists()


def test_write_kline_rejects_dotdot_market(tmp_path):
    """'..' 能通过 [\\w.\\-]+ 字符校验，但会把目录抬到上一层——同样要拒绝。"""
    with pytest.raises(ValueError):
        _collector(tmp_path).write_kline('..', '1d', _df())
    codebased_up = tmp_path / 'data/market/kline/1d'
    assert not codebased_up.exists(), "market='..' 不得把 codebased/.. 解析成 kline/1d"


def test_run_endpoints_non_dict_json_body_is_400(monkeypatch, tmp_path):
    """非 dict JSON 请求体（数组/字符串/数字）：before_request 守卫与视图里的 data.get → AttributeError 500（修前实测）。
    期望 400、不建任务；视图直调（绕过守卫）也不得抛异常。"""
    app, calls = _api(monkeypatch, tmp_path)
    c = app.test_client()
    for ep in ('/api/run/collector', '/api/run/kline_cache'):
        for body in ([1, 2], 'abc', 5):
            r = c.post(ep, json=body)
            assert r.status_code == 400, (ep, body, r.status_code)
    resp, code = _call(app, '/api/run/collector', [1, 2])
    assert code == 400
    resp, code = _call(app, '/api/run/kline_cache', [1, 2])
    assert code == 400, '非 dict body 不得被当成「全市场重建」放行'
    assert calls == []


@pytest.mark.parametrize('k,good', [('market', 'cn_stock,hk_stock'), ('freq', '1d,1m'), ('year', '2025,2026')])
def test_run_kline_cache_ascii_tokens_only(monkeypatch, tmp_path, k, good):
    """收尾上一班 B7：`\\w` 含 Unicode 字母，中文 market/freq/year 能进 argv（要等子进程才报未知市场）。"""
    app, calls = _api(monkeypatch, tmp_path)
    resp, code = _call(app, '/api/run/kline_cache', {k: '美股'})
    assert code == 400 and calls == [], (code, calls)
    resp, code = _call(app, '/api/run/kline_cache', {k: good})
    assert code == 200 and f'{k}={good}' in calls[0], calls
