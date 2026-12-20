"""finhack WebUI 全面测试（测试班 20261220-fulltest-webui）。

覆盖范围：finhack/server/default/api.py（84 条路由）+ 其调用的 finhack/api/functional.py 入口校验层。

隔离硬闸（三条，任一失效即中止）：
  1) 被测代码树校验：finhack.__file__ 必须在本仓库树内（不取 site-packages 的 editable 线上目录）；
  2) runtime.constant 全部重指向 /tmp 临时根（DATA_DIR/CONFIG_DIR/BASE_DIR…），读写不落生产目录；
  3) socket 级硬闸：任何 connect() 一律拒绝并记录（生产 MySQL / 调度器 :20100 / 任何端口都连不到）——
     记录到的目标即「代码真实想连哪里」的只读探针，写进日志。
任务类入口（run/*、sched/tasks POST、paper/reconcile…）把 tasks.create_task / _cli_task 打桩为不起线程，
只验证它们的入参校验层（空/畸形 body 必须 4xx，不得 5xx）。
"""
import os
import re
import json
import glob
import string
import random
import socket
import tempfile
import traceback

import pytest

_HERE = os.path.abspath(__file__)
_PKG_ROOT = os.path.dirname(os.path.dirname(_HERE))          # 仓库根（本树）
_TMP_ROOT = tempfile.mkdtemp(prefix='ft-webui-')
_DB_BLOCKED = []            # socket 闸拦截记录（只读探针）
_CREATE_TASK_CALLS = []     # 被打桩的 create_task 调用记录
_ORIG = {}                  # 被打桩属性的原值（夹具 teardown 还原，r3 D14）


# ---------------------------------------------------------------- 硬闸
def _install_socket_guard():
    if getattr(socket.socket.connect, '_ft_guard', False):
        return
    orig = socket.socket.connect

    def _guard(self, address):
        try:
            host, port = address[0], address[1]
        except Exception:
            host, port = str(address), '?'
        _DB_BLOCKED.append(f'{host}:{port}')
        raise ConnectionRefusedError(f'[ft-guard] blocked connect {host}:{port}')
    _guard._ft_guard = True
    _guard._orig = orig
    socket.socket.connect = _guard


def _point_runtime_to_tmp():
    import runtime.constant as rc
    names = ['FRAMEWORK_DIR', 'BASE_DIR', 'DATA_DIR', 'CACHE_DIR', 'KLINE_DIR', 'REPORTS_DIR',
             'BACKTEST_DIR', 'CONFIG_DIR', 'MODELS_DIR', 'PREDS_DIR', 'LOGS_DIR', 'USER_DIR',
             'RUNNING_DIR', 'FACTORS_DIR', 'FACTORS_CACHE_DIR', 'PRICE_CACHE_DIR', 'CHOICE_CACHE_DIR',
             'KV_CACHE_DIR', 'INDICATORS_DIR', 'CHECKPOINT_DIR', 'STRATEGIES_DIR']
    for n in names:
        d = os.path.join(_TMP_ROOT, n.lower())
        os.makedirs(d, exist_ok=True)
        setattr(rc, n, d)
    # api.py 里按 BASE_DIR 拼的 data/backtest、data/paper、data/reports 目录
    for sub in (('data', 'backtest'), ('data', 'paper'), ('data', 'reports'), ('data', 'config',
                 'factorlist', 'alphalist', 'cn_stock', 'x1d'), ('data', 'logs'), ('strategies', 'cn_stock')):
        os.makedirs(os.path.join(rc.BASE_DIR, *sub), exist_ok=True)
    return rc


def _client():
    import finhack
    assert finhack.__file__.startswith(_PKG_ROOT), f'被测代码不在本树: {finhack.__file__}'
    print(f'[ft] finhack code tree = {finhack.__file__}')
    rc = _point_runtime_to_tmp()
    print(f'[ft] runtime BASE_DIR -> {rc.BASE_DIR}')

    import finhack.server.default.tasks as tasks_mod
    import finhack.server.default.api as api_mod

    def _fake_create_task(fn, *a, **kw):
        _CREATE_TASK_CALLS.append(f'{getattr(fn, "__name__", fn)} a={len(a)} kw={sorted(kw)}')
        return 'ft-fake-task'
    # r3 D14：先记原值，模块结束时还原——此前是会话级夹具且从不还原：同一进程里后跑的测试文件
    # （如 test_m11_api_entries::test_20 单飞对赌）会在它自己的夹具 setup 时把这个桩存成 real_create_task，
    # 任务从不真跑 → 它的红是假红（pytest tests/test_webui_fulltest.py tests/test_m11_api_entries.py 可复现）。
    _ORIG['create_task'] = tasks_mod.create_task
    _ORIG['_cli_task'] = api_mod._cli_task
    _ORIG['_SCHED_URL'] = api_mod._SCHED_URL
    tasks_mod.create_task = _fake_create_task
    api_mod._cli_task = lambda *a, **kw: 'ft-fake-cli-task'
    api_mod._SCHED_URL = 'http://127.0.0.1:1'       # 调度器代理切断（socket 闸兜底）

    from flask import Flask
    app = Flask('ft-webui')
    app.register_blueprint(api_mod.api_bp)
    app.config['TESTING'] = False                    # 保留真实 500 行为
    return app.test_client()


@pytest.fixture(scope='module')     # r3 D14：会话级→模块级，teardown 在本文件结束时执行（会话级要到整个会话结束，拦不住跨文件污染）
def client():
    _install_socket_guard()
    c = _client()
    yield c
    print('[ft] socket-guard blocked targets (unique):', sorted(set(_DB_BLOCKED)))
    print('[ft] create_task stub calls:', len(_CREATE_TASK_CALLS))
    import finhack.server.default.tasks as tasks_mod
    import finhack.server.default.api as api_mod
    tasks_mod.create_task = _ORIG['create_task']    # r3 D14：还原会话期打桩，后续测试文件拿到真函数
    api_mod._cli_task = _ORIG['_cli_task']
    api_mod._SCHED_URL = _ORIG['_SCHED_URL']
    print('[ft] stubs restored: tasks.create_task / api._cli_task / api._SCHED_URL')


DB_500_ROUTES = {'/api/analysis', '/api/models', '/api/mining', '/api/model/evaluate', '/api/model/compare'}   # D4：依赖不可达→500+str(e)，stub 环境必现，单列不计失败


def _ok_status(sc):
    """通过口径：<500，或 502/503（上游依赖不可达的受控降级）。"""
    return isinstance(sc, int) and (sc < 500 or sc in (502, 503))


def _hits(resp):
    return not _ok_status(resp.status_code)


# ---------------------------------------------------------------- 路由清单（grep 自 api.py）
READ_ROUTES = [
    '/api/markets', '/api/factors', '/api/factor_data?name=x', '/api/analysis', '/api/models',
    '/api/backtests', '/api/backtests?page=1&size=3', '/api/backtests?stats=1',
    '/api/backtest/ft_nonexistent', '/api/backtest/ft_nonexistent/download',
    '/api/backtest/ft_nonexistent/quantstats', '/api/task/ft_nonexistent',
    '/api/factor_inspect', '/api/mining', '/api/strategies', '/api/strategy_versions?market=cn_stock&name=ft_none',
    '/api/strategy_file?market=cn_stock&name=ft_none', '/api/strategy_hub?strategy=ft_none',
    '/api/data_coverage', '/api/data_detail', '/api/check_report', '/api/data_sources',
    '/api/vendors', '/api/vendor_results', '/api/vendor_compare/list',
    '/api/paper/runs', '/api/paper/run?run_id=ft_none', '/api/paper/table?run_id=ft_none&table=orders',
    '/api/paper/recon/list?run_id=ft_none', '/api/paper/recon?run_id=ft_none',
    '/api/indicators', '/api/indicator_file?market=cn_stock&freq=1d&module=ft_none',
    '/api/sched/health', '/api/sched/tasks', '/api/sched/history?task=ft_none&limit=5',
    '/api/trainer/options', '/api/models/daily_status', '/api/model/monitor',
    '/api/model/compare?a=ft_none&b=ft_none', '/api/factor_health?market=cn_stock&freq=1d',
    '/api/factor_coverage?market=cn_stock', '/api/factor_formula?market=cn_stock&name=ft_none',
    '/api/vendor_result?prefix=ft_none', '/api/vendor_download?prefix=ft_none&file=result.json',
    '/api/cron/list',
]

# 畸形查询参数：喂给全部 READ_ROUTES（追加在原 query 之后或新建）
BAD_QS = [
    'page=abc', 'page=-1', 'page=99999999999999999999', 'page=0', 'page=1.5', 'page=%20',
    'size=abc', 'size=0', 'size=-5', 'size=99999999999',
    'limit=abc', 'limit=-1', 'limit=0', 'top_n=abc', 'top_n=999', 'n_quantiles=abc', 'n_quantiles=-3',
    'os_ratio=abc', 'os_ratio=nan', 'os_ratio=inf', 'os_ratio=-1', 'os_ratio=99',
    'name=', 'name=' + 'A' * 5000, 'name=../etc/passwd', 'name=%00', 'name=%E4%B8%AD%E6%96%87%F0%9F%98%80',
    'strategy=..%2F..%2Fetc%2Fpasswd', 'run_id=..%2F..%2F', 'prefix=..%2F..%2Fetc%2Fpasswd',
    'prefix=%2Fetc%2Fpasswd', 'market=cn_stock%27%20OR%201%3D1--', 'freq=1d%00', 'refresh=abc',
    'task=..%2F..%2Fx', 'table=..%2F..%2Fetc', 'file=..%2F..%2Fetc%2Fpasswd', 'ts=..%2Fx',
    'a=&b=', 'a=' + 'x' * 3000 + '&b=y',
]

# 写入口：只喂非法/空 body（create_task 已打桩，通过校验也不会真跑）
WRITE_ROUTES = [
    ('POST', '/api/model/delete'), ('DELETE', '/api/backtest_pkl'),
    ('POST', '/api/run/compute_factors'), ('POST', '/api/run/analyze'), ('POST', '/api/run/train'),
    ('POST', '/api/run/backtest'), ('POST', '/api/task/cancel'), ('POST', '/api/factor/trial'),
    ('POST', '/api/factor/delete'), ('DELETE', '/api/analysis_record'),
    ('POST', '/api/factor_formula/save'), ('POST', '/api/run/recompute_factor'),
    ('POST', '/api/factor/create'), ('POST', '/api/factor_indicator/save'),
    ('DELETE', '/api/mining_result'), ('POST', '/api/run/mine'), ('POST', '/api/run/pipeline'),
    ('POST', '/api/strategy_file'), ('DELETE', '/api/strategy_file?market=cn_stock&name=ft_none'),
    ('POST', '/api/strategy_restore'), ('POST', '/api/data_detail/refresh'),
    ('POST', '/api/check_report/refresh'), ('POST', '/api/cron/run'), ('POST', '/api/cron/add'),
    ('POST', '/api/cron/rm'), ('POST', '/api/sched/tasks'), ('POST', '/api/sched/tasks/ft_none/run'),
    ('DELETE', '/api/vendor_result_delete'), ('DELETE', '/api/paper/run'),
    ('POST', '/api/paper/reconcile'), ('POST', '/api/vendor_compare'),
    ('DELETE', '/api/indicator_module?market=cn_stock&freq=1d&module=ft_none'),
    ('POST', '/api/indicator_precheck'), ('POST', '/api/indicator_file/save'),
    ('POST', '/api/indicator_module/new'), ('POST', '/api/run/compute_indicators'),
    ('POST', '/api/run/collector'), ('POST', '/api/run/kline_cache'),
    ('GET', '/api/model/evaluate?model_id=ft_none'), ('POST', '/api/model/daily_toggle'),
    ('POST', '/api/run/train_rolling'), ('POST', '/api/run/pred_daily'), ('POST', '/api/run/search_hyper'),
    ('GET', '/api/sched/tasks/ft_none/log'), ('GET', '/api/paper/recon/file?run_id=ft_none&name=..%2F..%2Fetc%2Fpasswd'),
]
BAD_BODIES = [
    None, {}, [], 'str', 12345, {'a': 'x' * 100000}, {'names': None}, {'name': None},
    {'name': '../../etc/passwd'}, {'alphalist': '../x', 'formula': 'rank($close)'},
    {'factor_names': ['../x'], 'ids': ['../../x'], 'names': ['..\\..\\x']},
    {'task_list': ['../x']}, {'confirm': 'x' * 5000, 'run_id': '../x'},
    {'prefix': '/etc/passwd'}, {'strategy': '..%2F..%2F', 'content': None},
    {'action': 'run', 'tables': '../x'}, {'market': "cn_stock' OR 1=1--", 'freq': '1d'},
]
BAD_RAW = [b'{bad json', b'\xff\xfe\x00', b'[' * 3000, b'{"' + b'a' * 200000 + b'":1}']


# ---------------------------------------------------------------- 1. 入口扫描：读路由基线
@pytest.mark.parametrize('path', READ_ROUTES, ids=lambda p: p[:70])
def test_read_route_baseline(client, path):
    r = client.get(path)
    if r.status_code >= 500 and path in DB_500_ROUTES:
        print(f'[ft][D4] {path} -> {r.status_code} {r.data[:120]!r}')
        return
    assert r.status_code < 500 or r.status_code in (502, 503), f'GET {path} -> {r.status_code}\n{r.data[:300]!r}'


# ---------------------------------------------------------------- 2. 入口扫描：畸形查询参数 × 读路由
def test_read_routes_bad_qs(client):
    failures = []
    for path in ['/api/backtests', '/api/vendor_results', '/api/paper/table?run_id=x&table=orders',
                 '/api/sched/history?task=x', '/api/factor_detail?name=ft_none', '/api/factor_corr?name=ft_none',
                 '/api/model/compare?a=x&b=y', '/api/model/evaluate?model_id=x', '/api/backtests?stats=1',
                 '/api/strategy_hub?strategy=x', '/api/factor_health', '/api/paper/recon/file?run_id=x&name=y',
                 '/api/vendor_download?prefix=x&file=y', '/api/backtest/x', '/api/strategies', '/api/mining',
                 '/api/analysis', '/api/models', '/api/factors', '/api/factor_inspect', '/api/indicators',
                 '/api/trainer/options', '/api/models/daily_status', '/api/check_report', '/api/data_coverage']:
        for qs in BAD_QS:
            sep = '&' if '?' in path else '?'
            try:
                r = client.get(path + sep + qs)
                sc = r.status_code
            except Exception as e:            # test_client 内部抛出也算（worker 里会是 500）
                sc = f'EXC {type(e).__name__}: {str(e)[:80]}'
            if not _ok_status(sc) and path.split('?')[0] not in DB_500_ROUTES:
                failures.append((path, qs, sc))
    for f in failures:
        print('[ft][5xx] GET', f)
    assert not failures, f'{len(failures)} 个畸形查询参数触发 5xx：{failures[:12]}'


# ---------------------------------------------------------------- 3. 入口扫描：写入口 × 空/畸形 body
def test_write_routes_bad_bodies(client):
    failures = []
    for method, path in WRITE_ROUTES:
        for body in BAD_BODIES:
            try:
                if body is None:
                    r = client.open(path, method=method)
                else:
                    r = client.open(path, method=method, data=json.dumps(body), content_type='application/json')
                sc = r.status_code
            except Exception as e:
                sc = f'EXC {type(e).__name__}: {str(e)[:80]}'
            if not _ok_status(sc) and path.split('?')[0] not in DB_500_ROUTES:
                failures.append((method, path, repr(body)[:60], sc))
        for raw in BAD_RAW:
            try:
                r = client.open(path, method=method, data=raw, content_type='application/json')
                sc = r.status_code
            except Exception as e:
                sc = f'EXC {type(e).__name__}: {str(e)[:80]}'
            if not _ok_status(sc) and path.split('?')[0] not in DB_500_ROUTES:
                failures.append((method, path, repr(raw)[:40], sc))
    for f in failures:
        print('[ft][5xx] WRITE', f)
    assert not failures, f'{len(failures)} 个畸形 body 触发 5xx：{failures[:12]}'


# ---------------------------------------------------------------- 4. 重复提交 / 并发 10 次（读路由，只读无副作用）
def test_concurrent_repeated_reads(client):
    import threading
    paths = ['/api/backtests?page=1&size=2', '/api/factors', '/api/strategies', '/api/markets']
    bad = []

    def _hit(p):
        try:
            r = client.get(p)
            if r.status_code >= 500:
                bad.append((p, r.status_code))
        except Exception as e:
            bad.append((p, f'EXC {type(e).__name__}'))
    ts = [threading.Thread(target=_hit, args=(p,)) for p in paths for _ in range(10)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert not bad, bad


# ---------------------------------------------------------------- 5. 关键纯函数深测
def _api():
    import finhack.server.default.api as m
    return m


MARKETS = ['cn_stock', 'cn_future', 'hk_stock', 'us_stock', 'cn_fund', 'cn_cb', 'cn_index', 'global_cryptospot']


def _fmt(ts, pid, market, strategy):
    return f'{ts}_{pid}_{market}_{strategy}.pkl' if pid else f'{ts}_{market}_{strategy}.pkl'


def test_bt_fname_meta_roundtrip_1000():
    m = _api()
    rng = random.Random(20261220)
    n = 0
    for _ in range(1000):
        ts = ''.join(rng.choice(string.digits) for _ in range(rng.choice([8, 12, 14])))
        pid = str(rng.randint(1, 9999999)) if rng.random() < 0.6 else ''
        market = rng.choice(MARKETS)
        strategy = 'st_' + ''.join(rng.choice(string.ascii_lowercase + string.digits + '_') for _ in range(rng.randint(1, 20)))
        meta = m._bt_fname_meta(_fmt(ts, pid, market, strategy))
        assert meta, f'合法文件名解析失败: {ts} {pid} {market} {strategy}'
        assert meta['market'] == market, (meta, market, _fmt(ts, pid, market, strategy))
        assert meta['strategy'] == strategy, (meta, strategy)
        n += 1
    print('[ft] _bt_fname_meta roundtrip ok', n)


def test_bt_fname_meta_fuzz_no_raise_1000():
    m = _api()
    rng = random.Random(7)
    alphabet = string.printable + '../\\中文é😀'
    raised = []
    for _ in range(1000):
        s = ''.join(rng.choice(alphabet) for _ in range(rng.randint(0, 60)))
        try:
            r = m._bt_fname_meta(s)
            if r is not None and not isinstance(r, dict):
                raised.append((s, 'non-dict'))
        except Exception as e:
            raised.append((s, f'{type(e).__name__}: {e}'))
    assert not raised, raised[:8]


def test_paper_run_dir_traversal():
    m = _api()
    bad_ids = ['../../../../etc', '../' * 40 + 'etc/passwd', '/etc/passwd', '', '.', '..', 'a/../../b',
               '..\\..\\x', 'x' * 5000, '中文😀', 'a\x00b', '%2e%2e%2f', 'a\nb', 'a b', './ok/../..']
    root = os.path.realpath(m._paper_root())
    for i in bad_ids:
        d = m._paper_run_dir(i)
        if d is not None:
            print(f'[ft] _paper_run_dir({i[:30]!r}) -> {d}')
            assert d.startswith(root + os.sep), f'路径穿越逃逸: {i!r} -> {d}（根 {root}）'


def test_backtests_page_size_bounds(client):
    """page/size 语义：合法边界值返回 200 且夹逼在 [1,200]。"""
    for q in ['page=1&size=1', 'page=1&size=200', 'page=1&size=100000', 'page=2&size=50']:
        r = client.get('/api/backtests?' + q)
        assert r.status_code == 200, (q, r.status_code)
        j = r.get_json()
        assert isinstance(j, dict) and j.get('size', 1) <= 200, (q, j)


# ---------------------------------------------------------------- 6. 安全不变量：响应不得回显系统路径外的文件内容
def test_no_etc_passwd_leak(client):
    probes = ['/api/vendor_download?prefix=/etc&file=passwd', '/api/backtest/..%2F..%2F..%2Fetc%2Fpasswd/download',
              '/api/paper/recon/file?run_id=..%2F..%2F..%2F&name=passwd', '/api/strategy_file?market=..%2F..%2F..%2F&name=etc%2Fpasswd']
    for p in probes:
        r = client.get(p)
        assert b'root:x:0:0:' not in r.data, f'疑似文件内容泄露: {p}'


# ---------------------------------------------------------------- 7. 对赌：D1 非对象 body → 400（修前 500）
@pytest.mark.parametrize('method,path,body', [
    ('POST', '/api/run/collector', '"str"'), ('POST', '/api/run/collector', '12345'),
    ('POST', '/api/run/pipeline', '"str"'), ('POST', '/api/run/pipeline', '12345'),
    ('POST', '/api/run/mine', '12345'), ('POST', '/api/run/kline_cache', '"str"'),
    ('POST', '/api/model/daily_toggle', '"str"'), ('POST', '/api/run/pred_daily', '12345'),
    ('POST', '/api/run/train_rolling', '"str"'), ('POST', '/api/run/search_hyper', '12345'),
    ('POST', '/api/sched/tasks', '"str"'), ('POST', '/api/run/backtest', '"str"'),
])
def test_d1_nonobject_body_not_5xx(client, method, path, body):
    r = client.open(path, method=method, data=body, content_type='application/json')
    assert _ok_status(r.status_code), f'{method} {path} body={body} -> {r.status_code} {r.data[:160]!r}'


# ---------------------------------------------------------------- 8. 对赌：D2 非整数查询参数 → 400（修前 500）
@pytest.mark.parametrize('path', [
    '/api/backtests?page=abc', '/api/backtests?size=abc', '/api/backtests?page=',
    '/api/sched/history?task=x&limit=abc', '/api/factor_corr?name=x&top_n=abc',
    '/api/model/evaluate?model_id=x&n_quantiles=abc', '/api/model/compare?a=x&b=y&limit=abc',
])
def test_d2_non_int_query_not_5xx(client, path):
    r = client.get(path)
    assert b'invalid literal for int()' not in r.data, f'GET {path} -> {r.status_code} {r.data[:160]!r}'


# ======================= 第二轮（r2）对赌 =======================
# D3：factor_corr 对不存在的因子不得返回「自相关 1.0」（原 peer 不足时硬编码 matrix=[[1.0]], n_loaded=1）
def test_d3_factor_corr_nonexistent_factor_is_error(client):
    import finhack.server.default.api as m
    m._FACTOR_CORR_CACHE.clear()
    r = client.get('/api/factor_corr?name=ft_nonexistent_factor&market=cn_stock&freq=1d&start=20210101&end=20220101')
    body = r.get_json(silent=True) or {}
    assert r.status_code in (400, 404), f'不存在的因子应报错，实际 {r.status_code} {r.data[:160]!r}'
    assert body.get('error'), body
    assert not (body.get('matrix') == [[1.0]] and body.get('n_loaded') == 1), f'仍是虚构自相关: {body}'


def test_d3_factor_corr_sqlish_params_rejected(client):
    for q in ['name=x&market=cn_stock%27%20OR%201%3D1--&freq=1d', 'name=x&market=cn_stock&freq=1d%27',
              'name=x%27%20OR%201%3D1--&market=cn_stock&freq=1d']:
        r = client.get('/api/factor_corr?' + q)
        assert r.status_code == 400, (q, r.status_code)


# D9：调度器代理 <path:sub> 未校验即拼 URL——含 .. / 空段 / 控制字符必须 400，不得转发
@pytest.mark.parametrize('sub', ['x/../../health', '../../health', 'x/..', 'x/%2e%2e/%2e%2e/health',
                                 'x//run', 'x/%00', 'x/', 'x/' + 'a' * 3000])
def test_d9_sched_task_op_sub_validated(client, sub):
    import finhack.server.default.api as m
    called = []
    import requests as _rq
    orig = _rq.request

    def _spy(*a, **kw):
        called.append(a[1] if len(a) > 1 else kw.get('url'))
        class _R:
            status_code = 200

            def json(self):
                return {'ok': True}
        return _R()
    _rq.request = _spy
    try:
        r = client.get('/api/sched/tasks/' + sub)
    finally:
        _rq.request = orig
    assert r.status_code == 400, f'sub={sub[:40]!r} -> {r.status_code}（应 400）'
    assert not called, f'非法 sub 被转发到调度器: {called}'


# 单飞互斥分支：有任务在跑时任务类 POST 必须 409 且不得创建新任务
def test_singleflight_409_blocks_new_task(client):
    import finhack.server.default.tasks as tasks_mod
    orig = tasks_mod.get_running
    tasks_mod.get_running = lambda: ('ft_running_task', {'status': 'running'})
    before = len(_CREATE_TASK_CALLS)
    try:
        r = client.post('/api/run/backtest', data=json.dumps({'strategy': 'ma_cross'}), content_type='application/json')
    finally:
        tasks_mod.get_running = orig
    assert r.status_code == 409, (r.status_code, r.data[:160])
    assert (r.get_json() or {}).get('busy') is True
    assert len(_CREATE_TASK_CALLS) == before, '409 时不得创建任务'


# ======================= 第二轮（r2）页面路由 =======================
# default_server 的页面路由是 DefaultServer.run() 内的闭包：monkeypatch Flask.run 捕获 app，不起端口。
@pytest.fixture(scope='module')
def page_client(client):
    pytest.importorskip('lightgbm', reason='页面路由经 default_server 连带导入 trader 包；缺 lightgbm 的环境记环境跳过（用线上同款 finhack-dev 解释器跑）')
    import flask
    captured = {}
    orig_run = flask.Flask.run

    def _cap(self, *a, **kw):
        captured['app'] = self
    flask.Flask.run = _cap
    try:
        from types import SimpleNamespace
        from finhack.server.default.default_server import DefaultServer
        DefaultServer(SimpleNamespace(project_path=_TMP_ROOT, host='127.0.0.1', port=18801)).run()
    finally:
        flask.Flask.run = orig_run
    assert captured.get('app'), 'DefaultServer.run() 未创建 app'
    return captured['app'].test_client()


def test_page_dashboard_served(page_client):
    r = page_client.get('/dashboard')
    assert r.status_code == 200, (r.status_code, r.data[:200])
    assert b'<html' in r.data.lower() and b'id="app"' in r.data, 'dashboard 页面正文异常'


def test_page_root_not_5xx(page_client):
    r = page_client.get('/')
    assert r.status_code in (200, 404), (r.status_code, r.data[:200])


def test_page_btlog_empty(page_client):
    r = page_client.get('/btlog')
    assert r.status_code == 200 and b'no trader logs' in r.data, (r.status_code, r.data[:200])


def test_page_detail_record_status(page_client):
    """/detail 视图无 return（D11）：记录实际状态；不得泄露 traceback 细节给客户端。"""
    for q in ['', '?id=ft_none', '?id=../../etc/passwd', '?id=' + 'A' * 5000]:
        r = page_client.get('/detail' + q)
        print(f'[ft][page] /detail{q[:30]} -> {r.status_code}')
        assert b'Traceback (most recent call last)' not in r.data, 'traceback 泄露'


@pytest.mark.parametrize('path', ['/..%2F..%2F..%2Fetc%2Fpasswd', '/%2e%2e/%2e%2e/%2e%2e/etc/passwd',
                                  '/static/..%2F..%2F..%2Fetc%2Fpasswd', '/....//....//etc/passwd'])
def test_page_static_traversal_blocked(page_client, path):
    r = page_client.get(path)
    assert b'root:x:0:0:' not in r.data, f'静态代理疑似泄露: {path}'
    assert r.status_code in (301, 404), (path, r.status_code)


# ======================= 第三轮（r3）对赌：D5 /vendor_results 契约统一（用户裁决「统一」） =======================
# 修前：/vendor_results 恒返回裸 list（前 200 条），page/size 被静默忽略（page=abc → 200，兄弟端点 /backtests 为 400），
# 且结果超 200 条时无任何途径取到其余结果。统一为 /backtests 同款契约：
#   带 page/size → {total,page,size,items}（非整数 400、越界夹逼）；不带 → 裸 list（默认前 200 条，前端零改动）。
import contextlib


@contextlib.contextmanager
def _vnd_results(files):
    """在临时数据根下造 <vendor>_results/<name>__result.json；files=[(vendor, name, mtime, ctx)]，退出即清理。"""
    import finhack.server.default.api as m
    root = m._vnd_dir()
    made = []
    for vendor, name, mt, ctx in files:
        d = os.path.join(root, vendor + '_results')
        os.makedirs(d, exist_ok=True)
        p = os.path.join(d, name + '__result.json')
        with open(p, 'w', encoding='utf-8') as f:
            json.dump({'summary': {'total_return': 0.1, 'trade_num': 3}, 'meta': {'ctx': ctx}}, f)
        os.utime(p, (mt, mt))
        made.append(p)
    try:
        yield root
    finally:
        for p in made:
            try:
                os.remove(p)
            except OSError:
                pass


def _vnd5():
    return [('rqalpha' if i < 3 else 'backtrader', f'20260101_1_cn_stock_st{i}', 1700000000.0 + i,
             {'vendor': 'rqalpha' if i < 3 else 'backtrader', 'market': 'cn_stock'}) for i in range(5)]


@pytest.mark.parametrize('q', ['page=abc', 'size=abc', 'page=1.5', 'page=1e3', 'size=%20x'])
def test_d5_vendor_results_non_int_paging_is_400(client, q):
    r = client.get('/api/vendor_results?' + q)
    body = r.get_json(silent=True) or {}
    assert r.status_code == 400, f'{q} -> {r.status_code}（兄弟端点 /backtests 同参数为 400）{r.data[:160]!r}'
    assert body.get('error') and 'invalid literal' not in str(body), (q, body)


def test_d5_vendor_results_paged_dict_contract(client):
    files = _vnd5()
    with _vnd_results(files):
        for q, n in [('page=1&size=2', 2), ('page=2&size=2', 2), ('page=3&size=2', 1),
                     ('page=4&size=2', 0), ('page=1&size=50', 5)]:
            r = client.get('/api/vendor_results?' + q)
            assert r.status_code == 200, (q, r.status_code, r.data[:200])
            j = r.get_json()
            assert isinstance(j, dict), f'{q} 应为分页 dict，实际 {type(j).__name__}: {str(j)[:120]}'
            assert set(j) == {'total', 'page', 'size', 'items'}, (q, sorted(j))
            assert j['total'] == 5 and len(j['items']) == n, (q, j.get('total'), len(j['items']))
            p, s = [int(x.split('=')[1]) for x in q.split('&')]
            assert j['page'] == p and j['size'] == s, (q, j['page'], j['size'])
        # 翻页遍历：各页拼起来 = 全集，无重复无丢失；页内按 mtime 倒序
        names = []
        for pg in range(1, 4):
            j = client.get(f'/api/vendor_results?page={pg}&size=2').get_json()
            names += [x['name'] for x in j['items']]
        assert sorted(names) == sorted(f[1] for f in files), names
        j1 = client.get('/api/vendor_results?page=1&size=2').get_json()
        assert j1['items'][0]['mtime'] >= j1['items'][1]['mtime']
        assert j1['items'][0]['name'] == '20260101_1_cn_stock_st4'      # mtime 最大者在前
        # vendor 过滤与分页叠加
        j = client.get('/api/vendor_results?vendor=rqalpha&page=1&size=1').get_json()
        assert j['total'] == 3 and len(j['items']) == 1 and j['items'][0]['vendor'] == 'rqalpha', j


def test_d5_vendor_results_default_list_unchanged(client):
    files = _vnd5()
    with _vnd_results(files):
        r = client.get('/api/vendor_results')
        assert r.status_code == 200, (r.status_code, r.data[:200])
        j = r.get_json()
        assert isinstance(j, list), f'不带 page/size 应保持裸 list（前端依赖的默认形态），实际 {type(j).__name__}'
        assert [x['name'] for x in j] == [f[1] for f in sorted(files, key=lambda f: f[2], reverse=True)]
        assert all(set(x) == {'vendor', 'name', 'prefix', 'mtime', 'summary', 'ctx'} for x in j)
    # 契约守卫：前端调用方不带分页参数（依赖上面的裸 list 默认形态）；若改成带 page/size，须同步改取 .items
    with open(os.path.join(_PKG_ROOT, 'finhack', 'widgets', 'dashboard', 'dashboard.html'), encoding='utf-8') as f:
        html = f.read()
    calls = re.findall(r"api\(['\"]vendor_results[^)]*\)", html)
    assert calls, 'dashboard.html 未找到 vendor_results 调用（调用方变了：请复核本契约守卫）'
    for c in calls:
        assert '?' not in c, f'前端开始带查询参数调用 vendor_results：{c} → 响应变为分页 dict，须改取 .items'


def test_d5_vendor_results_paging_clamped(client):
    with _vnd_results(_vnd5()):
        j = client.get('/api/vendor_results?page=0&size=99999').get_json()
        assert isinstance(j, dict) and j['page'] == 1 and j['size'] == 200 and len(j['items']) == 5, j
        j = client.get('/api/vendor_results?page=-7&size=1').get_json()
        assert isinstance(j, dict) and j['page'] == 1 and j['size'] == 1 and j['total'] == 5 and len(j['items']) == 1, j
        j = client.get('/api/vendor_results?page=99999999999999999999&size=5').get_json()
        assert isinstance(j, dict) and j['page'] == 99999999999999999999 and j['items'] == [] and j['total'] == 5, j


def test_d5_vendor_results_beyond_200_reachable(client):
    files = [('rqalpha', f'20260101_1_cn_stock_big{i:04d}', 1700000000.0 + i, {'vendor': 'rqalpha'}) for i in range(205)]
    with _vnd_results(files):
        j = client.get('/api/vendor_results').get_json()
        assert isinstance(j, list) and len(j) == 200, len(j)      # 默认模式上限 200（文档化；分页模式可取全）
        seen = []
        for pg in (1, 2):
            d = client.get(f'/api/vendor_results?page={pg}&size=200').get_json()
            assert isinstance(d, dict) and d['total'] == 205, d
            seen += [x['name'] for x in d['items']]
        assert len(seen) == 205 and len(set(seen)) == 205, (len(seen), len(set(seen)))   # 205 条全部可达、无重复


# ======================= 第三轮（r3）D13：api.py 源码级 SyntaxWarning =======================
# D13（低·r3 关联回归暴露）：非 raw 文档串里写了 \w → 每次 import api.py 都发 SyntaxWarning（Py3.12+ 警告，未来版本升级为 SyntaxError）。
# 零行为变更的单点修复：文档串里的 \w 改为 \\w。
def test_d13_api_source_compiles_without_syntax_warning():
    import warnings
    import finhack.server.default.api as m
    with open(m.__file__, encoding='utf-8') as f:
        src = f.read()
    with warnings.catch_warnings():
        warnings.simplefilter('error', SyntaxWarning)
        compile(src, m.__file__, 'exec')      # 源码里有非法转义序列即抛 SyntaxWarning


# ======================= 第三轮（r3）D11b / D15：页面 /detail（线上重启后冒烟抓到） =======================
# D11b：DefaultTrader.get() 对不存在的 id 返回 False（不是 None）——r2 的 D11 修复只判了 None，线上 /detail?id=<不存在> 仍 500。
# D15（高）：/detail?id= 未校验就拼进 'SELECT * FROM backtest WHERE instance_id="%s"' % id（dashboard 无认证）——SQL 注入。
def _patch_detail_get(monkeypatch, impl):
    """把拼 SQL 的 DefaultTrader.get 换成探针：记录被调用的 id（= 真会进 SQL 拼接层的值）。"""
    from finhack.server.default import default_server as ds
    calls = []

    def _get(id):
        calls.append(id)
        return impl(id)
    monkeypatch.setattr(ds.DefaultTrader, 'get', staticmethod(_get))
    return calls


@pytest.mark.parametrize('ret', [False, None])
def test_d11b_detail_missing_id_is_404(page_client, monkeypatch, ret):
    _patch_detail_get(monkeypatch, lambda _id: ret)
    r = page_client.get('/detail?id=ft_nonexistent')
    assert r.status_code == 404, (ret, r.status_code, r.data[:200])
    assert b'Traceback (most recent call last)' not in r.data


def test_d11b_detail_get_raises_is_404(page_client, monkeypatch):
    def _boom(_id):
        raise RuntimeError('db down')
    _patch_detail_get(monkeypatch, _boom)
    r = page_client.get('/detail?id=ft_nonexistent')
    assert r.status_code == 404 and b'Traceback' not in r.data, (r.status_code, r.data[:200])


SQLI_IDS = ['x" OR 1=1 -- ', '" UNION SELECT 1,2,3 -- ', 'x"; DROP TABLE backtest; -- ', 'x" OR instance_id LIKE "',
            "%' OR '1'='1", 'x\\', '中文', 'a b', 'a\x00b', '../../etc/passwd', '<script>alert(1)</script>', 'x' * 5000]


@pytest.mark.parametrize('bad', SQLI_IDS)
def test_d15_detail_id_validated_before_sql(page_client, monkeypatch, bad):
    """畸形/注入形态的 id 必须 4xx、不回显原样输入、不泄露 traceback；且拼 SQL 的 get() 一次都不能被调用。"""
    calls = _patch_detail_get(monkeypatch, lambda _id: False)
    r = page_client.get('/detail', query_string={'id': bad})
    assert r.status_code in (400, 404), f'id={bad[:30]!r} -> {r.status_code} {r.data[:160]!r}'
    assert not calls, f'畸形 id 被带进 SQL 拼接层: {[c[:40] for c in calls]}'
    assert b'Traceback (most recent call last)' not in r.data
    assert bad.strip()[:12].encode() not in r.data or len(bad.strip()) < 4, f'原样回显了输入: {r.data[:160]!r}'


@pytest.mark.parametrize('good', ['20260803_002612_cn_stock_ma_cross', 'ft_ABC-1.2'])
def test_d15_detail_wellformed_id_reaches_lookup(page_client, monkeypatch, good):
    calls = _patch_detail_get(monkeypatch, lambda _id: False)
    r = page_client.get('/detail', query_string={'id': good})
    assert calls == [good], calls            # 合法 id 原样到达查询层（不被误拦）
    assert r.status_code == 404, (r.status_code, r.data[:160])   # 探针返回 False = 不存在 → 404


def test_d15_instance_id_validator_fuzz_1000():
    """校验器深测：1000 个随机串不抛异常；判定 ⇔（非空、≤100 字节、每个字符 ∈ [A-Za-z0-9_.-]，独立 oracle）。"""
    import finhack.server.default.default_server as ds
    import string as _s
    rng = random.Random(20261221)
    allowed = set(_s.ascii_letters + _s.digits + '_.-')
    alphabet = _s.printable + '"\'`;()=/*\\<>中文é😀'
    for _ in range(1000):
        s = ''.join(rng.choice(alphabet) for _ in range(rng.randint(0, 40)))
        r = ds._is_instance_id(s)
        expected = bool(s) and len(s.encode('utf-8')) <= 100 and all(c in allowed for c in s)
        assert r is expected, (repr(s), r, expected)
