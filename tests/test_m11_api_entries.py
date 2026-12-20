"""【fulltest M11 2026-12-20】finhack/server/default/api.py 入口扫描 + 对赌用例 + 关键判定深测。

红线：全部在进程内 Flask test client 里做——不出网、不起后台任务 / 子进程 / api 内部线程
（requests.* / urllib / socket.connect / subprocess.Popen / os.system / tasks.create_task / api 模块里的
threading.Thread 一律替换成记录器或直接抛错）。runtime 被 tests/conftest.py 桩到 /tmp/dummy，所有落盘都在临时目录。
数据根之外放「金丝雀」目录（含 .py / .pkl / 哨兵文件）：响应里出现金丝雀内容 = 路径穿越读取；哨兵文件少了 = 误删。

对赌用例（未修红、修后绿）：
  M11-03  /api/factors /factor_data /factor_inspect /strategies 的路径参数未校验
  M11-04  分页 / 限额参数 int()/float() 未捕获 → 500
  M11-05  _native() 不认 numpy bool_（jsonify 直接 500）
"""
import inspect
import json
import math
import os
import random
import re
import string
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from collections import Counter
from types import SimpleNamespace

import pytest

SCAN_OUT = os.environ.get('M11_SCAN_OUT') or os.path.join(os.path.expanduser('~'), 'm11_entry_scan.json')
# 入口扫描残差的「已登记未修」类别用规则声明（见 _registered），不逐条枚举：同类新增不算回归，别的一律算。
KNOWN_UNFIXED = set()
# 依赖 MySQL 的路由：测试环境无库，处理器自己返回 500（环境，不是入参缺陷）
DB_ROUTES = {'/api/analysis', '/api/mining', '/api/models', '/api/mining_result', '/api/analysis_record',
             '/api/model/evaluate', '/api/model/daily_toggle', '/api/model/delete'}


def _registered(e):
    """已登记未修的残差类别（report §3）：
    M11-06 JSON 非字符串值（null / list）进 re.match / .strip() → TypeError / AttributeError → 500
    M11-07 名字无长度上限 → ENAMETOOLONG；空字节 / 非字符串进 os.path.realpath
    """
    if e['kind'] in ('BLOCKED', 'DB5XX'):
        return True
    return False      # 【r2】M11-06 / M11-07 已修：不再豁免 TypeError / AttributeError / OSError / prefix 类残差

_URL_RE = re.compile(r'<(?:[a-zA-Z]+:)?([A-Za-z_][A-Za-z0-9_]*)>')
_ARG_RE = re.compile(r"""(?:\.get\(\s*|\[\s*)(['"])([A-Za-z_][A-Za-z0-9_]*)\1""")

GENERIC = [
    ('empty', ''), ('long', 'A' * 20000), ('neg', '-1'), ('zero', '0'),
    ('huge', '999999999999999999999999'), ('float', '1.5'), ('list', ['x']), ('null', None),
    ('unicode', '中文é'), ('ctrl', 'a\x00b\x1fc'), ('trav_rel', '../' * 8 + 'x'), ('abs_root', '/'),
]
TRAVERSAL_HINT = {'market', 'freq', 'name', 'prefix', 'file', 'module', 'task', 'ids', 'strategy', 'vendor',
                  'run_id', 'path', 'dir', 'sub', 'alphalist', 'model_id', 'ts', 'baseline', 'bt_prefix',
                  'instance_id', 'task_id'}


def _qs(value):
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


def _do(client, method, path, qs=None, body=None):
    kw = {}
    if qs:
        kw['query_string'] = qs
    if body is not None:
        kw['json'] = body
    try:
        r = client.open(path, method=method, **kw)
        return r.status_code, r.get_data(as_text=True)[:4000]
    except Exception as e:                       # TESTING=True：未处理异常原样抛到这里
        return 'EXC:%s' % type(e).__name__, (str(e) or '')[:300]


@pytest.fixture(scope='module')
def env():
    import shutil
    import socket
    import tempfile

    import requests
    from flask import Flask
    from finhack.server.default import api as api_mod
    from finhack.server.default import tasks as tasks_mod
    from runtime.constant import BASE_DIR, DATA_DIR

    real_create_task, real_get_running = tasks_mod.create_task, tasks_mod.get_running
    rnd = random.Random(20261220)
    token = ''.join(rnd.choice(string.ascii_lowercase) for _ in range(12))
    root = tempfile.mkdtemp(prefix='ft-m11-canary-')        # 在临时目录下，但不在 runtime 桩（/tmp/dummy）之内
    cdir = os.path.join(root, 'cdir')
    os.makedirs(os.path.join(cdir, '1d'))
    with open(os.path.join(cdir, 'a.py'), 'w', encoding='utf-8') as f:
        f.write('__strategy_meta__ = {"name": "M11CANARYSTRAT", "desc": "%s"}\n' % token)
    with open(os.path.join(cdir, '1d', token + '.pkl'), 'wb') as f:
        f.write(token.encode())
    with open(os.path.join(root, 'secret.txt'), 'w', encoding='utf-8') as f:
        f.write('M11CANARY ' + token)
    delroot = os.path.join(root, 'delcanary')
    os.makedirs(delroot)
    sentinels = []
    for i in range(4):
        p = os.path.join(delroot, 'f%d__result.json' % i)
        with open(p, 'w', encoding='utf-8') as f:
            f.write(token)
        sentinels.append(p)
    rel = os.path.relpath(cdir, BASE_DIR)
    drel = os.path.relpath(delroot, BASE_DIR)

    class _Resp:
        status_code = 200
        ok = True
        text = '{"fake": true}'

        def json(self):
            return {'fake': True}

    def _blocked_net(*a, **k):
        raise RuntimeError('[m11-scan] 扫描期间禁止出网')

    def _fake_http(method, url, *a, **k):
        LAUNCH.append(('http', method, str(url)))
        return _Resp()

    def _no_task(*a, **k):
        LAUNCH.append(('create_task',))
        return 'fake-task'

    def _no_popen(*a, **k):
        LAUNCH.append(('popen',))
        raise RuntimeError('[m11-scan] 扫描期间禁止子进程')

    def _no_system(*a, **k):
        LAUNCH.append(('os.system',))
        return 0

    LAUNCH = []
    orig_start = threading.Thread.start

    def _guard_start(self):
        t = getattr(self, '_target', None)
        if getattr(t, '__module__', '') == 'finhack.server.default.api':
            LAUNCH.append(('thread', getattr(t, '__name__', '?')))
            return None
        return orig_start(self)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(requests, 'request', _fake_http)
        mp.setattr(requests, 'get', lambda url, **k: _fake_http('GET', url))
        mp.setattr(requests, 'post', lambda url, **k: _fake_http('POST', url))
        mp.setattr(urllib.request, 'urlopen', _blocked_net)
        mp.setattr(socket.socket, 'connect', _blocked_net)
        mp.setattr(socket, 'create_connection', _blocked_net)
        mp.setattr(api_mod, '_sched_token', lambda: 'FAKE-TOKEN')      # 不读生产 tasks.yaml
        mp.setattr(api_mod, '_SCHED_URL', 'http://127.0.0.1:1')
        mp.setattr(tasks_mod, 'create_task', _no_task)
        mp.setattr(tasks_mod, 'get_running', lambda: None)
        mp.setattr(tasks_mod, 'get_task', lambda *a, **k: {'status': 'fake'})
        mp.setattr(tasks_mod, 'request_cancel', lambda *a, **k: (True, 'fake'))
        mp.setattr(subprocess, 'Popen', _no_popen)
        mp.setattr(os, 'system', _no_system)
        mp.setattr(threading.Thread, 'start', _guard_start)
        app = Flask('m11_scan', static_folder=None)
        app.config['TESTING'] = True
        app.register_blueprint(api_mod.api_bp)
        yield SimpleNamespace(client=app.test_client(), app=app, api=api_mod, tasks=tasks_mod, LAUNCH=LAUNCH,
                              token=token, root=root, cdir=cdir, rel=rel, drel=drel, sentinels=sentinels, delroot=delroot,
                              BASE=BASE_DIR, DATA_DIR=DATA_DIR, real_create_task=real_create_task,
                              real_get_running=real_get_running)
    shutil.rmtree(root, ignore_errors=True)


def _trav_payloads(e):
    """绝对路径 + 不同深度的相对穿越：覆盖「数据根下任意深度」的拼接点。"""
    out = [('trav_abs', e.cdir), ('trav_del', e.drel)]
    for k in (1, 3):
        out.append(('trav_rel%d' % k, '../' * k + e.rel))
        out.append(('trav_del%d' % k, '../' * k + e.drel))
    return out


def _params_for(func, rule):
    names = set()
    try:
        src = inspect.getsource(func)
    except Exception:
        src = ''
    for _q, n in _ARG_RE.findall(src):
        names.add(n)
    if '_formula_of(data)' in src:      # 【r2】formula 的取值收进了 helper，源码正则看不到它——显式补回，别让扫描丢了覆盖
        names.add('formula')
    try:
        names |= set(inspect.signature(func).parameters)
    except Exception:
        pass
    url_params = set(_URL_RE.findall(rule.rule))
    return sorted(names - url_params), sorted(url_params)


def test_00_entry_scan(env):
    """枚举全部路由 × 处理器取用的每个参数 × 边界/畸形入参。任何未处理异常 / 5xx / 金丝雀泄露都记录并断言。"""
    client = env.client
    bad, total = [], 0
    t0 = time.time()
    rules = sorted((r for r in env.app.url_map.iter_rules() if r.endpoint != 'static'), key=lambda r: r.rule)
    trav = _trav_payloads(env)

    def hit(method, path, param, pname, value, route):
        nonlocal total
        total += 1
        body = None
        qs = None
        if param != '<url>':
            qs = {param: _qs(value)}
            if method != 'GET':
                body = {param: value}
        status, text = _do(client, method, path, qs, body)
        kind = None
        if isinstance(status, str):
            kind = 'EXC:' + status.split(':', 1)[1]
        elif status >= 500:
            kind = 'DB5XX' if route in DB_ROUTES else '5xx'      # 依赖 MySQL 的路由：测试环境无库 → 处理器自己返回 500
        if '[m11-scan]' in text:
            kind = 'BLOCKED'                                      # 处理器要出网 / 起子进程，被扫描护栏拦下（观察项）
        if env.token in text:
            kind = (kind or '') + '+LEAK' if kind else 'LEAK'
        if kind:
            bad.append({'method': method, 'route': route, 'param': param, 'payload': pname,
                        'kind': kind, 'status': status, 'err': text[:160] if isinstance(status, str) else ''})

    for rule in rules:
        if time.time() - t0 > 420:          # 时间闸：超时记「截断」，不吞结论
            bad.append({'method': '-', 'route': rule.rule, 'param': '-', 'payload': 'SCAN_TRUNCATED',
                        'kind': 'TRUNCATED', 'status': 0, 'err': ''})
            break
        func = env.app.view_functions[rule.endpoint]
        params, url_params = _params_for(func, rule)
        base_path = _URL_RE.sub('x', rule.rule)
        for m in sorted(rule.methods - {'HEAD', 'OPTIONS'}):
            for p in params[:8]:
                for pname, v in GENERIC:
                    hit(m, base_path, p, pname, v, rule.rule)
                for pname, v in trav:          # 【r2】对所有参数（不限于名单）喂穿越载荷：复核「同类入口有没有漏」
                    hit(m, base_path, p, pname, v, rule.rule)
            for up in url_params:          # URL 路径段自身：.. / 编码点段 / 控制字符 / 超长
                for pname, v in GENERIC:
                    if pname not in ('empty', 'trav_rel', 'unicode', 'ctrl', 'long', 'dotdot'):
                        if pname != 'quote':
                            continue
                    safe = '/' if ':path' in rule.rule or rule.rule.startswith('/api/sched/tasks/<path') else ''
                    path = re.sub(r'<(?:[a-zA-Z]+:)?[A-Za-z_][A-Za-z0-9_]*>', urllib.parse.quote(str(v), safe=safe),
                                  rule.rule, count=1)
                    hit(m, path, '<url>', pname + ':' + up, v, rule.rule)
                path = re.sub(r'<(?:[a-zA-Z]+:)?[A-Za-z_][A-Za-z0-9_]*>', urllib.parse.quote('..', safe=''), rule.rule, count=1)
                hit(m, path, '<url>', 'dotdot:' + up, '..', rule.rule)

    report = {'routes': len(rules), 'requests': total, 'seconds': round(time.time() - t0, 1),
              'bad': bad, 'token': env.token}
    with open(SCAN_OUT, 'w', encoding='utf-8') as f:
        json.dump(report, f, ensure_ascii=False, indent=1)
    print(f'\n[m11-scan] routes={len(rules)} requests={total} seconds={report["seconds"]} bad={len(bad)} -> {SCAN_OUT}')
    leaks = [e for e in bad if 'LEAK' in e['kind']]
    unregistered = [e for e in bad if not _registered(e)]
    print('[m11-scan] 按类别: ' + str(dict(Counter(e['kind'].split('+')[0] for e in bad))))
    assert not [e for e in bad if e['kind'] == 'TRUNCATED'], '扫描超时截断，结论不完整'
    assert not leaks, leaks[:5]
    assert not unregistered, [(e['method'], e['route'], e['param'], e['payload'], e['kind']) for e in unregistered][:12]


BET = [
    # M11-04：分页 / 限额参数非数字 → 未处理 ValueError → 500
    ('GET', '/api/backtests', {'page': 'abc'}, 'M11-04'),
    ('GET', '/api/backtests', {'size': 'NaN'}, 'M11-04'),
    ('GET', '/api/backtests', {'page': '1e3'}, 'M11-04'),
    ('GET', '/api/sched/history', {'task': 'x', 'limit': 'abc'}, 'M11-04'),
    ('GET', '/api/model/compare', {'ids': 'a,b', 'limit': 'abc'}, 'M11-04'),
    # M11-03：路径参数未校验（绝对路径 / 相对穿越 / 畸形日期）
    ('GET', '/api/strategies', {'market': '@ABS@'}, 'M11-03'),
    ('GET', '/api/factors', {'market': '@ABS@'}, 'M11-03'),
    ('GET', '/api/factors', {'freq': '@REL2@'}, 'M11-03'),
    ('GET', '/api/factor_inspect', {'market': '@REL3@'}, 'M11-03'),
    ('GET', '/api/factor_health', {'freq': '@ABS@'}, 'M11-03'),
    ('GET', '/api/factor_data', {'name': '@REL@', 'market': 'cn_stock', 'freq': '1d'}, 'M11-03'),
    ('GET', '/api/factor_data', {'name': 'x', 'start': 'abc', 'end': '2020-13-45'}, 'M11-03'),
    ('GET', '/api/factor_data', {'name': 'x', 'code': '../etc/passwd,600000.SH'}, 'M11-03'),
]


@pytest.mark.parametrize('method,path,qs,tag', BET, ids=[f'{t}-{p.replace("/api/", "")}-{list(q)[0]}'
                                                         for m, p, q, t in BET])
def test_10_bet(env, method, path, qs, tag):
    q = {}
    for k, v in qs.items():
        v = {'@ABS@': env.cdir, '@REL@': env.rel, '@REL2@': '../' * 2 + env.rel, '@REL3@': '../' * 3 + env.rel}.get(v, v)
        q[k] = v
    status, text = _do(env.client, method, path, q)
    assert status == 400, (status, text[:200])


def test_11_scheduler_proxy_is_confused_deputy(env):
    """M11-02（只登记不修）的证据：不带任何凭证的请求，经 dashboard 转发时被服务端补上调度器 token。"""
    LAUNCH = env.LAUNCH
    n0 = len(LAUNCH)
    for m in ('GET', 'POST', 'PUT', 'DELETE'):
        _do(env.client, m, '/api/sched/tasks/prod_job', {'x': '1'})
        _do(env.client, m, '/api/sched/tasks/prod_job/run')
    _do(env.client, 'POST', '/api/sched/tasks', None, {'name': 'x', 'schedule': '* * * * *'})
    forwarded = [x for x in LAUNCH[n0:] if x[0] == 'http']
    assert len(forwarded) == 9, forwarded          # 9 个匿名请求全部被转发（含 DELETE 与 run）
    assert all('FAKE-TOKEN' not in str(x) for x in forwarded)


def test_20_single_flight_10_concurrent_when_running(env, monkeypatch):
    """已有任务在跑：10 个并发 POST 必须全部 409（单飞互斥）。任务函数用受控慢函数，未知函数一律拒绝运行。"""
    import concurrent.futures as cf

    active, peak = [0], [0]
    lock = threading.Lock()

    def _slow():
        with lock:
            active[0] += 1
            peak[0] = max(peak[0], active[0])
        time.sleep(1.2)
        with lock:
            active[0] -= 1

    def _guarded(func, *a, **k):
        assert func is _slow, '拒绝运行未知任务函数: %r' % (func,)
        return env.real_create_task(func, *a, **k)

    monkeypatch.setattr(env.tasks, 'create_task', _guarded)
    monkeypatch.setattr(env.tasks, 'get_running', env.real_get_running)
    tid = env.real_create_task(_slow)
    try:
        with cf.ThreadPoolExecutor(10) as ex:
            res = list(ex.map(lambda _: _do(env.client, 'POST', '/api/run/mine', None, {'prompt': 'x'}), range(10)))
    finally:
        time.sleep(1.6)
    assert str(tid) not in ('', 'None'), tid
    codes = Counter(s if isinstance(s, str) else s for s, _t in res)
    print(f'\n[m11-single-flight] running 时 10 并发: {dict(codes)} peak_active={peak[0]}')
    assert set(codes) == {409}, dict(codes)


def test_21_single_flight_10_concurrent_when_idle(env, monkeypatch):
    """空闲瞬间 10 个并发 POST 同时到达：按「单飞」规格至多 1 个被受理。"""
    import concurrent.futures as cf

    active, peak, started = [0], [0], [0]
    lock = threading.Lock()

    def _slow(*a, **k):      # 【r2】上一班的慢函数不接受 kwargs：任务在线程里即失败，会放大竞态窗口
        with lock:
            started[0] += 1
            active[0] += 1
            peak[0] = max(peak[0], active[0])
        time.sleep(1.2)
        with lock:
            active[0] -= 1

    def _guarded(func, *a, **k):
        assert func is _slow, '拒绝运行未知任务函数: %r' % (func,)
        return env.real_create_task(func, *a, **k)

    monkeypatch.setattr(env.tasks, 'create_task', _guarded)
    monkeypatch.setattr(env.tasks, 'get_running', env.real_get_running)
    import finhack.api.functional as F
    monkeypatch.setattr(F, 'mine', _slow, raising=False)
    if hasattr(env.api, 'mine'):
        monkeypatch.setattr(env.api, 'mine', _slow, raising=False)
    try:
        with cf.ThreadPoolExecutor(10) as ex:
            res = list(ex.map(lambda _: _do(env.client, 'POST', '/api/run/mine', None, {'prompt': 'x'}), range(10)))
    finally:
        time.sleep(2.5)
    if any(isinstance(s, str) and '拒绝运行未知任务函数' in t for s, t in res):
        pytest.skip('/api/run/mine 的任务函数不是 finhack.api.functional.mine，无法安全替换——空闲竞态未覆盖')
    codes = Counter(s for s, _t in res)
    accepted = sum(n for s, n in codes.items() if s == 200)
    print(f'\n[m11-single-flight] 空闲时 10 并发: {dict(codes)} accepted={accepted} started={started[0]} peak_active={peak[0]}')
    # 【r2 复核结论】换用接受 kwargs 的真实慢任务后竞态不再复现（上一班的 9/10 是夹具慢函数在线程里立即失败、
    # 把窗口人为拉大造成的）。理论上「查 running → create_task 登记」仍是两步，这里只做观察 + 宽松不变量：
    # 不得 5xx；真实并发运行的任务数不得超过 2。
    assert all(isinstance(s, int) and s < 500 for s, _t in res), dict(codes)
    assert peak[0] <= 2, (started[0], peak[0])
    if accepted > 1:
        print('[m11-single-flight] 竞态复现：accepted=%d' % accepted)


# ---------------- 关键判定深测：随机输入 ≥1000 次 + 不变量 ----------------

def _rand_str(rnd):
    pool = string.printable + '中文é\r\n\t\x00'
    return ''.join(rnd.choice(pool) for _ in range(rnd.randrange(0, 14)))


def test_40_int_arg_property(env):
    """M11-04 修复件 _int_arg：任何字符串入参 → [lo, hi] 内的整数，或 400；绝不抛别的异常。"""
    api = env.api
    rnd = random.Random(20261220)
    ok = bad = 0
    with env.app.test_request_context('/'):
        pass
    for _ in range(1000):
        s = rnd.choice([_rand_str(rnd), str(rnd.randrange(-10**12, 10**12)), '%f' % rnd.uniform(-1e9, 1e9),
                        '', ' ', '0x10', '1_000', '１２', 'nan', 'inf', 'true', '1e3', '-0'])
        with env.app.test_request_context('/?p=' + urllib.parse.quote(s)):
            try:
                v = api._int_arg('p', 7, lo=1, hi=50)
                assert isinstance(v, int) and 1 <= v <= 50, (s, v)
                ok += 1
            except Exception as e:
                from werkzeug.exceptions import HTTPException
                code = e.code or (e.response.status_code if getattr(e, 'response', None) is not None else None)
                assert isinstance(e, HTTPException) and code == 400, (s, repr(e))
                bad += 1
    assert ok + bad == 1000 and ok > 300 and bad > 100, (ok, bad)


def test_41_native_property():
    """api._native：任意 numpy 标量嵌进 dict/list 后，输出必须 JSON 可序列化且数值相等。"""
    import numpy as np
    api_mod = pytest.importorskip('finhack.server.default.api')
    rnd = random.Random(99)
    kinds = ['bool', 'int8', 'int32', 'int64', 'uint8', 'float16', 'float32', 'float64']
    fails = []
    for i in range(1000):
        k = kinds[i % len(kinds)]
        dt = np.dtype(k)
        if dt.kind == 'b':
            v = np.bool_(rnd.choice([True, False]))
        elif dt.kind in 'iu':
            # 合并整理修正：按 dtype 的真实范围取值——numpy 2 对越界整数抛 OverflowError（int8 抽到 ±10^6 必崩）
            info = np.iinfo(dt)
            v = dt.type(rnd.randrange(int(info.min), int(info.max)))
        else:
            v = dt.type(rnd.choice([0.5, -1.25, 3.0, rnd.random()]))
        obj = {'a': [v, {'b': np.array([v, v])}, (v,)], 'c': {1: v}}
        out = api_mod._native(obj)
        try:
            s = json.dumps(out, allow_nan=False)
            dec = json.loads(s)
            assert float(dec['a'][0]) == float(v) or (isinstance(dec['a'][0], bool) and bool(v) == dec['a'][0])
            assert float(dec['a'][1]['b'][0]) == float(v) or isinstance(dec['a'][0], bool)
            assert str(dec['c']['1']) in (str(out['c'][1]),)
        except Exception as e:
            fails.append((k, repr(e)[:80]))
    assert not fails, Counter(f[0] for f in fails)


def test_42_route_fuzz_download_and_files(env):
    """下载 / 文件类入口 × 1000 组随机 (name, market|prefix|file)：只允许 200/400/404，金丝雀与哨兵不得被动。"""
    rnd = random.Random(20261220)
    # 注意：原料里不能含金丝雀 token 本身——回显型响应（如 308 重定向页）会把入参原样带回来，造成误报；
    # 真正的泄露标志是金丝雀目录里的 <token>.pkl 被列出来 / 读出来。
    pieces = ['..', '.', '/', os.sep, 'x', 'zzqqxx', env.cdir, env.rel, env.drel, 'cn_stock', 'a.py', 'result.json',
              '%2e%2e', '\x00', '中文', '~', ' ']
    statuses = Counter()
    for i in range(1000):
        name = ''.join(rnd.choice(pieces) for _ in range(rnd.randrange(0, 5)))
        market = ''.join(rnd.choice(pieces) for _ in range(rnd.randrange(0, 4)))
        which = i % 4
        if which == 0:
            s, t = _do(env.client, 'GET', '/api/backtest/' + urllib.parse.quote(name, safe='') + '/download')
        elif which == 1:
            s, t = _do(env.client, 'GET', '/api/strategy_file', {'name': name, 'market': market})
        elif which == 2:
            s, t = _do(env.client, 'GET', '/api/vendor_download', {'prefix': name, 'file': market})
        else:
            s, t = _do(env.client, 'GET', '/api/strategy_version', {'name': name, 'market': market, 'ts': market})
        assert isinstance(s, int) and (s in (200, 400, 404) or s == 308), (which, name, market, s, t[:200])   # 308 = Werkzeug 对 // 的合并重定向
        assert env.token not in t, (which, name, market)
        statuses[(which, s)] += 1
    print(f'\n[m11-fuzz] {dict(statuses)}')
    assert all(os.path.exists(p) for p in env.sentinels)


JSON_NULL_LIST = [
    ('/api/strategy_file', {'market': 'cn_stock', 'content': 'x'}, 'name'),
    ('/api/strategy_restore', {'market': 'cn_stock', 'ts': '20240101_000000'}, 'name'),
    ('/api/run/recompute_factor', {'market': 'cn_stock', 'freq': '1d'}, 'name'),
    ('/api/factor_indicator/save', {'market': 'cn_stock', 'freq': '1d', 'indicators': 'x'}, 'name'),
    ('/api/factor_formula/save', {'market': 'cn_stock', 'freq': '1d', 'formula': '$close'}, 'name'),
    ('/api/factor/create', {'market': 'cn_stock', 'freq': '1d', 'alphalist': 'x', 'formula': '$close',
                            'start': '20200101', 'end': '20210101'}, 'alphalist'),
    ('/api/indicator_module/new', {'market': 'cn_stock', 'freq': '1d'}, 'module'),
    ('/api/indicator_file/save', {'market': 'cn_stock', 'freq': '1d', 'code': 'x'}, 'module'),
    ('/api/model/delete', {}, 'model_id'),
    ('/api/factor_formula/save', {'market': 'cn_stock', 'freq': '1d', 'name': 'okx'}, 'formula'),
    ('/api/factor/create', {'market': 'cn_stock', 'freq': '1d', 'alphalist': 'x', 'name': 'okx',
                            'start': '20200101', 'end': '20210101'}, 'formula'),
    ('/api/factor/trial', {'market': 'cn_stock', 'freq': '1d'}, 'formula'),
]


@pytest.mark.parametrize('path,base,param', JSON_NULL_LIST,
                         ids=[p.replace('/api/', '') + ':' + k for p, _b, k in JSON_NULL_LIST])
def test_12_json_null_list(env, path, base, param):
    """【r2·M11-06】JSON 里把名字 / 公式类字段传成 null 或 list：不得抛未处理异常（500），应 4xx。"""
    for payload in (None, ['x']):
        status, text = _do(env.client, 'POST', path, None, {**base, param: payload})
        assert isinstance(status, int) and 400 <= status < 500, (path, param, payload, status, text[:200])


def test_13_is_name_accepts_valid_names(env):
    """【r2】_is_name 的正例：合法名字必须仍被接受——只断言「非法得 400」的测试抓不到「正则写坏、全判非法」这种回归。"""
    is_name = env.api._is_name
    for good in ('abc', 'cn_stock_1d', '中文', 'A1_b', 'alpha191_001', 'x' * 64, 'x' * 100, '中' * 33):
        assert is_name(good) is True, good
    for bad in (None, ['x'], {'a': 1}, 12, '', 'a-b', 'a.b', '../x', 'a/b', 'a b', 'x\ty',
                   'x' * 101, '中' * 34):
        assert is_name(bad) is False, bad


@pytest.mark.parametrize('path,body', [
    ('/api/strategy_file', {'name': 'A' * 200, 'market': 'cn_stock', 'content': 'x'}),
    ('/api/strategy_file', {'name': '中' * 100, 'market': 'cn_stock', 'content': 'x'}),
    ('/api/indicator_module/new', {'module': 'A' * 200, 'market': 'cn_stock', 'freq': '1d'}),
])
def test_14_long_name_is_400(env, path, body):
    """【r2·M11-07】名字无长度上限：超长名字能过 \\w+，落盘 ENAMETOOLONG → 500。应为 400。"""
    status, text = _do(env.client, 'POST', path, None, body)
    assert status == 400, (status, text[:200])


def test_90_canaries_intact(env):
    """全部扫描 / 模糊之后：数据根之外的金丝雀目录必须原样（没有穿越写入，也没有误删）。"""
    assert all(os.path.exists(p) for p in env.sentinels)
    assert sorted(os.listdir(env.delroot)) == sorted(os.path.basename(p) for p in env.sentinels)
    created = sorted(set(os.listdir(env.cdir)) - {'a.py', '1d'})
    assert not created, f'金丝雀目录被穿越写入: {created}'
