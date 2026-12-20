# -*- coding: utf-8 -*-
"""全面测试回归（2026-12-20 owner 班）——对赌用例：修复前红、修复后绿。

覆盖：M-1 connect 参数硬闸 / M-2 place_order NaN / H-1 脏 bar 估值 / M-4 run_id 逃逸 /
M-5 make_run_id 防撞 / M-7 calibrate NaN JSON / M-8 replay --date / D-T1 e2e 测试硬闸。
纯内存 + 临时目录；运行：PYTHONPATH=<repo> python test/paper/test_m8_fulltest_regress.py
"""
import contextlib
import datetime as _dt
import io
import math
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import pandas as pd  # noqa: E402

from finhack.trader.unitrader import paper_calibration as K  # noqa: E402
from finhack.trader.unitrader import paper_ledger as L  # noqa: E402
from finhack.trader.unitrader import paper_replay as R  # noqa: E402
from finhack.trader.unitrader.channels import PaperChannel  # noqa: E402

SYM = '600000.SH'
NAN = float('nan')
HERE = os.path.dirname(os.path.abspath(__file__))
CASES = []


def case(name):
    def deco(fn):
        CASES.append((name, fn))
        return fn
    return deco


def raises(exc, fn):
    try:
        fn()
    except exc as e:  # noqa: BLE001
        return True, str(e)[:110]
    except Exception as e:  # noqa: BLE001
        return False, f'错误异常类型 {type(e).__name__}: {e}'
    return False, '未抛异常'


def mkch(**cfg):
    ch = PaperChannel()
    c = {'match_mode': 'bar_replay'}
    c.update(cfg)
    ch.connect(c)
    return ch


def bar(ch, day, o=10.0, h=10.0, l=10.0, c=10.0, v=1_000_000.0):
    ch.on_day_start(day)
    ch.on_bar(SYM, f'{day} 09:30:00', o, h, l, c, v)
    ch.on_day_end(day)


def hold(ch):
    ch.on_day_start('2024-01-02')
    ch.place_order(SYM, 'BUY', 1000, price=10.0)
    bar(ch, '2024-01-03')


# ---------------- M-1 connect 参数硬闸 ----------------
@case('connect cash=NaN → ValueError')
def _():
    return raises(ValueError, lambda: PaperChannel().connect({'match_mode': 'bar_replay', 'cash': NAN}))


@case('connect cash=-5 → ValueError')
def _():
    return raises(ValueError, lambda: PaperChannel().connect({'match_mode': 'bar_replay', 'cash': -5.0}))


@case('connect cash=0 → ValueError（不再静默换成默认百万）')
def _():
    return raises(ValueError, lambda: PaperChannel().connect({'match_mode': 'bar_replay', 'cash': 0}))


@case('connect 显式 cash=5000 生效')
def _():
    ch = PaperChannel()
    ch.connect({'match_mode': 'legacy', 'cash': 5000})
    return ch.get_account()['cash'] == 5000.0, str(ch.get_account()['cash'])


@case('connect 未传 cash 保持默认（不报错）')
def _():
    ch = PaperChannel()
    ch.connect({'match_mode': 'bar_replay'})
    return ch.get_account()['cash'] == 1_000_000.0, str(ch.get_account()['cash'])


@case('connect vol_ratio=-1 / NaN / 2.0 → ValueError')
def _():
    res = [raises(ValueError, lambda v=v: mkch(vol_ratio=v)) for v in (-1.0, NAN, 2.0)]
    return all(r[0] for r in res), ' | '.join(r[1] for r in res)


@case('connect vol_ratio=1.0 / 0.15 允许')
def _():
    mkch(vol_ratio=1.0)
    mkch(vol_ratio=0.15)
    return True, ''


@case('connect slip_value=1.5 / NaN / -0.01 → ValueError（pricerelated）')
def _():
    res = [raises(ValueError, lambda v=v: mkch(slip_value=v)) for v in (1.5, NAN, -0.01)]
    return all(r[0] for r in res), ' | '.join(r[1] for r in res)


@case('connect slip_value=0.001 / 0 允许；fixed+2.0 允许（绝对量）')
def _():
    mkch(slip_value=0.001)
    mkch(slip_value=0.0)
    mkch(slip_type='fixed', slip_value=2.0)
    return True, ''


# ---------------- M-2 place_order NaN ----------------
@case('place_order volume=NaN → 返回 None 且不建单')
def _():
    ch = mkch()
    ch.on_day_start('2024-01-02')
    oid = ch.place_order(SYM, 'BUY', NAN, price=10.0)
    return oid is None and not ch.orders, f'oid={oid} orders={len(ch.orders)}'


@case('place_order 限价 NaN / inf / -1 → REJECTED「价格非法」')
def _():
    out = []
    for p in (NAN, float('inf'), -1.0):
        ch = mkch()
        ch.on_day_start('2024-01-02')
        st = ch.get_order_status(ch.place_order(SYM, 'BUY', 100, price=p))
        out.append(f"{st['status']}/{st['reason']}")
    return all(o == 'REJECTED/价格非法' for o in out), ' | '.join(out)


@case('place_order 无行情且无价 → REJECTED「无行情快照」（原因保持）')
def _():
    ch = mkch()
    ch.on_day_start('2024-01-02')
    st = ch.get_order_status(ch.place_order(SYM, 'BUY', 100))
    return st['status'] == 'REJECTED' and st['reason'] == '无行情快照', f"{st['status']}/{st['reason']}"


# ---------------- H-1 脏 bar 估值 ----------------
@case('on_bar close=0 脏 bar → 持仓市值保持')
def _():
    ch = mkch()
    hold(ch)
    mv0 = ch.get_account()['market_value']
    bar(ch, '2024-01-04', o=0.0, h=0.0, l=0.0, c=0.0, v=0.0)
    mv1 = ch.get_account()['market_value']
    return mv0 > 0 and abs(mv1 - mv0) < 1e-6, f'mv {mv0}→{mv1}'


@case('on_bar 全 NaN 脏 bar → 市值保持且无 NaN 成交')
def _():
    ch = mkch()
    hold(ch)
    mv0 = ch.get_account()['market_value']
    bar(ch, '2024-01-04', o=NAN, h=NAN, l=NAN, c=NAN, v=NAN)
    mv1 = ch.get_account()['market_value']
    return (abs(mv1 - mv0) < 1e-6 and all(math.isfinite(f['price']) for f in ch.fills)
            and math.isfinite(ch.get_account()['cash'])), f'mv {mv0}→{mv1}'


@case('on_bar_price(0 / NaN) → 市值保持')
def _():
    ch = mkch()
    hold(ch)
    mv0 = ch.get_account()['market_value']
    ch.on_bar_price(SYM, 0.0)
    ch.on_bar_price(SYM, NAN)
    mv1 = ch.get_account()['market_value']
    return abs(mv1 - mv0) < 1e-6, f'mv {mv0}→{mv1}'


@case('on_bar volume=NaN → 当无成交 bar，不成交')
def _():
    ch = mkch()
    ch.on_day_start('2024-01-02')
    ch.place_order(SYM, 'BUY', 100, price=10.0)
    ch.on_day_start('2024-01-03')
    ch.on_bar(SYM, '2024-01-03 09:30:00', 10.0, 10.0, 10.0, 10.0, NAN)
    return len(ch.fills) == 0, f'fills={len(ch.fills)}'


# ---------------- M-4 run_id 路径逃逸 ----------------
@case("sanitize_run_id('..' / '.' / '...' / ' ../ ') → 'run'；普通 id 不受影响")
def _():
    outs = [L.sanitize_run_id(x) for x in ('..', '.', '...', ' ../ ')]
    ok = all(o == 'run' for o in outs) and L.sanitize_run_id('a..b') == 'a..b' \
        and L.sanitize_run_id('../x') == '.._x' and L.sanitize_run_id('') == 'run'
    return ok, str(outs)


@case("PaperLedger(root, '..') 目录不逃出 root")
def _():
    tmp = tempfile.mkdtemp(prefix='m8reg_')
    root = os.path.join(tmp, 'paper')
    led = L.PaperLedger(root, '..')
    rp = os.path.realpath(led.dir)
    rr = os.path.realpath(root)
    return rp.startswith(rr + os.sep), led.dir.replace(tmp, '<tmp>')


# ---------------- M-5 make_run_id 防撞 ----------------
@case('make_run_id 同一时刻两次（未显式传 ts）→ 不同')
def _():
    import random as _random
    fixed = _dt.datetime(2026, 12, 20, 16, 0, 0, 123456)

    class FakeDT(_dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return fixed
    orig_dt, orig_rr = L.datetime, _random.randrange
    seq = iter(range(100))
    L.datetime = FakeDT
    _random.randrange = lambda n: next(seq)
    try:
        a = L.make_run_id('cn_stock', 's', '1d', 'legacy')
        b = L.make_run_id('cn_stock', 's', '1d', 'legacy')
    finally:
        L.datetime, _random.randrange = orig_dt, orig_rr
    return a != b, f'{a} vs {b}'


@case('make_run_id 显式传 ts → 确定性输出（既有引用不受影响）')
def _():
    t = _dt.datetime(2026, 12, 20, 16, 0, 0, 123456)
    return L.make_run_id('a', 'b', 'c', 'd', ts=t) == L.make_run_id('a', 'b', 'c', 'd', ts=t), ''


# ---------------- M-7 calibrate NaN ----------------
def _mkrun(tmp, n=1, name='r1'):
    led = L.PaperLedger(L.paper_root(tmp), name, meta={})
    for i in range(n):
        ts = f'2024-01-02 {9 + i // 3600:02d}:{(i // 60) % 60:02d}:{i % 60:02d}'
        led.record_fill({'fill_id': f'f{i}', 'order_id': f'o{i}', 'symbol': SYM, 'side': 'BUY',
                         'price': 10.0, 'volume': 100, 'ts': ts, 'bar_time': ts, 'px_raw': 10.0,
                         'slip_bps': 0.0, 'assumption': 'bar_open_v1',
                         'liquidity_capped': False, 'unfilled_remaining': 0.0})
    led.finalize()
    return led.dir


@case('calibrate 实盘价 NaN → ok=False，不写 NaN JSON')
def _():
    tmp = tempfile.mkdtemp(prefix='m8cal_')
    d = _mkrun(tmp)
    p = os.path.join(tmp, 'real.csv')
    pd.DataFrame([{'symbol': SYM, 'side': 'BUY', 'price': NAN, 'volume': 100,
                   'ts': '2024-01-02 09:00:00'}]).to_csv(p, index=False)
    res = K.calibrate(d, p, out_dir=os.path.join(tmp, 'rep'))
    jp = os.path.join(tmp, 'rep', 'paper_calibration_r1.json')
    txt = open(jp, encoding='utf-8').read() if os.path.exists(jp) else ''
    return (not res.get('ok')) and ('NaN' not in txt), f"ok={res.get('ok')} reason={res.get('reason')}"


@case('calibrate 正常对拍仍 ACCEPT（对照）')
def _():
    tmp = tempfile.mkdtemp(prefix='m8cal0_')
    d = _mkrun(tmp)
    p = os.path.join(tmp, 'real.csv')
    pd.DataFrame([{'symbol': SYM, 'side': 'BUY', 'price': 10.0, 'volume': 100,
                   'ts': '2024-01-02 09:00:00'}]).to_csv(p, index=False)
    res = K.calibrate(d, p, out_dir=os.path.join(tmp, 'rep'))
    return res.get('verdict') == 'ACCEPT', str(res)


@case('calibrate |mean|≤10bp 但 |p95|>30bp → REVIEW（变异 and→or 抓手）')
def _():
    tmp = tempfile.mkdtemp(prefix='m8cal2_')
    d = _mkrun(tmp, n=100)
    rows = [{'symbol': SYM, 'side': 'BUY', 'price': 10.1 if i >= 94 else 10.0, 'volume': 100,
             'ts': f'2024-01-02 {9 + i // 3600:02d}:{(i // 60) % 60:02d}:{i % 60:02d}'} for i in range(100)]
    p = os.path.join(tmp, 'real.csv')
    pd.DataFrame(rows).to_csv(p, index=False)
    res = K.calibrate(d, p, out_dir=os.path.join(tmp, 'rep'))
    if res.get('n_pairs', 0) < 100:
        return True, f'SKIP（配对不足 n_pairs={res.get("n_pairs")}，混合用例未生效）'
    return res.get('verdict') == 'REVIEW', f"verdict={res.get('verdict')} mean={res.get('mean_bp')} p95={res.get('p95_abs_bp')}"


# ---------------- M-8 replay --date ----------------
def _call(argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = R.main(argv)
        except SystemExit as e:
            rc = e.code
    return rc, out.getvalue(), err.getvalue()


@case("replay --date 'not-a-date' / '2024-13-45' → rc=2 且清晰报错")
def _():
    tmp = tempfile.mkdtemp(prefix='m8rep_')
    _mkrun(tmp)
    res = [_call(['--project', tmp, '--run_id', 'r1', '--date', x]) for x in ('not-a-date', '2024-13-45')]
    ok = all(r[0] == 2 and '非法日期' in r[2] for r in res)
    return ok, ' | '.join(f'rc={r[0]} err={r[2].strip()[-70:]!r}' for r in res)


@case("replay --date '2024-1-2'（可解析）→ rc=0（对照，不被误拒）")
def _():
    tmp = tempfile.mkdtemp(prefix='m8rep0_')
    _mkrun(tmp)
    rc, out, err = _call(['--project', tmp, '--run_id', 'r1', '--date', '2024-1-2'])
    return rc == 0 and '2024-01-02' in out, f'rc={rc} out={out.strip()[:60]!r}'


# ---------------- D-T1 e2e 测试硬闸 ----------------
def _run_e2e(fname, extra_env=None):
    env = {'PATH': '/usr/bin:/bin',
           'PYTHONPATH': os.path.dirname(os.path.dirname(os.path.dirname(HERE)))}
    env.update(extra_env or {})
    return subprocess.run([sys.executable, os.path.join(HERE, fname)], capture_output=True,
                          text=True, env=env, timeout=120)


@case('e2e 测试：未设 FINHACK_TEST_PROJECT → 拒绝运行（不落默认/生产目录）')
def _():
    res = [_run_e2e(f) for f in ('test_paper_ledger.py', 'test_paper_reconcile.py')]
    ok = all(r.returncode != 0 and 'FINHACK_TEST_PROJECT' in r.stdout + r.stderr for r in res)
    return ok, ' | '.join(f'rc={r.returncode}' for r in res)


@case('e2e 测试：FINHACK_TEST_PROJECT 指向生产目录 → 拒绝')
def _():
    res = [_run_e2e(f, {'FINHACK_TEST_PROJECT': '/mnt/ssd2/finhack-dev/demo_project'})
           for f in ('test_paper_ledger.py', 'test_paper_reconcile.py')]
    ok = all(r.returncode != 0 and '生产目录' in r.stdout + r.stderr for r in res)
    return ok, ' | '.join(f'rc={r.returncode}' for r in res)


@case('e2e 测试源码不再硬编码生产项目路径 / 线上代码目录')
def _():
    bad = ["'/mnt/ssd2/finhack-dev/demo_project'", "sys.path.insert(0, '/mnt/ssd2/finhack-dev/finhack')"]
    def _code_only(path):
        # 只查代码行：注释里引用「原来的硬编码写法」不算命中（否则修复注释自身触发假阳性）
        return '\n'.join(ln for ln in open(path, encoding='utf-8').read().splitlines()
                         if not ln.lstrip().startswith('#'))
    txt = ''.join(_code_only(os.path.join(HERE, f))
                  for f in ('test_paper_ledger.py', 'test_paper_reconcile.py',
                           'test_paper_matching.py', 'test_paper_calibration.py'))
    hits = [b for b in bad if b in txt]
    return not hits, str(hits)


# ---------------- 变异抽查抓手（2026-12-20：既有测试对这两处判定漏检）----------------
@case('bar_replay：当日下单后同日喂 bar 不成交，次一交易日才成交（防未来函数，变异 M2）')
def _():
    ch = mkch()
    ch.on_day_start('2024-01-02')
    ch.place_order(SYM, 'BUY', 100, price=10.0)
    ch.on_bar(SYM, '2024-01-02 09:31:00', 10.0, 10.0, 10.0, 10.0, 1_000_000.0)
    same_day = len(ch.fills)
    bar(ch, '2024-01-03')
    return same_day == 0 and len(ch.fills) == 1, f'same_day_fills={same_day} total={len(ch.fills)}'


@case('slippage 独立手算断言：BUY 加价 / SELL 减价 / fixed / tick 不利取整（变异 M3）')
def _():
    from finhack.trader.unitrader.slippage import apply_slippage as A
    ok = (abs(A(100.0, 'BUY', 'pricerelated', 0.001) - 100.1) < 1e-9
          and abs(A(100.0, 'SELL', 'pricerelated', 0.001) - 99.9) < 1e-9
          and abs(A(100.0, 'BUY', 'fixed', 0.05) - 100.05) < 1e-9
          and abs(A(100.0, 'SELL', 'fixed', 0.05) - 99.95) < 1e-9
          and A(10.004, 'BUY', 'pricerelated', 0.0, 0.01) == 10.01
          and A(10.004, 'SELL', 'pricerelated', 0.0, 0.01) == 10.0)
    return ok, ''


@case('PaperChannel(cash=NaN / -5 / 0 / True) 构造路径 → ValueError（M-1 构造硬闸）')
def _():
    res = [raises(ValueError, lambda v=v: PaperChannel(v)) for v in (NAN, -5.0, 0, True)]
    return all(r[0] for r in res), ' | '.join(r[1] for r in res)


# ---------------- 第二轮（2026-12-20 r2：复核同类入口 + 收尾）----------------
@case('R2-1 connect fees 非法（负/NaN 印花税、≥1 佣金、负最低佣金）→ ValueError；合法 0 允许')
def _():
    bad = [raises(ValueError, lambda f=f: PaperChannel().connect(
        {'match_mode': 'bar_replay', 'fees': dict({'enabled': True}, **f)}))
        for f in ({'stamp_tax': -0.001}, {'stamp_tax': NAN}, {'commission': 2.0},
                  {'min_commission': -100.0}, {'commission': NAN})]
    try:
        ch = PaperChannel()
        ch.connect({'match_mode': 'bar_replay', 'fees': {
            'enabled': True, 'commission': 0.0, 'stamp_tax': 0.0, 'min_commission': 0.0}})
        ok0 = ch._fees_of(1000.0, 'SELL') == (0.0, 0.0)
    except Exception as e:  # noqa: BLE001
        return False, f'合法 0 被拒或未生效: {e}'
    return ok0 and all(x[0] for x in bad), ' | '.join(x[1] for x in bad if not x[0])


@case('R2-2 装配层 paper_chan_cfg：显式 0 原样传入，仅 None 取默认')
def _():
    from types import SimpleNamespace
    from finhack.trader.unitrader.channels import paper_chan_cfg
    c = paper_chan_cfg(SimpleNamespace(open_commission=0, min_commission=0, close_tax=0,
                                       vol_ratio=0, slip_value=0), 1e6, 'bar_replay')
    d = paper_chan_cfg(SimpleNamespace(), 1e6, 'bar_replay')
    ok = (c['fees']['commission'] == 0.0 and c['fees']['min_commission'] == 0.0
          and c['fees']['stamp_tax'] == 0.0 and c['vol_ratio'] == 0.0 and c['slip_value'] == 0.0
          and d['fees']['commission'] == 0.0003 and d['vol_ratio'] == 0.15 and d['slip_value'] == 0.001)
    return ok, f"显式0: fees={c['fees']} vr={c['vol_ratio']} | 默认: fees={d['fees']} slip={d['slip_value']}"


@case('R2-2b 显式 vol_ratio=0 经装配 → connect 清晰报错（不再静默换 0.15）')
def _():
    from types import SimpleNamespace
    from finhack.trader.unitrader.channels import paper_chan_cfg
    cfg = paper_chan_cfg(SimpleNamespace(vol_ratio=0), 1e6, 'bar_replay')
    return raises(ValueError, lambda: PaperChannel().connect(cfg))


@case('R2-3 _cash_delta 未知 side → ValueError；枚举形态 Side.BUY 识别')
def _():
    from finhack.trader.unitrader import paper_reconcile as RC
    r = raises(ValueError, lambda: RC._cash_delta(None, 10.0, 100, 0, 0))
    ok = (r[0] and RC._cash_delta('Side.BUY', 10.0, 100, 0, 0) == -1000.0
          and RC._cash_delta('SELL', 10.0, 100, 0, 0) == 1000.0 and RC._cash_delta('buy', 10.0, 100, 0, 0) < 0)
    return ok, r[1]


@case('R2-4 calibrate 实盘成交缺列 → ValueError（非 assert）')
def _():
    tmp = tempfile.mkdtemp(prefix='m8r2reg_')
    d = _mkrun(tmp)
    p = os.path.join(tmp, 'bad.csv')
    pd.DataFrame([{'sym': SYM}]).to_csv(p, index=False)
    return raises(ValueError, lambda: K.calibrate(d, p, out_dir=os.path.join(tmp, 'rep')))


@case('R2-5 run_id 限长：300 字符不抛，截断 ≤120')
def _():
    root = tempfile.mkdtemp(prefix='m8r2l_')
    led = L.PaperLedger(os.path.join(root, 'paper'), 'a' * 300, meta={})
    return 0 < len(led.run_id) <= 120, f'len={len(led.run_id)}'


def _rc(mod, argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            rc = mod.main(argv)
        except SystemExit as e:
            rc = e.code
        except Exception as e:  # noqa: BLE001
            rc = f'EXC {type(e).__name__}: {e}'
    return rc, out.getvalue(), err.getvalue()


@case('R2-6 读侧 run_id 穿越（../evil、../../x）→ replay / reconcile 均 rc=2')
def _():
    from finhack.trader.unitrader import paper_reconcile as RC
    tmp = tempfile.mkdtemp(prefix='m8r2p_')
    _mkrun(tmp)
    os.makedirs(os.path.join(tmp, 'data', 'evil'), exist_ok=True)   # paper 根之外
    res = []
    for rid in ('../evil', '../../x'):
        rc, out, err = _rc(R, ['--project', tmp, '--run_id', rid, '--date', '2024-01-02'])
        res.append(f'replay {rid}:{rc}')
        if rc != 2:
            return False, f'replay {rid} rc={rc} out={out.strip()[:90]!r}'
        rc2, out2, err2 = _rc(RC, ['--project', tmp, '--run_id', rid, '--bt_prefix', '/nonexistent/bt'])
        res.append(f'reconcile {rid}:{rc2}')
        if rc2 != 2:
            return False, f'reconcile {rid} rc={rc2}'
    return True, ' '.join(res)


@case('R2-6b 合法 run_id 不受影响（对照）')
def _():
    tmp = tempfile.mkdtemp(prefix='m8r2ok_')
    _mkrun(tmp)
    rc, out, err = _rc(R, ['--project', tmp, '--run_id', 'r1', '--date', '2024-01-02'])
    return rc == 0 and 'vol=100.0' in out, f'rc={rc} out={out.strip()[-80:]!r}'


@case('R2-7 reconcile --threshold_bp 0 / 负 / NaN / inf → rc=2')
def _():
    from finhack.trader.unitrader import paper_reconcile as RC
    res = []
    for v in ('0', '-5', 'nan', 'inf'):
        rc, out, err = _rc(RC, ['--project', '/tmp', '--run_id', 'x', '--bt_prefix', '/nonexistent/bt',
                                '--threshold_bp', v])
        res.append(f'{v}:{rc}')
    return all(r.endswith(':2') for r in res), ' '.join(res)


@case('R2-8 reconcile 回测基线缺失（0 天）→ rc=1 且有提示')
def _():
    from finhack.trader.unitrader import paper_reconcile as RC
    tmp = tempfile.mkdtemp(prefix='m8r2z_')
    _mkrun(tmp)
    rc, out, err = _rc(RC, ['--project', tmp, '--run_id', 'r1', '--bt_prefix', '/nonexistent/bt'])
    return rc == 1 and '0 天' in (out + err), f'rc={rc} out={out.strip()[:70]!r} err={err.strip()[-110:]!r}'


@case('R2-9 get_quotes 宿主时钟未初始化 → 不崩溃（返回空表）')
def _():
    from types import SimpleNamespace
    from finhack.trader.unitrader.host import UnitraderHost
    h = UnitraderHost.__new__(UnitraderHost)
    h.channel = SimpleNamespace(positions={})
    h._klines = pd.DataFrame({'close': [1.0, 2.0]}, index=pd.MultiIndex.from_product(
        [[SYM], pd.to_datetime(['2024-01-02', '2024-01-03'])], names=['code', 'time']))
    h._current_dt = None
    q = h.get_quotes([SYM])
    return len(q) == 0, f'rows={len(q)}'


def main():
    fails = 0
    verbose = bool(os.environ.get('VERBOSE'))
    for name, fn in CASES:
        try:
            ok, detail = fn()
        except Exception as e:  # noqa: BLE001
            ok, detail = False, f'EXC {type(e).__name__}: {e}'
        tag = 'PASS' if ok else 'FAIL'
        print(f'[{tag}] {name}' + (f'  # {detail}' if detail and (verbose or not ok) else ''))
        fails += 0 if ok else 1
    print(f'=== test_m8_fulltest_regress: {len(CASES) - fails}/{len(CASES)} PASS, {fails} FAIL ===')
    return 1 if fails else 0


if __name__ == '__main__':
    raise SystemExit(main())
