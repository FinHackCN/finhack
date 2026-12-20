# -*- coding: utf-8 -*-
"""fulltest-m3 第二轮（2026-12-20）对赌测试：复核上一班修复时发现的同类缺口与新缺陷。

修前行为见测试班日志 logs/40_red.log；全部在临时目录里做，数据库一律打桩，不连任何库。
"""
import datetime as dt
import json
import os
import re
import threading
from types import SimpleNamespace

import pytest


def _mk(tmp_path, monkeypatch):
    from finhack.check.default import default_check as DC
    base = tmp_path / 'proj'
    data = base / 'data'
    kline = data / 'market' / 'kline'
    kline.mkdir(parents=True)
    (data / 'reports').mkdir(parents=True)
    cp_dir = data / 'cache' / 'checkpoint'
    cp_dir.mkdir(parents=True)
    for name, val in (('BASE_DIR', str(base)), ('DATA_DIR', str(data)), ('KLINE_DIR', str(kline)),
                      ('CACHE_DIR', str(data / 'cache')), ('FACTORS_DIR', str(data / 'factors')),
                      ('REPORTS_DIR', str(data / 'reports')), ('CHECKPOINT_DIR', str(cp_dir)),
                      ('FACTORS_CACHE_DIR', str(data / 'cache' / 'factors')),
                      ('KLINE_CACHE_DIR', str(data / 'cache' / 'kline'))):
        monkeypatch.setattr(DC, name, val, raising=False)
    return DC, base, kline


def _csv(p, rows=2):
    p.parent.mkdir(parents=True, exist_ok=True)
    lines = ['time,code,open,high,low,close,volume,amount']
    for i in range(rows):
        lines.append(f'2024-01-0{i % 9 + 1},600000.SH,10,10.5,9.8,10.2,1000,10200')
    p.write_text('\n'.join(lines) + '\n', encoding='utf-8')


# ---------------------------------------------------------------- R2-1 上一班原子写在并发下有洞
class TestAtomicWriteUnderConcurrency:
    def test_tmp_name_is_unique_per_call(self, tmp_path, monkeypatch):
        """上一班的临时文件名只带 pid：同进程两个体检线程写的是同一个 tmp，互相截断。"""
        from finhack.check.default.default_check import DefaultCheck
        import builtins
        opened = []
        real_open = builtins.open

        def spy(file, mode='r', *a, **k):
            if 'w' in mode and '.tmp-' in str(file):
                opened.append(str(file))
            return real_open(file, mode, *a, **k)

        monkeypatch.setattr(builtins, 'open', spy)
        p = tmp_path / 'check_report.json'
        for i in range(3):
            DefaultCheck._write_text_atomic(str(p), f'text {i}')
        assert len(opened) == 3 and len(set(opened)) == 3, opened
        assert p.read_text(encoding='utf-8') == 'text 2'

    def test_concurrent_writers_never_leave_a_mixed_file(self, tmp_path):
        from finhack.check.default.default_check import DefaultCheck
        p = tmp_path / 'check_report.json'
        a, b = 'A' * 40000, 'B' * 40000
        errors = []

        def worker(text):
            try:
                for _ in range(60):
                    DefaultCheck._write_text_atomic(str(p), text)
            except Exception as e:  # noqa: BLE001
                errors.append(repr(e))

        ts = [threading.Thread(target=worker, args=(a,)), threading.Thread(target=worker, args=(b,))]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        assert errors == [], errors[:3]
        assert p.read_text(encoding='utf-8') in (a, b)


class TestRunIsNotReentrant:
    def test_second_concurrent_run_is_rejected(self, tmp_path, monkeypatch):
        """HTTP 入口 POST /check_report/refresh 没有幂等保护：并发点两次 = 两个线程同时 chdir、同时写报告。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        from finhack.library.user_error import UserFacingError
        lock = DC.DefaultCheck._run_lock
        assert lock.acquire(blocking=False)
        try:
            with pytest.raises(UserFacingError) as e:
                DC.DefaultCheck(SimpleNamespace()).run()
            assert '正在进行' in str(e.value)
        finally:
            lock.release()

    def test_lock_is_released_when_run_fails(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)

        def boom():
            raise RuntimeError('simulated failure inside run')

        chk = DC.DefaultCheck(SimpleNamespace())
        monkeypatch.setattr(chk, '_check_database', boom)
        with pytest.raises(RuntimeError):
            chk.run()
        assert DC.DefaultCheck._run_lock.acquire(blocking=False)
        DC.DefaultCheck._run_lock.release()


# ---------------------------------------------------------------- R2-2 代码表缺列不该让整张表的报告丢失
class _FakeDB:
    def __init__(self):
        self.calls = []

    def table_exists(self, t, db=None):
        return True

    def select(self, sql, db=None):
        self.calls.append(sql)
        if 'cal_date' in sql:
            return [{'cal_date': '20240102'}, {'cal_date': '20240103'}, {'cal_date': '20240104'}]
        if 'DISTINCT' in sql:
            return [{'trade_date': '20240102'}, {'trade_date': '20240103'}]
        if 'GROUP BY' in sql:
            return [{'trade_date': '20240102', 'cnt': 5000}, {'trade_date': '20240103', 'cnt': 5100}]
        return []

    def select_one(self, sql, db=None):
        self.calls.append(sql)
        if 'list_status' in sql:
            raise ValueError('no such column: list_status')
        if 'MIN(' in sql:
            return {'min_date': '20240102', 'max_date': '20240104', 'days': 2}
        return None


def test_table_integrity_survives_missing_code_column(tmp_path, monkeypatch):
    DC, base, kline = _mk(tmp_path, monkeypatch)
    fake = _FakeDB()
    monkeypatch.setattr(DC, 'DB', fake)
    chk = DC.DefaultCheck(SimpleNamespace())
    chk._check_table_data_integrity('astock_price_daily', 'trade_date', 'astock_basic')
    r = chk.report.get('data_integrity', {}).get('astock_price_daily')
    assert r is not None, '取不到代码数量时整张表的完整性报告丢了'
    assert r['missing_count'] == 1 and r['coverage'] == 66.7      # 日历 3 天、表里 2 天
    assert r['current_code_count'] == 5000                          # 设计上取不到就按 5000 估算
    assert any(a['category'] == 'continuity' for a in chk.anomalies)


# ---------------------------------------------------------------- R2-3 / R2-4 / R2-5
def test_html_shows_real_database_path(tmp_path, monkeypatch):
    """HTML 报告「存储位置」写死 data/db/tushare.db：项目库默认叫 tushare.sqlite，配成 MySQL 时更对不上。"""
    DC, base, kline = _mk(tmp_path, monkeypatch)
    chk = DC.DefaultCheck(SimpleNamespace())
    chk.report['data'] = {'path': '/tmp/x/data/db/tushare.sqlite'}
    html = chk._html_sqlite_detail([], [])
    assert '/tmp/x/data/db/tushare.sqlite' in html
    assert 'tushare.db' not in html
    chk.report['data'] = {'path': '127.0.0.1:3306/finhack'}
    assert '127.0.0.1:3306/finhack' in chk._html_sqlite_detail([], [])


class TestScanRaces:
    def test_checkpoint_vanishing_mid_scan(self, tmp_path, monkeypatch):
        """listdir 之后、getmtime 之前文件被别的进程删掉：体检不该崩。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        gone = base / 'data' / 'cache' / 'checkpoint' / 'astock_daily_checkpoint.json'
        gone.write_text('{"table": "astock_daily", "last_date": "20241230"}', encoding='utf-8')
        real = os.path.getmtime

        def flaky(p, *a, **k):
            if str(p) == str(gone):
                raise FileNotFoundError(2, 'No such file or directory', str(p))
            return real(p, *a, **k)

        monkeypatch.setattr(DC.os.path, 'getmtime', flaky)
        cps = DC.DefaultCheck(SimpleNamespace())._check_checkpoints(str(gone.parent))
        assert cps == [] or all(c['filename'] != gone.name for c in cps)

    def test_factor_file_vanishing_mid_scan(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)
        fc = base / 'data' / 'cache' / 'factors' / 'cn_stock' / '1d'
        fc.mkdir(parents=True)
        (fc / 'a.pkl').write_bytes(b'x')
        (fc / 'gone.pkl').write_bytes(b'y')
        real = os.path.getsize

        def flaky(p, *a, **k):
            if str(p).endswith('gone.pkl'):
                raise FileNotFoundError(2, 'No such file or directory', str(p))
            return real(p, *a, **k)

        monkeypatch.setattr(DC.os.path, 'getsize', flaky)
        r = DC.DefaultCheck(SimpleNamespace())._check_factors_cache_detail(str(fc.parent.parent))
        assert r['markets']['cn_stock']['frequencies']['1d']['file_count'] == 1


class TestHtmlEscapesDynamicText:
    def test_market_dir_name_table_name_and_checkpoint_field(self, tmp_path, monkeypatch):
        """市场目录名 / 表名 / 检查点 JSON 里的字段进 HTML 报告时必须转义。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        evil = '<img src=x onerror=alert(1)>'
        _csv(kline / 'codebased' / evil / '1d' / '2024' / '600000.SZ.csv')
        cp = base / 'data' / 'cache' / 'checkpoint' / 'x_checkpoint.json'
        cp.write_text(json.dumps({'table': '<script>t</script>', 'last_date': '<b>y</b>'}), encoding='utf-8')
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_file_data()
        chk._check_cache()
        chk.market_stats['cn_stock'] = DC.DefaultCheck._new_market_stats()
        chk.market_stats['cn_stock']['database'] = {
            'tables': 1, 'records': 5, 'size_mb': 0, 'tables_detail': [
                {'name': '<b>table</b>', 'records': 5, 'min_date': '20240102', 'max_date': '20240103', 'status': 'ok'}]}
        chk.anomalies = [{'level': 'warning', 'category': 'csv_integrity', 'item': f'{evil}-1d',
                          'message': '<iframe src=javascript:1></iframe>', 'details': None, 'timestamp': 'x'}]
        html = chk._generate_html_report()
        for raw in ('<img src=x', '<script>t</script>', '<b>y</b>', '<b>table</b>', '<iframe src=javascript:1'):
            assert raw not in html, raw
        assert '&lt;img src=x' in html and '&lt;script&gt;t&lt;/script&gt;' in html
        assert '<strong>A股</strong>' in html                      # 正常内容不受影响
        assert '{self._e(' not in html                             # 没有哪处替换落进了非 f 字符串
        assert '/{market}/{freq}/*.parquet' in html                # 模板里的字面花括号保持原样


def test_dead_inference_helpers_are_gone():
    """三个没有调用点的推断方法（子串匹配会把 /x/index_data/hk_stock/ 判成 cn_index）已删除。"""
    from finhack.check.default.default_check import DefaultCheck
    for name in ('_infer_market_from_path', '_infer_freq_from_path', '_update_market_file_stats'):
        assert not hasattr(DefaultCheck, name), name


def test_outdated_checkpoint_is_counted_and_alerted(tmp_path, monkeypatch):
    """过期检查点要计数并告警（变异抽查 N6：把这一支关掉，此前没有任何测试会红）。"""
    DC, base, kline = _mk(tmp_path, monkeypatch)
    cp_dir = base / 'data' / 'cache' / 'checkpoint'
    old = (dt.datetime.now() - dt.timedelta(days=10)).strftime('%Y%m%d')
    today = dt.datetime.now().strftime('%Y%m%d')
    (cp_dir / 'astock_daily_checkpoint.json').write_text(json.dumps({'table': 'astock_daily', 'last_date': old}), encoding='utf-8')
    (cp_dir / 'astock_basic_checkpoint.json').write_text(json.dumps({'table': 'astock_basic', 'last_date': today}), encoding='utf-8')
    chk = DC.DefaultCheck(SimpleNamespace())
    chk._check_cache()
    st = chk.report['cache']['statistics']
    assert st['checkpoints_outdated'] == 1 and st['checkpoints_ok'] == 1, st
    hits = [a for a in chk.anomalies if a['category'] == 'checkpoint' and a['level'] == 'warning']
    assert len(hits) == 1 and hits[0]['item'] == 'astock_daily' and hits[0]['details']['days_behind'] == 10
