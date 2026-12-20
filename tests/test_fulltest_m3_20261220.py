# -*- coding: utf-8 -*-
"""fulltest-m3（2026-12-20）对赌测试：finhack check（finhack/check/default/default_check.py）。

每条先红后绿：修前行为见测试班日志 OUT/logs/10_explore.log 的 RESULT 行与 40_red.log。
全部在 pytest 临时目录里做，数据库一律打桩，不连任何库；命令注入的对照只在临时 cwd 里找一个标记文件。
"""
import datetime as dt
import json
import random
import shutil
import string
from types import SimpleNamespace

import pytest


def _mk(tmp_path, monkeypatch, make_default_kline=True):
    from finhack.check.default import default_check as DC
    base = tmp_path / 'proj'
    data = base / 'data'
    kline = data / 'market' / 'kline'
    if make_default_kline:
        kline.mkdir(parents=True)
    else:
        data.mkdir(parents=True)
    (data / 'reports').mkdir(parents=True)
    for name, val in (('BASE_DIR', str(base)), ('DATA_DIR', str(data)), ('KLINE_DIR', str(kline)),
                      ('CACHE_DIR', str(data / 'cache')), ('FACTORS_DIR', str(data / 'factors')),
                      ('REPORTS_DIR', str(data / 'reports')),
                      ('CHECKPOINT_DIR', str(data / 'cache' / 'checkpoint')),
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


class _FakeDB:
    """只答交易日历；别的都当作「没有」。"""

    def __init__(self, cal):
        self.cal = cal

    def select(self, sql, db=None):
        return [{'cal_date': d} for d in self.cal]

    def select_one(self, sql, db=None):
        return None

    def table_exists(self, t, db=None):
        return False


# ---------------------------------------------------------------- 命令注入
class TestDirectoryNamesNeverReachAShell:
    def test_file_data(self, tmp_path, monkeypatch):
        """市场目录名带反引号：修前 os.popen(f'find "{freq_path}" …') 会让 /bin/sh 执行目录名里的命令。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        monkeypatch.chdir(tmp_path)
        evil = 'a`touch FT_M3_PWNED`'
        _csv(kline / 'codebased' / evil / '1d' / 'x.csv')
        (kline / 'codebased' / evil / '1d' / 'p.parquet').write_bytes(b'x' * (2 * 1024 * 1024))
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_file_data()
        assert not (tmp_path / 'FT_M3_PWNED').exists(), '目录名被当 shell 命令执行了'
        f = chk.market_stats[evil]['files']
        assert f['csv_codebased']['1d']['files'] == 1 and f['csv_codebased']['total']['files'] == 1
        assert f['parquet']['1d']['files'] == 1 and f['parquet']['total']['size_mb'] > 0

    def test_timebased_and_date_range(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)
        monkeypatch.chdir(tmp_path)
        evil = 'b`touch FT_M3_PWNED2`'
        _csv(kline / 'timebased' / evil / '1d' / '2024' / '01' / '02' / 'x.csv')
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_file_data()
        assert not (tmp_path / 'FT_M3_PWNED2').exists(), '目录名被当 shell 命令执行了'
        assert chk.market_stats[evil]['files']['csv_timebased']['total']['files'] == 1
        assert chk._get_csv_date_range(evil, '1d')['years'] == {'2024': 1}

    def test_size_follows_du_semantics(self, tmp_path, monkeypatch):
        """量纲与原 du 口径一致：目录大小量全部文件、按代码 CSV 只量 .csv；符号链接不算文件。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        d = kline / 'codebased' / 'cn_stock' / '1d'
        d.mkdir(parents=True)
        (d / 'sub').mkdir()
        (d / 'a.parquet').write_bytes(b'x' * (3 * 1024 * 1024))
        _csv(d / 'sub' / '600000.SZ.csv')
        (d / 'note.txt').write_bytes(b'y' * (1024 * 1024))
        os_link = d / 'link.parquet'
        os_link.symlink_to(d / 'a.parquet')
        n_all, mb_all = DC.DefaultCheck._scan_dir(str(d), '.parquet', size_all=True)
        n_csv, mb_csv = DC.DefaultCheck._scan_dir(str(d), '.csv', size_all=False)
        assert (n_all, n_csv) == (1, 1)
        assert 4.0 <= mb_all < 4.1                      # 全部文件：3 MB parquet + 1 MB txt（符号链接不算）
        assert mb_csv == 0.0                           # 不足 0.01 MB 的 csv 记 0.0


# ---------------------------------------------------------------- 目录名与频率
class TestOddDirectories:
    def test_unknown_frequency_dir_is_counted(self, tmp_path, monkeypatch):
        """5m / 1w 这类频率目录：修前拿 'unknown' 当键取桶 → KeyError 被吞，数据不进统计也不提示。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        d = kline / 'codebased' / 'cn_stock' / '5m'
        d.mkdir(parents=True)
        (d / 'a.parquet').write_bytes(b'x' * 4096)
        _csv(d / '600000.SZ.csv')
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_file_data()
        f = chk.market_stats['cn_stock']['files']
        assert f['parquet']['total']['files'] == 1 and f['parquet']['5m']['files'] == 1
        assert f['csv_codebased']['total']['files'] == 1 and f['csv_codebased']['5m']['files'] == 1

    def test_superscript_year_dir_does_not_crash(self, tmp_path, monkeypatch):
        """'²'.isdigit() 是 True 而 int('²') 抛 ValueError：修前一个目录名就让整次体检 traceback。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        (kline / 'codebased' / 'cn_stock' / '1d' / '²').mkdir(parents=True)
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_codebased_csv_integrity()
        r = chk.report.get('csv_codebased_integrity', {}).get('csv_codebased_cn_stock_1d')
        assert r is None or r['years'] == []          # 不把它当年份，也不该崩

    def test_fullwidth_digit_dirs_are_not_dates(self, tmp_path, monkeypatch):
        """全角数字的年 / 月 / 日目录：修前拼出的日期串参与 min / max 比较，把日期范围和覆盖率带偏。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        monkeypatch.setattr(DC, 'DB', _FakeDB(['20241202', '20241203']))
        for d in ('02', '03'):
            _csv(kline / 'timebased' / 'cn_stock' / '1d' / '2024' / '12' / d / 'cn_stock_kline_merged.csv')
        _csv(kline / 'timebased' / 'cn_stock' / '1d' / '２０２４' / '１２' / '０２' / 'cn_stock_kline_merged.csv')
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_csv_data_integrity()
        chk._check_timebased_naming_integrity()
        r = chk.report['csv_integrity']['csv_cn_stock_1d']
        assert r['date_range'] == '20241202 ~ 20241203'
        assert r['missing_count'] == 0 and r['coverage'] == 100.0


class TestKlineDirAndFreshness:
    def test_kline_dir_global_is_honored(self, tmp_path, monkeypatch):
        """'KLINE_DIR' in dir() 在方法内看的是局部作用域，恒为 False：设了 KLINE_DIR 也永远扫 DATA_DIR/market/kline。"""
        DC, base, kline = _mk(tmp_path, monkeypatch, make_default_kline=False)
        custom = base / 'kline_custom'
        _csv(custom / 'codebased' / 'cn_stock' / '1d' / '2024' / '600000.SZ.csv')
        monkeypatch.setattr(DC, 'KLINE_DIR', str(custom))
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_file_data()
        assert chk.market_stats['cn_stock']['files']['csv_codebased']['total']['files'] == 1

    def test_freshness_never_negative(self, tmp_path, monkeypatch):
        """最新年份是今年时，修前「新鲜度」= 距今年 12-31 的天数，是负数。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        _csv(kline / 'codebased' / 'cn_stock' / '1d' / str(dt.datetime.now().year) / '600000.SZ.csv')
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_codebased_csv_integrity()
        assert chk.report['csv_codebased_integrity']['csv_codebased_cn_stock_1d']['freshness_days'] >= 0


# ---------------------------------------------------------------- 入口与落盘
class TestRunAndReport:
    def test_invalid_target_is_rejected_and_report_untouched(self, tmp_path, monkeypatch):
        """--target 写错：修前静默忽略——什么都不查、健康分 100，还把上一份报告覆盖掉。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        from finhack.library.user_error import UserFacingError
        rep = base / 'data' / 'reports' / 'check_report.json'
        rep.write_text('{"sentinel": "上一份好报告"}', encoding='utf-8')
        chk = DC.DefaultCheck(SimpleNamespace(target='bogus,data'))
        with pytest.raises(UserFacingError) as e:
            chk.run()
        assert 'bogus' in str(e.value) and 'data' not in str(e.value).split('；')[0]
        assert json.loads(rep.read_text(encoding='utf-8')) == {'sentinel': '上一份好报告'}
        for bad in ('', '   ', ' all '):
            chk = DC.DefaultCheck(SimpleNamespace(target=bad))
            assert chk._resolve_targets() == ['data', 'cache', 'factors']
        assert DC.DefaultCheck(SimpleNamespace(target='DATA, cache,'))._resolve_targets() == ['data', 'cache']
        with pytest.raises(UserFacingError):
            DC.DefaultCheck(SimpleNamespace(target=',,')).run()

    def test_check_runs_without_db_config(self, tmp_path, monkeypatch):
        """没有采集库配置的纯文件项目：_check_database 报「未找到数据库配置」后应当跑完并出报告，
        修前在连续性检查的 DB.table_exists 上抛 ValueError，整次体检 traceback。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        _csv(kline / 'codebased' / 'cn_stock' / '1d' / '2024' / '600000.SZ.csv')
        chk = DC.DefaultCheck(SimpleNamespace())
        chk.run()
        assert chk.report['data']['status'] == 'error'
        saved = json.loads((base / 'data' / 'reports' / 'check_report.json').read_text(encoding='utf-8'))
        assert saved['health_score'] == chk.report['health_score']
        assert saved['market_stats']['cn_stock']['files']['csv_codebased']['total']['files'] == 1

    def test_report_write_is_atomic(self, tmp_path, monkeypatch):
        """写到一半失败：上一份三份报告原样留着，不留半截文件，也不留临时文件。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        rep = base / 'data' / 'reports' / 'check_report.json'
        good = json.dumps({'sentinel': '上一份好报告', 'pad': 'x' * 4096}, ensure_ascii=False)
        rep.write_text(good, encoding='utf-8')
        (rep.parent / 'check_report.md').write_text('旧 md', encoding='utf-8')

        def dump_then_fail(obj, f, **kw):
            f.write('{"check_time": "20')
            raise OSError(28, 'No space left on device (simulated)')

        def dumps_fail(obj, **kw):
            raise OSError(28, 'No space left on device (simulated)')

        monkeypatch.setattr(DC.json, 'dump', dump_then_fail)
        monkeypatch.setattr(DC.json, 'dumps', dumps_fail)
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._save_reports()
        assert rep.read_text(encoding='utf-8') == good
        assert (rep.parent / 'check_report.md').read_text(encoding='utf-8') == '旧 md'
        assert sorted(p.name for p in rep.parent.iterdir()) == ['check_report.json', 'check_report.md']

    def test_report_is_written_when_nothing_fails(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._save_reports()
        d = base / 'data' / 'reports'
        assert json.loads((d / 'check_report.json').read_text(encoding='utf-8'))['health_score'] == chk.report['health_score']
        assert (d / 'check_report.md').exists() and (d / 'check_report.html').exists()


def test_report_write_atomic_when_replace_fails(tmp_path, monkeypatch):
    """落盘最后一步（os.replace）失败：旧报告原样留着，不留临时文件。

    上一条测试是在写之前就抛错，走不到落盘——变异「退回先截断再写」时它照过（变异抽查 M6 首次重跑存活）。"""
    DC, base, kline = _mk(tmp_path, monkeypatch)
    rep = base / 'data' / 'reports' / 'check_report.json'
    good = json.dumps({'sentinel': '上一份好报告'}, ensure_ascii=False)
    rep.write_text(good, encoding='utf-8')

    def boom(src, dst):
        raise OSError(18, 'Invalid cross-device link (simulated)')

    monkeypatch.setattr(DC.os, 'replace', boom)
    chk = DC.DefaultCheck(SimpleNamespace())
    chk._save_reports()
    assert rep.read_text(encoding='utf-8') == good
    assert sorted(p.name for p in rep.parent.iterdir()) == ['check_report.json']


# ---------------------------------------------------------------- 存量判定的对赌（变异抽查 M4 / M5 原先存活）
def test_table_lag_alert_threshold_is_three_days(tmp_path, monkeypatch):
    """表的最大日期滞后超过 3 天要告警，3 天整不告警——阈值被改大就再也不会报。"""
    DC, base, kline = _mk(tmp_path, monkeypatch)
    chk = DC.DefaultCheck(SimpleNamespace())
    info = {'name': 'astock_daily', 'is_critical': False, 'record_count': 10, 'completeness': None}
    for lag, expect in ((3, 0), (4, 1)):
        chk.anomalies = []
        chk._detect_table_anomalies(dict(info, data_freshness_days=lag))
        hits = [a for a in chk.anomalies if a['category'] == 'database' and a['level'] == 'warning']
        assert len(hits) == expect, (lag, hits)


def test_market_list_file_count_excludes_header(tmp_path, monkeypatch):
    """文件模式的「行情列表文件共 N 只」：N 不含表头行。"""
    DC, base, kline = _mk(tmp_path, monkeypatch)
    ref = base / 'data' / 'market' / 'reference' / 'cn_stock'
    ref.mkdir(parents=True)
    (ref / 'cn_stock_list.csv').write_text('code,name\n600000.SH,a\n000001.SZ,b\n', encoding='utf-8')
    chk = DC.DefaultCheck(SimpleNamespace())
    chk.report['data'] = {'mode': 'files'}
    chk._check_data_coverage()
    hits = [a for a in chk.anomalies if a['item'] == 'market_list_files']
    assert len(hits) == 1 and hits[0]['details']['count'] == 2 and '共 2 只' in hits[0]['message']


# ---------------------------------------------------------------- 随机深测
class TestRandomInvariants:
    def test_get_market_name_random(self):
        """3,000 个随机串（ASCII / 全角 / emoji / 代理对 / 5,000 字符长串）：始终返回 str、不抛。"""
        from finhack.check.default import default_check as DC
        chk = DC.DefaultCheck(SimpleNamespace())
        rng = random.Random(20261220)
        alphabet = string.printable + '股指数基金转债港美_-.²①２🚀\udc80\udcff'
        for i in range(3000):
            s = ''.join(rng.choice(alphabet) for _ in range(rng.randint(0, 12))) if i % 50 else rng.choice(string.ascii_letters) * rng.randint(100, 5000)
            assert isinstance(chk._get_market_name(s), str)

    def test_health_score_random(self):
        """1,000 组随机异常：分数 = 100 − 关键异常×10 − 警告×3，夹在 0–100。"""
        from finhack.check.default import default_check as DC
        rng = random.Random(1212)
        for i in range(1000):
            chk = DC.DefaultCheck(SimpleNamespace())
            chk.report['data'] = {'status': 'ok'}
            c, w, n = rng.randint(0, 12), rng.randint(0, 20), rng.randint(0, 5)
            chk.anomalies = [{'level': 'critical'}] * c + [{'level': 'warning'}] * w + [{'level': 'info'}] * n
            chk._calculate_health_score()
            assert chk.report['health_score'] == max(0, min(100, 100 - 10 * c - 3 * w))

    def test_file_mode_random_trees(self):
        """150 棵随机目录树（空文件 / 二进制 / BOM / 列序颠倒 / 带引号 / 怪目录名）：不崩、记录数非负。"""
        from finhack.check.default import default_check as DC
        rng = random.Random(1220)
        for i in range(150):
            root = tmp_root = None
            import tempfile
            with tempfile.TemporaryDirectory() as td:
                root = os_path_join(td, f'fm{i}')
                for mk in rng.sample(['cn_stock', 'hk_stock', 'x-y', 'A`B', '股'], rng.randint(1, 3)):
                    for fr in rng.sample(['1d', '1m', '5m'], rng.randint(1, 2)):
                        for y in rng.sample(['2019', '2020', '2021', '2０21', '²'], rng.randint(1, 3)):
                            d = os_path_join(root, 'codebased', mk, fr, y)
                            for code in rng.sample(['600000.SH', '000001.SZ', 'AAPL', 'a,b'], rng.randint(1, 2)):
                                p = os_path_join(d, f'{code}.csv')
                                os_makedirs(d, exist_ok=True)
                                kind = rng.randint(0, 6)
                                if kind == 0:
                                    write_bytes(p, b'')
                                elif kind == 1:
                                    write_bytes(p, b'\x00\x01\x02\xff')
                                elif kind == 2:
                                    write_text(p, '\ufefftime,code\n2020-01-02,A\n2020-01-03,A\n')
                                elif kind == 3:
                                    write_text(p, 'code,time\nA,2020-01-02\n')
                                elif kind == 4:
                                    write_text(p, '"2020-01-02",A\n"2020-01-03",A\n')
                                else:
                                    n = rng.randint(1, 6)
                                    write_text(p, 'time,code\n' + ''.join(f'2020-01-0{1 + k % 9},{code}\n' for k in range(n)))
                out = DC.DefaultCheck._file_mode_market_stats(root)
                for mk, s in out.items():
                    assert s['records'] >= 0 and s['years'] >= 1 and isinstance(s['codes'], int)

    def test_csv_integrity_random_trees(self, tmp_path, monkeypatch):
        """120 棵随机日期树（混入全角 / 超长 / 上标的年目录）：不崩；实际天数 ≤ 预期天数，覆盖率在 0–100。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        rng = random.Random(1225)
        cal = [f'2024{m:02d}{d:02d}' for m in (11, 12) for d in range(1, 29)]
        monkeypatch.setattr(DC, 'DB', _FakeDB(cal))
        for i in range(120):
            if (kline / 'timebased').exists():
                shutil.rmtree(kline / 'timebased')
            present = set(rng.sample(cal, rng.randint(1, 12)))
            for d in sorted(present):
                _csv(kline / 'timebased' / 'cn_stock' / '1d' / d[:4] / d[4:6] / d[6:] / 'cn_stock_kline_merged.csv')
            if i % 3 == 0:
                w = rng.choice(['２０２４', '20244', '0099', '¹', '２'])
                _csv(kline / 'timebased' / 'cn_stock' / '1d' / w / w[:2] / '02' / 'cn_stock_kline_merged.csv')
            chk = DC.DefaultCheck(SimpleNamespace())
            chk._check_csv_data_integrity()
            r = chk.report.get('csv_integrity', {}).get('csv_cn_stock_1d')
            assert r is not None, sorted(present)
            assert 0 <= r['actual_trading_days'] <= r['expected_trading_days']
            assert 0.0 <= r['coverage'] <= 100.0


import os as _os  # noqa: E402

os_path_join = _os.path.join
os_makedirs = _os.makedirs
write_bytes = lambda p, b: open(p, 'wb').write(b)  # noqa: E731
write_text = lambda p, t: open(p, 'w', encoding='utf-8').write(t)  # noqa: E731
