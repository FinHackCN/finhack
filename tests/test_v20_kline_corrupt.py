# -*- coding: utf-8 -*-
"""行情文件「在但读不出来」不再静默变成残缺数据；处理策略可配置（B174，2026-12-16）。

修之前：codebased 的某个年份文件存在但读不出来（损坏 / 权限 / 列数不对）时，_load_single_codebased_kline
只打一条 WARNING 就 continue，返回缺了这一年的残缺行情——回测、因子计算在残缺数据上照常进行，结果里
看不出少了一段。整年 parquet 分片、timebased 的日文件读不出来也是同一种处理（WARNING / ERROR 后跳过）。
另外被截断的行 read_csv 不报错、补 NaN，时间解析成 NaT 后悄悄被区间过滤丢掉。

修之后：按策略处理，三种底层都支持——
  error（默认）抛 UserFacingError（命令行退出码 4，消息写明哪个文件、怎么修）；年份 CSV 坏时先试从
                整年 parquet 分片把这一年补回来（逐个核对那一年有没有该标的的数据），补上了照常跑；
  warn          记 ERROR 点名文件，带着缺口继续；命令结束前把本次读到的坏文件汇总打一遍；
  skip          保持原来的行为：一条 WARNING，静默跳过。
策略来源：环境变量 FINHACK_KLINE_CORRUPT_POLICY > 项目 data/config/core.conf 的 [kline] corrupt_policy > error。

全部用临时目录里的文件，不碰任何生产行情。端到端那组用模板新建项目跑真实的 finhack 命令。"""
import os
import subprocess
import sys
from datetime import datetime

import pandas as pd
import pytest

import finhack.library.data as D
from finhack.library.data import DataInterface
from finhack.library.user_error import UserFacingError

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CODE = '600036.SH'
OTHER = '000001.SZ'
GOOD_2024 = [(f'2024-01-{d:02d}', 10.0 + d) for d in (2, 3, 4, 5)]
GOOD_2025 = [('2025-01-02', 20.0), ('2025-01-03', 20.5)]


def _csv(rows, code=CODE):
    return ''.join(f"{d} 09:30:00+08:00,{code},{c},{c},{c},{c},100,1000\n" for d, c in rows)


def _corrupt(day='2024-01-02', code=CODE):
    """列数多了一列的坏行：read_csv 不报错，而是把第一列当成索引、整体错位 → 这一行的时间解析不出。"""
    return f"{day} 09:30:00+08:00,{code},9.39,9.42,9.21,9.21,1158366.45,1075742.252,多出来的一列\n"


CORRUPT = _corrupt()


def _write(root, market, freq, year, code, text):
    d = root / 'data' / 'market' / 'kline' / 'codebased' / market / freq / str(year)
    d.mkdir(parents=True, exist_ok=True)
    (d / f'{code}.csv').write_text(text, encoding='utf-8')
    return str(d / f'{code}.csv')


def _shard(root, market, freq, year, rows, code=CODE):
    """整年 parquet 分片（flat parquet）：列 time, code, open, high, low, close, volume, amount。"""
    df = pd.DataFrame([{'time': pd.Timestamp(f'{d} 09:30:00'), 'code': code, 'open': c, 'high': c, 'low': c,
                        'close': c, 'volume': 100.0, 'amount': 1000.0} for d, c in rows])
    p = root / 'data' / 'market' / 'kline' / 'codebased' / market / freq / f'{year}.parquet'
    p.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(p, index=False)
    return str(p)


def _days(df):
    return sorted(str(t)[:10] for t in df.index.get_level_values('time'))


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv('FINHACK_KLINE_CORRUPT_POLICY', raising=False)
    monkeypatch.delenv('FINHACK_CONFIG_DIR', raising=False)
    getattr(D, 'pop_corrupt_klines', lambda: None)()       # 修前的树上没有这个函数：让各用例按自己的断言红
    yield
    getattr(D, 'pop_corrupt_klines', lambda: None)()


@pytest.fixture
def logs():
    import logging
    msgs = []
    h = logging.Handler()
    h.emit = lambda r: msgs.append((r.levelname, r.getMessage()))
    D.logger.addHandler(h)
    yield msgs
    D.logger.removeHandler(h)


def _get(root, codes=(CODE,), start='2024-01-01', end='2025-12-31'):
    return DataInterface(project_path=str(root)).get_klines(
        list(codes), market='cn_stock', freq='1d', start_date=start, end_date=end, use_cache=False)


# --------------------------------------------------------------------------- 策略
class TestPolicy:
    def test_default_is_error(self):
        assert D.kline_corrupt_policy() == 'error'

    def test_env_var_wins_and_unknown_falls_back(self, monkeypatch):
        monkeypatch.setenv('FINHACK_KLINE_CORRUPT_POLICY', 'WARN')
        assert D.kline_corrupt_policy() == 'warn'
        monkeypatch.setenv('FINHACK_KLINE_CORRUPT_POLICY', 'whatever')
        assert D.kline_corrupt_policy() == 'error'

    def test_project_config_is_read(self, tmp_path, monkeypatch):
        cfg = tmp_path / 'config'
        cfg.mkdir()
        (cfg / 'core.conf').write_text('[cache]\ntype=redis\n\n[kline]\ncorrupt_policy=skip\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        assert D.kline_corrupt_policy() == 'skip'

    def test_env_var_overrides_project_config(self, tmp_path, monkeypatch):
        cfg = tmp_path / 'config'
        cfg.mkdir()
        (cfg / 'core.conf').write_text('[kline]\ncorrupt_policy=skip\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        monkeypatch.setenv('FINHACK_KLINE_CORRUPT_POLICY', 'error')
        assert D.kline_corrupt_policy() == 'error'

    def test_template_ships_the_setting(self):
        import configparser
        p = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project', 'data', 'config', 'core.conf')
        text = open(p, encoding='utf-8').read()
        assert 'corrupt_policy=error' in text and 'warn' in text and 'skip' in text
        cp = configparser.ConfigParser()
        cp.read_string(text)
        assert cp['cache']['type'] == 'redis' and cp['kline']['corrupt_policy'] == 'error'   # 原有配置没被动


# --------------------------------------------------------------------------- 年份 CSV
class TestCodebasedCsv:
    def test_corrupt_year_raises_and_names_the_file(self, tmp_path):
        _write(tmp_path, 'cn_stock', '1d', 2024, CODE, _csv(GOOD_2024))
        bad = _write(tmp_path, 'cn_stock', '1d', 2025, CODE, CORRUPT)
        with pytest.raises(UserFacingError) as ei:
            _get(tmp_path)
        msg = str(ei.value)
        assert bad in msg and '都解析不出' in msg and 'corrupt_policy' in msg
        assert ei.value.kline_corrupt['code'] == CODE and ei.value.kline_corrupt['year'] == 2025
        assert ei.value.kline_corrupt['path'] == bad

    def test_missing_and_empty_files_are_not_corrupt(self, tmp_path):
        _write(tmp_path, 'cn_stock', '1d', 2024, CODE, _csv(GOOD_2024))
        _write(tmp_path, 'cn_stock', '1d', 2025, CODE, '')                 # 空文件
        out = _get(tmp_path)                                               # 2023 / 2025 没文件
        assert _days(out) == [d for d, _ in GOOD_2024]
        assert D.pop_corrupt_klines() == []

    def test_warn_policy_degrades_and_records(self, tmp_path, monkeypatch):
        monkeypatch.setenv('FINHACK_KLINE_CORRUPT_POLICY', 'warn')
        _write(tmp_path, 'cn_stock', '1d', 2024, CODE, _csv(GOOD_2024))
        bad = _write(tmp_path, 'cn_stock', '1d', 2025, CODE, _corrupt('2025-01-02'))
        out = _get(tmp_path)
        assert _days(out) == [d for d, _ in GOOD_2024]                     # 缺 2025，但不再无声
        items = D.pop_corrupt_klines()
        assert [(i['path'], i['action']) for i in items] == [(bad, 'degraded')]
        assert D.corrupt_klines_summary() == ''

    def test_skip_policy_keeps_the_old_behaviour(self, tmp_path, monkeypatch, logs):
        monkeypatch.setenv('FINHACK_KLINE_CORRUPT_POLICY', 'skip')
        _write(tmp_path, 'cn_stock', '1d', 2024, CODE, _csv(GOOD_2024))
        bad = _write(tmp_path, 'cn_stock', '1d', 2025, CODE, _corrupt('2025-01-02'))
        out = _get(tmp_path)
        assert _days(out) == [d for d, _ in GOOD_2024]
        assert [(i['path'], i['action']) for i in D.pop_corrupt_klines()] == [(bad, 'skipped')]
        assert any(lvl == 'WARNING' and '2025年数据失败' in m for lvl, m in logs)

    def test_summary_text_names_file_and_what_was_done(self):
        D.note_corrupt_kline('x.csv', '坏', 'csv', 'degraded')
        D.note_corrupt_kline('y.parquet', '坏', 'parquet', 'healed')
        s = D.corrupt_klines_summary()
        assert '2 个读不出来的行情文件' in s and 'x.csv（坏）' in s and 'warn' in s and '补回' in s and '修好这些文件' in s
        assert D.corrupt_klines_summary() == ''                               # 取走了

    def test_truncated_rows_are_dropped_with_one_warning_per_file(self, tmp_path, logs):
        text = _csv(GOOD_2024) + f"2024-01-08 09:30:00+08:00,{CODE},11.0,11.0\n"     # 被截断的最后一行
        p = _write(tmp_path, 'cn_stock', '1d', 2024, CODE, text)
        out = _get(tmp_path, start='2024-01-01', end='2024-12-31')
        assert _days(out) == [d for d, _ in GOOD_2024] and len(out) == 4
        out2 = _get(tmp_path, start='2024-01-01', end='2024-12-31')                  # 同一进程再读一次
        assert len(out2) == 4
        assert sum(1 for lvl, m in logs if lvl == 'WARNING' and p in m and '行是坏的' in m) == 1


# --------------------------------------------------------------------------- 坏 CSV → 整年 parquet 分片补回
class TestHealFromParquetShard:
    def test_corrupt_csv_healed_from_shard(self, tmp_path, logs):
        bad = _write(tmp_path, 'cn_stock', '1d', 2024, CODE, CORRUPT)
        _write(tmp_path, 'cn_stock', '1d', 2025, CODE, _csv(GOOD_2025))
        _shard(tmp_path, 'cn_stock', '1d', 2024, GOOD_2024 + [('2024-01-08', 11.0)])
        out = _get(tmp_path)
        assert len(out) == 5 and sorted(set(out.index.get_level_values('code'))) == [CODE]   # 2024 四天来自分片
        assert float(out.loc[(pd.Timestamp('2024-01-02 09:30:00'), CODE), 'close']) == pytest.approx(12.0)
        items = D.pop_corrupt_klines()
        assert [(i['path'], i['action']) for i in items] == [(bad, 'healed')]
        assert any('补回' in m for _l, m in logs)

    def test_other_codes_are_not_disturbed(self, tmp_path):
        _write(tmp_path, 'cn_stock', '1d', 2024, CODE, CORRUPT)
        _write(tmp_path, 'cn_stock', '1d', 2024, OTHER, _csv(GOOD_2024, code=OTHER))
        _shard(tmp_path, 'cn_stock', '1d', 2024, GOOD_2024)
        out = _get(tmp_path, codes=(CODE, OTHER))
        assert sorted(set(out.index.get_level_values('code'))) == sorted([CODE, OTHER])
        assert len(out) == 8                                                     # 每只 4 天，没有重复行

    def test_shard_without_that_year_still_raises(self, tmp_path):
        """分片里只有 2023 年的数据：2024 这段补不上，照样报错并点名 CSV。"""
        bad = _write(tmp_path, 'cn_stock', '1d', 2024, CODE, CORRUPT)
        _shard(tmp_path, 'cn_stock', '1d', 2024, [('2023-12-29', 9.0)])
        with pytest.raises(UserFacingError) as ei:
            _get(tmp_path, start='2024-01-01', end='2024-12-31')
        assert bad in str(ei.value)

    def test_shard_without_that_code_still_raises(self, tmp_path):
        bad = _write(tmp_path, 'cn_stock', '1d', 2024, CODE, CORRUPT)
        _shard(tmp_path, 'cn_stock', '1d', 2024, GOOD_2024, code=OTHER)
        with pytest.raises(UserFacingError) as ei:
            _get(tmp_path, codes=(CODE, OTHER), start='2024-01-01', end='2024-12-31')
        assert bad in str(ei.value)


# --------------------------------------------------------------------------- 整年 parquet 分片
class TestParquetShard:
    @pytest.fixture(autouse=True)
    def _pq(self):
        pytest.importorskip('pyarrow', reason='需要 pyarrow 才能读 parquet 分片')

    def _many(self, root):                      # >50 只才走「分片优先」
        return [f'60{i:04d}.SH' for i in range(60)]

    def test_corrupt_shard_raises(self, tmp_path):
        _write(tmp_path, 'cn_stock', '1d', 2024, CODE, _csv(GOOD_2024))       # CSV 是好的也不拿来顶
        p = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024.parquet'
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b'PAR1 this is not a real parquet file \x00\xff\xfe')
        with pytest.raises(UserFacingError) as ei:
            _get(tmp_path, codes=self._many(tmp_path), start='2024-01-01', end='2024-12-31')
        assert str(p) in str(ei.value)

    def test_corrupt_shard_in_skip_policy_is_degraded(self, tmp_path, monkeypatch):
        pytest.importorskip('pyarrow')
        monkeypatch.setenv('FINHACK_KLINE_CORRUPT_POLICY', 'skip')
        _write(tmp_path, 'cn_stock', '1d', 2024, CODE, _csv(GOOD_2024))
        p = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2025.parquet'
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b'PAR1 not a real parquet file \x00\xff\xfe')
        out = _get(tmp_path, codes=self._many(tmp_path), start='2024-01-01', end='2025-12-31')
        assert len(out) == 4                                                   # 2024 从 CSV 来，2025 没了
        assert [i['action'] for i in D.pop_corrupt_klines()] == ['skipped']


# --------------------------------------------------------------------------- timebased 日文件
class TestTimebasedDayFile:
    def test_corrupt_day_file_raises(self, tmp_path):
        d = tmp_path / 'data' / 'market' / 'kline' / 'timebased' / 'cn_stock' / '1d' / '2024' / '01' / '02'
        d.mkdir(parents=True)
        p = d / 'cn_stock_kline_1d.csv'
        p.write_bytes(b'\xff\xfe\x00\x01 not csv at all')
        di = DataInterface(project_path=str(tmp_path))
        with pytest.raises(UserFacingError) as ei:
            di._load_month_timebased(2024, 1, [datetime(2024, 1, 2)], 'cn_stock', '1d', ['open', 'close'])
        assert str(p) in str(ei.value)

    def test_corrupt_day_file_in_skip_policy_is_skipped(self, tmp_path, monkeypatch):
        monkeypatch.setenv('FINHACK_KLINE_CORRUPT_POLICY', 'skip')
        d = tmp_path / 'data' / 'market' / 'kline' / 'timebased' / 'cn_stock' / '1d' / '2024' / '01' / '02'
        d.mkdir(parents=True)
        (d / 'cn_stock_kline_1d.csv').write_bytes(b'\xff\xfe\x00\x01 not csv at all')
        di = DataInterface(project_path=str(tmp_path))
        out = di._load_month_timebased(2024, 1, [datetime(2024, 1, 2)], 'cn_stock', '1d', ['open', 'close'])
        assert out.empty
        assert [i['action'] for i in D.pop_corrupt_klines()] == ['skipped']


# --------------------------------------------------------------------------- 透传：预加载不再吞成「每只 0 行」
class TestPassthrough:
    def test_preload_batch_re_raises_user_facing_error(self, dc_factory):
        dc, fake = dc_factory(pd.DataFrame())
        boom = UserFacingError('行情文件读不出来：/x/2024/600036.SH.csv')
        fake.get_klines = lambda *a, **k: (_ for _ in ()).throw(boom)
        with pytest.raises(UserFacingError):
            dc._preload_batch('cn_stock', [CODE], '1d', datetime(2024, 1, 2), datetime(2024, 1, 31))


# --------------------------------------------------------------------------- 端到端：真实的 finhack 命令
def _cli(argv, cwd, env_extra=None):
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    env.update(env_extra or {})
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=240)


@pytest.fixture(scope='module')
def template_project(tmp_path_factory):
    p = tmp_path_factory.mktemp('v20') / 'proj'
    r = _cli(['project', 'create', '-p', str(p)], tmp_path_factory.mktemp('v20b'))
    assert r.returncode == 0, r.stderr[-600:]
    return p


def _business_days(start, end):
    return [d.strftime('%Y-%m-%d') for d in pd.bdate_range(start, end)]


class TestEndToEnd:
    def test_backtest_on_corrupt_year_exits_4_and_names_file(self, template_project):
        days = _business_days('2024-01-02', '2024-06-28')
        bad = _write(template_project, 'cn_stock', '1d', 2024, CODE,
                     _csv([(d, 10.0) for d in days]) + _corrupt('2024-03-15'))          # 区间内多一列 → 读不出来
        r = _cli(['trader', 'run', '--vendor=backtest', 'start_time=2024-01-02', 'end_time=2024-06-28'], template_project)
        assert r.returncode == 4, (r.returncode, r.stderr[-800:])
        assert 'Traceback' not in r.stderr
        assert bad in r.stderr and 'corrupt_policy' in r.stderr
        assert '回测完成' not in r.stdout

    def test_skip_policy_runs_on_and_summarises(self, template_project):
        """skip：不再中止，带着缺口继续跑（回测区间跨到 2025，而 2025 的文件是坏的），结束时点名坏文件。
        原来是无声地少了 2025 这一段。"""
        days = _business_days('2024-01-02', '2024-12-31')
        _write(template_project, 'cn_stock', '1d', 2024, CODE, _csv([(d, 10.0) for d in days]))
        bad = _write(template_project, 'cn_stock', '1d', 2025, CODE, _corrupt('2025-01-03'))
        r = _cli(['trader', 'run', '--vendor=backtest', 'start_time=2024-12-02', 'end_time=2025-01-10'], template_project,
                 {'FINHACK_KLINE_CORRUPT_POLICY': 'skip'})
        assert r.returncode == 0, (r.returncode, r.stderr[-800:])           # 跑完了（不因坏文件中止）
        assert bad in r.stderr and '本次运行读到 1 个读不出来的行情文件' in r.stderr

    def test_clean_project_has_no_summary(self, template_project):
        days = _business_days('2024-01-02', '2024-06-28')
        _write(template_project, 'cn_stock', '1d', 2024, CODE, _csv([(d, 10.0) for d in days]))
        _write(template_project, 'cn_stock', '1d', 2025, CODE, _csv(GOOD_2025))
        r = _cli(['trader', 'run', '--vendor=backtest', 'start_time=2024-01-02', 'end_time=2024-06-28'], template_project)
        assert r.returncode == 0, (r.returncode, r.stderr[-800:])
        assert '读不出来的行情文件' not in r.stderr and 'Traceback' not in r.stderr
