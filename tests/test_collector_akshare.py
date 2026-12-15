# -*- coding: utf-8 -*-
"""akshare 免费数据源采集器单测——全程 mock，不碰网络。

用 FakeAk 顶替 akshare 客户端：返回结构照抄 akshare 源码里的真实列名，这样 mock 与真实接口「同构」，测试过了才说明真跑得通。
2026-12-13 的教训：akshare 1.20.45 / 1.20.46 把两个接口改了名（tool_trade_date_hist_sina → calendar_trade_date_hist_sina、
stock_zh_a_hist → stock_zh_a_hist_em），这里的替身还是旧名——单测全绿，而按 README 新装的环境里第一只股票就失败。
所以 FakeAk 保留旧名（= 旧版 akshare 的接口面），另加 FakeAkNewNames（= 新版的接口面），并且每个用例都对着
**当前真实安装的 akshare 模块**核对一遍接口面（只取函数、不发请求）。
覆盖：落盘口径（手→股→落盘 手/千元）、复权因子、断点续抓、失败隔离与熔断、防覆盖护栏、dry_run、新旧接口名、
以及「模块顶层 import akshare」——这是框架能在缺包时给出中文提示的前提。
"""
import ast
import datetime as dt
import os
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

pytest.importorskip('akshare', reason='采集器顶层 import akshare；未装则整文件跳过（不影响其它测试）')

from finhack.collector.akshare import akshare_collector as ac
from finhack.collector.baseCollector import BaseCollector
from finhack.library import datasource_schema as ds

DAYS = ['2024-01-02', '2024-01-03', '2024-01-04']


class FakeAk:
    """与 akshare 三个接口同构的假客户端。

    vol_in_shares=False（默认）：成交量按「手」给、成交额=手×100×价（东财口径）；
    vol_in_shares=True：成交量按「股」给、成交额=股×价。两种口径的成交量数值列相同，差别只在成交额——
    正好用来验证采集器的「成交量单位自校验」。"""

    def __init__(self, codes=('600519', '000001'), days=DAYS, fail=(), empty=(), adj_ratio=2.0,
                 vol_in_shares=False, cal_fail=False, flaky=None):
        self.codes, self.days, self.fail, self.empty = list(codes), list(days), set(fail), set(empty)
        self.adj_ratio, self.vol_in_shares, self.cal_fail = adj_ratio, vol_in_shares, cal_fail
        self.flaky = dict(flaky or {})          # {(symbol, adjust): 前 N 次抛异常, 之后正常} —— 模拟间歇性断连
        self.hist_calls = []            # (symbol, adjust, start_date, end_date) —— 含重试的每一次
        self.n_list = self.n_cal = 0

    def stock_info_a_code_name(self):
        self.n_list += 1
        return pd.DataFrame({'code': self.codes, 'name': [f'票{c}' for c in self.codes]})

    def tool_trade_date_hist_sina(self):
        self.n_cal += 1
        if self.cal_fail:
            raise RuntimeError('sina down')
        return pd.DataFrame({'trade_date': [dt.date.fromisoformat(d) for d in self.days]})

    def stock_zh_a_hist(self, symbol, period='daily', start_date='', end_date='', adjust=''):
        self.hist_calls.append((symbol, adjust, start_date, end_date))
        left = self.flaky.get((symbol, adjust), 0)
        if left > 0:
            self.flaky[(symbol, adjust)] = left - 1
            raise ConnectionError('Remote end closed connection without response')
        if symbol in self.fail:
            raise RuntimeError('boom')
        if symbol in self.empty:
            return pd.DataFrame()
        j = self.codes.index(symbol)
        s, e = str(start_date), str(end_date)                      # 与真实接口一致：按起止日期过滤
        rows = []
        for i, d in enumerate(self.days):
            if not (s <= d.replace('-', '') <= e):
                continue
            c = 10.0 + j + i
            lots = 1000.0 * (i + 1)
            vol = lots                                               # 「手」与「股」两种口径的成交量数值相同
            amount = lots * c if self.vol_in_shares else lots * 100 * c   # 差别在成交额：股×价 vs 手×100×价
            price = c * (self.adj_ratio if adjust == 'hfq' else 1.0)
            rows.append((d, round(price * 1.01, 2), round(price, 2), round(price * 1.02, 2),
                         round(price * 0.99, 2), vol, amount))
        return pd.DataFrame(rows, columns=['日期', '开盘', '收盘', '最高', '最低', '成交量', '成交额'])


def _run(root, client, **kw):
    built = []
    opts = {'start_date': '20240101', 'end_date': '20240131', 'request_interval': 0,   # 可被 kw 覆盖
            'retry_waits': '0'}                                                        # 默认不重试：失败类用例不真睡
    opts.update(kw)
    c = ac.AkshareCollector(project_path=str(root), client=client, args=SimpleNamespace(**opts))
    c.build_cache = lambda *a, **k: built.append(sorted(c._touched)) or []
    ok = c.run()
    return c, ok, built


def _kpath(root, code, year=2024):
    return os.path.join(str(root), 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', str(year), f'{code}.csv')


def _read(path):
    return pd.read_csv(path, header=None, names=ds.KLINE_COLUMNS, dtype={'code': str, 'time': str})


def _adj_path(root):
    return os.path.join(str(root), 'data', 'market', 'reference', 'cn_stock', 'cn_stock_adj.csv')


# ---------------------------------------------------------------------------
# 纯函数
# ---------------------------------------------------------------------------
@pytest.mark.parametrize('v, exp', [('2024-01-02', '20240102'), ('20240102', '20240102'), (20240102, '20240102'),
                                    (dt.date(2024, 1, 2), '20240102'), ('', '20100101'), (None, '20100101'),
                                    ('bad', '20100101')])
def test_to_d8(v, exp):
    assert ac._to_d8(v, '20100101') == exp


@pytest.mark.parametrize('code, exch, board', [
    ('600519.SH', 'SSE', '主板'), ('688981.SH', 'SSE', '科创板'), ('000001.SZ', 'SZSE', '主板'),
    ('300750.SZ', 'SZSE', '创业板'), ('920319.BJ', 'BSE', '北交所'), ('430047.BJ', 'BSE', '北交所'),
    ('830799.BJ', 'BSE', '北交所')])
def test_exchange_and_board(code, exch, board):
    assert ac._exchange_of(code) == exch
    assert ac._board_of(code) == board


def test_suffix_assignment():
    s = ac._suffix_of(pd.Series(['600519', '688981', '000001', '300750', '920319', '430047', '830799']))
    assert s.tolist() == ['.SH', '.SH', '.SZ', '.SZ', '.BJ', '.BJ', '.BJ']


def test_guess_shares_per_unit_distinguishes_lots_from_shares():
    def df(vol, amount):
        return pd.DataFrame({'volume': vol, 'amount': amount, 'close': [10.0] * len(vol)})
    lots = 1000.0
    # 手口径：成交额 = 手数 × 100 × 价 → amount/(volume×close) ≈ 100
    assert ac._guess_shares_per_unit(df([lots, 2 * lots, 3 * lots], [lots * 100 * 10, 2 * lots * 100 * 10, 3 * lots * 100 * 10])) == 100.0
    # 股口径：成交额 = 股数 × 价 → 比值 ≈ 1
    assert ac._guess_shares_per_unit(df([lots, 2 * lots, 3 * lots], [lots * 10, 2 * lots * 10, 3 * lots * 10])) == 1.0
    assert ac._guess_shares_per_unit(df([lots] * 3, [7.0] * 3)) is None          # 口径不明：不能装懂
    assert ac._guess_shares_per_unit(df([lots], [lots * 10])) is None             # 样本太少：不下结论
    assert ac._guess_shares_per_unit(df([0, lots, 2 * lots], [0, 1, 1])) is None  # 零成交行不参与


# ---------------------------------------------------------------------------
# 端到端（mock）
# ---------------------------------------------------------------------------
class TestRun:
    def test_writes_list_calendar_kline_adj_with_downstream_units(self, tmp_path):
        c, ok, built = _run(tmp_path, FakeAk(days=DAYS))
        assert ok, [r.errors for r in c.results if not r.ok]

        lst = pd.read_csv(c.list_path('cn_stock'), dtype={'code': str})
        assert lst['code'].tolist() == ['600519.SH', '000001.SZ']
        assert lst['exchange'].tolist() == ['SSE', 'SZSE'] and lst['market'].tolist() == ['主板', '主板']
        assert lst['region'].unique().tolist() == ['cn'] and lst['type'].unique().tolist() == ['stock']
        assert lst['list_date'].isna().all()                                  # 列表接口不提供上市日期

        cal = pd.read_csv(c.calendar_path('cn_stock'))
        assert cal['cal_date'].tolist() == [20240104, 20240103, 20240102] and (cal['is_open'] == 1).all()

        k = _read(_kpath(tmp_path, '600519.SH'))
        assert len(k) == 3 and k['time'].iloc[0] == '2024-01-02 09:30:00+08:00'
        assert k['volume'].tolist() == [1000.0, 2000.0, 3000.0]              # 东财给手 → canonical 股 → 落盘回到 手
        assert k['amount'].iloc[0] == pytest.approx(1000 * 100 * 10.0 / 1000.0)   # 元 → 千元
        assert os.path.exists(_kpath(tmp_path, '000001.SZ'))

        adj = pd.read_csv(c.adj_path('cn_stock'))
        assert (adj['adj_factor'] == 2.0).all() and adj['date'].dtype.kind == 'i'

        assert built and built[0]                                            # 收尾重建 parquet（此处为注入的桩）
        assert c.stats['done'] == 2 and c.stats['adj_rows'] == 6

    def test_data_spanning_year_boundary_is_split_into_year_dirs(self, tmp_path):
        days = ['2023-12-28', '2023-12-29', '2024-01-02']
        ak = FakeAk(days=days)
        c, ok, built = _run(tmp_path, ak)
        assert ok, [r.errors for r in c.results if not r.ok]
        assert all(h[2] == '20240101' for h in ak.hist_calls if h[1] == '')   # 首次只请求 2024；跨年分目录由基类负责
        # 把起点提前到 2023 并显式回补，才拿得到 12 月的两天
        c2 = ac.AkshareCollector(project_path=str(tmp_path), client=ak,
                                 args=SimpleNamespace(start_date='20231201', end_date='20240131',
                                                      request_interval=0, backfill=True))
        c2.run()
        assert os.path.exists(_kpath(tmp_path, '600519.SH', 2023)) and os.path.exists(_kpath(tmp_path, '600519.SH', 2024))
        dates = pd.concat([_read(_kpath(tmp_path, '600519.SH', y))['time'].str.slice(0, 10) for y in (2023, 2024)])
        assert sorted(dates) == days and not dates.duplicated().any()

    def test_request_count_and_order(self, tmp_path):
        ak = FakeAk()
        _run(tmp_path, ak)
        assert ak.n_list == 1 and ak.n_cal == 1
        raw = [c for c in ak.hist_calls if c[1] == '']
        hfq = [c for c in ak.hist_calls if c[1] == 'hfq']
        assert len(raw) == len(hfq) == 2                                     # 每票 raw + hfq 各一次
        assert {c[0] for c in raw} == {'600519', '000001'}
        assert all(c[2] == '20240101' and c[3] == '20240131' for c in raw)

    def test_volume_already_in_shares_is_not_multiplied_again(self, tmp_path):
        _run(tmp_path, FakeAk(vol_in_shares=True))
        k = _read(_kpath(tmp_path, '600519.SH'))
        assert k['volume'].tolist() == [10.0, 20.0, 30.0]                    # 1000 股 → 10 手
        assert k['amount'].iloc[0] == pytest.approx(1000.0 * 10.0 / 1000.0)

    def test_single_day_sample_does_not_cry_wolf(self, tmp_path, caplog):
        """只抓到 1 天时无法自校验——沿用惯例即可，不该告警说「口径不明」。"""
        import logging
        with caplog.at_level(logging.WARNING, logger='finhack.collector.akshare'):
            _run(tmp_path, FakeAk(days=['2024-01-02']))
        assert not any('无法自校验' in r.message for r in caplog.records)
        assert _read(_kpath(tmp_path, '600519.SH'))['volume'].tolist() == [1000.0]   # 仍按「手」正确落盘

    def test_transient_failures_are_retried_then_count_as_done(self, tmp_path):
        """2026-12-10 实测：同一分钟 7 次请求里 6 次是出口链路断连，隔几秒重试即恢复——不能当失败丢掉。"""
        ak = FakeAk(flaky={('600519', ''): 2, ('600519', 'hfq'): 1})
        c, ok, _ = _run(tmp_path, ak, retry_waits='0,0')
        assert ok and c.stats['done'] == 2 and c.stats['failed'] == 0
        raw = [h for h in ak.hist_calls if h[:2] == ('600519', '')]
        hfq = [h for h in ak.hist_calls if h[:2] == ('600519', 'hfq')]
        assert len(raw) == 3 and len(hfq) == 2                  # 2 次失败 + 1 次成功；hfq 1 失败 + 1 成功
        assert len(_read(_kpath(tmp_path, '600519.SH'))) == 3     # 重试拿到的数据完整落盘，不重复

    def test_exhausted_retries_fail_the_symbol_and_feed_the_fuse(self, tmp_path):
        ak = FakeAk(codes=('600519', '000001', '300001'),
                    flaky={('000001', ''): 99, ('300001', ''): 99})   # 一直断连
        c, ok, _ = _run(tmp_path, ak, retry_waits='0,0', max_consecutive_failures=2)
        assert ok and c.stats['done'] == 1 and c.stats['failed'] == 2
        assert len([h for h in ak.hist_calls if h[:2] == ('000001', '')]) == 3      # 1 + 2 次重试后才放弃

    def test_retry_can_be_disabled(self, tmp_path):
        ak = FakeAk(flaky={('600519', ''): 1})
        c, ok, _ = _run(tmp_path, ak, retry_waits='')
        assert ok and c.stats['failed'] == 1
        assert len([h for h in ak.hist_calls if h[:2] == ('600519', '')]) == 1      # 不重试

    def test_list_names_are_kept_verbatim(self, tmp_path):
        """全角与空格原样保留——tushare 存量列表同样写作「张 裕Ａ」，不要制造口径差异。"""
        ak = FakeAk(codes=('000869',))
        ak.stock_info_a_code_name = lambda: pd.DataFrame({'code': ['000869'], 'name': ['张 裕Ａ']})
        c, ok, _ = _run(tmp_path, ak, with_adj=False)
        assert ok and pd.read_csv(c.list_path('cn_stock'), dtype=str)['name'].tolist() == ['张 裕Ａ']

    def test_unit_probe_is_not_cached_when_sample_too_small(self, tmp_path):
        """首票样本不足时不固化结论——留给后面样本充足的票来判（否则整批都退化了）。"""
        c = ac.AkshareCollector(project_path=str(tmp_path), client=FakeAk(),
                                args=SimpleNamespace(request_interval=0))
        one = pd.DataFrame({'日期': ['2024-01-02'], '成交量': [1000], '成交额': [1000 * 100 * 10], '收盘': [10]})
        assert c._resolve_shares_per_unit(one, '600519.SH') == 100.0 and c._shares_per_unit is None
        shares = pd.DataFrame({'日期': DAYS, '成交量': [1000, 2000, 3000],
                               '成交额': [1000 * 10, 2000 * 10, 3000 * 10], '收盘': [10, 10, 10]})
        assert c._resolve_shares_per_unit(shares, '000001.SZ') == 1.0 and c._shares_per_unit == 1.0   # 股口径被采纳并缓存

    def test_ambiguous_unit_with_enough_samples_warns_and_does_not_cache(self, tmp_path, caplog):
        import logging
        c = ac.AkshareCollector(project_path=str(tmp_path), client=FakeAk(),
                                args=SimpleNamespace(request_interval=0))
        odd = pd.DataFrame({'日期': DAYS, '成交量': [1000, 2000, 3000], '成交额': [7, 7, 7], '收盘': [10, 10, 10]})
        with caplog.at_level(logging.WARNING, logger='finhack.collector.akshare'):
            assert c._resolve_shares_per_unit(odd, '600519.SH') == 100.0
        assert any('无法自校验' in r.message for r in caplog.records) and c._shares_per_unit is None

    def test_without_adj_halves_requests_and_writes_no_adj_file(self, tmp_path):
        ak = FakeAk()
        _run(tmp_path, ak, with_adj=False)
        assert len([c for c in ak.hist_calls if c[1] == '']) == 2      # 每票只剩一次不复权请求
        assert not [c for c in ak.hist_calls if c[1] == 'hfq']
        assert not os.path.exists(_adj_path(tmp_path))

    def test_limit_truncates_universe(self, tmp_path):
        ak = FakeAk()
        c, ok, _ = _run(tmp_path, ak, limit=1)
        assert ok and c.stats['done'] == 1
        assert {h[0] for h in ak.hist_calls} == {'600519'}

    def test_empty_response_writes_nothing_and_is_not_a_failure(self, tmp_path, caplog):
        ak = FakeAk(codes=('600519', '301999'), empty=('301999',))
        c, ok, _ = _run(tmp_path, ak)
        assert ok and c.stats['empty'] == 1 and c.stats['done'] == 1
        assert not os.path.exists(_kpath(tmp_path, '301999.SZ'))

    def test_one_failure_does_not_stop_the_rest(self, tmp_path):
        ak = FakeAk(codes=('600519', '000001', '300001'), fail=('000001',))
        c, ok, _ = _run(tmp_path, ak)
        assert ok and c.stats['failed'] == 1 and c.stats['done'] == 2
        assert os.path.exists(_kpath(tmp_path, '600519.SH')) and os.path.exists(_kpath(tmp_path, '300001.SZ'))

    def test_consecutive_failures_abort_but_keep_progress(self, tmp_path):
        ak = FakeAk(codes=('600519', '000001', '300001', '688001'), fail=('000001', '300001', '688001'))
        c, ok, _ = _run(tmp_path, ak, max_consecutive_failures=3)
        assert ok                                                   # 失败票没写入 → 无校验错误
        assert c.stats['failed'] == 3 and c.stats['done'] == 1
        assert os.path.exists(_kpath(tmp_path, '600519.SH'))        # 熔断前已完成的保留

    def test_calendar_failure_is_non_fatal(self, tmp_path):
        c, ok, _ = _run(tmp_path, FakeAk(cal_fail=True))
        assert ok and c.stats['done'] == 2
        assert not os.path.exists(c.calendar_path('cn_stock'))

    def test_list_failure_stops_before_any_kline(self, tmp_path, capsys):
        """【B143】列表接口失败：原来 RuntimeError 一路冒到命令行（整条 traceback + 退出码 1）；
        现在说明原因与怎么办、aborted=True（退出码 3）、不请求任何行情、不写任何文件。"""
        ak = FakeAk()
        ak.stock_info_a_code_name = lambda: (_ for _ in ()).throw(ConnectionError('szse TLS EOF'))
        c, ok, built = _run(tmp_path, ak)
        assert ok is False and c.aborted and '股票列表获取失败' in c.abort_reason and 'ConnectionError' in c.abort_reason
        assert ak.hist_calls == [] and ak.n_cal == 0 and built == []
        assert not os.path.exists(_kpath(tmp_path, '600519'))
        err = capsys.readouterr().err
        assert '一只都采不了' in err and 'Traceback' not in err and 'cn_stock_list.csv' in err
        from finhack.core.loader.collector_loader import CollectorLoader
        assert CollectorLoader.exit_code(ok, c) == 3


# ---------------------------------------------------------------------------
# 断点续抓
# ---------------------------------------------------------------------------
class TestResume:
    def test_closed_window_rerun_skips_everything(self, tmp_path):
        """end_date 不晚于本地已有数据的最大日 → 一票都不请求。"""
        _run(tmp_path, FakeAk())
        ak2 = FakeAk()
        c = ac.AkshareCollector(project_path=str(tmp_path), client=ak2,
                                args=SimpleNamespace(start_date='20240101', end_date='20240104', request_interval=0))
        c.run()
        assert c.stats['skipped'] == 2 and c.stats['done'] == 0 and ak2.hist_calls == []

    def test_daily_rerun_only_requests_the_increment(self, tmp_path):
        """end_date=今天 的日常重跑：只从本地最大日的次日请求增量段，拿不到新数据就不动文件。"""
        _run(tmp_path, FakeAk())
        before = _read(_kpath(tmp_path, '600519.SH'))
        ak2 = FakeAk()                                             # 接口没有更新的数据
        c, ok, _ = _run(tmp_path, ak2)
        raw = [h for h in ak2.hist_calls if h[1] == '']
        assert ok and {h[2] for h in raw} == {'20240105'} and all(h[3] == '20240131' for h in raw)
        pd.testing.assert_frame_equal(_read(_kpath(tmp_path, '600519.SH')), before)   # 无重复、无改动

    def test_extending_end_date_resumes_from_next_day(self, tmp_path):
        _run(tmp_path, FakeAk())
        ak2 = FakeAk(days=DAYS + ['2024-01-05'])
        c = ac.AkshareCollector(project_path=str(tmp_path), client=ak2,
                                args=SimpleNamespace(start_date='20240101', end_date='20240131', request_interval=0))
        c.run()
        raw = [h for h in ak2.hist_calls if h[1] == '']
        assert {h[2] for h in raw} == {'20240105'}                   # 从本地最大日 01-04 的次日开始
        k = _read(_kpath(tmp_path, '600519.SH'))
        assert k['time'].str.slice(0, 10).tolist() == DAYS + ['2024-01-05'] and not k['time'].duplicated().any()

    def test_overwrite_refetches_from_start(self, tmp_path):
        _run(tmp_path, FakeAk())
        ak2 = FakeAk()
        _run(tmp_path, ak2, overwrite=True)
        assert {h[2] for h in ak2.hist_calls if h[1] == ''} == {'20240101'}
        assert len(_read(_kpath(tmp_path, '600519.SH'))) == 3        # 同日重写不产生重复行

    def test_resume_spans_year_directories(self, tmp_path):
        _run(tmp_path, FakeAk(days=['2023-12-29', '2024-01-02']))
        ak2 = FakeAk(days=['2023-12-29', '2024-01-02', '2024-01-03'])
        c = ac.AkshareCollector(project_path=str(tmp_path), client=ak2,
                                args=SimpleNamespace(start_date='20240101', end_date='20240131', request_interval=0))
        c.run()
        assert {h[2] for h in ak2.hist_calls if h[1] == ''} == {'20240103'}

    def test_earlier_start_does_not_silently_backfill_but_tells_you(self, tmp_path, caplog):
        """把 start_date 调早不会自动回补（否则每次日常重跑都为节假日空档白发请求），但必须明说。"""
        import logging
        _run(tmp_path, FakeAk())                                         # 本地 01-02 ~ 01-04
        ak2 = FakeAk(days=['2023-06-01'] + DAYS)
        with caplog.at_level(logging.WARNING, logger='finhack.collector.akshare'):
            c, ok, _ = _run(tmp_path, ak2, start_date='20230601')           # start 调早了半年，但没说 backfill
        assert ok
        assert {h[2] for h in ak2.hist_calls if h[1] == ''} == {'20240105'}          # 只请求尾部增量
        assert not os.path.exists(_kpath(tmp_path, '600519.SH', 2023))                 # 头部没补
        hints = [r for r in caplog.records if 'backfill=true' in r.message]
        assert len(hints) == 1                                                        # 提醒且只提醒一次

    def test_backfill_fetches_head_gap_too(self, tmp_path):
        _run(tmp_path, FakeAk())                                         # 本地 01-02 ~ 01-04
        ak2 = FakeAk(days=['2023-06-01', '2023-06-02'] + DAYS + ['2024-01-05'])
        c, ok, _ = _run(tmp_path, ak2, start_date='20230601', end_date='20240131', backfill=True)
        assert ok and c.stats['done'] == 2
        raw = {(h[2], h[3]) for h in ak2.hist_calls if h[1] == ''}
        assert raw == {('20230601', '20240101'), ('20240105', '20240131')}            # 头部 + 尾部两段
        k = pd.concat([_read(_kpath(tmp_path, '600519.SH', y))['time'].str.slice(0, 10) for y in (2023, 2024)])
        assert sorted(k) == ['2023-06-01', '2023-06-02'] + DAYS + ['2024-01-05'] and not k.duplicated().any()

    def test_small_head_gap_is_neither_fetched_nor_mentioned(self, tmp_path, caplog):
        """start_date 与本地最早日只差几天（元旦/周末）：不请求、也不打扰。"""
        import logging
        with caplog.at_level(logging.WARNING, logger='finhack.collector.akshare'):
            _run(tmp_path, FakeAk())                                     # start=0101，本地最早 0102
            ak2 = FakeAk()
            _run(tmp_path, ak2)
        assert not any('backfill' in r.message for r in caplog.records)
        assert {h[2] for h in ak2.hist_calls if h[1] == ''} == {'20240105'}


# ---------------------------------------------------------------------------
# 护栏 / dry_run
# ---------------------------------------------------------------------------
class TestGuard:
    def _seed_list(self, root, n=1000):
        p = Path(root) / 'data' / 'market' / 'reference' / 'cn_stock' / 'cn_stock_list.csv'
        p.parent.mkdir(parents=True)
        pd.DataFrame({'code': [f'{600000 + i}.SH' for i in range(n)], 'name': 'x'}).to_csv(p, index=False)
        return p

    def _seed_quotes(self, root, n=1000, year=2023):
        """造 n 只标的的存量日线（codebased 每标的一个文件）。"""
        d = Path(root) / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / str(year)
        d.mkdir(parents=True)
        for i in range(n):
            (d / f'{600000 + i}.SH.csv').write_text('code,time,open,high,low,close,volume\n', encoding='utf-8')
        return d

    def test_refuses_to_overwrite_established_dataset(self, tmp_path):
        """列表 ≥1000 且有行情存量（≥1000 个文件）：拦。"""
        self._seed_list(tmp_path)
        self._seed_quotes(tmp_path)
        ak = FakeAk()
        with pytest.raises(SystemExit) as ei:
            _run(tmp_path, ak)
        assert 'overwrite=true' in str(ei.value) and '1000 个行情文件' in str(ei.value) and ak.hist_calls == []

    def test_timebased_day_files_count_as_existing_quotes(self, tmp_path):
        """tushare 存量走 timebased：日文件（每个 = 全市场一天）也算行情存量；.meta 不算。"""
        self._seed_list(tmp_path)
        d = Path(tmp_path) / 'data' / 'market' / 'kline' / 'timebased' / 'cn_stock' / '1d' / '2024' / '01' / '02'
        d.mkdir(parents=True)
        for i in range(1000):
            (d / f'cn_stock_kline_src{i}.csv').write_text('x\n', encoding='utf-8')
        (d / 'cn_stock_kline_merged.meta').write_text('sources=demo\n', encoding='utf-8')
        with pytest.raises(SystemExit) as ei:
            _run(tmp_path, FakeAk())
        assert '1000 个行情文件' in str(ei.value)

    def test_list_without_quotes_is_not_blocked(self, tmp_path, caplog):
        """【B94】上次采集中断在写完列表之后：列表 1000 只、日线 0 个 → 放行并提示，而不是永远拦着。"""
        self._seed_list(tmp_path)
        with caplog.at_level('WARNING', logger='finhack.collector'):
            _, ok, _ = _run(tmp_path, FakeAk())
        assert ok
        assert any('行情文件只有 0 个' in r.message for r in caplog.records), [r.message for r in caplog.records]

    def test_big_list_with_only_a_few_quotes_is_not_blocked(self, tmp_path, caplog):
        """列表 1000 只、行情零星几只（limit=5 的试跑留下的）→ 放行并提示。"""
        self._seed_list(tmp_path)
        self._seed_quotes(tmp_path, n=5)
        with caplog.at_level('WARNING', logger='finhack.collector'):
            _, ok, _ = _run(tmp_path, FakeAk())
        assert ok
        assert any('行情文件只有 5 个' in r.message for r in caplog.records)


    def test_overwrite_flag_lets_through(self, tmp_path):
        self._seed_list(tmp_path)
        _, ok, _ = _run(tmp_path, FakeAk(), overwrite=True)
        assert ok

    def test_small_list_does_not_trigger(self, tmp_path):
        self._seed_list(tmp_path, n=5)                               # 自己上一次试跑留下的
        _, ok, _ = _run(tmp_path, FakeAk())
        assert ok

    def test_dry_run_is_never_blocked_and_writes_nothing(self, tmp_path):
        self._seed_list(tmp_path)
        before = {str(p) for p in Path(tmp_path).rglob('*')}
        ak = FakeAk()
        c = ac.AkshareCollector(project_path=str(tmp_path), client=ak,
                                args=SimpleNamespace(start_date='20240101', end_date='20240131',
                                                     request_interval=0, dry_run=True))
        c.build_cache = lambda *a, **k: pytest.fail('dry_run 不应重建缓存')
        assert c.run()
        assert c.dry_run and c.stats['done'] == 2
        assert not [h for h in ak.hist_calls if h[1] == 'hfq']      # dry_run 不取复权
        assert {str(p) for p in Path(tmp_path).rglob('*')} == before

    def test_seeded_list_is_merged_not_replaced_by_fake(self, tmp_path):
        """护栏之外的事实：write_list 是整文件覆盖——所以护栏默认拦住是对的。"""
        p = self._seed_list(tmp_path, n=5)
        _run(tmp_path, FakeAk(), overwrite=True)
        assert pd.read_csv(p, dtype=str)['code'].tolist() == ['600519.SH', '000001.SZ']


# ---------------------------------------------------------------------------
# 与框架加载约定的契约
# ---------------------------------------------------------------------------
class TestFrameworkContract:
    def test_class_is_discoverable_by_naming_convention(self):
        # BaseLoader: 模块 finhack.{module}.{vendor}.{vendor}_{module}，类 {Vendor}{Module}
        import importlib
        mod = importlib.import_module('finhack.collector.akshare.akshare_collector')
        assert isinstance(getattr(mod, 'AkshareCollector'), type)
        assert issubclass(mod.AkshareCollector, BaseCollector)

    def test_default_source_name_is_vendor(self, tmp_path):
        assert ac.AkshareCollector(project_path=str(tmp_path)).source == 'akshare'

    def test_template_args_conf_feeds_the_collector_through_real_core(self, monkeypatch, tmp_path):
        """新建项目「不建任何文件即可运行」的前提：模板 args.conf 的 [collector-akshare] 段能经真实的
        Core.append_args 注入 args，且其字符串值都被采集器正确解析；命令行 key=value 仍可覆盖。"""
        import sys
        from finhack.core.core import Core
        tmpl_cfg = Path(ac.__file__).resolve().parents[2] / 'widgets' / 'templates' / 'empty_project' / 'data' / 'config'
        assert (tmpl_cfg / 'args.conf').exists()
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(tmpl_cfg))
        monkeypatch.setitem(sys.modules, 'runtime.global_var', SimpleNamespace())   # append_args 会回填 gv.args
        monkeypatch.setattr(sys, 'argv', ['finhack', 'collector', 'run', 'vendor=akshare', 'limit=7'])
        core = Core.__new__(Core)
        core.project_path, core.usage = str(tmp_path), ''
        core.generate_args()
        core.append_args()
        a = core.args
        assert a.vendor == 'akshare'
        # 【2026-12-10】append_args 布尔字面量转换：conf 的 with_adj=true 现在直接落为
        # bool True（旧为字符串 'true'，靠 _as_bool 兜底）；语义等价，形态更正确。
        assert (a.start_date, a.with_adj, a.request_interval, a.end_date, a.limit) == ('20100101', True, '0.3', '', '7')
        c = ac.AkshareCollector(args=a)                            # 原样喂给采集器
        assert (c.limit, c.with_adj, c.start_date, c.retry_waits) == (7, True, '20100101', ac.DEFAULT_RETRY_WAITS)
        assert c.end_date == dt.date.today().strftime('%Y%m%d') and c.request_interval == 0.3

    def test_akshare_is_imported_at_module_top(self):
        """框架「缺依赖时点名缺的包」只在模块顶层 import 时触发——收进函数里就退化成运行期裸 ImportError。"""
        src = Path(ac.__file__).read_text(encoding='utf-8')
        tree = ast.parse(src)
        tops = {n.names[0].name.split('.')[0] for n in tree.body if isinstance(n, ast.Import)}
        tops |= {n.module.split('.')[0] for n in tree.body if isinstance(n, ast.ImportFrom)}
        assert 'akshare' in tops

    def test_defaults_without_args(self, tmp_path):
        c = ac.AkshareCollector(project_path=str(tmp_path))
        assert c.start_date == ac.DEFAULT_START and c.limit == 0 and c.with_adj and not c.overwrite
        assert c.retry_waits == ac.DEFAULT_RETRY_WAITS == (2, 5, 10)
        assert c.end_date == dt.date.today().strftime('%Y%m%d')

    @pytest.mark.parametrize('v, exp', [(None, (2, 5, 10)), ('', ()), ('0', ()), (0, ()), ('1,3', (1.0, 3.0)),
                                        ('2，5', (2.0, 5.0)), ([4], (4.0,)), ('-1,7', (7.0,)),
                                        ('0,0', (0.0, 0.0))])      # '0,0' = 两次零等待重试，不等于 '0'（不重试）
    def test_retry_waits_parsing(self, v, exp):
        assert ac._parse_waits(v, ac.DEFAULT_RETRY_WAITS) == exp


# ---------------------------------------------------------------------------
# 接口的新旧名字（akshare 1.20.45 / 1.20.46 改名）
# ---------------------------------------------------------------------------
class FakeAkNewNames(FakeAk):
    """akshare ≥1.20.46 的接口面：只有新名，取旧名直接抛 AttributeError（与真实模块的 __getattr__ 行为一致）。"""

    _RENAMED = {'stock_zh_a_hist': 'stock_zh_a_hist_em',
                'tool_trade_date_hist_sina': 'calendar_trade_date_hist_sina'}

    def __getattr__(self, name):
        if name in self._RENAMED:
            raise AttributeError(f'{name} 已更名，请改用 ak.{self._RENAMED[name]}')
        raise AttributeError(name)

    def calendar_trade_date_hist_sina(self):
        return FakeAk.tool_trade_date_hist_sina(self)       # 列不变：trade_date（date 对象）

    def stock_zh_a_hist_em(self, symbol, period='daily', start_date='', end_date='', adjust=''):
        df = FakeAk.stock_zh_a_hist(self, symbol, period, start_date, end_date, adjust)
        if len(df):                                   # 新接口多一列「股票代码」，位置在第 2 列
            df.insert(1, '股票代码', symbol)
        return df


class FakeAkNoNames:
    """既没有新名也没有旧名的客户端（上游再改一次名的情形）。"""


class TestApiNames:
    def test_new_akshare_names_work_when_old_names_are_gone(self, tmp_path):
        """按 README 新装的环境（akshare ≥1.20.46）：行情、复权因子、日历都要照常落盘。"""
        c, ok, built = _run(tmp_path, FakeAkNewNames(days=DAYS))
        assert ok, [r.errors for r in c.results if not r.ok]
        assert c.stats['done'] == 2 and c.stats['failed'] == 0 and c.stats['adj_rows'] == 6
        k = _read(_kpath(tmp_path, '600519.SH'))
        assert len(k) == 3 and k['time'].iloc[0] == '2024-01-02 09:30:00+08:00'
        assert k['volume'].tolist() == [1000.0, 2000.0, 3000.0]
        assert os.path.exists(_kpath(tmp_path, '000001.SZ'))
        cal = pd.read_csv(c.calendar_path('cn_stock'))
        assert cal['cal_date'].tolist() == [20240104, 20240103, 20240102]
        adj = pd.read_csv(c.adj_path('cn_stock'))
        assert (adj['adj_factor'] == 2.0).all()
        assert c._api_names == {'stock_zh_a_hist_em': 'stock_zh_a_hist_em',
                                'calendar_trade_date_hist_sina': 'calendar_trade_date_hist_sina'}

    def test_old_akshare_names_still_work(self, tmp_path):
        """旧版 akshare（只有旧名）照常可用，不会被这次适配弄坏。"""
        c, ok, _ = _run(tmp_path, FakeAk(days=DAYS))
        assert ok and c.stats['done'] == 2 and c.stats['adj_rows'] == 6
        assert c._api_names == {'stock_zh_a_hist_em': 'stock_zh_a_hist',
                                'calendar_trade_date_hist_sina': 'tool_trade_date_hist_sina'}

    def test_prefers_the_new_name_when_both_exist(self, tmp_path):
        """两个名字都在（过渡期的 akshare）：走新名。"""
        both = FakeAkNewNames(days=DAYS)
        both.stock_zh_a_hist = lambda **kw: pytest.fail('新旧名并存时不应再调旧名')
        both.tool_trade_date_hist_sina = lambda: pytest.fail('新旧名并存时不应再调旧名')
        c, ok, _ = _run(tmp_path, both)
        assert ok and c.stats['done'] == 2
        assert set(c._api_names.values()) == {'stock_zh_a_hist_em', 'calendar_trade_date_hist_sina'}

    def test_both_names_missing_gives_an_actionable_error(self, tmp_path):
        c = ac.AkshareCollector(project_path=str(tmp_path), client=FakeAkNoNames())
        for names in (ac._API_HIST, ac._API_CAL):
            with pytest.raises(AttributeError, match='changelog'):
                c._api(names)

    def test_resolves_on_the_real_installed_akshare_module(self, tmp_path):
        """对着**当前真实安装的** akshare 模块核对接口面（只取函数、不发请求）：
        替身跟上游脱节就是 2026-12-13 那次「单测全绿、新装环境第一只股票就失败」的原因。"""
        real = ac.ak
        ver = getattr(real, '__version__', '?')
        c = ac.AkshareCollector(project_path=str(tmp_path))
        assert c._client is real
        hist = c._api(ac._API_HIST)
        cal = c._api(ac._API_CAL)
        assert callable(hist) and callable(cal), f'akshare {ver} 上解析出的接口不可调用'
        import inspect
        params = list(inspect.signature(hist).parameters)
        assert params[:5] == ['symbol', 'period', 'start_date', 'end_date', 'adjust'], params

    def test_new_names_end_to_end_on_the_real_module_face(self, tmp_path, monkeypatch):
        """在真实模块的接口面上走完「一只股票：日线 + 复权因子」（函数换成不发请求的桩，列名照抄真实接口）。"""
        real = ac.ak
        if getattr(real, 'stock_zh_a_hist_em', None) is None:
            pytest.skip('已安装的 akshare 还是旧名（<1.20.46）；旧名路径由 test_old_akshare_names_still_work 覆盖')
        calls = []

        def fake_hist(symbol, period='daily', start_date='', end_date='', adjust=''):
            calls.append((symbol, adjust, start_date, end_date))
            price = 12.0 * (2.0 if adjust == 'hfq' else 1.0)
            return pd.DataFrame([('2024-01-02', symbol, price * 1.01, price, price * 1.02, price * 0.99, 1000, 1000 * 100 * price)],
                                columns=['日期', '股票代码', '开盘', '收盘', '最高', '最低', '成交量', '成交额'])

        monkeypatch.setattr(real, 'stock_zh_a_hist_em', fake_hist)
        c = ac.AkshareCollector(project_path=str(tmp_path),
                                args=SimpleNamespace(start_date='20240101', end_date='20240131',
                                                     request_interval=0, retry_waits='0'))
        c.build_cache = lambda *a, **k: []
        assert c.collect_one('600036.SH') == 'done'
        k = _read(_kpath(tmp_path, '600036.SH'))
        assert len(k) == 1 and k['close'].iloc[0] == 12.0 and k['volume'].iloc[0] == 1000.0   # 成交量样本不足 3 行：按「手」
        assert calls == [('600036', '', '20240101', '20240131'), ('600036', 'hfq', '20240101', '20240131')]

    def test_source_no_longer_calls_the_old_names_directly(self):
        """防回归：采集器里不能再出现 self._client.<旧名>(...) 的直接调用，只能经 _api 解析。"""
        tree = ast.parse(Path(ac.__file__).read_text(encoding='utf-8'))
        old = {'stock_zh_a_hist', 'tool_trade_date_hist_sina'}
        direct = [n.func.attr for n in ast.walk(tree)
                  if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                  and n.func.attr in old and isinstance(n.func.value, ast.Attribute)
                  and n.func.value.attr == '_client']
        assert direct == []
