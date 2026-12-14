# -*- coding: utf-8 -*-
"""BaseCollector 单测——「数据源接入规范」基类的落盘行为。

四类写入的路径 / 列序 / 单位 / 时区刻法，以及三条纪律：
  幂等（重跑不产生重复行、与存量合并且新优先）、
  守门（校验不过不落盘；strict 抛异常）、
  失效旧缓存（写 csv 后删 parquet，build_cache 定向重建）。
全部合成数据，写入 tmp_path 构造的临时项目。
"""
import os
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from finhack.collector import baseCollector as bc
from finhack.collector.baseCollector import BaseCollector
from finhack.library import datasource_schema as ds


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
K = ds.KLINE_COLUMNS


def _bars(dates, codes=('000001.SZ',), base=10.0, vol=1000.0, time=None, amount_ratio=1.0):
    """canonical 口径（volume=股, amount=元）的合成 K 线。time=None 时用 dates 直接当 time 列。"""
    rows = []
    for j, code in enumerate(codes):
        for i, d in enumerate(dates):
            c = base + i + j * 100
            v = vol * (i + 1)
            rows.append(((time(d, i) if time else d), code, c, c + 0.5, c - 0.5, c, v, v * c * amount_ratio))
    return pd.DataFrame(rows, columns=K)


def _read(path):
    return pd.read_csv(path, header=None, names=K, dtype={'code': str, 'time': str})


def _code_path(root, market, freq, year, code):
    return os.path.join(root, 'data', 'market', 'kline', 'codebased', market, freq, str(year), f'{code}.csv')


@pytest.fixture
def root(tmp_path):
    return str(tmp_path)


def _mk(root, **kw):
    return BaseCollector(project_path=root, **kw)


# ---------------------------------------------------------------------------
# 1. 构造与路径
# ---------------------------------------------------------------------------
class TestInit:
    def test_explicit_project_path_wins(self, tmp_path):
        c = BaseCollector(args=SimpleNamespace(project_path='/nope'), project_path=str(tmp_path))
        assert c.project_path == str(tmp_path)
        assert c.reference_dir == os.path.join(str(tmp_path), 'data', 'market', 'reference')

    def test_project_path_from_args(self, tmp_path):
        c = BaseCollector(args=SimpleNamespace(project_path=str(tmp_path)))
        assert c.project_path == str(tmp_path)

    def test_falls_back_to_cwd_when_no_runtime(self, tmp_path, monkeypatch):
        import sys
        monkeypatch.chdir(tmp_path)
        # conftest 把 runtime.constant.BASE_DIR 打桩成 /tmp/dummy——机器上可能恰有此目录，指到确定不存在的路径
        monkeypatch.setattr(sys.modules['runtime.constant'], 'BASE_DIR', '/__no_such_project__', raising=False)
        c = BaseCollector()
        assert c.project_path == str(tmp_path)

    def test_prefers_runtime_base_dir_when_it_exists(self, tmp_path, monkeypatch):
        import sys
        proj = tmp_path / 'proj'; proj.mkdir()
        monkeypatch.setattr(sys.modules['runtime.constant'], 'BASE_DIR', str(proj), raising=False)
        assert BaseCollector().project_path == str(proj)

    def test_source_name_from_class_name(self, tmp_path):
        class AkshareCollector(BaseCollector):
            pass
        class BaoStockSource(BaseCollector):
            pass
        assert AkshareCollector(project_path=str(tmp_path)).source == 'akshare'
        assert BaoStockSource(project_path=str(tmp_path)).source == 'bao_stock'
        assert BaseCollector(project_path=str(tmp_path)).source == 'base'   # 基类自身不应被当作数据源

    def test_explicit_source_name(self, tmp_path):
        assert BaseCollector(project_path=str(tmp_path), source='sina').source == 'sina'

    def test_flags_from_args_with_string_bools(self, tmp_path):
        c = BaseCollector(project_path=str(tmp_path), args=SimpleNamespace(dry_run='true', strict=1, invalidate_parquet='0'))
        assert (c.dry_run, c.strict, c.invalidate_parquet) == (True, True, False)

    def test_dict_args_accepted(self, tmp_path):
        assert BaseCollector({'project_path': str(tmp_path), 'dry_run': '1'}).dry_run is True

    def test_run_is_abstract(self, tmp_path):
        with pytest.raises(NotImplementedError):
            _mk(str(tmp_path)).run()


# ---------------------------------------------------------------------------
# 2. write_list
# ---------------------------------------------------------------------------
class TestWriteList:
    def _good(self):
        return pd.DataFrame({'code': ['000001.SZ', '600519.SH'], 'name': ['平安银行', '贵州茅台'],
                             'list_date': ['19910403', '20010827']})

    def test_writes_standard_path_with_header_and_contract_columns(self, root):
        res = _mk(root).write_list('cn_stock', self._good())
        assert res.ok, res.errors
        df = pd.read_csv(_mk(root).list_path('cn_stock'), dtype={'code': str})
        assert list(df.columns) == ds.LIST_COLUMNS
        assert df['code'].tolist() == ['000001.SZ', '600519.SH']
        assert df['list_date'].tolist() == [19910403, 20010827]

    def test_missing_contract_columns_filled_with_none_and_extra_dropped(self, root):
        df = self._good().assign(unwanted='x')
        out = pd.read_csv(_mk(root).write_list('cn_stock', df) and _mk(root).list_path('cn_stock'))
        assert 'unwanted' not in out.columns and out['exchange'].isna().all()

    def test_dedups_codes_keeping_first(self, root):
        df = pd.concat([self._good(), self._good().assign(name=['X', 'Y'])], ignore_index=True)
        out = pd.read_csv(_mk(root).list_path('cn_stock')) if _mk(root).write_list('cn_stock', df).ok else None
        assert len(out) == 2 and out['name'].iloc[0] == '平安银行'

    @pytest.mark.parametrize('bad', ['1991-04-03', 1991.4, 'abc'])
    def test_bad_list_date_rejected_and_nothing_written(self, root, bad):
        df = self._good(); df.loc[0, 'list_date'] = bad
        res = _mk(root).write_list('cn_stock', df)
        assert not res.ok and not os.path.exists(_mk(root).list_path('cn_stock'))

    def test_strict_raises(self, root):
        df = self._good(); df.loc[0, 'code'] = ''
        with pytest.raises(ValueError):
            _mk(root, args=SimpleNamespace(strict=True)).write_list('cn_stock', df)

    def test_dry_run_writes_nothing(self, root):
        res = _mk(root, args=SimpleNamespace(dry_run=True)).write_list('cn_stock', self._good())
        assert res.ok and not os.path.exists(_mk(root).list_path('cn_stock'))

    def test_float_style_dates_from_reread_are_normalized(self, root):
        df = self._good().assign(list_date=['19910403.0', '20010827.0'])
        _mk(root).write_list('cn_stock', df)
        assert pd.read_csv(_mk(root).list_path('cn_stock'))['list_date'].tolist() == [19910403, 20010827]


# ---------------------------------------------------------------------------
# 3. write_adj
# ---------------------------------------------------------------------------
class TestWriteAdj:
    def _good(self, dates, factor=(17.5,)):
        return pd.DataFrame({'code': ['000001.SZ'] * len(dates), 'date': list(dates), 'adj_factor': factor * len(dates)})

    def test_writes_int_dates(self, root):
        assert _mk(root).write_adj('cn_stock', self._good(['20240102', '20240103'])).ok
        df = pd.read_csv(_mk(root).adj_path('cn_stock'))
        assert list(df.columns) == ds.ADJ_COLUMNS and df['date'].dtype.kind == 'i'

    def test_merge_new_wins_and_sorted(self, root):
        c = _mk(root)
        c.write_adj('cn_stock', pd.DataFrame({'code': ['000001.SZ'] * 2, 'date': ['20240103', '20240102'],
                                              'adj_factor': [1.0, 2.0]}))
        res = c.write_adj('cn_stock', pd.DataFrame({'code': ['000001.SZ'] * 2, 'date': ['20240102', '20240101'],
                                                    'adj_factor': [9.0, 8.0]}))
        df = pd.read_csv(c.adj_path('cn_stock'))
        assert res.ok and res.stats['new_rows'] == 2
        assert df['date'].tolist() == [20240101, 20240102, 20240103]
        assert df['adj_factor'].tolist() == [8.0, 9.0, 1.0]      # 20240102 取新值

    def test_overwrite_mode(self, root):
        c = _mk(root)
        c.write_adj('cn_stock', self._good(['20240102']))
        c.write_adj('cn_stock', self._good(['20240303']), mode='overwrite')
        assert pd.read_csv(c.adj_path('cn_stock'))['date'].tolist() == [20240303]

    def test_trade_date_name_rejected(self, root):
        res = _mk(root).write_adj('cn_stock', self._good(['20240102']).rename(columns={'date': 'trade_date'}))
        assert not res.ok and not os.path.exists(_mk(root).adj_path('cn_stock'))

    def test_dashed_dates_normalized(self, root):
        _mk(root).write_adj('cn_stock', self._good(['2024-01-02']))
        assert pd.read_csv(_mk(root).adj_path('cn_stock'))['date'].tolist() == [20240102]

    def test_nan_date_rejected(self, root):
        df = self._good(['20240102', '20240103']); df.loc[1, 'date'] = None
        res = _mk(root).write_adj('cn_stock', df)
        assert not res.ok and not os.path.exists(_mk(root).adj_path('cn_stock'))


# ---------------------------------------------------------------------------
# 4. write_calendar
# ---------------------------------------------------------------------------
class TestWriteCalendar:
    def _cal(self, days, exch='SSE', opens=None):
        opens = opens or [1] * len(days)
        return pd.DataFrame({'exchange': exch, 'cal_date': days, 'is_open': opens,
                             'pretrade_date': [int(str(d).replace('-', '')) - 1 for d in days]})

    def test_writes_desc_and_merges(self, root):
        c = _mk(root)
        c.write_calendar('cn_stock', self._cal(['20240103', '20240102']))
        c.write_calendar('cn_stock', self._cal(['20240105', '20240104'], opens=[1, 0]))
        df = pd.read_csv(c.calendar_path('cn_stock'))
        assert df['cal_date'].tolist() == [20240105, 20240104, 20240103, 20240102]
        assert df['is_open'].tolist() == [1, 0, 1, 1]

    def test_two_exchanges_sorted_by_exchange_then_desc(self, root):
        c = _mk(root)
        c.write_calendar('cn_stock', pd.concat([self._cal(['20240102'], 'SSE'), self._cal(['20240103', '20240102'], 'SZSE')]))
        df = pd.read_csv(c.calendar_path('cn_stock'))
        assert list(zip(df['exchange'], df['cal_date'])) == [('SSE', 20240102), ('SZSE', 20240103), ('SZSE', 20240102)]

    def test_bad_is_open_rejected(self, root):
        assert not _mk(root).write_calendar('cn_stock', self._cal(['20240102'], opens=[2])).ok

    def test_bool_is_open_accepted(self, root):
        df = self._cal(['20240102']).astype({'is_open': bool})
        assert _mk(root).write_calendar('cn_stock', df).ok

    def test_empty_pretrade_date_allowed(self, root):
        df = self._cal(['20240102']); df.loc[0, 'pretrade_date'] = None
        assert _mk(root).write_calendar('cn_stock', df).ok

    def test_dashed_dates_normalized(self, root):
        df = self._cal(['2024-01-03', '2024-01-02'])
        df['pretrade_date'] = ['2024-01-02', '']
        assert _mk(root).write_calendar('cn_stock', df).ok
        out = pd.read_csv(_mk(root).calendar_path('cn_stock'))
        assert out['cal_date'].tolist() == [20240103, 20240102] and out['pretrade_date'].tolist()[0] == 20240102

    def test_blank_is_open_rejected_not_coerced_to_zero(self, root):
        """规范化不能把非法/缺失的 is_open 静默变成 0（休市）——那是把错误数据洗成"正确"的样子。"""
        df = self._cal(['20240102', '20240103']); df.loc[1, 'is_open'] = None
        assert not _mk(root).write_calendar('cn_stock', df).ok


# ---------------------------------------------------------------------------
# 5. write_kline — 1d
# ---------------------------------------------------------------------------
class TestWriteKline1d:
    def test_canonical_converted_to_lot_and_kilo_yuan(self, root):
        # 10 万股、成交额 = 10 万 × 价格 → cn_stock 1d 文件应是 1000 手、千元
        df = _bars(['2024-01-02'], vol=100000.0)
        res = _mk(root).write_kline('cn_stock', '1d', df)
        assert res.ok, res.errors
        row = _read(_code_path(root, 'cn_stock', '1d', 2024, '000001.SZ')).iloc[0]
        assert row['volume'] == 1000.0
        assert row['amount'] == pytest.approx(100000.0 * 10.0 / 1000.0)

    def test_daily_time_is_restamped_to_market_convention(self, root):
        _mk(root).write_kline('hk_stock', '1d', _bars(['2024-03-04']))                 # 仅日期
        assert _read(_code_path(root, 'hk_stock', '1d', 2024, '000001.SZ')).iloc[0]['time'] == '2024-03-04 10:00:00+08:00'
        _mk(root).write_kline('cn_stock', '1d', _bars(['2024-03-04 15:00:00']))        # 带时刻也被重刻
        assert _read(_code_path(root, 'cn_stock', '1d', 2024, '000001.SZ')).iloc[0]['time'] == '2024-03-04 09:30:00+08:00'

    def test_us_daily_date_follows_market_local_calendar(self, root):
        # 美东本地午夜(naive) → 当地日期 01-15
        _mk(root).write_kline('us_stock', '1d', _bars(['2024-01-15 00:00:00']))
        assert _read(_code_path(root, 'us_stock', '1d', 2024, '000001.SZ')).iloc[0]['time'] == '2024-01-15 09:30:00-05:00'
        # UTC 05:00 = 美东 01-15 00:00 → 同样落 01-15
        _mk(root).write_kline('us_stock', '1d', _bars(['2024-01-15 05:00:00+00:00']))
        assert _read(_code_path(root, 'us_stock', '1d', 2024, '000001.SZ'))['time'].tolist() == ['2024-01-15 09:30:00-05:00']
        # 而 UTC 00:00 = 美东 01-14 19:00 → 属于 01-14 交易日（时刻换算不能错位一天）
        _mk(root).write_kline('us_stock', '1d', _bars(['2024-01-15 00:00:00+00:00']))
        assert sorted(_read(_code_path(root, 'us_stock', '1d', 2024, '000001.SZ'))['time'].tolist()) == [
            '2024-01-14 09:30:00-05:00', '2024-01-15 09:30:00-05:00']

    def test_headerless_eight_columns_and_year_split(self, root):
        df = _bars(['2023-12-29', '2024-01-02'])
        _mk(root).write_kline('cn_stock', '1d', df)
        for year in (2023, 2024):
            p = _code_path(root, 'cn_stock', '1d', year, '000001.SZ')
            with open(p) as f:
                assert len(f.readline().split(',')) == 8 and not f.readline().startswith('time')
            assert len(_read(p)) == 1

    def test_rerun_merges_new_wins_sorted_no_duplicates(self, root):
        c = _mk(root)
        c.write_kline('cn_stock', '1d', _bars(['2024-01-02', '2024-01-03', '2024-01-04']))
        # 重叠日 01-03 改价 + 新增 01-05；行序故意打乱
        again = _bars(['2024-01-05', '2024-01-03'], base=50.0)
        c.write_kline('cn_stock', '1d', again)
        out = _read(_code_path(root, 'cn_stock', '1d', 2024, '000001.SZ'))
        assert out['time'].str.slice(0, 10).tolist() == ['2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05']
        assert out['close'].tolist()[1] == 51.0 and out['close'].tolist()[3] == 50.0      # 01-03 取新值
        assert not out.duplicated(subset=['time']).any()

    def test_multiple_codes_go_to_their_own_files(self, root):
        _mk(root).write_kline('cn_stock', '1d', _bars(['2024-01-02'], codes=('000001.SZ', '600519.SH')))
        d = os.path.join(root, 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', '2024')
        assert sorted(os.listdir(d)) == ['000001.SZ.csv', '600519.SH.csv']

    def test_source_unit_lot_kilo_yuan_keeps_values(self, root):
        df = _bars(['2024-01-02'], vol=1000.0, amount_ratio=0.1)        # 文件口径数值：1000 手、千元
        src = ds.UnitSpec('手', '千元', 100.0, 1000.0, True)
        _mk(root).write_kline('cn_stock', '1d', df, source_unit=src)
        row = _read(_code_path(root, 'cn_stock', '1d', 2024, '000001.SZ')).iloc[0]
        assert row['volume'] == 1000.0 and row['amount'] == pytest.approx(1000.0)

    def test_invalidates_stale_parquet_and_records_touched(self, root):
        d = os.path.join(root, 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d')
        os.makedirs(d)
        for name in ('2024.parquet', '2024.parquet.recovery'):
            open(os.path.join(d, name), 'w').close()
        c = _mk(root)
        c.write_kline('cn_stock', '1d', _bars(['2024-01-02']))
        assert not os.path.exists(os.path.join(d, '2024.parquet'))
        assert not os.path.exists(os.path.join(d, '2024.parquet.recovery'))
        assert c._touched == {('cn_stock', '1d', '2024')}

    def test_invalidate_can_be_disabled(self, root):
        d = os.path.join(root, 'data', 'market', 'kline', 'codebased', 'hk_stock', '1d')
        os.makedirs(d)
        open(os.path.join(d, '2024.parquet'), 'w').close()
        _mk(root, args=SimpleNamespace(invalidate_parquet=False)).write_kline('hk_stock', '1d', _bars(['2024-01-02']))
        assert os.path.exists(os.path.join(d, '2024.parquet'))

    def test_1d_does_not_write_timebased_by_default(self, root):
        _mk(root).write_kline('cn_stock', '1d', _bars(['2024-01-02']))
        assert not os.path.exists(_mk(root).timebased_dir('cn_stock', '1d'))

    def test_wrong_unit_magnitude_is_reported_as_warning(self, root):
        # 把「手/千元」数值当 canonical(股/元) 喂进去 → 再除 100/1000 → 量级错 1e5 倍 → 必须告警
        df = _bars(['2024-01-02'] * 1, codes=tuple(f'{600000 + i}.SH' for i in range(30)), vol=1000.0, amount_ratio=0.1)
        res = _mk(root).write_kline('cn_stock', '1d', df)
        assert any('量级异常' in w for w in res.warnings), res.warnings


# ---------------------------------------------------------------------------
# 6. write_kline — 1m
# ---------------------------------------------------------------------------
class TestWriteKline1m:
    def _mins(self, stamps, code='000001.SZ', vol=1000.0):
        return _bars(stamps, codes=(code,), vol=vol, time=lambda d, i: d)

    def test_utc_input_localized_and_colon_offset(self, root):
        df = self._mins(['2024-01-02 01:31:00+00:00', '2024-01-02 01:32:00+00:00'])
        res = _mk(root).write_kline('cn_stock', '1m', df)
        assert res.ok, res.errors
        out = _read(_code_path(root, 'cn_stock', '1m', 2024, '000001.SZ'))
        assert out['time'].tolist() == ['2024-01-02 09:31:00+08:00', '2024-01-02 09:32:00+08:00']

    def test_naive_input_treated_as_market_local(self, root):
        _mk(root).write_kline('hk_stock', '1m', self._mins(['2024-01-02 10:31:00']))
        assert _read(_code_path(root, 'hk_stock', '1m', 2024, '000001.SZ')).iloc[0]['time'] == '2024-01-02 10:31:00+08:00'

    def test_end_label_shifted_back_one_minute(self, root):
        _mk(root).write_kline('cn_stock', '1m', self._mins(['2024-01-02 09:31:00']), bar_label='end')
        assert _read(_code_path(root, 'cn_stock', '1m', 2024, '000001.SZ')).iloc[0]['time'] == '2024-01-02 09:30:00+08:00'

    def test_us_dst_offset_follows_each_timestamp(self, root):
        _mk(root).write_kline('us_stock', '1m', self._mins(['2024-01-15 09:31:00', '2024-07-15 09:31:00']))
        out = _read(_code_path(root, 'us_stock', '1m', 2024, '000001.SZ'))['time'].tolist()
        assert out == ['2024-01-15 09:31:00-05:00', '2024-07-15 09:31:00-04:00']

    def test_shares_yuan_written_as_is(self, root):
        _mk(root).write_kline('cn_stock', '1m', self._mins(['2024-01-02 09:31:00'], vol=1234.0))
        row = _read(_code_path(root, 'cn_stock', '1m', 2024, '000001.SZ')).iloc[0]
        assert row['volume'] == 1234.0 and row['amount'] == pytest.approx(1234.0 * 10.0)

    def test_timebased_file_named_with_source_and_replaced_on_rerun(self, root):
        class AkshareCollector(BaseCollector):
            pass
        c = AkshareCollector(project_path=root)
        c.write_kline('cn_stock', '1m', self._mins(['2024-01-02 09:31:00', '2024-01-02 09:32:00']))
        tb = os.path.join(root, 'data', 'market', 'kline', 'timebased', 'cn_stock', '1m', '2024', '01', '02')
        assert sorted(os.listdir(tb)) == ['cn_stock_kline_akshare.csv', 'cn_stock_kline_merged.csv',
                                           'cn_stock_kline_merged.meta']      # 源文件按 {market}_kline_{source}.csv 命名
        c.write_kline('cn_stock', '1m', self._mins(['2024-01-02 09:33:00']))       # 同日重跑：整文件替换
        assert len(_read(os.path.join(tb, 'cn_stock_kline_akshare.csv'))) == 1
        merged_code = _read(_code_path(root, 'cn_stock', '1m', 2024, '000001.SZ'))   # codebased 仍是合并累计
        assert len(merged_code) == 3 and not merged_code.duplicated(subset=['time']).any()

    def test_single_source_also_writes_merged_and_meta_for_downstream(self, root):
        """DataInterface 的 timebased 策略只读 merged——没有 DataCenter 的用户也要能读到 1m。"""
        c = _mk(root)
        res = c.write_kline('cn_stock', '1m', self._mins(['2024-01-02 09:31:00', '2024-01-02 09:32:00']))
        tb = os.path.join(root, 'data', 'market', 'kline', 'timebased', 'cn_stock', '1m', '2024', '01', '02')
        assert sorted(os.listdir(tb)) == ['cn_stock_kline_base.csv', 'cn_stock_kline_merged.csv', 'cn_stock_kline_merged.meta']
        assert res.stats['merged_files'] == 1
        assert open(os.path.join(tb, 'cn_stock_kline_merged.meta')).read() == 'sources=base\ntag=single(base)\n'
        merged = _read(os.path.join(tb, 'cn_stock_kline_merged.csv'))
        assert len(merged) == 2 and merged['volume'].iloc[0] == 1000.0
        # merged 比"源文件"新：DataCenter 的 merge_kline 按 mtime 判定无需重生成
        assert os.path.getmtime(os.path.join(tb, 'cn_stock_kline_merged.csv')) >= \
            os.path.getmtime(os.path.join(tb, 'cn_stock_kline_base.csv'))

    def test_leaves_merged_alone_when_another_source_exists(self, root):
        """DataCenter 多源场景：目录里已有别的源时不能覆盖 merged（会丢掉另一源），交给 merge_kline。"""
        tb = os.path.join(root, 'data', 'market', 'kline', 'timebased', 'cn_stock', '1m', '2024', '01', '02')
        os.makedirs(tb)
        open(os.path.join(tb, 'cn_stock_kline_juejin.csv'), 'w').close()
        open(os.path.join(tb, 'cn_stock_kline_merged.csv'), 'w').write('keep')
        res = _mk(root).write_kline('cn_stock', '1m', self._mins(['2024-01-02 09:31:00']))
        assert res.stats['merged_files'] == 0
        assert open(os.path.join(tb, 'cn_stock_kline_merged.csv')).read() == 'keep'

    def test_timebased_can_be_skipped(self, root):
        _mk(root).write_kline('cn_stock', '1m', self._mins(['2024-01-02 09:31:00']), write_timebased=False)
        assert not os.path.exists(_mk(root).timebased_dir('cn_stock', '1m'))

    def test_rejects_other_freqs_and_labels(self, root):
        with pytest.raises(ValueError):
            _mk(root).write_kline('cn_stock', '5m', self._mins(['2024-01-02 09:31:00']))
        with pytest.raises(ValueError):
            _mk(root).write_kline('cn_stock', '1m', self._mins(['2024-01-02 09:31:00']), bar_label='middle')


# ---------------------------------------------------------------------------
# 7. 守门：校验不过不落盘
# ---------------------------------------------------------------------------
class TestGate:
    def test_bad_ohlc_not_written_non_strict(self, root):
        df = _bars(['2024-01-02'])
        df.loc[0, 'high'] = 1.0
        res = _mk(root).write_kline('cn_stock', '1d', df)
        assert not res.ok and any('OHLC' in e for e in res.errors)
        assert not os.path.exists(_code_path(root, 'cn_stock', '1d', 2024, '000001.SZ'))

    def test_bad_ohlc_raises_in_strict(self, root):
        df = _bars(['2024-01-02'])
        df.loc[0, 'high'] = 1.0
        with pytest.raises(ValueError):
            _mk(root, args=SimpleNamespace(strict=True)).write_kline('cn_stock', '1d', df)

    def test_missing_column_not_written(self, root):
        res = _mk(root).write_kline('cn_stock', '1d', _bars(['2024-01-02']).drop(columns=['amount']))
        assert not res.ok and not os.path.exists(_mk(root).codebased_dir('cn_stock', '1d'))

    def test_unparseable_time_not_written(self, root):
        df = _bars(['2024-01-02']); df.loc[0, 'time'] = 'soon'
        assert not _mk(root).write_kline('cn_stock', '1d', df).ok

    def test_empty_input_not_written(self, root):
        assert not _mk(root).write_kline('cn_stock', '1d', pd.DataFrame(columns=K)).ok

    def test_dry_run_kline_writes_nothing(self, root):
        c = _mk(root, args=SimpleNamespace(dry_run=True))
        res = c.write_kline('cn_stock', '1m', _bars(['2024-01-02 09:31:00']))
        assert res.ok and res.stats['timebased_files'] == 1
        assert not os.path.exists(os.path.join(root, 'data'))

    def test_nan_open_row_dropped_others_kept(self, root):
        df = _bars(['2024-01-02', '2024-01-03'])
        df.loc[0, 'open'] = np.nan
        res = _mk(root).write_kline('cn_stock', '1d', df)
        assert res.ok and len(_read(_code_path(root, 'cn_stock', '1d', 2024, '000001.SZ'))) == 1

    def test_collect_summarizes_failures(self, root):
        df = _bars(['2024-01-02']); df.loc[0, 'high'] = 1.0
        c = _mk(root)
        c.write_kline('cn_stock', '1d', df)
        assert c.collect() is False
        assert _mk(root).collect() is True


# ---------------------------------------------------------------------------
# 8. build_cache / save
# ---------------------------------------------------------------------------
class TestBuildCache:
    def test_command_shape_and_one_call_per_touched(self, root, monkeypatch):
        monkeypatch.setattr(BaseCollector, '_finhack_executable', staticmethod(lambda: '/bin/finhack'))
        calls = []
        def runner(cmd):
            calls.append(cmd)
            return SimpleNamespace(returncode=0, stdout='', stderr='')
        c = _mk(root)
        c._touched = {('cn_stock', '1d', '2024'), ('hk_stock', '1m', '2023')}
        report = c.build_cache(runner=runner)
        assert [(r['market'], r['freq'], r['year']) for r in report] == [('cn_stock', '1d', '2024'), ('hk_stock', '1m', '2023')]
        assert calls[0] == ['/bin/finhack', 'kline', 'cache', 'market=cn_stock', 'freq=1d', 'year=2024',
                            f'project_path={root}']
        assert all(r['ok'] for r in report)

    def test_failure_reported_not_raised(self, root, monkeypatch):
        monkeypatch.setattr(BaseCollector, '_finhack_executable', staticmethod(lambda: '/bin/finhack'))
        c = _mk(root); c._touched = {('cn_stock', '1d', '2024')}
        report = c.build_cache(runner=lambda cmd: SimpleNamespace(returncode=2, stdout='', stderr='boom'))
        assert report[0]['ok'] is False and report[0]['rc'] == 2

    def test_nothing_touched_no_calls(self, root, monkeypatch):
        monkeypatch.setattr(BaseCollector, '_finhack_executable', staticmethod(lambda: '/bin/finhack'))
        assert _mk(root).build_cache(runner=lambda cmd: pytest.fail('不应调用')) == []

    def test_save_is_build_cache(self, root, monkeypatch):
        monkeypatch.setattr(BaseCollector, '_finhack_executable', staticmethod(lambda: '/bin/finhack'))
        c = _mk(root); c._touched = {('cn_stock', '1d', '2024')}
        assert len(c.save(runner=lambda cmd: SimpleNamespace(returncode=0))) == 1

    def test_writes_register_touched_for_build_cache(self, root, monkeypatch):
        monkeypatch.setattr(BaseCollector, '_finhack_executable', staticmethod(lambda: '/bin/finhack'))
        c = _mk(root)
        c.write_kline('cn_stock', '1d', _bars(['2023-12-29', '2024-01-02']))
        seen = []
        c.build_cache(runner=lambda cmd: seen.append(cmd) or SimpleNamespace(returncode=0))
        assert sorted(s[-2] for s in seen) == ['year=2023', 'year=2024']


# ---------------------------------------------------------------------------
# 9. write_db（「直接写库」便利入口）
# ---------------------------------------------------------------------------
class TestWriteDb:
    def _db(self, monkeypatch, exists=True, delete_result=True, count=None):
        """假 DB：delete 返回真实接口的语义（True = 真的删了，【B85】write_db 现在会检查）；
        count = 写后核对拿到的行数（None = 查不了，不核对）。"""
        import finhack.library.db as dbmod
        log = []
        monkeypatch.setattr(dbmod.DB, 'table_exists', staticmethod(lambda table, conn='default': exists))
        monkeypatch.setattr(dbmod.DB, 'delete', staticmethod(
            lambda sql, conn='default', **kw: log.append(('delete', sql, conn)) or delete_result))
        monkeypatch.setattr(dbmod.DB, 'safe_to_sql', staticmethod(
            lambda df, table, conn='default', **kw: log.append(('write', table, conn, kw, df.copy())) or len(df)))
        monkeypatch.setattr(dbmod.DB, 'count_rows', staticmethod(lambda sql, conn='default': count))
        # delete_strictly 重试之间的等待不真睡（它内部 import time，只能从入口注入 sleep）
        real = dbmod.DB.delete_strictly
        monkeypatch.setattr(dbmod.DB, 'delete_strictly', staticmethod(
            lambda sql, conn='default', **kw: real(sql, conn, sleep=lambda s: None, **kw)))
        return log

    def test_delete_not_executed_raises_and_writes_nothing(self, root, monkeypatch):
        """【B85】旧数据没删掉（锁一直被占）：不写入、抛异常给采集循环——不再带着旧数据追加成同日两份。"""
        log = self._db(monkeypatch, delete_result=False)
        df = pd.DataFrame({'ts_code': ['000001.SZ'], 'trade_date': ['20240102'], 'open': [9.9], 'close': [10.0],
                           'vol': [1234], 'amount': [5678.9]})
        with pytest.raises(RuntimeError, match='旧行没删掉'):
            _mk(root).write_db(df, 'astock_price_daily', 'tushare')
        assert [x[0] for x in log] == ['delete', 'delete']        # 等一会再试一次（retries=2）

    def test_row_count_mismatch_after_write_raises(self, root, monkeypatch):
        """【B85】写后核对：表里的行数与写入行数不一致（没写全 / 有重复）→ 抛异常，调用方不能当成功。"""
        self._db(monkeypatch, count=2)
        df = pd.DataFrame({'ts_code': ['000001.SZ'], 'trade_date': ['20240102'], 'open': [9.9], 'close': [10.0],
                           'vol': [1234], 'amount': [5678.9]})
        with pytest.raises(RuntimeError, match='写后核对不一致'):
            _mk(root).write_db(df, 'astock_price_daily', 'tushare')

    def test_row_count_match_returns_written_rows(self, root, monkeypatch):
        log = self._db(monkeypatch, count=2)
        df = pd.DataFrame({'ts_code': ['000001.SZ', '000001.SZ'], 'trade_date': ['20240102', '20240103'],
                           'open': [9.9, 9.9], 'close': [10.0, 10.0], 'vol': [1, 2], 'amount': [1.0, 2.0]})
        assert _mk(root).write_db(df, 'astock_price_daily', 'tushare') == 2
        assert [x[0] for x in log] == ['delete', 'write']           # 核对通过：正常返回写入行数

    def test_db_shaped_rows_are_written_as_is_after_deleting_same_days(self, root, monkeypatch):
        log = self._db(monkeypatch)
        df = pd.DataFrame({'ts_code': ['000001.SZ'], 'trade_date': ['20240102'], 'open': [9.9], 'close': [10.0],
                           'vol': [1234], 'amount': [5678.9]})
        assert _mk(root).write_db(df, 'astock_price_daily', 'tushare') == 1
        assert log[0][0] == 'delete' and 'astock_price_daily' in log[0][1] and "'20240102'" in log[0][1]
        assert log[0][2] == 'tushare'
        written = log[1][4]
        assert list(written.columns) == list(df.columns) and written['vol'].iloc[0] == 1234      # 库口径不二次换算

    def test_canonical_input_is_converted_to_tushare_units(self, root, monkeypatch):
        """适配器只产 canonical（股/元）；库口径是 tushare 的 手/千元——换算由 write_db 负责。"""
        log = self._db(monkeypatch)
        df = _bars(['2024-01-02', '2024-01-03'], vol=100000.0)          # 10 万股起、成交额=股×价
        assert _mk(root).write_db(df, 'astock_price_daily', 'tushare') == 2
        w = log[-1][4]
        assert list(w.columns) == ['ts_code', 'trade_date', 'open', 'high', 'low', 'close', 'vol', 'amount']
        assert w['ts_code'].tolist() == ['000001.SZ'] * 2 and w['trade_date'].tolist() == ['20240102', '20240103']
        np.testing.assert_allclose(w['vol'], df['volume'] / 100.0)        # 股 → 手
        np.testing.assert_allclose(w['amount'], df['amount'] / 1000.0)    # 元 → 千元
        np.testing.assert_allclose(w['close'], df['close'])
        assert "IN ('20240102','20240103')" in log[0][1]                  # 两个交易日的旧行都先删

    def test_first_write_when_table_missing_skips_delete(self, root, monkeypatch):
        log = self._db(monkeypatch, exists=False)
        assert _mk(root).write_db(_bars(['2024-01-02']), 'astock_price_daily', 'tushare') == 1
        assert [x[0] for x in log] == ['write']                          # 表还不存在时 DELETE 会报错

    def test_unrecognized_columns_raise_with_hint(self, root):
        with pytest.raises(ValueError, match='ts_code/trade_date'):
            _mk(root).write_db(pd.DataFrame({'code': ['x'], 'close': [1.0]}))

    def test_empty_writes_nothing(self, root, monkeypatch):
        log = self._db(monkeypatch)
        assert _mk(root).write_db(pd.DataFrame(), 't') == 0 and log == []
