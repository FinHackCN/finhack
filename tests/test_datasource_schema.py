# -*- coding: utf-8 -*-
"""数据源文件契约单测（datasource_schema）。

覆盖三件事：
  1. 列契约常量与文件名约定；
  2. 校验器——坏 schema 必须被拒（errors），可疑数据给 warnings；
  3. 单位口径——cn_stock 日线「手/千元」与分钟线「股/元」并存是存量事实，
     喂错口径必须告警（历史上 cn vwap 错 10 倍就是这个原因），canonical 换算必须可逆。
全部合成数据，零磁盘依赖。
"""
import numpy as np
import pandas as pd
import pytest

from finhack.library import datasource_schema as ds


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _bars(closes=(10.0, 10.5, 11.0), codes=('000001.SZ',), vol=1000.0, amount=None, day='2024-01-02'):
    """生成契约口径的最小 K 线：默认 股/元（amount = vol * close）。"""
    rows = []
    for code in codes:
        for i, c in enumerate(closes):
            d = pd.Timestamp(day) + pd.Timedelta(days=i)
            amt = (vol * c) if amount is None else amount
            rows.append((f'{d:%Y-%m-%d} 09:30:00+08:00', code, c, c * 1.01, c * 0.99, c, vol, amt))
    return pd.DataFrame(rows, columns=ds.KLINE_COLUMNS)


# ---------------------------------------------------------------------------
# 1. 契约常量
# ---------------------------------------------------------------------------
def test_kline_columns_are_downstream_order():
    assert ds.KLINE_COLUMNS == ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']


def test_list_columns_match_downstream_saver():
    # 与 collector/tushare/save.py 导出的列表列一致（DataInterface 直接 read_csv）
    assert ds.LIST_COLUMNS[:4] == ['code', 'name', 'region', 'exchange']
    assert len(ds.LIST_COLUMNS) == 11


def test_adj_columns_use_date_not_trade_date():
    # 存量文件与 DataInterface 读的都是 date；docs/数据格式.md 旧版写 trade_date 已过时
    assert ds.ADJ_COLUMNS == ['code', 'date', 'adj_factor']


def test_reference_filenames_are_downstream_standard_names():
    assert ds.list_filename('cn_stock') == 'cn_stock_list.csv'
    assert ds.adj_filename('cn_fund') == 'cn_fund_adj.csv'
    assert ds.calendar_filename('hk_stock') == 'hk_stock_calendar.csv'
    assert ds.kline_source_filename('cn_stock', 'akshare') == 'cn_stock_kline_akshare.csv'


# ---------------------------------------------------------------------------
# 2. validate_kline
# ---------------------------------------------------------------------------
class TestValidateKline:
    def test_good_data_passes_without_warnings(self):
        res = ds.validate_kline(_bars(codes=('000001.SZ', '600519.SH')), 'hk_stock', '1d')
        assert res.ok, res.errors
        assert res.warnings == []
        assert res.stats['codes'] == 2 and res.stats['rows'] == 6

    def test_missing_column_rejected(self):
        res = ds.validate_kline(_bars().drop(columns=['amount']), 'hk_stock', '1d')
        assert not res.ok and any('缺列' in e for e in res.errors)

    def test_extra_column_is_warning_not_error(self):
        df = _bars().assign(source='x')
        res = ds.validate_kline(df, 'hk_stock', '1d')
        assert res.ok and any('多余列' in w for w in res.warnings)

    def test_unparseable_time_rejected(self):
        df = _bars()
        df.loc[0, 'time'] = 'not-a-time'
        res = ds.validate_kline(df, 'hk_stock', '1d')
        assert not res.ok and any('time 无法解析' in e for e in res.errors)

    def test_empty_code_rejected(self):
        df = _bars()
        df.loc[0, 'code'] = ''
        res = ds.validate_kline(df, 'hk_stock', '1d')
        assert not res.ok and any('空 code' in e for e in res.errors)

    def test_ohlc_relation_violation_rejected(self):
        df = _bars()
        df.loc[0, 'high'] = 1.0      # high < open/close
        res = ds.validate_kline(df, 'hk_stock', '1d')
        assert not res.ok and any('OHLC 关系' in e for e in res.errors)

    def test_non_positive_close_rejected(self):
        df = _bars()
        df.loc[0, 'close'] = 0.0
        res = ds.validate_kline(df, 'hk_stock', '1d')
        assert not res.ok and any('close≤0' in e for e in res.errors)

    def test_negative_volume_rejected(self):
        df = _bars()
        df.loc[0, 'volume'] = -5
        res = ds.validate_kline(df, 'hk_stock', '1d')
        assert not res.ok and any('volume<0' in e for e in res.errors)

    def test_duplicate_time_code_rejected(self):
        df = pd.concat([_bars(), _bars()], ignore_index=True)
        res = ds.validate_kline(df, 'hk_stock', '1d')
        assert not res.ok and any('重复' in e for e in res.errors)

    def test_empty_dataframe_rejected(self):
        assert not ds.validate_kline(pd.DataFrame(columns=ds.KLINE_COLUMNS), 'hk_stock', '1d').ok

    def test_nan_in_ohlc_is_warning(self):
        df = _bars()
        df.loc[0, 'open'] = np.nan
        res = ds.validate_kline(df, 'hk_stock', '1d')
        assert res.ok and any('OHLC' in w and 'NaN' in w for w in res.warnings)

    def test_numeric_strings_are_coerced(self):
        df = _bars().astype({'open': str, 'close': str})
        assert ds.validate_kline(df, 'hk_stock', '1d').ok


# ---------------------------------------------------------------------------
# 3. 单位口径：量级 sanity
# ---------------------------------------------------------------------------
class TestUnitMagnitudeCheck:
    def _many(self, unit_ratio):
        """构造 amount/volume/close == unit_ratio 的大量行（60 票 × 10 日）。"""
        codes = [f'{600000 + i}.SH' for i in range(60)]
        df = _bars(closes=tuple(10 + i * 0.1 for i in range(10)), codes=codes, vol=1000.0, amount=None)
        df['amount'] = df['volume'] * df['close'] * unit_ratio
        return df

    def test_cn_stock_1d_correct_unit_no_warning(self):
        # 手/千元：vwap = amount*1000/(volume*100) = 10*amount/volume → amount/vol/close = 0.1
        res = ds.validate_kline(self._many(0.1), 'cn_stock', '1d')
        assert res.ok and not any('量级异常' in w for w in res.warnings), res.warnings

    def test_cn_stock_1d_fed_shares_yuan_warns(self):
        # 把 股/元 的数据直接当 手/千元 落盘 → vwap 偏 10 倍 → 必须告警
        res = ds.validate_kline(self._many(1.0), 'cn_stock', '1d')
        assert res.ok, res.errors   # 软性：不阻断，但
        assert any('量级异常' in w and '口径错位' in w for w in res.warnings)

    def test_cn_stock_1m_shares_yuan_is_correct(self):
        res = ds.validate_kline(self._many(1.0), 'cn_stock', '1m')
        assert not any('量级异常' in w for w in res.warnings)

    def test_cn_cb_1d_uses_ten_per_lot_and_wan(self):
        # 可转债 1 手=10 张、amount 万元：amount/vol/close = 10/10000 = 0.001
        res = ds.validate_kline(self._many(0.001), 'cn_cb', '1d')
        assert not any('量级异常' in w for w in res.warnings)

    def test_index_future_fx_skip_vwap_check(self):
        for mkt in ('cn_index', 'cn_future', 'global_fx'):
            res = ds.validate_kline(self._many(7.77), mkt, '1d')
            assert not any('量级异常' in w for w in res.warnings), mkt

    def test_unregistered_market_freq_warns(self):
        res = ds.validate_kline(self._many(1.0), 'mars_stock', '1d')
        assert any('未登记单位口径' in w for w in res.warnings)

    def test_too_few_rows_skips_check(self):
        assert not any('量级异常' in w for w in ds.validate_kline(self._many(9.0).head(5), 'cn_stock', '1d').warnings)


class TestNormalizeUnits:
    def test_canonical_to_cn_stock_1d(self):
        df = _bars(vol=100000.0)                 # canonical: 10 万股
        out, notes = ds.normalize_kline_units(df, 'cn_stock', '1d')
        assert (out['volume'] == 1000.0).all()   # → 1000 手
        np.testing.assert_allclose(out['amount'], df['amount'] / 1000.0)
        assert notes == []

    def test_canonical_is_identity_for_shares_yuan_markets(self):
        df = _bars()
        for mkt, freq in (('hk_stock', '1d'), ('us_stock', '1m'), ('cn_stock', '1m'), ('global_cryptospot', '1d')):
            out, _ = ds.normalize_kline_units(df, mkt, freq)
            pd.testing.assert_frame_equal(out, df)

    def test_source_spec_converts_then_targets(self):
        # 源给的是「手/千元」（tushare 口径）→ 先放大到 canonical 再落 cn_stock 1d（同为手/千元）→ 数值不变
        df = _bars(vol=1000.0, amount=1000.0 * 10.0 * 0.1)
        src = ds.UnitSpec('手', '千元', 100.0, 1000.0, True)
        out, _ = ds.normalize_kline_units(df, 'cn_stock', '1d', source=src)
        np.testing.assert_allclose(out['volume'], df['volume'])
        np.testing.assert_allclose(out['amount'], df['amount'])

    def test_source_shares_yuan_to_cn_cb_1d(self):
        # 源给 张/元 → cn_cb 1d 要 手(10 张)/万元
        df = _bars(vol=1000.0)     # 1000 张
        src = ds.UnitSpec('张', '元', 1.0, 1.0, True)
        out, _ = ds.normalize_kline_units(df, 'cn_cb', '1d', source=src)
        assert (out['volume'] == 100.0).all()
        np.testing.assert_allclose(out['amount'], df['amount'] / 10000.0)

    def test_roundtrip_via_source_spec_recovers_canonical(self):
        df = _bars(vol=12345.0)
        to_file, _ = ds.normalize_kline_units(df, 'cn_stock', '1d')
        back, _ = ds.normalize_kline_units(to_file, 'hk_stock', '1d',
                                           source=ds.get_unit_spec('cn_stock', '1d'))
        np.testing.assert_allclose(back['volume'], df['volume'])
        np.testing.assert_allclose(back['amount'], df['amount'])

    def test_non_convertible_spec_keeps_values(self):
        df = _bars()
        out, notes = ds.normalize_kline_units(df, 'cn_future', '1d')
        assert (out['volume'] == df['volume']).all()
        np.testing.assert_allclose(out['amount'], df['amount'] / 10000.0)
        out2, _ = ds.normalize_kline_units(df, 'global_fx', '1d')
        pd.testing.assert_frame_equal(out2, df)


# ---------------------------------------------------------------------------
# 4. 日线时间戳约定
# ---------------------------------------------------------------------------
class TestDailyStamp:
    @pytest.mark.parametrize('market, expected', [
        ('cn_stock', '2024-03-04 09:30:00+08:00'),
        ('cn_fund', '2024-03-04 09:30:00+08:00'),
        ('hk_stock', '2024-03-04 10:00:00+08:00'),
        ('global_fx', '2024-03-04 00:00:00+08:00'),
        ('global_cryptospot', '2024-03-04 09:30:00+08:00'),
    ])
    def test_fixed_offset_markets(self, market, expected):
        assert ds.make_daily_time(['20240304'], market).iloc[0] == expected
        assert ds.make_daily_time(['2024-03-04'], market).iloc[0] == expected   # 带横线也接受

    def test_us_stock_uses_market_tz_with_dst(self):
        out = ds.make_daily_time(['20240115', '20240715'], 'us_stock')
        assert out.iloc[0] == '2024-01-15 09:30:00-05:00'   # 冬令时
        assert out.iloc[1] == '2024-07-15 09:30:00-04:00'   # 夏令时

    def test_unknown_market_falls_back(self):
        assert ds.make_daily_time(['20240304'], 'mars_stock').iloc[0] == '2024-03-04 00:00:00+08:00'

    def test_matches_tushare_saver_time_format_map(self):
        """与 collector/tushare/save.py 的 time_format_map 逐字一致——两处任一漂移本用例即红。

        直接解析 save.py 源码（不 import：它的 __init__ 会连库）：市场取 map 的键，格式串拆成
        时刻+偏移，与 make_daily_time 的产物对；map 之外的市场走 save.py 的 .get() 默认串，也一并对上。
        """
        import re as _re
        from pathlib import Path
        import finhack
        src = (Path(finhack.__file__).parent / 'collector' / 'tushare' / 'save.py').read_text(encoding='utf-8')
        block = _re.search(r"time_format_map\s*=\s*\{(.*?)\}", src, _re.S).group(1)
        pairs = _re.findall(r"'([a-z_]+)'\s*:\s*'%Y-%m-%d (\d\d:\d\d:\d\d)([+-]\d\d:\d\d)?'", block)
        assert len(pairs) >= 6, pairs
        for mkt, hhmm, off in pairs:
            assert ds.make_daily_time(['20240304'], mkt).iloc[0] == f'2024-03-04 {hhmm}{off or ""}', mkt
        default = _re.search(r"\.get\(dataname,\s*'%Y-%m-%d (\d\d:\d\d:\d\d)([+-]\d\d:\d\d)?'\)", src)
        assert default, 'save.py 的 time_format_map.get 默认串变了，请同步 DAILY_STAMP 默认值'
        assert ds._DEFAULT_STAMP == default.groups()


# ---------------------------------------------------------------------------
# 5. 列表 / 复权 / 日历
# ---------------------------------------------------------------------------
class TestValidateList:
    def _good(self):
        return pd.DataFrame([{c: None for c in ds.LIST_COLUMNS} | {
            'code': '000001.SZ', 'name': '平安银行', 'list_date': '19910403'}])

    def test_good(self):
        res = ds.validate_list(self._good())
        assert res.ok, res.errors

    def test_missing_column(self):
        res = ds.validate_list(self._good().drop(columns=['exchange']))
        assert not res.ok and any('缺列' in e for e in res.errors)

    def test_duplicate_code(self):
        df = pd.concat([self._good(), self._good()], ignore_index=True)
        assert not ds.validate_list(df).ok

    def test_empty_code(self):
        df = self._good(); df.loc[0, 'code'] = ''
        assert not ds.validate_list(df).ok

    @pytest.mark.parametrize('bad', ['1991-04-03', '199104', 'abc', 1991.4])
    def test_bad_list_date(self, bad):
        df = self._good(); df.loc[0, 'list_date'] = bad
        assert not ds.validate_list(df).ok, bad

    def test_float_style_date_from_csv_reread_is_accepted(self):
        df = self._good(); df.loc[0, 'list_date'] = '19910403.0'   # pandas 读回的浮点尾
        assert ds.validate_list(df).ok

    def test_none_list_date_allowed(self):
        df = self._good(); df.loc[0, 'list_date'] = None
        assert ds.validate_list(df).ok


class TestValidateAdj:
    def _good(self):
        return pd.DataFrame({'code': ['000001.SZ', '000001.SZ'], 'date': ['20240102', '20240103'],
                             'adj_factor': [17.537, 17.6]})

    def test_good(self):
        assert ds.validate_adj(self._good()).ok

    def test_trade_date_column_name_is_rejected_with_hint(self):
        df = self._good().rename(columns={'date': 'trade_date'})
        res = ds.validate_adj(df)
        assert not res.ok and any('date 不是 trade_date' in e for e in res.errors)

    def test_non_positive_factor(self):
        df = self._good(); df.loc[0, 'adj_factor'] = 0
        assert not ds.validate_adj(df).ok

    def test_bad_date(self):
        df = self._good(); df.loc[0, 'date'] = '2024-01-02'
        assert not ds.validate_adj(df).ok

    def test_duplicate(self):
        df = self._good(); df.loc[1, 'date'] = '20240102'
        assert not ds.validate_adj(df).ok


class TestValidateCalendar:
    def _good(self):
        return pd.DataFrame({'exchange': ['SSE', 'SSE', 'SSE'], 'cal_date': ['20240102', '20240103', '20240106'],
                             'is_open': [1, 1, 0], 'pretrade_date': ['20231229', '20240102', '20240105']})

    def test_good(self):
        res = ds.validate_calendar(self._good())
        assert res.ok, res.errors
        assert res.stats['open_days'] == 2

    def test_bad_is_open(self):
        df = self._good(); df.loc[0, 'is_open'] = 2
        assert not ds.validate_calendar(df).ok

    def test_same_exchange_same_day_twice(self):
        df = self._good(); df.loc[1, 'cal_date'] = '20240102'
        res = ds.validate_calendar(df)
        assert not res.ok and any('只能一行' in e for e in res.errors)

    def test_two_exchanges_same_day_is_fine(self):
        df = pd.concat([self._good(), self._good().assign(exchange='SZSE')], ignore_index=True)
        assert ds.validate_calendar(df).ok

    def test_bool_is_open_from_csv(self):
        df = self._good().astype({'is_open': bool})
        assert ds.validate_calendar(df).ok


# ---------------------------------------------------------------------------
# 6. read_kline_csv
# ---------------------------------------------------------------------------
def test_read_kline_csv_parses_headerless(tmp_path):
    df = _bars()
    p = tmp_path / 'x.csv'
    df.to_csv(p, index=False, header=False)
    back = ds.read_kline_csv(str(p))
    assert list(back.columns) == ds.KLINE_COLUMNS
    assert back['code'].iloc[0] == '000001.SZ'    # dtype=str 保住前导零
    np.testing.assert_allclose(back['close'], df['close'])
