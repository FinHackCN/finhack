# -*- coding: utf-8 -*-
"""timebased 日文件：{market}_kline_merged.csv 优先于 {market}_kline_{freq}.csv（M3-9，2026-12-19）。

修之前：_load_month_timebase 对每个交易日先看 {market}_kline_{freq}.csv，存在就用它，否则才用 merged。
生产实证（cn_index 1d 2026-03-02）：同一天目录里既有 1 行、列错位的 cn_index_kline_1d.csv
（按 8 列解析成 high=335454.3 / low=0.0 / close=58780.41），又有 233 行正确的 merged，读到的是前者。
全仓其它读取方（data_center._resolve_tb_day_file、library.kline、convert_1m_to_1d）都是 merged 优先。

修之后：merged 存在且非空就用 merged；否则沿用 {market}_kline_{freq}.csv（没有 merged 的市场/年份行为不变）。

全部用临时目录里的文件，不碰任何生产行情。"""
from datetime import datetime

from finhack.library.data import DataInterface

MARKET, FREQ = 'cn_index', '1d'
# 生产空壳的原样一行（数值取自 timebased/cn_index/1d/2026/03/02/cn_index_kline_1d.csv）
SHELL = ('2026-03-02 09:30:00+08:00,000001.SH,3986.972,335454.3,0.0,58780.41,'
         '10631152699114.0,338915068776036.94\n')
MERGED = ('2026-03-02 09:30:00+08:00,000001.SH,4133.1996,4141.6488,4103.1636,4129.1026,786151182.0,1078215329.7731\n'
          '2026-03-02 09:30:00+08:00,399001.SZ,13600.0,13700.0,13550.0,13650.0,830000000.0,1400000000.0\n')
FIELDS = ['open', 'high', 'low', 'close']


def _day_dir(root, day):
    d = root / 'data' / 'market' / 'kline' / 'timebased' / MARKET / FREQ / day[:4] / day[5:7] / day[8:10]
    d.mkdir(parents=True, exist_ok=True)
    return d


def _codes(df):
    return set(df.index.get_level_values('code'))


def _load(di, day):
    return di._load_month_timebased(int(day[:4]), int(day[5:7]), [datetime.strptime(day, '%Y-%m-%d')],
                                    MARKET, FREQ, FIELDS)


class TestMergedPrecedence:
    def test_merged_wins_when_both_exist(self, tmp_path):
        d = _day_dir(tmp_path, '2026-03-02')
        (d / f'{MARKET}_kline_{FREQ}.csv').write_text(SHELL, encoding='utf-8')
        (d / f'{MARKET}_kline_merged.csv').write_text(MERGED, encoding='utf-8')
        out = _load(DataInterface(project_path=str(tmp_path)), '2026-03-02')
        assert _codes(out) == {'000001.SH', '399001.SZ'}
        assert sorted(out['close'].round(4)) == [4129.1026, 13650.0], '收盘价必须来自 merged 而不是空壳'
        assert (out['low'] > 0).all()

    def test_freq_file_still_used_when_merged_missing(self, tmp_path):
        d = _day_dir(tmp_path, '2026-03-02')
        (d / f'{MARKET}_kline_{FREQ}.csv').write_text(MERGED, encoding='utf-8')
        out = _load(DataInterface(project_path=str(tmp_path)), '2026-03-02')
        assert _codes(out) == {'000001.SH', '399001.SZ'}

    def test_empty_merged_falls_back_to_freq_file(self, tmp_path):
        d = _day_dir(tmp_path, '2026-03-02')
        (d / f'{MARKET}_kline_merged.csv').write_text('', encoding='utf-8')
        (d / f'{MARKET}_kline_{FREQ}.csv').write_text(MERGED, encoding='utf-8')
        out = _load(DataInterface(project_path=str(tmp_path)), '2026-03-02')
        assert _codes(out) == {'000001.SH', '399001.SZ'}

    def test_neither_file_is_just_missing(self, tmp_path):
        _day_dir(tmp_path, '2026-03-02')
        out = _load(DataInterface(project_path=str(tmp_path)), '2026-03-02')
        assert out.empty


class TestEndToEnd:
    def test_get_klines_timebased_fallback_never_returns_the_shell(self, tmp_path):
        """codebased 没有、只能走 timebased 回退时（生产上即只有日文件的情形），返回的必须是 merged 的行。"""
        d = _day_dir(tmp_path, '2026-03-02')
        (d / f'{MARKET}_kline_{FREQ}.csv').write_text(SHELL, encoding='utf-8')
        (d / f'{MARKET}_kline_merged.csv').write_text(MERGED, encoding='utf-8')
        d2 = _day_dir(tmp_path, '2026-03-03')
        (d2 / f'{MARKET}_kline_merged.csv').write_text(
            MERGED.replace('2026-03-02', '2026-03-03'), encoding='utf-8')
        di = DataInterface(project_path=str(tmp_path))
        data = di.get_klines(['000001.SH', '399001.SZ'], market=MARKET, freq=FREQ,
                             start_date='2026-03-01', end_date='2026-03-04', fields=FIELDS, use_cache=False)
        assert len(data) == 4, f"应为 2 天 × 2 码，实际 {len(data)} 行"
        assert set(data.index.get_level_values('code')) == {'000001.SH', '399001.SZ'}
        assert (data['low'] > 0).all(), '读到了列错位的空壳行（low=0.0）'
        assert set(data['close'].round(4)) == {4129.1026, 13650.0}
