# -*- coding: utf-8 -*-
"""timebased 读取路径的 (time, code) 去重（B83，2026-12-24）。

修之前：codebased 主路径在合并后 drop_duplicates(subset=['time','code'])（data.py _load_codebased_klines），
timebased 路径（get_klines 的回退、以及「1 分钟 + 50 只以上」的主路径）把各月各日文件 concat 后直接返回——
日文件里同一行出现两次（采集端「删除失败照常追加」类问题、merged 与原始源混写）或某天的文件里带着别的日期的行
（按日切分前的原始文件）时，同一个 (time, code) 会被重复计数：成交量翻倍、收益率算错、回测撮合重复。

修之后：_load_timebased_klines 合并前按月份顺序（而不是线程完成顺序）拼接，再对 (time, code) 去重、保留最后一条，
与 codebased 路径同口径；没有重复时一个字节都不动。

全部用临时目录里的文件，不碰任何生产行情。"""
from datetime import datetime

import pandas as pd

from finhack.library.data import DataInterface

MARKET = 'cn_index'
FIELDS = ['open', 'high', 'low', 'close', 'volume', 'amount']


def _row(day, code, close, hhmm='09:30'):
    return (f'{day} {hhmm}:00+08:00,{code},4100.0,4150.0,4050.0,{close},'
            f'786151182.0,1078215329.7731\n')


def _day_file(root, freq, day, text):
    d = root / 'data' / 'market' / 'kline' / 'timebased' / MARKET / freq / day[:4] / day[5:7] / day[8:10]
    d.mkdir(parents=True, exist_ok=True)
    (d / f'{MARKET}_kline_merged.csv').write_text(text, encoding='utf-8')


def _unique(df):
    return not df.index.has_duplicates


class TestFallbackPathDedup:
    """codebased 没有 → get_klines 回退到 timebased（生产上即只有按日目录行情的项目）。"""

    def test_duplicate_rows_inside_one_day_file(self, tmp_path):
        # 03-02 的文件里 000001.SH 这一行被追加了两次（值相同）
        _day_file(tmp_path, '1d', '2026-03-02',
                  _row('2026-03-02', '000001.SH', 4129.1026) + _row('2026-03-02', '399001.SZ', 13650.0)
                  + _row('2026-03-02', '000001.SH', 4129.1026))
        _day_file(tmp_path, '1d', '2026-03-03',
                  _row('2026-03-03', '000001.SH', 4130.0) + _row('2026-03-03', '399001.SZ', 13660.0))
        di = DataInterface(project_path=str(tmp_path))
        data = di.get_klines(['000001.SH', '399001.SZ'], market=MARKET, freq='1d',
                             start_date='2026-03-01', end_date='2026-03-04', fields=FIELDS, use_cache=False)
        assert len(data) == 4, f"2 天 × 2 码应为 4 行，实际 {len(data)} 行（重复行没去）"
        assert _unique(data)
        assert data['volume'].tolist() and all(v == 786151182.0 for v in data['volume'])

    def test_rows_of_another_day_inside_earlier_file(self, tmp_path):
        # 03-02 的文件（切分前的原始文件）里带着 03-03 的旧行（收盘 1.0），03-03 自己的文件里收盘 4130.0
        _day_file(tmp_path, '1d', '2026-03-02',
                  _row('2026-03-02', '000001.SH', 4129.1026) + _row('2026-03-02', '399001.SZ', 13650.0)
                  + _row('2026-03-03', '000001.SH', 1.0) + _row('2026-03-03', '399001.SZ', 1.0))
        _day_file(tmp_path, '1d', '2026-03-03',
                  _row('2026-03-03', '000001.SH', 4130.0) + _row('2026-03-03', '399001.SZ', 13660.0))
        di = DataInterface(project_path=str(tmp_path))
        data = di.get_klines(['000001.SH', '399001.SZ'], market=MARKET, freq='1d',
                             start_date='2026-03-01', end_date='2026-03-04', fields=FIELDS, use_cache=False)
        assert len(data) == 4, f"应为 4 行，实际 {len(data)} 行"
        assert _unique(data)
        # 与 codebased 同口径：保留最后一条——按「月、日」顺序排在后面的文件（03-03）赢；不能看线程完成顺序
        # （日线的时间戳是文件里的 09:30:00，不是零点）
        t3 = pd.Timestamp('2026-03-03 09:30:00')
        assert data.loc[(t3, '000001.SH'), 'close'] == 4130.0
        assert data.loc[(t3, '399001.SZ'), 'close'] == 13660.0


class TestOneMinuteManyCodesPath:
    """「1 分钟 + 50 只以上」直接走 timebased 主路径，且目标码不足半数时走字节索引定点读。"""

    def _big_file(self, tmp_path, dup_code):
        lines = []
        for i in range(60):
            code = f'{i:06d}.SZ'
            lines.append(_row('2026-03-02', code, 10.0 + i, hhmm='09:31'))
            if code == dup_code:
                lines.append(_row('2026-03-02', code, 10.0 + i, hhmm='09:31'))   # 紧邻的重复行
        _day_file(tmp_path, '1m', '2026-03-02', ''.join(lines))
        return [f'{i:06d}.SZ' for i in range(60)]

    def test_point_read_with_adjacent_duplicate(self, tmp_path):
        codes = self._big_file(tmp_path, dup_code='000007.SZ')
        di = DataInterface(project_path=str(tmp_path))
        data = di.get_klines(['000003.SZ', '000007.SZ'], market=MARKET, freq='1m',
                             start_date='2026-03-02', end_date='2026-03-02', fields=FIELDS, use_cache=False)
        assert len(data) == 2, f"2 只各 1 根应为 2 行，实际 {len(data)} 行"
        assert _unique(data)

    def test_many_codes_path_with_adjacent_duplicate(self, tmp_path):
        codes = self._big_file(tmp_path, dup_code='000007.SZ')
        di = DataInterface(project_path=str(tmp_path))
        data = di.get_klines(codes, market=MARKET, freq='1m',
                             start_date='2026-03-02', end_date='2026-03-02', fields=FIELDS, use_cache=False)
        assert len(data) == 60, f"60 只各 1 根应为 60 行，实际 {len(data)} 行"
        assert _unique(data)


class TestGuard:
    def test_clean_files_are_returned_unchanged(self, tmp_path):
        """守卫（修前修后都应绿）：没有重复时不多不少、顺序不变。"""
        _day_file(tmp_path, '1d', '2026-03-02',
                  _row('2026-03-02', '000001.SH', 4129.1026) + _row('2026-03-02', '399001.SZ', 13650.0))
        _day_file(tmp_path, '1d', '2026-03-03',
                  _row('2026-03-03', '000001.SH', 4130.0) + _row('2026-03-03', '399001.SZ', 13660.0))
        di = DataInterface(project_path=str(tmp_path))
        data = di.get_klines(['000001.SH', '399001.SZ'], market=MARKET, freq='1d',
                             start_date='2026-03-01', end_date='2026-03-04', fields=FIELDS, use_cache=False)
        assert len(data) == 4 and _unique(data)
        assert list(data.index.get_level_values('time')) == sorted(data.index.get_level_values('time'))
        assert datetime(2026, 3, 2, 9, 30) == data.index.get_level_values('time')[0].to_pydatetime()
