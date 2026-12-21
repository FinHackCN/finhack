# -*- coding: utf-8 -*-
"""hk_stock_calendar 导出断供的对赌（2026-12-21，提前跑 update_all 时发现）。

A. save.TushareSaver.calendar_tables_map 的港股日历键写成 `hk_tradecal`，而采集器 hstock.hk_tradecal 实际写表
   `hstock_tradecal` → _process_calendar_table 每晚「表 hk_tradecal 不存在，跳过」，market/reference/hk_stock/
   hk_stock_calendar.csv 停在 2026-07-30。
B. _process_calendar_table 对表 `SELECT *` 直出无去重：hstock_tradecal 在 2020-07-11~2026-10-01 每日约 4900 行重复
   （12-13 前「删除失败照常追加」老 bug 的产物），一旦键名对上，csv 会从 3803 行变成 979 万行。
   → 导出前必须按 cal_date 去重：is_open 取该日内多数（平票取 is_open=1 的一侧不安全——取首行顺序不稳定，用众数并要求
   众数占比 > 50%，否则该日不写并告警），pretrade_date 取多数。
全部打桩，不联网、不碰生产库。"""
import os
import re
import sys
import types

import pandas as pd
import pytest


@pytest.fixture
def saver(monkeypatch, tmp_path):
    runtime = types.ModuleType('runtime'); constant = types.ModuleType('runtime.constant')
    runtime.constant = constant
    constant.DATA_DIR = str(tmp_path)
    constant.CHECKPOINT_DIR = str(tmp_path / 'ckpt')
    monkeypatch.setitem(sys.modules, 'runtime', runtime)
    monkeypatch.setitem(sys.modules, 'runtime.constant', constant)
    from finhack.library.config import Config
    monkeypatch.setattr(Config, 'get_config', staticmethod(lambda name: {'db': 'tushare'}))
    from finhack.collector.tushare.save import TushareSaver
    s = TushareSaver()
    s.base_dir = str(tmp_path)
    return s


# ---------------------------- A：表名对齐 ----------------------------
def test_calendar_map_uses_real_table_name_written_by_collector(saver):
    """采集器写 hstock_tradecal（hstock.py:20），save 的键必须是同一个名字。"""
    import inspect
    from finhack.collector.tushare import hstock
    # @tsMonitor 是手写 wrapper（无 __wrapped__），getsource 拿不到原函数——直接读模块源文件
    src = open(hstock.__file__, encoding='utf-8').read()
    m = re.search(r"def hk_tradecal\(.*?\n(.*?)(?=\n    @|\n    def |\Z)", src, re.S)
    assert m and "'hstock_tradecal'" in m.group(1), '采集器写表名变了，本测试要跟着改'
    assert 'hstock_tradecal' in saver.calendar_tables_map, f'键仍是 {list(saver.calendar_tables_map)}'
    assert 'hk_tradecal' not in saver.calendar_tables_map


def test_calendar_table_is_not_skipped_when_only_hstock_tradecal_exists(saver, monkeypatch):
    """库里有 hstock_tradecal 没有 hk_tradecal → 不能再 WARNING 跳过，要真的写 csv。"""
    from finhack.collector.tushare.save import DB
    exists = {'hstock_tradecal': True}
    monkeypatch.setattr(DB, 'table_exists', staticmethod(lambda t, db: exists.get(t, False)))
    monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, db: pd.DataFrame(
        {'cal_date': ['20261218', '20261219', '20261221'], 'is_open': [1, 0, 1], 'pretrade_date': ['20261217', '20261218', '20261218']})))
    cfg = saver.calendar_tables_map.get('hstock_tradecal') or saver.calendar_tables_map.get('hk_tradecal')
    assert cfg, '日历映射里没有港股日历'
    assert saver._process_calendar_table('hstock_tradecal', cfg) is True
    out = os.path.join(saver.base_dir, 'market/reference/hk_stock/hk_stock_calendar.csv')
    assert os.path.exists(out), 'hk_stock_calendar.csv 没有被写出'
    df = pd.read_csv(out, dtype={'cal_date': str})
    assert len(df) == 3 and 'exchange' in df.columns and (df['exchange'] == 'hk').all()
    assert df['cal_date'].tolist() == ['20261218', '20261219', '20261221']


# ---------------------------- B：导出去重 ----------------------------
def test_calendar_export_dedups_inflated_history(saver, monkeypatch):
    """生产 hstock_tradecal 2020-07~2026-10 每日 ~4900 行重复：导出必须一日期一行。"""
    from finhack.collector.tushare.save import DB
    rows = []
    for _ in range(4907):
        rows += [{'cal_date': '20240102', 'is_open': 1, 'pretrade_date': '20231229'},
                 {'cal_date': '20240103', 'is_open': 1, 'pretrade_date': '20240102'}]
    rows.append({'cal_date': '20261221', 'is_open': 1, 'pretrade_date': '20261218'})
    monkeypatch.setattr(DB, 'table_exists', staticmethod(lambda t, db: True))
    monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, db: pd.DataFrame(rows)))
    cfg = saver.calendar_tables_map.get('hstock_tradecal') or saver.calendar_tables_map.get('hk_tradecal')
    assert saver._process_calendar_table('hstock_tradecal', cfg) is True
    out = os.path.join(saver.base_dir, 'market/reference/hk_stock/hk_stock_calendar.csv')
    df = pd.read_csv(out, dtype={'cal_date': str})
    assert len(df) == 3, f'重复行原样导出：{len(df)} 行'
    assert df['cal_date'].is_unique and df['cal_date'].tolist() == ['20240102', '20240103', '20261221']


def test_calendar_export_is_open_conflict_dropped_not_guessed(saver, monkeypatch):
    """同一天内 is_open 两派打架且没有多数（生产有 3 个日期如此）→ 这一天不能瞎写：丢掉并告警。"""
    from finhack.collector.tushare.save import DB
    import finhack.collector.tushare.save as S
    rows = [{'cal_date': '20240102', 'is_open': 1, 'pretrade_date': '20231229'},
            {'cal_date': '20240102', 'is_open': 0, 'pretrade_date': '20231229'},
            {'cal_date': '20240103', 'is_open': 1, 'pretrade_date': '20240102'}]
    monkeypatch.setattr(DB, 'table_exists', staticmethod(lambda t, db: True))
    monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, db: pd.DataFrame(rows)))
    alerts = []
    monkeypatch.setattr(S.Log.logger, 'warning', lambda m, *a, **k: alerts.append(m % a if a else m))
    monkeypatch.setattr(S.Log.logger, 'error', lambda m, *a, **k: alerts.append(m % a if a else m))
    cfg = saver.calendar_tables_map.get('hstock_tradecal') or saver.calendar_tables_map.get('hk_tradecal')
    saver._process_calendar_table('hstock_tradecal', cfg)
    out = os.path.join(saver.base_dir, 'market/reference/hk_stock/hk_stock_calendar.csv')
    df = pd.read_csv(out, dtype={'cal_date': str})
    assert df['cal_date'].tolist() == ['20240103'], 'is_open 平票的日期被瞎写进日历'
    assert any('20240102' in a for a in alerts), '丢日期必须告警，不能静默'


def test_calendar_export_clean_table_unchanged(saver, monkeypatch):
    """干净表（astock_trade_cal 形态：一日期一行）导出结果与原来逐行一致——回归护栏。"""
    from finhack.collector.tushare.save import DB
    rows = [{'cal_date': '20261218', 'is_open': 1, 'pretrade_date': '20261217', 'exchange': 'SZ'},
            {'cal_date': '20261219', 'is_open': 0, 'pretrade_date': '20261218', 'exchange': 'SZ'}]
    monkeypatch.setattr(DB, 'table_exists', staticmethod(lambda t, db: True))
    monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, db: pd.DataFrame(rows)))
    cfg = [{'output_path': 'market/reference/cn_stock/x_calendar.csv'}]
    saver._process_calendar_table('astock_trade_cal', cfg)
    df = pd.read_csv(os.path.join(saver.base_dir, 'market/reference/cn_stock/x_calendar.csv'), dtype=str)
    got = df.to_dict('records')
    assert got == [{k: str(v) for k, v in r.items()} for r in rows], f'{got}'
    assert list(df.columns) == ['cal_date', 'is_open', 'pretrade_date', 'exchange']


# ---------------------------- C：与存量 csv 合并（不丢更早历史） ----------------------------
def _put_existing(saver, rel, rows):
    p = os.path.join(saver.base_dir, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    pd.DataFrame(rows).to_csv(p, index=False)
    return p


def test_calendar_export_keeps_earlier_history_from_existing_csv(saver, monkeypatch):
    """表自 2020-07 起、旧 csv 有 2010 起：导出后 2010~2020-06 必须还在，重叠段以本次为准，按日期升序。"""
    from finhack.collector.tushare.save import DB
    _put_existing(saver, 'market/reference/hk_stock/hk_stock_calendar.csv', [
        {'exchange': 'hk', 'cal_date': '20100104', 'is_open': 1, 'pretrade_date': '20091231'},
        {'exchange': 'hk', 'cal_date': '20240102', 'is_open': 0, 'pretrade_date': '20231229'},   # 旧值错，本次必须覆盖
        {'exchange': 'hk', 'cal_date': '20250613', 'is_open': 1, 'pretrade_date': '20250612'},
    ])
    monkeypatch.setattr(DB, 'table_exists', staticmethod(lambda t, db: True))
    monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, db: pd.DataFrame(
        {'cal_date': ['20240102', '20261221'], 'is_open': [1, 1], 'pretrade_date': ['20231229', '20261218']})))
    cfg = saver.calendar_tables_map['hstock_tradecal']
    assert saver._process_calendar_table('hstock_tradecal', cfg) is True
    df = pd.read_csv(os.path.join(saver.base_dir, 'market/reference/hk_stock/hk_stock_calendar.csv'), dtype=str)
    assert df['cal_date'].tolist() == ['20100104', '20240102', '20250613', '20261221'], df['cal_date'].tolist()
    assert df.loc[df['cal_date'] == '20240102', 'is_open'].item() == '1', '重叠日期没用本次数据'
    assert df.loc[df['cal_date'] == '20240102', 'pretrade_date'].item() == '20231229'
    assert list(df.columns) == ['cal_date', 'is_open', 'pretrade_date', 'exchange'], '列序与本次导出一致（与 cn 系日历文件同序）'


def test_calendar_export_fills_missing_columns_of_legacy_two_column_csv(saver, monkeypatch):
    """生产旧文件只有 cal_date/is_open 两列（契约是四列）：不能因此丢历史——缺的列补齐（exchange 用本次的 hk、
    pretrade_date 留空）后合并。"""
    from finhack.collector.tushare.save import DB
    _put_existing(saver, 'market/reference/hk_stock/hk_stock_calendar.csv', [
        {'cal_date': '20100104', 'is_open': 1}, {'cal_date': '20100105', 'is_open': 1}])
    monkeypatch.setattr(DB, 'table_exists', staticmethod(lambda t, db: True))
    monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, db: pd.DataFrame(
        {'cal_date': ['20261221'], 'is_open': [1], 'pretrade_date': ['20261218']})))
    cfg = saver.calendar_tables_map['hstock_tradecal']
    assert saver._process_calendar_table('hstock_tradecal', cfg) is True
    df = pd.read_csv(os.path.join(saver.base_dir, 'market/reference/hk_stock/hk_stock_calendar.csv'), dtype=str, keep_default_na=False)
    assert df['cal_date'].tolist() == ['20100104', '20100105', '20261221']
    assert df['exchange'].tolist() == ['hk', 'hk', 'hk'], '旧段 exchange 应补成本次交易所'
    assert df['pretrade_date'].tolist() == ['', '', '20261218']
    assert df['is_open'].tolist() == ['1', '1', '1']


def test_calendar_export_overwrites_when_existing_has_extra_columns(saver, monkeypatch):
    """存量 csv 有本次没有的列（口径变了）→ 不合并，按本次覆盖，并 warning。"""
    from finhack.collector.tushare.save import DB
    import finhack.collector.tushare.save as S
    _put_existing(saver, 'market/reference/hk_stock/hk_stock_calendar.csv', [
        {'cal_date': '20100104', 'is_open': 1, 'pretrade_date': '', 'exchange': 'hk', 'some_new_col': 'x'}])
    alerts = []
    monkeypatch.setattr(S.Log.logger, 'warning', lambda m, *a, **k: alerts.append(m % a if a else m))
    monkeypatch.setattr(DB, 'table_exists', staticmethod(lambda t, db: True))
    monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, db: pd.DataFrame(
        {'cal_date': ['20261221'], 'is_open': [1], 'pretrade_date': ['20261218']})))
    cfg = saver.calendar_tables_map['hstock_tradecal']
    assert saver._process_calendar_table('hstock_tradecal', cfg) is True
    df = pd.read_csv(os.path.join(saver.base_dir, 'market/reference/hk_stock/hk_stock_calendar.csv'), dtype=str)
    assert df['cal_date'].tolist() == ['20261221'] and list(df.columns) == ['cal_date', 'is_open', 'pretrade_date', 'exchange']
    assert any('口径变了' in a for a in alerts)


def test_calendar_export_idempotent_and_keeps_future_dates(saver, monkeypatch):
    """连跑两次结果一致（存量==本次）；本次偶发截短（少了未来日期）时不能把存量里的未来交易日丢掉。"""
    from finhack.collector.tushare.save import DB
    rows = {'cal_date': ['20261221', '20261222', '20270104'], 'is_open': [1, 1, 1], 'pretrade_date': ['20261218', '20261221', '20270101']}
    monkeypatch.setattr(DB, 'table_exists', staticmethod(lambda t, db: True))
    cfg = saver.calendar_tables_map['hstock_tradecal']
    monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, db: pd.DataFrame(rows)))
    saver._process_calendar_table('hstock_tradecal', cfg)
    first = pd.read_csv(os.path.join(saver.base_dir, 'market/reference/hk_stock/hk_stock_calendar.csv'), dtype=str)
    saver._process_calendar_table('hstock_tradecal', cfg)
    second = pd.read_csv(os.path.join(saver.base_dir, 'market/reference/hk_stock/hk_stock_calendar.csv'), dtype=str)
    assert first.equals(second) and len(second) == 3
    short = {k: v[:1] for k, v in rows.items()}
    monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, db: pd.DataFrame(short)))
    saver._process_calendar_table('hstock_tradecal', cfg)
    third = pd.read_csv(os.path.join(saver.base_dir, 'market/reference/hk_stock/hk_stock_calendar.csv'), dtype=str)
    assert third['cal_date'].tolist() == ['20261221', '20261222', '20270104'], f'未来交易日被丢：{third["cal_date"].tolist()}'
