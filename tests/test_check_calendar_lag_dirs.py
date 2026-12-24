# -*- coding: utf-8 -*-
"""finhack check 全面测试登记的三条口径，按用户裁决落地（2026-12-24，裁决 4「按建议来」）。

B11  非 cn_* 市场不拿 A 股交易日历判「缺失交易日」——库里只有 astock_trade_cal；美股感恩节、港股圣诞、外汇周末
     原来被报成缺失（12-20 报告：us_stock-1m 覆盖率 16.3%，us / hk / fx 各一条告警并扣分）。
B12  「数据滞后」阈值按表配置——财务表按公告日取最大日期，相邻公告日以月计；月频 / 季频表同理。12-20 报告 26 条
     告警里 18 条是这类，健康分被压到 22。日频表仍是 3 天告警 / 7 天过期（不变）；已停采的表（hk_daily）不判。
B16  另 5 处 `'X' in dir()`（CACHE_DIR / FACTORS_CACHE_DIR，恒为 False）照 B6 的修法改 globals()：项目自定义了
     这两个目录时，HTML 明细里的路径与因子缓存统计从此按配置走；默认布局下与回退值同一路径，行为不变。

全部在临时目录里做；日历 / 数据库一律打桩，不连任何库。"""
import datetime as dt
import inspect
import os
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


class _CalDB:
    """只答交易日历；别的都当作「没有」。"""

    def __init__(self, cal):
        self.cal = cal

    def select(self, sql, db=None):
        return [{'cal_date': d} for d in self.cal]

    def select_one(self, sql, db=None):
        return None

    def table_exists(self, t, db=None):
        return False


# ---------------------------------------------------------------- B11

DEC = [f'202412{d:02d}' for d in range(1, 32)]          # A 股 12 月的「开市日」（桩：连周末也算，够用）
US_DAYS = ('24', '27', '31')                           # 美股实况：圣诞、节礼日休市


class TestB11NonCnMarketsSkipAshareCalendar:
    def test_us_stock_holidays_are_not_missing_days(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)
        monkeypatch.setattr(DC, 'DB', _CalDB(DEC))
        for d in US_DAYS:
            _csv(kline / 'timebased' / 'us_stock' / '1d' / '2024' / '12' / d / 'us_stock_kline_merged.csv')
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_csv_data_integrity()
        r = chk.report['csv_integrity']['csv_us_stock_1d']
        assert r['calendar_compared'] is False
        assert r['coverage'] is None and r['expected_trading_days'] is None and r['actual_trading_days'] is None
        assert r['missing_count'] == 0 and r['freshness_days'] is not None, '新鲜度照常算'
        assert not [a for a in chk.anomalies if a['category'] == 'csv_integrity'], chk.anomalies

    def test_cn_market_is_still_compared(self, tmp_path, monkeypatch):
        """同一段日期放到 cn_stock 下：按 A 股日历比，首末之间缺 28 天 → 照旧告警。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        monkeypatch.setattr(DC, 'DB', _CalDB(DEC))
        for d in ('02', '31'):                      # 只有首尾两天有文件：02~31 共 30 天，缺 28 天
            _csv(kline / 'timebased' / 'cn_stock' / '1d' / '2024' / '12' / d / 'cn_stock_kline_merged.csv')
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_csv_data_integrity()
        r = chk.report['csv_integrity']['csv_cn_stock_1d']
        assert r['calendar_compared'] is True and r['missing_count'] == 28 and r['coverage'] < 20
        assert [a for a in chk.anomalies if a['category'] == 'csv_integrity' and '28 个交易日' in a['message']], chk.anomalies

    def test_html_shows_placeholder_instead_of_zero_percent(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)
        chk = DC.DefaultCheck(SimpleNamespace())
        chk.report['csv_integrity'] = {'csv_us_stock_1d': {
            'market': 'us_stock', 'market_name': '美股', 'freq': '1d', 'date_range': '20241224 ~ 20241231',
            'calendar_compared': False, 'expected_trading_days': None, 'actual_trading_days': None,
            'coverage': None, 'freshness_days': 400, 'missing_dates': [], 'missing_count': 0, 'low_count_dates': []}}
        html = chk._html_csv_integrity_detail()
        assert '不做缺失比对' in html and '0.0%' not in html, html[-1500:]


# ---------------------------------------------------------------- B12

class TestB12PerTableLagThreshold:
    @pytest.mark.parametrize('table,lag,expect', [
        ('astock_finance_balancesheet', 55, 0),      # 生产 12-24 实测滞后 55 天：季报间隔，不是故障
        ('astock_finance_cashflow', 81, 0),
        ('astock_finance_balancesheet', 121, 1),     # 超过本表阈值（120）照报
        ('astock_finance_mainbz', 177, 0),           # 生产实测 177 天（按报告期末计）
        ('astock_finance_mainbz', 241, 1),
        ('astock_index_monthly', 24, 0),             # 月频：月末 + 24 天
        ('astock_price_monthly', 46, 1),
        ('fund_portfolio', 60, 0),
        ('hk_daily', 9847, 0),                       # 已停采的表：不判滞后
        ('astock_market_concept_detail', 4, 0),      # 停采表：夜链不采（线程登记是注释状态），生产 12-24 实测「滞后 4 天」
        ('astock_daily', 3, 0),                      # 日频表：3 天不变
        ('astock_daily', 4, 1),
        ('astock_index_weekly', 13, 0),              # 周频：生产实测间隔 7~13 天
        ('astock_price_weekly', 15, 0),
        ('astock_index_weekly', 22, 1),
        ('cb_call', 39, 0),                          # 可转债转股价修正：事件驱动不定期（实测间隔 10~39）
        ('cb_call', 46, 1),
    ])
    def test_lag_anomaly_follows_table_threshold(self, tmp_path, monkeypatch, table, lag, expect):
        DC, base, kline = _mk(tmp_path, monkeypatch)
        chk = DC.DefaultCheck(SimpleNamespace())
        info = {'name': table, 'is_critical': False, 'record_count': 10, 'completeness': None}
        chk._detect_table_anomalies(dict(info, data_freshness_days=lag))
        hits = [a for a in chk.anomalies if a['category'] == 'database' and a['level'] == 'warning' and '滞后' in a['message']]
        assert len(hits) == expect, (table, lag, hits)
        if hits:
            assert f'本表阈值 {chk._table_max_lag_days(table)} 天' in hits[0]['message']

    def test_concept_detail_exempt_as_long_as_collection_is_disabled(self, tmp_path, monkeypatch):
        """豁免与「采集没开」绑定：生产库里这张表只有 2026-12-21 一次性重建的单日快照（88,790 行），
        tushare_collector.py 里 concept_detail 的线程登记自 2025-06-11 起是注释状态。谁重新启用采集，这条会红，提醒把豁免一并删掉。"""
        DC, base, kline = _mk(tmp_path, monkeypatch)
        chk = DC.DefaultCheck(SimpleNamespace())
        assert chk._table_max_lag_days('astock_market_concept_detail') is None
        pkg = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(DC.__file__))))     # finhack/check/default/ → finhack/
        src = os.path.join(pkg, 'collector', 'tushare', 'tushare_collector.py')
        active = [l for l in open(src, encoding='utf-8').read().splitlines() if not l.lstrip().startswith('#')]
        assert not any("'concept_detail'" in l for l in active), '采集线程已启用：请删掉 TABLE_MAX_LAG_DAYS 里的豁免'
        mk = os.path.join(os.path.dirname(src), 'astockmarket.py')
        assert os.path.exists(src) and os.path.exists(mk), (src, mk)
        assert 'def concept_detail' in open(mk, encoding='utf-8').read()

    def test_key_tables_config_wins(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)
        chk = DC.DefaultCheck(SimpleNamespace())
        assert chk._table_max_lag_days('astock_price_daily') == 3
        chk.KEY_TABLES = dict(chk.KEY_TABLES, astock_price_daily=dict(chk.KEY_TABLES['astock_price_daily'], max_lag_days=9))
        assert chk._table_max_lag_days('astock_price_daily') == 9

    def test_table_status_uses_the_same_threshold(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)

        class _DB:
            def table_exists(self, t, db=None):
                return True

            def select_one(self, sql, db=None):
                if 'COUNT(*)' in sql:
                    return {'cnt': 100}
                return {'min_date': '20261030', 'max_date': '20261030'}      # 距今约 55 天

            def get_table_columns(self, t, db=None):
                return ['ann_date', 'trade_date']

        monkeypatch.setattr(DC, 'DB', _DB())
        chk = DC.DefaultCheck(SimpleNamespace())
        fin = chk._check_table_detail('astock_finance_balancesheet')
        assert fin['max_lag_days'] == 120 and fin['status'] == 'ok' and not any('过期' in i for i in fin['issues'])
        daily = chk._check_table_detail('astock_daily')
        assert daily['max_lag_days'] == 3 and daily['status'] == 'stale', '日频表 55 天没更新仍是过期'
        hk = chk._check_table_detail('hk_daily')
        assert hk['max_lag_days'] is None and hk['status'] == 'ok'

    def test_checkpoints_use_table_threshold(self, tmp_path, monkeypatch):
        import json
        DC, base, kline = _mk(tmp_path, monkeypatch)
        today = dt.date.today()

        def put(table, days):
            d = today - dt.timedelta(days=days)
            p = os.path.join(str(DC.CHECKPOINT_DIR), f'{table}_checkpoint.json')
            with open(p, 'w') as f:
                json.dump({'table': table, 'last_date': d.strftime('%Y%m%d')}, f)

        put('astock_finance_balancesheet', 55)
        put('astock_price_daily', 4)
        put('hk_daily', 9000)
        chk = DC.DefaultCheck(SimpleNamespace())
        cps = {c['table']: c for c in chk._check_checkpoints(str(DC.CHECKPOINT_DIR))}
        assert cps['astock_finance_balancesheet']['status'] == 'ok' and cps['astock_finance_balancesheet']['max_lag_days'] == 120
        assert cps['astock_price_daily']['status'] == 'outdated'
        assert cps['hk_daily']['status'] == 'ok'
        html = chk._html_checkpoints_detail(list(cps.values()))
        rows = {name: row for row in html.split('<tr>')[1:] for name in cps if name in row}
        assert '过期' in rows['astock_price_daily'], '日频表 4 天没更新：状态仍是过期（> 3 天的规则没动）'
        assert 'health-good' in rows['astock_finance_balancesheet'] and '正常' in rows['astock_finance_balancesheet'], '财务表 55 天：进度条与状态都按本表阈值'
        assert 'health-good' in rows['hk_daily'] and '正常' in rows['hk_daily'], '不判滞后的表按正常显示'


# ---------------------------------------------------------------- B16

class TestB16DirToGlobals:
    def test_no_in_dir_left_in_module(self):
        from finhack.check.default import default_check as DC
        assert ' in dir()' not in inspect.getsource(DC), "方法内 'X' in dir() 恒为 False，自定义目录永远不生效"

    def test_custom_cache_dir_is_honored_in_html_detail(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)
        custom = tmp_path / 'elsewhere' / 'klinecache'
        custom.mkdir(parents=True)
        monkeypatch.setattr(DC, 'CACHE_DIR', str(custom))
        chk = DC.DefaultCheck(SimpleNamespace())
        html = chk._html_cache_detail(['cn_stock'], ['A股'])
        assert str(custom) in html, 'HTML 明细的「存储位置」应按项目的 CACHE_DIR 配置，而不是回退值'

    def test_custom_factors_cache_dir_is_honored_in_years_stats(self, tmp_path, monkeypatch):
        DC, base, kline = _mk(tmp_path, monkeypatch)
        custom = tmp_path / 'elsewhere' / 'factors'
        (custom / 'cn_stock' / '1d').mkdir(parents=True)
        (custom / 'cn_stock' / '1d' / 'f1.pkl').write_bytes(b'x')
        monkeypatch.setattr(DC, 'FACTORS_CACHE_DIR', str(custom))
        chk = DC.DefaultCheck(SimpleNamespace())
        assert chk._get_cache_years('cn_stock', '1d'), '自定义 FACTORS_CACHE_DIR 下的因子缓存要被统计到'
