# -*- coding: utf-8 -*-
"""tushare 采集器全面核查修复的对赌（2026-12-21，5000 积分账号实测 + 生产日志）。

T7 限流措辞：tushare 现在说「频率超限(500次/分钟)/(5次/天)/(10次/小时)」，采集器各处只认旧的「每分钟最多访问/每天最多访问」
   → 限流全被当未知异常 10×15 秒重试 + 告警，日配额被重试烧光（12-21 生产日志 890 条 ERROR 的主因）。
T1 补列：getDataWithLastDate 走 DB.to_sql 绕过 safe_to_sql 的补列 → us_tycr/us_tbr 新增列后每天写失败，表停更 10 个月。
T5 wz_index：无参整表替换只拿到最早 3000 行 → 表自 2026-01 停更。
T10 fut_holding：按日取单次上限 2000（实测正好 4000 行）→ 截断，改按交易所分批。
T12 index_member：fileds= 拼写错误、10 次失败后 while True 无 break、staticmethod 里引用 self.func。
T13 fx_obasic：69 行被默认 min_records=100 每天误拦。
T14 stock_company 漏 BSE。
T2 index_basic：无参一次取被 8000 行上限截断 → 按 market 分批，撞上限再按 category 拆分。
全部假接口 + 打桩，不联网、不碰生产库。"""
import datetime
import sys
import types

import pandas as pd
import pytest

import finhack.library.monitor as M
from finhack.collector.tushare import helper as H
from finhack.collector.tushare.helper import tsSHelper
from finhack.library.user_error import rate_limit_kind

NEW = {
    'minute': '抱歉，您访问接口(pledge_detail)频率超限(500次/分钟)，具体频次详情：https://tushare.pro/document/1?doc_id=108。',
    'day': '抱歉，您访问接口(hk_daily)频率超限(5次/天)，具体频次详情：https://tushare.pro/document/1?doc_id=108。',
    'hour': '抱歉，您访问接口(report_rc)频率超限(10次/小时)，具体频次详情：https://tushare.pro/document/1?doc_id=108。',
}
OLD = {'minute': '抱歉，您每分钟最多访问该接口500次', 'day': '抱歉，您每天最多访问该接口1次', 'hour': '抱歉，您每小时最多访问该接口10次'}


# ---------------------------- T7：限流分类 ----------------------------
@pytest.mark.parametrize('kind', ['minute', 'day', 'hour'])
def test_rate_limit_kind_recognizes_new_and_old_wording(kind):
    assert rate_limit_kind(NEW[kind]) == kind
    assert rate_limit_kind(OLD[kind]) == kind
    assert tsSHelper.rate_limit_kind(Exception(NEW[kind])) == kind


def test_rate_limit_kind_day_before_minute_and_non_limit():
    """「频率超限(5次/天)」同时含「频率超限」与「次/天」→ 必须判天；权限/接口名错/普通异常不是限流。"""
    assert rate_limit_kind(NEW['day']) == 'day'
    for msg in ('boom', '抱歉，您没有接口(cb_price_chg)访问权限，权限的具体详情访问：https://tushare.pro/document/1?doc_id=108。',
                '请指定正确的接口名', '抱歉，您没有访问该接口的权限'):
        assert rate_limit_kind(msg) == ''


def test_monitor_stops_immediately_on_new_daily_quota_wording(monkeypatch):
    calls, sleeps = [], []
    monkeypatch.setattr(M.time, 'sleep', lambda s: sleeps.append(s))
    monkeypatch.setattr(M.alert, 'send', lambda *a, **k: None)

    def boom():
        calls.append(1)
        raise Exception(NEW['day'])
    M.tsMonitor(boom).__get__(None, object)()
    assert len(calls) == 1 and sleeps == [], '日配额用完还重试 = 把配额烧光'


def test_monitor_backs_off_on_new_minute_wording(monkeypatch):
    calls, sleeps = [], []
    monkeypatch.setattr(M.time, 'sleep', lambda s: sleeps.append(s))
    monkeypatch.setattr(M.alert, 'send', lambda *a, **k: None)

    def boom():
        calls.append(1)
        if len(calls) < 3:
            raise Exception(NEW['minute'])
        return 'ok'
    assert M.tsMonitor(boom).__get__(None, object)() == 'ok'
    assert len(calls) == 3 and sleeps == [15, 30], '分钟级限流应指数退避后重试成功'


def test_daily_quota_regex_matches_new_wording(monkeypatch):
    runtime = types.ModuleType('runtime'); constant = types.ModuleType('runtime.constant')
    runtime.constant = constant
    constant.CHECKPOINT_DIR = '/tmp/ft_tushare_audit_checkpoint'      # astockprice 顶层要用的 runtime 常量
    monkeypatch.setitem(sys.modules, 'runtime', runtime)
    monkeypatch.setitem(sys.modules, 'runtime.constant', constant)
    from finhack.collector.tushare.tushare_collector import is_daily_quota_error
    assert is_daily_quota_error(NEW['day']) and is_daily_quota_error(OLD['day'])
    assert not is_daily_quota_error(NEW['minute'])


# ---------------------------- T1：补列 ----------------------------
def test_getDataWithLastDate_writes_through_safe_to_sql(monkeypatch):
    today = datetime.datetime.now().strftime('%Y%m%d')

    class Pro:
        def us_tycr(self, date):            # filed='date' → helper 用 f(date=day)
            return pd.DataFrame({'date': [date], 'm1': [4.0], 'm4': [4.1]})   # m4 = 接口新增列
    written = {}
    monkeypatch.setattr(tsSHelper, 'getLastDateAndDelete', staticmethod(lambda **kw: today))
    monkeypatch.setattr(H.DB, 'safe_to_sql', lambda df, table, db, **kw: written.update(df=df, table=table, kw=kw))
    monkeypatch.setattr(H.DB, 'to_sql', lambda *a, **k: pytest.fail('绕过 safe_to_sql：接口新增列时写入必失败（us_tycr 停更 10 个月的根因）'))
    tsSHelper.getDataWithLastDate(Pro(), 'us_tycr', 'econo_us_tycr', 'default', 'date')
    assert written['table'] == 'econo_us_tycr' and list(written['df'].columns) == ['date', 'm1', 'm4']
    assert written['kw']['if_exists'] == 'append'


def test_getDataWithLastDate_stops_on_new_daily_quota(monkeypatch):
    calls = []

    class Pro:
        def hk_daily(self, trade_date):
            calls.append(trade_date)
            raise Exception(NEW['day'])
    monkeypatch.setattr(tsSHelper, 'getLastDateAndDelete', staticmethod(lambda **kw: '20260101'))
    monkeypatch.setattr(H.time, 'sleep', lambda s: pytest.fail('日配额用完不该 sleep 重试'))
    monkeypatch.setattr(H.alert, 'send', lambda *a, **k: pytest.fail('日配额用完不该告警'))
    tsSHelper.getDataWithLastDate(Pro(), 'hk_daily', 'hstock_daily', 'default')
    assert len(calls) == 1


def test_getDataWithLastDate_minute_limit_sleeps_and_continues(monkeypatch):
    calls, sleeps, written = [], [], []

    class Pro:
        def hk_daily(self, trade_date):
            calls.append(trade_date)
            if len(calls) < 3:
                raise Exception(NEW['minute'])
            return pd.DataFrame({'ts_code': ['00700.HK'], 'trade_date': [trade_date]})
    monkeypatch.setattr(tsSHelper, 'getLastDateAndDelete', staticmethod(lambda **kw: datetime.datetime.now().strftime('%Y%m%d')))
    monkeypatch.setattr(H.time, 'sleep', lambda s: sleeps.append(s))
    monkeypatch.setattr(H.DB, 'safe_to_sql', lambda df, table, db, **kw: written.append(len(df)))
    tsSHelper.getDataWithLastDate(Pro(), 'hk_daily', 'hstock_daily', 'default')
    assert len(calls) == 3 and sleeps == [15, 15] and written == [1]


# ---------------------------- T5 / T13 ----------------------------
def test_wz_index_is_incremental_not_full_replace(monkeypatch):
    from finhack.collector.tushare import econo as E
    seen = {}
    monkeypatch.setattr(tsSHelper, 'getDataWithLastDate',
                        staticmethod(lambda pro, api, table, db, filed='trade_date', ts_code='': seen.update(api=api, table=table, filed=filed)))
    monkeypatch.setattr(tsSHelper, 'getDataAndReplace', staticmethod(lambda *a, **k: pytest.fail('wz_index 仍走无参整表替换（只拿到最早 3000 行）')))
    E.tsEcono.wz_index(object(), 'default')
    assert seen == {'api': 'wz_index', 'table': 'econo_wz_index', 'filed': 'date'}


def test_fx_obasic_uses_small_table_threshold(monkeypatch):
    from finhack.collector.tushare import fx as F
    seen = {}
    monkeypatch.setattr(tsSHelper, 'getDataAndReplace', staticmethod(lambda pro, api, table, db, **kw: seen.update(kw=kw)))
    F.tsFX.fx_basic(object(), 'default')
    assert seen['kw'].get('min_records') == 10, '外汇基础币种只有 ~70 行，默认 100 每天误拦'


# ---------------------------- T12：index_member ----------------------------
def test_index_member_bounded_retries_and_fields_param(monkeypatch):
    from finhack.collector.tushare import astockindex as I
    calls = []

    class Pro:
        def index_member(self, **kw):
            calls.append(kw)
            raise Exception('服务器开小差')
    monkeypatch.setattr(I.time, 'sleep', lambda s: None)
    monkeypatch.setattr(I.DB, 'select_to_df', lambda sql, db: pd.DataFrame({'index_code': ['801010.SI']}))
    monkeypatch.setattr(I.DB, 'get_adapter', lambda db: None)
    monkeypatch.setattr(I.alert, 'send', lambda *a, **k: None)
    replaced = []
    monkeypatch.setattr(tsSHelper, 'replaceTable', staticmethod(lambda table, db: replaced.append(table) or True))
    assert I.tsAStockIndex.index_member(Pro(), 'default') is False
    assert len(calls) == 11, '1 次 + 10 次重试后必须结束（原来 while True 无 break，空转到 12 小时线程上限）'
    assert replaced == []
    assert 'fields' in calls[0] and 'fileds' not in calls[0]


# ---------------------------- T2：index_basic 分批 ----------------------------
MARKETS = ['SSE', 'SZSE', 'CSI', 'CNI', 'BSE', 'SW', 'CICC', 'OTH', 'MSCI', 'HZ']


def test_index_basic_splits_by_market_then_category(monkeypatch):
    from finhack.collector.tushare import astockindex as I
    calls = []

    def fake_callApi(pro, api, **kw):
        calls.append(kw)
        m = kw.get('market')
        if 'category' in kw:
            return pd.DataFrame({'ts_code': [f'{m}_{kw["category"]}'], 'market': [m], 'category': [kw['category']]}), ''
        if m == 'CSI':   # 撞 8000 上限
            return pd.DataFrame({'ts_code': [f'9{i:05d}.CSI' for i in range(8000)], 'market': 'CSI',
                                 'category': ['债券指数'] * 4000 + ['主题指数'] * 4000}), ''
        if m in ('SSE', 'SZSE'):
            return pd.DataFrame({'ts_code': [f'000001.{m}'], 'market': [m], 'category': ['规模指数']}), ''
        return pd.DataFrame(columns=['ts_code', 'market', 'category']), ''
    monkeypatch.setattr(tsSHelper, 'callApi', staticmethod(fake_callApi))
    monkeypatch.setattr(I.time, 'sleep', lambda s: None)
    saved = {}
    monkeypatch.setattr(tsSHelper, 'replaceWithData',
                        staticmethod(lambda api, table, db, data, min_records=100: saved.update(data=data, table=table) or True))
    assert I.tsAStockIndex.index_basic(object(), 'default') is True
    assert [c['market'] for c in calls if 'category' not in c] == MARKETS
    assert set((c['market'], c['category']) for c in calls if 'category' in c) == {('CSI', '债券指数'), ('CSI', '主题指数')}
    d = saved['data']
    # CSI 撞上限后用 category 二次拆分的结果替换（2 类各 1 行），不再用被截断的 8000 行；SSE/SZSE 各 1 行
    assert saved['table'] == 'astock_index_basic' and len(d) == 4 and d['ts_code'].is_unique


def test_index_basic_does_not_replace_when_a_market_fails(monkeypatch):
    from finhack.collector.tushare import astockindex as I

    def fake_callApi(pro, api, **kw):
        if kw.get('market') == 'CSI':
            return None, NEW['day']
        return pd.DataFrame({'ts_code': [kw['market']], 'market': [kw['market']], 'category': ['x']}), ''
    monkeypatch.setattr(tsSHelper, 'callApi', staticmethod(fake_callApi))
    monkeypatch.setattr(I.time, 'sleep', lambda s: None)
    monkeypatch.setattr(tsSHelper, 'replaceWithData', staticmethod(lambda *a, **k: pytest.fail('有市场取数失败时不得用残缺清单替换全表')))
    assert I.tsAStockIndex.index_basic(object(), 'default') is False


# ---------------------------- T10：fut_holding 分交易所 ----------------------------
EXCH = ['CFFEX', 'SHFE', 'DCE', 'CZCE', 'INE', 'GFEX']


def test_fut_holding_splits_by_exchange(monkeypatch):
    from finhack.collector.tushare import futures as F
    today = datetime.datetime.now().strftime('%Y%m%d')
    monkeypatch.setattr(tsSHelper, 'getLastDateAndDelete', staticmethod(lambda *a, **k: today))
    calls, written = [], []

    def fake_fetch(pro, api, day, **extra):
        calls.append((api, extra))
        return pd.DataFrame({'trade_date': [day], 'symbol': ['IF2601'], 'exchange': [extra['exchange']]}), ''
    monkeypatch.setattr(tsSHelper, 'fetchTradeDateData', staticmethod(fake_fetch))
    monkeypatch.setattr(F.DB, 'safe_to_sql', lambda df, table, db, **kw: written.append(len(df)))
    monkeypatch.setattr(F.time, 'sleep', lambda s: None)
    assert F.tsFuntures.fut_holding(object(), 'default') is True
    assert len(calls) == 6 and [c[1]['exchange'] for c in calls] == EXCH and written == [1] * 6


def test_fut_holding_stops_on_daily_quota(monkeypatch):
    from finhack.collector.tushare import futures as F
    today = datetime.datetime.now().strftime('%Y%m%d')
    monkeypatch.setattr(tsSHelper, 'getLastDateAndDelete', staticmethod(lambda *a, **k: today))
    calls = []
    monkeypatch.setattr(tsSHelper, 'fetchTradeDateData', staticmethod(lambda pro, api, day, **extra: (calls.append(extra) or (None, NEW['day']))))
    monkeypatch.setattr(F.time, 'sleep', lambda s: None)
    monkeypatch.setattr(F.DB, 'safe_to_sql', lambda *a, **k: pytest.fail('配额用完不该写'))
    F.tsFuntures.fut_holding(object(), 'default')
    assert len(calls) == 1


# ---------------------------- T14：stock_company 加 BSE ----------------------------
def test_stock_company_fetches_bse(monkeypatch):
    from finhack.collector.tushare import astockbasic as B
    ex, written = [], []

    class Pro:
        def stock_company(self, **kw):
            ex.append(kw['exchange'])
            return pd.DataFrame({'ts_code': [f'920001.{kw["exchange"][:2]}'], 'exchange': [kw['exchange']], 'setup_date': ['20201101']})
    monkeypatch.setattr(B.DB, 'get_adapter', lambda db: object())
    monkeypatch.setattr(B.DB, 'exec', lambda *a, **k: None)
    monkeypatch.setattr(B.DB, 'safe_to_sql', lambda df, table, db, **kw: written.append((len(df), kw.get('if_exists'))))
    monkeypatch.setattr(B.DB, 'table_exists', lambda *a, **k: True)
    monkeypatch.setattr(tsSHelper, 'replaceTable', staticmethod(lambda *a, **k: True))
    assert B.tsAStockBasic.stock_company(Pro(), 'default') is True
    assert ex == ['SZSE', 'SSE', 'BSE'], '北交所上市公司原来漏抓'
    assert written == [(1, 'replace'), (1, 'append'), (1, 'append')]
