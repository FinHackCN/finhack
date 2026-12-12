# -*- coding: utf-8 -*-
"""走查 B72（2026-12-13）：按代码对账 reconcileByCode——采集器只会「从最大日期往后追加」，数据源事后重述历史 / 中间断采都发现不了。
这里用临时 DuckDB 当采集库、假接口当数据源，验证：差异分类正确、只报告时库不动、apply 后「since 之后 = 数据源、since 之前不动」、
取不到的代码不碰、改完复核为零差异、表名 / 接口名不合法被拒。"""
import os
from types import SimpleNamespace

import pandas as pd
import pytest

pytest.importorskip('duckdb', reason='临时项目用 DuckDB 当采集库；未装则整文件跳过')

TABLE = 'astock_price_adj_factor'
SINCE = '20250919'
# 库里（修复前）的行
DB_ROWS = [
    ('920047.BJ', '20200101', 7.0),                                  # since 之前，数据源是 1.0：给了 since 就不该比、不该改
    ('920047.BJ', '20250919', 433.618),                              # since 之后：数据源已重述成 1.0 → 值不同
    ('920047.BJ', '20251009', 1.0),
    ('920186.BJ', '20250919', 2.0),                                  # 数据源已不返回 → 不动
    ('920305.BJ', '20250919', 3.0),
    ('920305.BJ', '20251231', 3.1),                                  # 数据源只返回到 20250919 → 库里多出来的日期
    ('000001.SZ', '20250919', 1.5),                                  # 与数据源一致 → 不动
    ('000001.SZ', '20250920', 1.6),
    ('600519.SH', '20250919', 2.0),                                  # 接口对它报错 → 不动
]
# 数据源「现在」的样子（日期故意用带横线的写法）
SRC = {
    '920047.BJ': [('2020-01-01', 1.0), ('2025-09-19', 1.0), ('2025-10-09', 1.0), ('2025-12-01', 1.0)],
    '920305.BJ': [('2025-09-19', 3.0)],
    '000001.SZ': [('2025-09-19', 1.5), ('2025-09-20', 1.6)],
    '920186.BJ': [],
}
CODES = sorted(set(r[0] for r in DB_ROWS))


class FakePro:
    def __init__(self):
        self.calls = []

    def adj_factor(self, ts_code=None, **kw):
        self.calls.append(ts_code)
        if ts_code == '600519.SH':
            raise RuntimeError('抱歉，您没有访问该接口的权限')
        return pd.DataFrame([(ts_code, d, f) for d, f in SRC.get(ts_code, [])], columns=['ts_code', 'trade_date', 'adj_factor'])


@pytest.fixture
def project(tmp_path, monkeypatch):
    a = tmp_path / 'p'
    (a / 'data' / 'config').mkdir(parents=True)
    (a / 'data' / 'db').mkdir()
    duck = a / 'data' / 'db' / 'tushare.duckdb'
    (a / 'data' / 'config' / 'db.conf').write_text(f'[tushare]\ntype=duckdb\ndb=tushare\npath={duck}\n', encoding='utf-8')
    (a / 'data' / 'config' / 'ts.conf').write_text('[default]\ndb=tushare\ntoken=TEST\n', encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(a / 'data' / 'config') + os.sep)
    import duckdb
    con = duckdb.connect(str(duck))
    con.execute(f'CREATE OR REPLACE TABLE {TABLE}(ts_code VARCHAR, trade_date VARCHAR, adj_factor DOUBLE)')
    con.executemany(f'INSERT INTO {TABLE} VALUES (?,?,?)', DB_ROWS)
    con.close()
    from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
    yield SimpleNamespace(a=str(a), duck=str(duck))
    for name in ('tushare', 'default'):
        ad = DbAdapterFactory._adapters.pop(name, None)
        if ad is not None:
            try:
                ad.close()
            except Exception:
                pass


def _rows(p):
    import duckdb
    con = duckdb.connect(p.duck, read_only=True)
    try:
        return sorted(con.execute(f'SELECT ts_code, trade_date, adj_factor FROM {TABLE}').fetchall())
    finally:
        con.close()


def _recon(pro, **kw):
    from finhack.collector.tushare.helper import tsSHelper
    return tsSHelper.reconcileByCode(pro, 'adj_factor', TABLE, 'tushare', CODES, sleep=0, **kw)


class TestReconcileByCode:
    def test_report_only_and_table_untouched(self, project):
        before = _rows(project)
        pro = FakePro()
        r = _recon(pro, since=SINCE)
        assert r['codes'] == 5 and r['checked'] == 3 and r['calls'] == 5
        assert r['value_diff'] == ['920047.BJ'] and r['only_src'] == ['920047.BJ'] and r['only_db'] == ['920305.BJ']
        assert r['changed'] == ['920047.BJ', '920305.BJ']                    # 一致的 000001.SZ 不在；取不到的两个也不在
        assert r['empty'] == ['920186.BJ'] and '600519.SH' in r['failed'] and '权限' in r['failed']['600519.SH']
        assert _rows(project) == before                                     # 只报告：库一个字节没动

    def test_apply_makes_since_onward_match_the_source_and_leaves_earlier_rows(self, project):
        pro = FakePro()
        r = _recon(pro, since=SINCE, apply=True)
        after = _rows(project)
        assert sorted(c for c in after if c[0] == '920047.BJ' and c[1] >= SINCE) == \
            [('920047.BJ', '20250919', 1.0), ('920047.BJ', '20251009', 1.0), ('920047.BJ', '20251201', 1.0)]
        assert ('920047.BJ', '20200101', 7.0) in after                       # since 之前的行不动（数据源已不返回那段历史）
        assert [c for c in after if c[0] == '920305.BJ'] == [('920305.BJ', '20250919', 3.0)]   # 多出来的 20251231 行被删
        for code in ('920186.BJ', '000001.SZ', '600519.SH'):                 # 没差异 / 取不到的：原样
            assert sorted(c for c in after if c[0] == code) == sorted(c for c in DB_ROWS if c[0] == code)
        assert r['rows_delete'] == 4 and r['rows_insert'] == 4 and r['after_apply_still_changed'] == []
        assert r['calls'] == 5 + 2                                           # 第一遍 5 个代码 + 复核 2 个有改动的
        assert _recon(FakePro(), since=SINCE)['changed'] == []                # 再对账：没有差异了（幂等）

    def test_without_since_earlier_history_is_compared_too(self, project):
        r = _recon(FakePro())
        assert '920047.BJ' in r['value_diff']                                 # 20200101 库里 7.0、数据源 1.0
        r2 = _recon(FakePro(), apply=True)
        assert ('920047.BJ', '20200101', 1.0) in _rows(project) and r2['after_apply_still_changed'] == []

    def test_bad_names_are_rejected(self, project):
        from finhack.collector.tushare.helper import tsSHelper
        with pytest.raises(ValueError, match='table'):
            tsSHelper.reconcileByCode(FakePro(), 'adj_factor', 'astock_price_adj_factor; DROP TABLE x', 'tushare', CODES, sleep=0)
        with pytest.raises(ValueError, match='api'):
            tsSHelper.reconcileByCode(FakePro(), 'adj_factor(', TABLE, 'tushare', CODES, sleep=0)
        assert len(_rows(project)) == len(DB_ROWS)

    def test_collector_reconcile_reads_args_and_prints_a_report(self, project, monkeypatch, capsys):
        """薄层：tushareCollector.reconcile() 从 args 取 table / api / since / like / limit / apply，接口对象换成假的。
        接口对象与 set_token 都换成假的——绝不在测试里碰用户目录下的真实令牌文件。"""
        import tushare as ts
        from finhack.collector.tushare.tushare_collector import TushareCollector
        pro = FakePro()
        monkeypatch.setattr(ts, 'pro_api', lambda *a, **k: pro)
        monkeypatch.setattr(ts, 'set_token', lambda *a, **k: None)

        def collector(**kw):                          # 真实流程里 args 是 BaseLoader 建好实例后赋上去的
            c = TushareCollector(SimpleNamespace(project_path=project.a))
            c.args = SimpleNamespace(project_path=project.a, request_interval=0, **kw)
            return c

        c = collector(table=TABLE, api='adj_factor', since=SINCE, like='920%.BJ', limit=0, apply='false')
        assert c.reconcile() is True                                          # 只报告也算成功；有差异不算失败
        out = capsys.readouterr().out
        assert '920047.BJ' in out and '920305.BJ' in out and '只报告' in out
        assert all(x.startswith('920') for x in pro.calls) and len(pro.calls) == 3   # like 过滤只剩 3 个 920 代码
        c2 = collector(table=TABLE, api='adj_factor', since=SINCE, like='920%.BJ', limit=0, apply='true')
        assert c2.reconcile() is True                                   # 这 3 个代码都取得到：改库并复核通过
        assert [x for x in _rows(project) if x[0] == '920047.BJ' and x[1] >= SINCE][0][2] == 1.0
        c3 = collector(table=TABLE, api='adj_factor', since=SINCE, like='600519%', limit=0, apply='true')
        assert c3.reconcile() is False                                  # 范围里有取不到的代码：报失败，不碰它
        assert sorted(x for x in _rows(project) if x[0] == '600519.SH') == [('600519.SH', '20250919', 2.0)]
        assert len(pro.calls) == 3 + 5 + 1                          # c：3；c2：3 + 复核有改动的 2 个；c3：1

    def test_collector_reconcile_rejects_bad_like(self, project, monkeypatch):
        import tushare as ts
        from finhack.collector.tushare.tushare_collector import TushareCollector
        monkeypatch.setattr(ts, 'set_token', lambda *a, **k: None)
        c = TushareCollector(SimpleNamespace(project_path=project.a))
        c.args = SimpleNamespace(project_path=project.a, table=TABLE, api='adj_factor', since='', like="x'; DROP TABLE y; --",
                                 limit=0, apply='true', request_interval=0)
        assert c.reconcile() is False
        assert len(_rows(project)) == len(DB_ROWS)


class TestColumnProbePortability:
    """12-13 端到端验证踩到的：框架的 SQLite 适配器对 0 行结果不带回列名（它把结果转成字典列表再建表），
    所以取列名不能用 `WHERE 1=0`；生产采集库就是 SQLite。这里用真实的 SQLite 适配器 + 临时库复现。"""

    @pytest.fixture
    def sqlite_project(self, tmp_path, monkeypatch):
        a = tmp_path / 'sp'
        (a / 'data' / 'config').mkdir(parents=True)
        (a / 'data' / 'db').mkdir()
        sq = a / 'data' / 'db' / 'tushare.sqlite'
        (a / 'data' / 'config' / 'db.conf').write_text(f'[tushare]\ntype=sqlite\ndb=tushare\npath={sq}\n', encoding='utf-8')
        (a / 'data' / 'config' / 'ts.conf').write_text('[default]\ndb=tushare\ntoken=TEST\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(a / 'data' / 'config') + os.sep)
        import sqlite3
        con = sqlite3.connect(str(sq))
        con.execute(f'CREATE TABLE {TABLE}(ts_code TEXT, trade_date TEXT, adj_factor FLOAT)')
        con.executemany(f'INSERT INTO {TABLE} VALUES (?,?,?)', DB_ROWS)
        con.commit()
        con.close()
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        yield SimpleNamespace(a=str(a))
        for name in ('tushare', 'default'):
            ad = DbAdapterFactory._adapters.pop(name, None)
            if ad is not None:
                try:
                    ad.close()
                except Exception:
                    pass

    def test_where_1_0_really_has_no_columns_on_the_sqlite_adapter(self, sqlite_project):
        from finhack.library.db import DB
        assert list(DB.select_to_df(f'SELECT * FROM {TABLE} WHERE 1=0', 'tushare').columns) == []      # 复现前提

    def test_reconcile_works_on_the_sqlite_adapter(self, sqlite_project):
        from finhack.collector.tushare.helper import tsSHelper
        r = tsSHelper.reconcileByCode(FakePro(), 'adj_factor', TABLE, 'tushare', CODES, since=SINCE, sleep=0)
        assert r['checked'] == 3 and r['changed'] == ['920047.BJ', '920305.BJ'] and r['empty'] == ['920186.BJ']
        r2 = tsSHelper.reconcileByCode(FakePro(), 'adj_factor', TABLE, 'tushare', ['920047.BJ', '920305.BJ'], since=SINCE, apply=True, sleep=0)
        assert r2['after_apply_still_changed'] == [] and r2['rows_delete'] == 4 and r2['rows_insert'] == 4
