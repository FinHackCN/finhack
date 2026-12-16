# -*- coding: utf-8 -*-
"""v18（2026-12-15 晚）：用户裁决「登记未修的能修就修」——B143 / B145 / B146 / B155 / B144。

  B145  factor init 不带 codes= 时按全市场股票列表取标的，不看有没有行情文件：`collector run --vendor=akshare limit=50`
        之后直接 factor init，5,000 多只没行情的逐只逐年「读取…失败: No such file」，两万多行噪音、白占进程。
        现在：先按「codebased/{market}/{freq} 任一年份目录里有该标的的行情文件」过滤，一句汇总。
"""
import os

import pytest


class TestB145SkipCodesWithoutKlines:
    def _helper(self):
        from finhack.factor.default.baseFields import _codes_without_klines
        return _codes_without_klines

    def test_codes_without_any_file_are_reported(self, tmp_path):
        f = self._helper()
        kb = tmp_path / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d'
        (kb / '2024').mkdir(parents=True)
        (kb / '2024' / '600000.SH.csv').write_text('x')
        import pandas as pd
        pd.DataFrame({'time': ['2024-01-02'], 'code': ['600000.SH'], 'close': [1.0]}).to_parquet(kb / '2024.parquet')
        # 【v19】年分片 parquet 里的 code 列也算「有行情」（原来这里放的是读不出来的假文件；读不出 code 列时按「不知道」、不过滤）
        (kb / '2025').mkdir()
        (kb / '2025' / '000001.SZ.parquet').write_text('x')
        (kb / '_quarantine').mkdir()                                # 非年份目录不看
        (kb / '_quarantine' / '999999.SH.csv').write_text('x')
        assert f(tmp_path / 'market', 'cn_stock', '1d', ['600000.SH', '000001.SZ', '999999.SH', '300750.SZ']) == ['999999.SH', '300750.SZ']
        assert f(tmp_path / 'market', 'cn_stock', '1d', ['600000.SH', '000001.SZ']) == []

    def test_no_dir_or_no_files_means_no_filtering(self, tmp_path):
        f = self._helper()
        assert f(tmp_path / 'market', 'cn_stock', '1d', ['600000.SH']) == []           # 目录不存在：保留原报错路径
        (tmp_path / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024').mkdir(parents=True)
        (tmp_path / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024.parquet').write_text('x')
        assert f(tmp_path / 'market', 'cn_stock', '1d', ['600000.SH']) == []           # 一个标的文件都没有：也不过滤

    def test_init_base_fields_filters_and_summarises(self, tmp_path, monkeypatch):
        """列表 3 只、只有 1 只有行情：只处理那 1 只，并打一句汇总（修前：3 只都进池子、2 只各报 N 年「读取失败」）。"""
        import pandas as pd
        from finhack.factor.default import baseFields as bf
        kb = tmp_path / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / '2024'
        kb.mkdir(parents=True)
        (kb / '600000.SH.csv').write_text('2024-01-02 09:30:00,600000.SH,1,1,1,1,10,10\n')
        seen = {}

        class DI:
            project_path = data_dir = market_data_dir = factors_data_dir = str(tmp_path / 'data')

            def __init__(self, project_path=None):
                pass

            def get_stock_list(self, market=None, use_cache=False):
                return pd.DataFrame({'code': ['600000.SH', '000001.SZ', '300750.SZ']})

        def fake_di(project_path=None, *a, **k):
            di = DI()
            di.project_path = str(tmp_path)
            di.data_dir = di.factors_data_dir = str(tmp_path / 'data')
            di.market_data_dir = str(tmp_path / 'data' / 'market')      # 与 DataInterface 同口径：data/market
            return di

        import finhack.library.data as data_mod
        monkeypatch.setattr(data_mod, 'DataInterface', fake_di)
        captured = []

        def pool(cls, *a, **k):
            captured.append(k)
            return _FakePool([('600000.SH', 'ok', 1)])

        monkeypatch.setattr(bf.mp, 'get_context', lambda m: types_simple(Pool=pool))
        logs = []
        res = bf.init_base_fields('cn_stock', project_path=str(tmp_path), process_num=1, log=logs.append)
        assert res['ok'] == 1 and res['codes'] == 1
        # 【v19】不带 start_date = 全部历史：起点取行情里最早的年份（原来传 None，DataInterface 缺省只取 2024 年起）
        assert captured and captured[0]['initargs'][1:] == ('cn_stock', '1d', '20240101', None)
        assert any('3 只' in l and '2 只' in l and '已跳过' in l for l in logs), logs
        assert not any('读取' in l and '失败' in l for l in logs)


class _FakePool:
    def __init__(self, results):
        self.results = results

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def imap_unordered(self, fn, codes, chunksize=8):
        assert list(codes) == ['600000.SH']                       # 修前：3 只都进了池子
        return iter(self.results)


def types_simple(**kw):
    return type('_Ctx', (), kw)()


# ---------------------------------------------------------------- B146
class TestB146AutoCreateFrameworkTables:
    """自建 MySQL 没导 database/finhack_structure.sql 时，trainer / factor analys 原来静默丢记录（1146 + rc 0）。
    现在 recorder.ensure_tables / analys / preCheck 用到框架表之前先把缺的表按同一份 SQL 补建。"""

    def _schema(self):
        import importlib
        import finhack.library.schema as S
        importlib.reload(S)                                   # 清掉进程级 _DONE 缓存
        return S

    def test_structure_file_yields_only_create_table_statements(self):
        from finhack.library.schema import structure_statements, structure_sql_path
        stmts = structure_statements(open(structure_sql_path(), encoding='utf-8').read())
        names = [t for t, _ in stmts]
        assert names == ['auto_train', 'backtest', 'factors_analysis', 'factors_list', 'factors_mining', 'rqalpha']
        assert all(s.upper().startswith('CREATE TABLE') for _, s in stmts)
        assert not any('DROP TABLE' in s.upper() for _, s in stmts)           # dump 里的 DROP / SET 一律不执行

    def _fake_db(self, monkeypatch, S, existing=(), unreachable=False):
        import pandas as pd
        calls = {'exec': [], 'select': []}
        existing = set(existing)

        class FakeDB:
            @staticmethod
            def select_to_df(sql, connection='default'):
                calls['select'].append(sql)
                if unreachable:
                    raise RuntimeError('MySQL 不可达')
                if 'information_schema.tables' in sql:
                    t = sql.split("table_name='")[1].rstrip("'")
                    return pd.DataFrame({'table_name': [t]}) if t in existing else pd.DataFrame()
                return pd.DataFrame({'1': [1]})

            @staticmethod
            def exec(sql, connection='default'):
                calls['exec'].append(sql)
                if 'CREATE TABLE' in sql.upper():
                    existing.add(sql.split('`')[1])            # 建完就「存在」了，和真库一致

        monkeypatch.setattr(S, 'DB', FakeDB)                      # schema 模块在 import 时绑定了 DB 对象，补丁打在它身上
        return calls

    def test_missing_tables_are_created_once_and_only_those_asked(self, monkeypatch):
        S = self._schema()
        calls = self._fake_db(monkeypatch, S, existing={'auto_train', 'backtest'})
        logs = []
        res = S.ensure_structure_tables(only=['factors_analysis'], log=logs.append)
        assert res['created'] == ['factors_analysis'] and len(calls['exec']) == 1
        assert calls['exec'][0].startswith('CREATE TABLE `factors_analysis`')
        assert logs and '自动建好' in logs[0]
        res2 = S.ensure_structure_tables(only=['factors_analysis'])           # 进程内只做一次
        assert res2.get('cached') and len(calls['exec']) == 1
        res3 = S.ensure_structure_tables()                                      # 全部表：只补剩下的
        assert sorted(res3['created']) == ['factors_list', 'factors_mining', 'rqalpha']

    def test_unreachable_mysql_is_reported_not_cached(self, monkeypatch):
        S = self._schema()
        calls = self._fake_db(monkeypatch, S, unreachable=True)
        res = S.ensure_structure_tables()
        assert '不可达' in res['error'] and calls['exec'] == []
        assert not S._DONE                                                    # 连接恢复后下次还要能补建

    def test_recorder_ensures_structure_before_altering(self, monkeypatch):
        import pandas as pd
        import finhack.trainer.recorder as R
        import finhack.library.schema as S
        seen = []
        monkeypatch.setattr(S, 'ensure_structure_tables', lambda *a, **k: seen.append((a, k)) or {'created': []})
        monkeypatch.setattr(R.DB, 'select_to_df', lambda *a, **k: pd.DataFrame())
        monkeypatch.setattr(R.DB, 'exec', lambda *a, **k: None)
        R.ensure_tables()
        assert seen and seen[0] == ((), {}), seen                              # 先补框架表（全部），再做自己的建表 / 加列


# ---------------------------------------------------------------- B155
class TestB155GplearnSklearn16:
    """gplearn 0.4.2 × scikit-learn ≥ 1.6：取 tags 时 TransformerMixin.__sklearn_tags__ 的 super() 没有实现者 → fit 第一步就崩。
    finhack 在 gplearn() 入口给三个估计器类补不依赖 super() 的 __sklearn_tags__、删掉旧的 _more_tags。"""

    def test_patch_makes_get_tags_and_fit_work(self):
        pytest.importorskip('gplearn')
        from gplearn.genetic import SymbolicTransformer as _ST
        sklearn = pytest.importorskip('sklearn')
        from sklearn.utils import get_tags
        from finhack.factor.default.factorMining import factorMining
        if tuple(int(x) for x in sklearn.__version__.split('.')[:2]) < (1, 6):
            pytest.skip('scikit-learn < 1.6 不需要补丁')
        est = _ST(population_size=20, generations=2, hall_of_fame=5, n_components=2,
                                     random_state=0, n_jobs=1, verbose=0)
        assert factorMining._gplearn_sklearn_compat() is True          # 修前：没有这个方法 → AttributeError
        assert get_tags(est).transformer_tags is not None              # 修前：'super' object has no attribute '__sklearn_tags__'
        assert factorMining._gplearn_sklearn_compat() is True          # 幂等
        import numpy as np
        rng = np.random.default_rng(0)
        X = rng.normal(size=(120, 4))
        y = X[:, 0] * 2 - X[:, 1] + 0.1 * rng.normal(size=120)
        est.fit(X, y)                                                 # 修前：fit 第一步 _validate_data 就崩
        assert est.transform(X[:5]).shape == (5, 2)


# ---------------------------------------------------------------- B144
def _kline_layout(root):
    """root/data/market/kline/codebased/cn_stock/1d/{2024,2025}/<code>.csv（无表头）+ 股票列表文件。"""
    for year, days in ((2024, ('2024-01-02', '2024-01-03', '2024-01-04')), (2025, ('2025-01-02', '2025-01-03'))):
        d = root / 'data' / 'market' / 'kline' / 'codebased' / 'cn_stock' / '1d' / str(year)
        d.mkdir(parents=True)
        for code in ('600000.SH', '000001.SZ'):
            (d / f'{code}.csv').write_text(''.join(f'{day} 09:30:00+08:00,{code},1,1,1,1,10,10\n' for day in days))
    ref = root / 'data' / 'market' / 'reference' / 'cn_stock'
    ref.mkdir(parents=True)
    (ref / 'cn_stock_list.csv').write_text('code,name\n600000.SH,a\n000001.SZ,b\n')
    return root / 'data' / 'market' / 'kline'


class TestB144CheckFileMode:
    """`finhack check` 只统计采集库：免费源默认落文件的项目里矩阵全是「-」、报「数据库不存在」与「股票列表仅 0 只」。
    现在采集库不存在 / 没有表时按 data/market/kline/ 的行情文件填同一张矩阵，标签写明文件口径。"""

    def test_file_mode_market_stats(self, tmp_path):
        from finhack.check.default.default_check import DefaultCheck
        fm = DefaultCheck._file_mode_market_stats(_kline_layout(tmp_path))
        s = fm['cn_stock']
        assert s['codes'] == 2 and s['years'] == 2 and s['records'] == 2 * 3 + 2 * 2
        assert s['min_date'] == '20240102' and s['max_date'] == '20250103'
        assert DefaultCheck._file_mode_market_stats(tmp_path / 'nope') == {}

    def test_check_database_in_file_mode_fills_the_matrix(self, tmp_path, monkeypatch):
        import os
        from types import SimpleNamespace
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        from finhack.library.db import DB
        from finhack.check.default import default_check as DC
        kline = _kline_layout(tmp_path)
        cfg = tmp_path / 'config'
        cfg.mkdir()
        (cfg / 'db.conf').write_text(f'[tushare]\ntype=sqlite\ndb=tushare\npath={tmp_path}/data/db/tushare.sqlite\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        monkeypatch.setattr(DC, 'BASE_DIR', str(tmp_path))
        monkeypatch.setattr(DC, 'DATA_DIR', str(tmp_path / 'data'))
        monkeypatch.setattr(DC, 'KLINE_DIR', str(kline))
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_database()
        rep = chk.report['data']
        assert rep['status'] == 'not_found' and rep['mode'] == 'files'            # 修前：status not_found、矩阵全「-」
        db = chk.market_stats['cn_stock']['database']
        assert db['file_mode'] and db['tables'] == 2 and db['records'] == 10 and db['max_date'] == '20250103'
        assert 'factors' in chk.market_stats['cn_stock'] and 'health' in chk.market_stats['cn_stock']   # 完整结构，后面的因子统计不 KeyError
        chk._check_data_coverage()
        kinds = {(a['level'], a['category'], a['item']) for a in chk.anomalies}
        assert ('warning', 'coverage', 'astock_basic') not in kinds               # 修前：恒报「股票列表仅 0 只」
        assert ('info', 'coverage', 'market_list_files') in kinds

    def test_health_score_in_file_mode_does_not_deduct_for_missing_db(self, tmp_path, monkeypatch):
        """B178（2026-12-16，重拍文档截图时发现）：上面把矩阵改成文件口径了，但打分还按「status != ok」扣 30 分——
        没有采集库的项目（免费源默认落文件）`finhack check` 恒为 70 分、health_issues 写「数据库状态异常」。"""
        import os
        from types import SimpleNamespace
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        from finhack.library.db import DB
        from finhack.check.default import default_check as DC
        kline = _kline_layout(tmp_path)
        cfg = tmp_path / 'config'
        cfg.mkdir()
        (cfg / 'db.conf').write_text(f'[tushare]\ntype=sqlite\ndb=tushare\npath={tmp_path}/data/db/tushare.sqlite\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        monkeypatch.setattr(DC, 'BASE_DIR', str(tmp_path))
        monkeypatch.setattr(DC, 'DATA_DIR', str(tmp_path / 'data'))
        monkeypatch.setattr(DC, 'KLINE_DIR', str(kline))
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_database()
        assert chk.report['data']['status'] == 'not_found' and chk.report['data']['mode'] == 'files'
        chk.anomalies = getattr(chk, 'anomalies', [])
        chk._calculate_health_score()
        assert chk.report['health_score'] == 100 and chk.report['health_issues'] == [], chk.report['health_issues']   # 修前：70 / ['数据库状态异常']
        # 真按库口径跑而库状态不对时，照旧扣分
        chk.report['data']['mode'] = 'db'
        chk.report['data']['file_mode'] = {}
        chk._calculate_health_score()
        assert chk.report['health_score'] == 70 and chk.report['health_issues'] == ['数据库状态异常']

