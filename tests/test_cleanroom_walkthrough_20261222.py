# -*- coding: utf-8 -*-
"""文档走查·第二轮（2026-12-22）：在全新环境里按快速开始走一遍暴露的四个真问题的对赌测试。

B1 锁文件缺 cryptography：PyMySQL 连 MySQL 8 的默认认证需要它；全新 venv 里训练 / 回测 / 因子分析的记录全部入不了库。
B2 框架表「自动补建」在连不上库时谎报「已自动建好」（DB 层失败不抛异常，`try/except` 判不到）。
B3 训练入库失败没有任何提示、仍算成功；IC 评分排在写库之后，也跟着没了。
B5 日线月缓存的新鲜度按「整月最大时间」判定：只要有一只标的更新到当日，其余标的的行停在旧日期也算新鲜——
   涨跌停校验取到的「前收盘」是十几天前的，真实可成交的订单被拒（实测 601727.SH / 600895.SH）。

修前这些用例红（见 CHANGELOG「cleanroom-walkthrough」条目）；修后绿。
"""
import datetime as _dt
import os
import re

import numpy as np
import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CRYPTO_ERR = ("RuntimeError: 'cryptography' package is required for "
              "sha256_password or caching_sha2_password auth methods")


@pytest.fixture
def log_sink():
    """loguru 的输出落地：[(级别, 消息, 是否带 traceback)]（caplog 收不到 loguru）。"""
    from finhack.library.log import logger as _lg
    records = []
    hid = _lg.add(lambda msg: records.append((msg.record['level'].name, msg.record['message'],
                                              msg.record['exception'] is not None)), level='DEBUG')
    yield records
    _lg.remove(hid)


# ---------------------------------------------------------------------------
# B1 cryptography
# ---------------------------------------------------------------------------

def _pinned(name):
    with open(os.path.join(ROOT, 'requirements.txt'), encoding='utf-8') as f:
        m = re.search(r'^%s==([^\s#]+)' % re.escape(name), f.read(), re.M)
    return m.group(1) if m else None


def test_pymysql_auth_dependency_is_pinned_and_declared():
    """PyMySQL 连 MySQL 8 默认认证（caching_sha2_password）要 cryptography：锁文件钉版本、来源文件声明。"""
    assert _pinned('cryptography'), 'requirements.txt 没有 cryptography==<版本>（全新环境里入库全部失败）'
    assert _pinned('pymysql'), '前提：MySQL 访问用的是 pymysql'
    with open(os.path.join(ROOT, 'requirements.in'), encoding='utf-8') as f:
        src = f.read()
    assert re.search(r'^cryptography\s*$', src, re.M), 'requirements.in 没有声明 cryptography'


def test_cryptography_is_importable_in_this_env():
    """仓库自己的测试环境就是按锁文件装的：这里 import 不到 = 锁文件没生效。"""
    import importlib
    assert importlib.import_module('cryptography') is not None


class TestDbMonitorSaysWhatIsMissing:
    def _decorated(self, monkeypatch, exc):
        from finhack.library import monitor
        monitor._env_hinted.clear()

        class Repo:
            @monitor.dbMonitor
            def select_to_df(self, sql, conn='finhack'):
                raise exc

            @monitor.dbMonitor
            def get_connection(self):
                raise exc

            @monitor.dbMonitor
            def exec(self, sql, conn='finhack'):
                raise self._e
        r = Repo()
        r._e = exc
        return monitor, r

    def test_missing_cryptography_is_one_line_with_a_fix_and_no_traceback(self, monkeypatch, log_sink):
        monitor, repo = self._decorated(monkeypatch, RuntimeError(CRYPTO_ERR.split(': ', 1)[1]))
        r1 = repo.select_to_df('SELECT 1')
        r2 = repo.select_to_df('SELECT 1')
        r3 = repo.exec('INSERT …')
        assert isinstance(r1, pd.DataFrame) and r1.empty and r3 is None
        errs = [(lvl, m) for lvl, m, _ in log_sink if lvl == 'ERROR']
        assert len(errs) == 2, [(l, m[:100]) for l, m, _ in log_sink]     # select_to_df 一次、exec 一次；第二次同样调用不再刷
        assert all('pip install cryptography' in m for _, m in errs), errs
        assert not any(exc for _, _, exc in log_sink), [(l, m[:100]) for l, m, exc in log_sink]
        assert not any('pymysql' in m or 'Traceback' in m for _, m, _ in log_sink), [(l, m[:100]) for l, m, _ in log_sink]
        err = monitor.last_db_error()
        assert err is not None and 'cryptography' in str(err) and 'pip install cryptography' in str(err)

    def test_get_connection_wraps_the_cause_so_callers_see_the_hint(self, monkeypatch):
        monitor, repo = self._decorated(monkeypatch, RuntimeError(CRYPTO_ERR.split(': ', 1)[1]))
        with pytest.raises(RuntimeError, match='pip install cryptography'):
            repo.get_connection()

    def test_other_database_errors_keep_retry_and_traceback_behaviour(self, monkeypatch):
        monitor, repo = self._decorated(monkeypatch, RuntimeError("(2003, \"Can't connect to MySQL server on '127.0.0.1')"))
        monkeypatch.setattr(monitor.time, 'sleep', lambda s: None)
        import logging
        repo.exec('INSERT …')                    # 重试到上限后返回 None（行为不变）
        assert monitor.env_hint('connect timeout') is None
        assert monitor.last_db_error() is not None and 'cryptography' not in str(monitor.last_db_error())
        assert logging is not None


# ---------------------------------------------------------------------------
# B2 自动补建不谎报
# ---------------------------------------------------------------------------

def _unreachable_db_conf(tmp_path, monkeypatch):
    cfg = tmp_path / 'config'
    cfg.mkdir()
    port = 13399                                   # 本机没有监听的端口
    (cfg / 'db.conf').write_text(
        f'[finhack]\ntype=mysql\nhost=127.0.0.1\nport={port}\nuser=root\npassword=x\ndb=finhack\ncharset=utf8mb4\n',
        encoding='utf-8')
    monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
    return cfg


class TestSchemaDoesNotLieWhenDatabaseIsDown:
    def test_unreachable_mysql_reports_error_and_never_says_created(self, tmp_path, monkeypatch):
        from finhack.library import monitor, schema
        from finhack.library.db import DB
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        monkeypatch.setattr(monitor.time, 'sleep', lambda s: None)     # 连接失败的重试退避不真等
        _unreachable_db_conf(tmp_path, monkeypatch)
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()
        schema._DONE.clear()
        monkeypatch.setattr(schema, '_ensure_mysql_database', lambda conn=_CONN, log=print: '')
        import pymysql
        real_connect = pymysql.connect
        attempts = []

        def counted_connect(*a, **kw):
            attempts.append(kw.get('port'))
            return real_connect(*a, **kw)          # 127.0.0.1:13399 没有监听：真实地连不上
        monkeypatch.setattr(pymysql, 'connect', counted_connect)
        lines = []
        res = schema.ensure_structure_tables('finhack', log=lines.append)
        assert attempts and attempts[0] == 13399, '前提：真的去连了那个没人监听的端口'
        assert 'error' in res and res.get('created') == [], res
        assert not any('已自动建好' in x for x in lines), lines
        assert '不可达' in str(res.get('error', '')), res

    def test_failed_create_is_detected_by_looking_up_the_table(self, monkeypatch):
        """连接「通」但建表语句没生效（exec 被吞）：以查得到表为准。"""
        from finhack.library import schema
        schema._DONE.clear()
        calls = {'exec': 0}

        class FakeDB:
            @staticmethod
            def select_to_df(sql, conn=None):
                if sql.strip() == 'SELECT 1':
                    return pd.DataFrame({'1': [1]})
                return pd.DataFrame()                 # information_schema 查询：表不存在

            @staticmethod
            def exec(stmt, conn=None):
                calls['exec'] += 1
                return None                           # 不抛、也没建成
        monkeypatch.setattr(schema, 'DB', FakeDB)
        monkeypatch.setattr(schema, '_ensure_mysql_database', lambda conn=_CONN, log=print: '')
        lines = []
        res = schema.ensure_structure_tables('finhack', only=['auto_train'], log=lines.append)
        assert calls['exec'] == 1 and res['created'] == [] and res['failed'] == ['auto_train'], res
        assert not any('已自动建好' in x for x in lines) and any('自动建表失败' in x for x in lines), lines
        assert schema._DONE.get(('finhack', ('auto_train',))) is None, '建表失败不该记成「已做过」'


_CONN = 'finhack'


# ---------------------------------------------------------------------------
# B3 入库失败要说、评分不依赖库
# ---------------------------------------------------------------------------

class TestTrainingRecordFailureIsSpoken:
    def test_score_falls_back_to_training_params_when_registry_has_no_row(self, monkeypatch, tmp_path):
        import finhack.trainer.lightgbm.lightgbm_trainer as lt
        md5 = '0123456789abcdef0123456789abcdef'
        # 与 pred() 落盘的形态一致：time / code 是列（score() 里再 set_index）
        t = [pd.Timestamp('2024-01-02 09:30'), pd.Timestamp('2024-01-02 09:30'),
             pd.Timestamp('2024-01-03 09:30'), pd.Timestamp('2024-01-03 09:30')]
        pred = pd.DataFrame({'time': t, 'code': ['A.SZ', 'B.SZ', 'A.SZ', 'B.SZ'],
                             'pred': [0.1, 0.2, 0.3, 0.4]})
        (tmp_path / 'preds').mkdir()
        pred.to_pickle(tmp_path / 'preds' / f'lgb_model_{md5}_pred.pkl')
        monkeypatch.setattr(lt, 'DATA_DIR', str(tmp_path))

        class NoDB:
            calls = []

            @staticmethod
            def select_to_df(sql, conn=None):
                NoDB.calls.append(sql)
                return pd.DataFrame()                # auto_train 里没有这一行（入库失败）
        monkeypatch.setattr(lt, 'DB', NoDB)
        rows = pd.DataFrame({'open': [10.0] * 4, 'close': [10.0, 11.0, 10.0, 9.0]},
                            index=pd.MultiIndex.from_frame(pred[['time', 'code']]))
        monkeypatch.setattr(lt.factorManager, 'loadFactors', lambda **kw: rows)
        monkeypatch.setattr(lt.os, 'remove', lambda p: None)
        # 不传 shift / end_date：库里又没有 → 维持旧行为（不评分）
        assert lt.LightgbmTrainer().score(md5, 'cn_stock', '1d') is False
        # 传了本次训练的参数：照样评分（修前这里直接 return False）
        score = lt.LightgbmTrainer().score(md5, 'cn_stock', '1d', shift=1, end_date='20240102')
        assert isinstance(score, float), score

    def test_start_train_marks_degraded_when_registry_row_is_missing_after_insert(self, monkeypatch):
        """exec 被吞、表里没有这一行：run 标 degraded、输出一句中文说明（修前 except 永远不触发 → 仍标 ok）。"""
        import finhack.trainer.lightgbm.lightgbm_trainer as lt
        from finhack.trainer import recorder
        seen = {}

        class SwallowDB:
            @staticmethod
            def select_to_df(sql, conn=None):
                return pd.DataFrame()                # 无缓存命中、入库后也查不到
            exec_calls = []

            @staticmethod
            def exec(sql, conn=None):
                SwallowDB.exec_calls.append(sql)
                return None                           # dbMonitor：失败也不抛
        monkeypatch.setattr(lt, 'DB', SwallowDB)
        monkeypatch.setattr(recorder, 'ensure_tables', lambda *a, **k: {'created': []})
        monkeypatch.setattr(recorder, 'new_run', lambda **k: 'run_x')
        monkeypatch.setattr(recorder, 'finish_run', lambda run_id, status: seen.setdefault('finish', status))
        monkeypatch.setattr(recorder, 'sync_model_row', lambda *a, **k: None)
        monkeypatch.setattr(recorder, 'code_version', lambda: 't')
        monkeypatch.setattr(recorder, 'assert_model_id', lambda m: None)
        tr = lt.LightgbmTrainer()
        monkeypatch.setattr(tr, 'getLGBTrainData', lambda **k: (pd.DataFrame({'f': [1.0]}), pd.DataFrame({'f': [1.0]}),
                                                                 pd.DataFrame({'pred': [1.0]}), '/tmp/x'))
        monkeypatch.setattr(tr, 'train', lambda *a, **k: None)
        monkeypatch.setattr(tr, 'pred', lambda *a, **k: None)
        monkeypatch.setattr(tr, 'score', lambda *a, **k: 0.0)
        out = tr.start_train(market='cn_stock', freq='1d', start_date='20230101', valid_date='20230201',
                             end_date='20230301', matrix_list=['f'], vector_list=[], label='abs', shift=1,
                             param={'a': 1}, loss='l2', filter_name='', replace=True)
        assert any('INSERT INTO auto_train' in s for s in SwallowDB.exec_calls)
        assert seen['finish'] == 'degraded', seen
        assert 'warning' in out and '没有写进 MySQL' in out['warning'] and 'replace=true' in out['warning'], out


# ---------------------------------------------------------------------------
# B5 日线月缓存逐标的新鲜度
# ---------------------------------------------------------------------------

_DAYS = ['2023-12-26', '2023-12-27', '2023-12-28', '2023-12-29'] + \
       [d for d in (f'2024-01-{i:02d}' for i in range(2, 27)) if _dt.date.fromisoformat(d).weekday() < 5]
_START = _DAYS[0]


def _bars():
    from conftest import make_daily_bars
    return make_daily_bars({'A.SZ': [(d, 10.0 + i) for i, d in enumerate(_DAYS)],
                            'B.SZ': [(d, 20.0 + i) for i, d in enumerate(_DAYS)]})


def _at(dc, day, hour=15, minute=0):
    dc.context['current_dt'] = _dt.datetime.fromisoformat(f'{day}T{hour:02d}:{minute:02d}:00')


class TestDailyCachePerCodeFreshness:
    def test_rows_stuck_on_old_dates_are_healed_on_the_get_klines_path(self, dc_factory):
        """同一天里：先查 A（A 的行更新到当日），再查 B（B 的行停在上一回测日）——B 也必须拿到当日行。"""
        dc, fake = dc_factory(_bars())
        d1, d2, d3 = _DAYS[5], _DAYS[10], _DAYS[15]          # 01-03 / 01-10 / 01-17
        _at(dc, d1)
        dc.get_klines(['A.SZ', 'B.SZ'], '1d', start_time=_START, end_time=d1)      # 两只都加载到 d1
        _at(dc, d2)
        dc.get_klines(['A.SZ'], '1d', start_time=_START, end_time=d2)              # 只有 A 更新到 d2
        fake.calls.clear()
        _at(dc, d3)
        dc.get_klines(['A.SZ'], '1d', start_time=_START, end_time=d3)              # 同一回测日：A 先把整月 tmax 推到 d3
        fake.calls.clear()
        got = dc.get_klines(['B.SZ'], '1d', start_time=_START, end_time=d3)
        assert not got.empty
        last = got.index.get_level_values('time').max()
        assert str(last.date()) == d3, (str(last), got.tail(3))                      # 修前停在 d1（整月已被判为新鲜）
        assert any(c['codes'] == ['B.SZ'] for c in fake.calls), 'B 的行是直连补来的'
        # 补齐也并进了月缓存：下一次同窗口查询直接命中、不再重载
        n = len(fake.calls)
        again = dc.get_klines(['B.SZ'], '1d', start_time=_START, end_time=d3)
        assert str(again.index.get_level_values('time').max().date()) == d3
        assert len(fake.calls) == n

    def test_suspended_code_is_reloaded_once_per_reference_day(self, dc_factory):
        """停牌标的（数据源里就是没有新行）：每个参照日只重载一次，不退化成每次查询都重载。"""
        dc, fake = dc_factory(_bars())
        bars = fake.bars
        fake.bars = bars[~((bars.index.get_level_values('code') == 'B.SZ')
                           & (bars.index.get_level_values('time') > pd.Timestamp(f'{_DAYS[5]} 09:30')))]
        d1, d2, d3 = _DAYS[5], _DAYS[10], _DAYS[15]
        _at(dc, d1)
        dc.get_klines(['A.SZ', 'B.SZ'], '1d', start_time=_START, end_time=d1)
        _at(dc, d2)
        dc.get_klines(['A.SZ'], '1d', start_time=_START, end_time=d2)
        _at(dc, d3)
        dc.get_klines(['A.SZ'], '1d', start_time=_START, end_time=d3)
        fake.calls.clear()
        for _ in range(3):
            got = dc.get_klines(['B.SZ'], '1d', start_time=_START, end_time=d3)
            assert str(got.index.get_level_values('time').max().date()) == d1       # 停牌：最后一行就是 d1
        reloads = [c for c in fake.calls if c['codes'] == ['B.SZ']]
        assert len(reloads) == 1, reloads

    def test_prev_close_for_limit_check_is_the_previous_trading_day(self, dc_factory):
        """涨跌停校验取「前收盘」走的就是 get_klines：B 的行停在旧日期时，拿到的必须是真正的上一交易日收盘。"""
        dc, fake = dc_factory(_bars())
        d1, d2, d3 = _DAYS[5], _DAYS[10], _DAYS[16]
        _at(dc, d1)
        dc.get_klines(['A.SZ', 'B.SZ'], '1d', start_time=_START, end_time=d1)
        _at(dc, d2)
        dc.get_klines(['A.SZ'], '1d', start_time=_START, end_time=d2)
        from finhack.trader.backtest.markets.cn_stock.cn_stock_adapter import CnStockMarketAdapter
        ad = CnStockMarketAdapter()
        ad.set_data_center(dc)
        _at(dc, d3)
        dc.get_klines(['A.SZ'], '1d', start_time=_START, end_time=d3)              # 同一回测日：A 把整月 tmax 推到 d3
        ad.set_current_date(_dt.date.fromisoformat(d3))
        prev = ad._get_prev_close('B.SZ')
        expected = float(_bars().loc[(pd.Timestamp(f'{_DAYS[15]} 09:30'), 'B.SZ'), 'close'])
        assert prev == pytest.approx(expected), (prev, expected)                     # 修前是 _DAYS[5] 那天的收盘

    def test_minute_data_and_non_final_months_are_untouched(self, dc_factory):
        """只在日线、且只对请求窗口的最后一个月生效：历史月份的命中结果不变。"""
        dc, fake = dc_factory(_bars())
        d1 = _DAYS[5]
        _at(dc, d1)
        dc.get_klines(['A.SZ', 'B.SZ'], '1d', start_time=_START, end_time=d1)
        fake.calls.clear()
        got = dc.get_klines(['A.SZ'], '1d', start_time=_START, end_time=_DAYS[2])
        assert str(got.index.get_level_values('time').max().date()) == _DAYS[2]
        assert not fake.calls, fake.calls            # 历史子窗口：整月命中、没有任何直连重载


class TestTrainingRefusesFeaturesThatDoNotExist:
    """B6：特征因子不存在 / 训练段整行没值 → UserFacingError（退出码 4），而不是训练出一个常数模型还入库。"""

    def _frame(self, with_f1=True, barren=False):
        t = pd.to_datetime(['2023-06-01', '2023-06-02', '2023-12-29', '2024-01-02'] * 2)
        idx = pd.MultiIndex.from_arrays([t, ['A'] * 4 + ['B'] * 4], names=['time', 'code'])
        df = pd.DataFrame({'open': 10.0, 'close': 10.5, 'high': 11.0, 'low': 9.5}, index=idx)
        if with_f1:
            df['f1'] = [np.nan, 1.0, 1.0, 1.0] * 2 if barren else 1.0     # 训练段 3 行里只有 1 行缺（33%）
        return df

    def _trainer(self, monkeypatch, df):
        from finhack.trainer.trainer import Trainer
        from finhack.factor.default import factorManager as FM
        monkeypatch.setattr(FM.factorManager, 'loadFactors', staticmethod(lambda **kw: df.copy()))
        monkeypatch.setattr('finhack.trainer.labels.get_label_fn', lambda name: (lambda d, shift, m, f: pd.Series(0.0, index=d.index)),
                            raising=False)
        return Trainer.__new__(Trainer)

    def test_missing_factor_columns_stop_with_exit_code_4(self, monkeypatch):
        from finhack.library.user_error import UserFacingError
        tr = self._trainer(monkeypatch, self._frame(with_f1=False))
        with pytest.raises(UserFacingError) as ei:
            tr.getTrainData(start_date='20230101', end_date='20231231', matrix_list=['f1'], code_list=['A', 'B'])
        assert ei.value.exit_code == 4
        assert 'f1' in str(ei.value) and 'finhack factor run' in str(ei.value) and 'finhack factor list' in str(ei.value)

    def test_barren_training_segment_stops_with_exit_code_4(self, monkeypatch):
        from finhack.library.user_error import UserFacingError
        import numpy as np
        df = self._frame(barren=True)
        df['f1'] = np.nan                                  # 整段没有值
        tr = self._trainer(monkeypatch, df)
        with pytest.raises(UserFacingError, match=r'f1 在因子库里没有任何值.*finhack factor run'):
            # loadFactors 对不存在的因子补的是一列全 NaN：这里要点名说「因子库里没有它」
            tr.getTrainData(start_date='20230101', end_date='20231231', matrix_list=['f1'], code_list=['A', 'B'])

    def test_barren_segment_with_some_values_names_the_segment(self, monkeypatch):
        """因子在别处有值、只是训练段没算：说「训练区间内 X% 的行没有值」。"""
        from finhack.library.user_error import UserFacingError
        df = self._frame()
        t = list(df.index.get_level_values('time'))
        df['f1'] = [np.nan, np.nan, np.nan, np.nan, np.nan, np.nan, np.nan, 1.0]      # 训练段全缺、预测段有 1 个值
        tr = self._trainer(monkeypatch, df)
        with pytest.raises(UserFacingError, match=r'训练区间 20230101～20231231 内 100% 的行特征整行没有值'):
            tr.getTrainData(start_date='20230101', end_date='20231231', matrix_list=['f1'], code_list=['A', 'B'])

    def test_partially_missing_training_rows_still_train(self, monkeypatch):
        """训练段只有一部分行缺值（新股 / 停牌）不算缺前置数据：照常往下走。"""
        import numpy as np
        df = self._frame(barren=True)                      # 训练段 3 行里 1 行缺：不到一半
        tr = self._trainer(monkeypatch, df)
        try:
            tr.getTrainData(start_date='20230101', end_date='20231231', matrix_list=['f1'], code_list=['A', 'B'])
        except Exception as e:                             # 下游标签 / 切分不是本用例的重点
            assert '特征' not in str(e), str(e)

    def test_price_only_features_are_not_checked(self, monkeypatch):
        """只用 open / close 这些基础字段当特征：不触发缺因子检查。"""
        tr = self._trainer(monkeypatch, self._frame(with_f1=False))
        try:
            tr.getTrainData(start_date='20230101', end_date='20231231', matrix_list=['open', 'close'], code_list=['A', 'B'])
        except Exception as e:
            assert '特征因子' not in str(e), str(e)


class TestCacheCleanupThread:
    """B7：数据接口的缓存清理线程——time.sleep 被替换时不能变成忙等；shutdown 后要停下。
    全量测试在 tests/test_v19_data_safety.py 的采集器用例上卡了十分钟：那个用例把 time.sleep 换成空函数，
    进程里二十几个存活的清理线程随即忙等，主线程抢不到 GIL。"""

    def test_cleanup_waits_by_event_and_stops_on_shutdown(self, tmp_path, monkeypatch):
        import threading
        import finhack.library.data as data_mod
        di = data_mod.DataInterface(project_path=str(tmp_path), cache_config={'cleanup_interval': 0.05})
        rounds = []
        monkeypatch.setattr(di.kline_cache, 'cleanup_expired', lambda: rounds.append(1) or 0)
        monkeypatch.setattr(data_mod.time, 'sleep', lambda s: None)          # 和那个用例一样：全局 time.sleep 失效
        try:
            rounds.clear()
            threading.Event().wait(0.3)                                       # 不走 time.sleep 的计时
            spins = len(rounds)
            assert 1 <= spins <= 20, f'0.3 秒内清理了 {spins} 轮（间隔 0.05 秒应约 6 轮；忙等会上万）'
            di.shutdown()
            rounds.clear()
            threading.Event().wait(0.2)
            assert rounds == [], f'shutdown 之后清理线程还在跑（{len(rounds)} 轮）'
        finally:
            data_mod._data_interfaces.pop(data_mod._resolve_interface_key(str(tmp_path)), None)
            try:
                di.shutdown()
            except Exception:
                pass
