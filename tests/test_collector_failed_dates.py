# -*- coding: utf-8 -*-
"""走查 B84 / W3（2026-12-14）：tushare 日线 / 周线 / 月线的检查点只停在本轮最后一个连续成功日。

B84：原来取数抛异常的分支把**失败日**存成检查点、循环又继续，后面的日子成功后把检查点推过去——这一天从此不再被重采
（永久缺口）。现在：失败日记进 CHECKPOINT_DIR/collector_failed_dates.json 并计数，不满 3 次时检查点不越过它（下次运行从它
重试），累计 3 次仍失败才按「已知缺口」放行并提示 collector fix；额度用尽时停在最后成功日（有没拿到的日子就停在它前一天）。
W3：astockprice.py 顶层 `import fcntl` 在 Windows 上直接让模块导不进来；现在没有 fcntl 时退化为只用线程锁。
全部用临时 SQLite + 假接口 + 假锁，不碰生产库、不联网。fixture 与假接口复用 test_collector_delete_then_write。"""
import datetime
import json
import os

import pytest

import test_collector_delete_then_write as base
from test_collector_delete_then_write import D0, D1, FakePro, _checkpoint, _create, _no_sleep, _rows, _table  # noqa: F401

project = base.project                      # noqa: F401 - pytest fixture（注册到本模块）
TABLE = 'astock_price_daily'
QUOTA = '抱歉，您每天最多访问该接口1次'


class ProBoom(FakePro):
    """fail_on = {日期: 异常文案或 True}；其余日期照常返回数据。"""

    def __init__(self, data, fail_on):
        super().__init__(data)
        self.fail_on = fail_on

    def __getattr__(self, api):
        real = super().__getattr__(api)

        def f(trade_date=None, **kw):
            msg = self.fail_on.get(trade_date)
            if msg:
                raise Exception(msg if isinstance(msg, str) else 'boom')
            return real(trade_date=trade_date, **kw)
        return f


def _prepare(p, monkeypatch):
    from finhack.collector.tushare.astockprice import tsAStockPrice
    monkeypatch.setattr(tsAStockPrice, '_validate_data_completeness', staticmethod(lambda df, d: (True, [])))
    _no_sleep(monkeypatch)
    _create(p, TABLE, _rows(D1))
    tsAStockPrice.save_checkpoint('daily', TABLE, D1)          # 起点与生产一致：检查点日 = 库里最后一天


def _failed(p):
    from finhack.collector.tushare.astockprice import tsAStockPrice
    return tsAStockPrice._load_failed_dates().get(f'daily_{TABLE}', {})


def _ymd(d):
    return d.strftime('%Y%m%d')


class TestDailyCheckpointStaysBeforeFailedDay:

    def test_failed_day_is_not_skipped_by_later_success(self, project, monkeypatch):
        """昨天取数失败、今天成功：今天的数据写进去，但检查点停在昨天（下次运行从昨天重试），失败计数 +1。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        _prepare(project, monkeypatch)
        pro = ProBoom({'daily': {D1: _rows(D1), D0: _rows(D0)}}, fail_on={D1: True})
        tsAStockPrice.daily(pro, 'tushare')
        rows = _table(project, TABLE)
        assert sorted(r[:2] for r in rows) == sorted([(c, D1) for c, _, _ in base.ROWS] + [(c, D0) for c, _, _ in base.ROWS])
        assert _checkpoint(project, 'daily', TABLE) == D1          # 修前：被今天的成功推到 D0，D1 从此不再重采
        assert _failed(project) == {D1: 1}

    def test_rerun_retries_the_failed_day_and_clears_it_on_success(self, project, monkeypatch):
        from finhack.collector.tushare.astockprice import tsAStockPrice
        _prepare(project, monkeypatch)
        tsAStockPrice.daily(ProBoom({'daily': {D1: _rows(D1), D0: _rows(D0)}}, fail_on={D1: True}), 'tushare')
        assert _checkpoint(project, 'daily', TABLE) == D1
        pro2 = FakePro({'daily': {D1: _rows(D1), D0: _rows(D0)}})   # 第二次运行：数据源恢复
        tsAStockPrice.daily(pro2, 'tushare')
        assert [c for a, c in pro2.calls if a == 'daily'] == [D1, D0]   # 从失败日开始重采
        assert _checkpoint(project, 'daily', TABLE) == D0
        assert _failed(project) == {}                                  # 成功后计数清掉

    def test_third_failure_becomes_known_gap_and_checkpoint_moves_on(self, project, monkeypatch):
        """同一天连续 3 次拿不到：按已知缺口放行（检查点越过它），日志提示 collector fix。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        _prepare(project, monkeypatch)
        for _ in range(2):
            tsAStockPrice.daily(ProBoom({'daily': {D1: _rows(D1), D0: _rows(D0)}}, fail_on={D1: True}), 'tushare')
            assert _checkpoint(project, 'daily', TABLE) == D1
        tsAStockPrice.daily(ProBoom({'daily': {D1: _rows(D1), D0: _rows(D0)}}, fail_on={D1: True}), 'tushare')
        assert _failed(project) == {D1: 3}
        assert tsAStockPrice.is_known_gap('daily', TABLE, D1)
        assert _checkpoint(project, 'daily', TABLE) == D0           # 放行：今天的成功把检查点推过去

    def test_quota_exhausted_saves_day_before_the_failed_one(self, project, monkeypatch):
        """昨天失败、今天额度用尽：检查点停在昨天**前一天**（下次从那里接着采，昨天不会被越过）。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        _prepare(project, monkeypatch)
        day_before = _ymd(datetime.date.today() - datetime.timedelta(days=2))
        pro = ProBoom({'daily': {D1: _rows(D1)}}, fail_on={D1: True, D0: QUOTA})
        tsAStockPrice.daily(pro, 'tushare')
        assert _checkpoint(project, 'daily', TABLE) == day_before   # 修前：保存额度用尽那天 D0，越过失败的 D1

    def test_quota_exhausted_without_gaps_saves_current_day(self, project, monkeypatch):
        """没有失败日时额度用尽：仍保存在额度用尽那天（下次从它重采），与原行为一致。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        _prepare(project, monkeypatch)
        tsAStockPrice.daily(ProBoom({'daily': {D1: _rows(D1), D0: _rows(D0)}}, fail_on={D0: QUOTA}), 'tushare')
        assert _checkpoint(project, 'daily', TABLE) == D0
        assert _failed(project) == {}

    def test_incomplete_day_also_blocks_the_checkpoint(self, project, monkeypatch):
        """数据不完整而跳过写入的日子同样不能被后面的成功越过。"""
        from finhack.collector.tushare.astockprice import tsAStockPrice
        _prepare(project, monkeypatch)
        monkeypatch.setattr(tsAStockPrice, '_validate_data_completeness',
                            staticmethod(lambda df, d: (True, []) if d == D0 else (False, ['少了 3 列'])))
        tsAStockPrice.daily(FakePro({'daily': {D1: _rows(D1), D0: _rows(D0)}}), 'tushare')
        assert _checkpoint(project, 'daily', TABLE) == D1
        assert _failed(project) == {D1: 1}
        assert [r[1] for r in _table(project, TABLE)].count(D1) == 3    # 不完整的 D1 没有写入第二份（仍是建表时的 3 行）


class TestWeeklyMonthly:
    @pytest.mark.parametrize('api, table', [('weekly', 'astock_price_weekly'), ('monthly', 'astock_price_monthly')])
    def test_failed_day_blocks_checkpoint(self, project, monkeypatch, api, table):
        from finhack.collector.tushare.astockprice import tsAStockPrice
        _no_sleep(monkeypatch)
        _create(project, table, _rows(D1))
        tsAStockPrice.save_checkpoint(api, table, D1)
        pro = ProBoom({api: {D1: _rows(D1), D0: _rows(D0)}}, fail_on={D1: True})
        getattr(tsAStockPrice, api)(pro, 'tushare')
        assert _checkpoint(project, api, table) == D1                 # 修前：被今天的成功推到 D0
        assert tsAStockPrice._load_failed_dates().get(f'{api}_{table}') == {D1: 1}
        assert [r[1] for r in _table(project, table)] == [D0] * 3       # 今天的照常写（检查点日的旧数据按既有逻辑先删、等重采）


class TestNoFcntl:
    def test_checkpoint_works_without_fcntl(self, project, monkeypatch):
        """W3：模拟 Windows——模块里 fcntl 为 None，检查点照常读写、不抛错。"""
        import importlib
        from finhack.collector.tushare import astockprice as ap
        monkeypatch.setattr(ap, 'fcntl', None)
        ap.tsAStockPrice.save_checkpoint('daily', TABLE, D0)
        assert ap.tsAStockPrice.load_checkpoint('daily', TABLE)['last_date'] == D0

    def test_module_imports_when_fcntl_is_missing(self, monkeypatch):
        """W3 的根因：顶层 import fcntl。把 fcntl 从 sys.modules 挡掉后重新导入模块应当成功且 fcntl 为 None。"""
        import importlib
        import sys
        from finhack.collector.tushare import astockprice as ap
        monkeypatch.setitem(sys.modules, 'fcntl', None)        # import 一个值为 None 的条目 = ImportError
        try:
            m = importlib.reload(ap)
            assert m.fcntl is None
            m.tsAStockPrice._flock(open(os.devnull), 'LOCK_EX')  # 不抛
        finally:
            del sys.modules['fcntl']
            importlib.reload(ap)
        assert ap.fcntl is not None
