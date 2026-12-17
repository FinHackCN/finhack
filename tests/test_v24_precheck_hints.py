# -*- coding: utf-8 -*-
"""v24（2026-12-17，开源项目自检 OSS-16 / OSS-20）：回测前数据预校验的两处提示——修前红、修后绿。

  OSS-16  缺分红文件时只打一条不具判别力的 WARNING「corporate_actions 在 <区间中点> 返回空」，有文件时也会出现
          （它只查中点那一天）。现在：文件不在 → 写明路径与影响，并在回测结束的绩效行后再提一遍；文件在 → 数区间内的
          除权除息记录，为 0 才提示（区间里有事件就不误报）。
  OSS-20  回测起点之前没有前序行情时首个交易日不成交（日线收盘守卫，有意的防未来设计），原来没有任何提示。
          现在：预校验提示「起点之前没有行情 → 首个交易日不会成交、怎么办」，绩效行后再提一遍。

全部走文件口径（data/market/ 下的目录），零网络、不碰数据库。"""
import datetime as dt
import os
import types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

_DIV_HEADER = ('code,end_date,ann_date,div_proc,stk_div,stk_bo_rate,stk_co_rate,cash_div,cash_div_tax,'
               'record_date,ex_date,pay_date\n')


def _kline_csv(path, first_day, days=3):
    """按 codebased 年份目录的格式写一份行情（列序 time,code,open,high,low,close,volume,amount，无表头）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    d0 = dt.date.fromisoformat(first_day)
    rows = [f"{(d0 + dt.timedelta(days=i)).isoformat()} 09:30:00+08:00,000001.SZ,10.0,10.5,9.8,10.2,100000,1020000"
            for i in range(days)]
    path.write_text("\n".join(rows) + "\n", encoding='utf-8')


def _project(tmp_path, prev_year=False, dividend=None, years=('2024', '2025')):
    """一个最小项目的 data/market：行情（2024-01-02 起，可选上一年）、复权因子表、可选分红送股文件。返回 market 目录。"""
    m = tmp_path / 'data' / 'market'
    ref = m / 'reference' / 'cn_stock'
    ref.mkdir(parents=True)
    (ref / 'cn_stock_adj.csv').write_text('code,date,adj_factor\n' + 'x' * 120 + '\n', encoding='utf-8')
    for y in years:
        _kline_csv(m / 'kline' / 'codebased' / 'cn_stock' / '1d' / y / '000001.SZ.csv', f'{y}-01-02')
    if prev_year:
        py = int(years[0]) - 1
        _kline_csv(m / 'kline' / 'codebased' / 'cn_stock' / '1d' / str(py) / '000001.SZ.csv', f'{py}-01-02')
    if dividend == 'tushare':                      # 区间内有一条「实施」（2024-06-05），一条「预案」（不算）
        (ref / 'astock_finance_dividend.csv').write_text(
            _DIV_HEADER + '600887.SH,20231231,20240420,实施,0.0,0.0,0.0,1.2,1.2,20240604,20240605,20240605\n'
            '000001.SZ,20231231,20240601,预案,0.0,0.0,0.0,0.3,0.3,,,\n', encoding='utf-8')
    elif dividend == 'generic':
        (ref / 'cn_stock_corporate_actions.csv').write_text(
            'symbol,action_date,split_ratio,dividend_ratio\n600887.SH,2024-06-05,0,1.2\n', encoding='utf-8')
    elif dividend == 'empty':                      # 文件在，但除权除息日都在区间外
        (ref / 'astock_finance_dividend.csv').write_text(
            _DIV_HEADER + '600887.SH,20181231,20190420,实施,0.0,0.0,0.0,1.0,1.0,20190604,20190605,20190605\n',
            encoding='utf-8')
    return m


def _precheck(monkeypatch, market_dir, start='2024-01-02', end='2025-12-31', days=300):
    """在假引擎对象上跑真实的 _precheck_data，收集它打的 warning / info 与留给绩效行的提醒。"""
    import finhack.trader.backtest.engine.backtest_engine as BE
    seen = {'warning': [], 'info': []}

    class _Logger:
        def warning(self, msg): seen['warning'].append(str(msg))

        def info(self, msg): seen['info'].append(str(msg))

        def error(self, msg): pass

        def debug(self, msg): pass

    monkeypatch.setattr(BE.Log, 'logger', _Logger())
    fake = types.SimpleNamespace(data_center=types.SimpleNamespace(market_data_dir=str(market_dir)),
                                 context={'settings': {'data_source': 'file'}})
    d0 = dt.date.fromisoformat(start)
    calendar = [dt.datetime.combine(d0 + dt.timedelta(days=i), dt.time(9, 30)) for i in range(days)]
    BE.BacktestEngine._precheck_data(fake, 'cn_stock', '1d', ['000001.SZ'], start, end, calendar)
    return seen, fake._precheck_reminders


# --------------------------------------------------------------------------- OSS-16

class TestOSS16DividendFile:
    def test_missing_dividend_file_names_the_file_and_the_effect(self, tmp_path, monkeypatch):
        """只拷三样参考文件（没有分红文件）的项目：修前与有文件的项目打同一句「corporate_actions 在 … 返回空」。"""
        m = _project(tmp_path, prev_year=True)                  # 行情齐全，只缺分红文件
        seen, reminders = _precheck(monkeypatch, m)
        w = '\n'.join(seen['warning'])
        assert '分红送股文件不存在' in w and 'astock_finance_dividend.csv' in w and '少算' in w
        assert '返回空' not in w and '查询异常' not in w          # 修前：只有一句不具判别力的「corporate_actions 在 … 返回空」
        assert len(reminders) == 1 and '没有入账分红送股' in reminders[0] and 'astock_finance_dividend.csv' in reminders[0]

    def test_dividend_file_with_events_in_range_is_not_flagged(self, tmp_path, monkeypatch):
        """有文件、区间内有除权除息：一条告警都不该有（修前：中点那天恰好没有除权除息 → 误报「返回空」）。"""
        m = _project(tmp_path, prev_year=True, dividend='tushare')
        seen, reminders = _precheck(monkeypatch, m)
        w = '\n'.join(seen['warning'])
        assert '分红' not in w and 'corporate_actions' not in w, w
        assert reminders == []
        assert any('通过' in i for i in seen['info']), seen['info']

    def test_generic_format_file_is_recognised_too(self, tmp_path, monkeypatch):
        m = _project(tmp_path, prev_year=True, dividend='generic')
        seen, reminders = _precheck(monkeypatch, m)
        assert '分红' not in '\n'.join(seen['warning']) and reminders == []

    def test_file_without_events_in_range_is_flagged_as_such(self, tmp_path, monkeypatch):
        m = _project(tmp_path, prev_year=True, dividend='empty')
        seen, reminders = _precheck(monkeypatch, m)
        w = '\n'.join(seen['warning'])
        assert '没有除权除息日落在' in w and '分红送股文件不存在' not in w and reminders == []

    def test_count_helper_follows_the_engine_filter(self, tmp_path):
        """与 finhack/library/data.py::get_corporate_actions 同口径：只数「实施」、ex_date 落在区间内（含两端）。"""
        from finhack.trader.backtest.engine.backtest_engine import _count_corporate_actions_in_range as count
        p = tmp_path / 'd.csv'
        p.write_text('code,div_proc,ex_date\nA,实施,20240102\nB,实施,20240605.0\nC,实施,2025-12-31\n'
                     'D,实施,20231231\nE,预案,20240701\nF,实施,\n', encoding='utf-8')
        assert count(str(p), 'tushare', '2024-01-02', '2025-12-31') == 3
        g = tmp_path / 'g.csv'
        g.write_text('symbol,action_date,dividend_ratio\nA,2024-06-05,1.2\nB,2023-06-05,1.0\n', encoding='utf-8')
        assert count(str(g), 'generic', '2024-01-02', '2025-12-31') == 1
        bad = tmp_path / 'bad.csv'
        bad.write_text('foo,bar\n1,2\n', encoding='utf-8')
        assert count(str(bad), 'generic', '2024-01-02', '2025-12-31') is None
        assert count(str(tmp_path / 'nope.csv'), 'tushare', '2024-01-02', '2025-12-31') is None

    def test_file_lookup_prefers_the_tushare_format(self, tmp_path):
        from finhack.trader.backtest.engine.backtest_engine import _corporate_action_file as find
        assert find(tmp_path, 'cn_stock') == (None, None)
        ref = tmp_path / 'reference' / 'cn_stock'
        ref.mkdir(parents=True)
        (ref / 'cn_stock_corporate_actions.csv').write_text('x')
        assert find(tmp_path, 'cn_stock')[0].endswith('cn_stock_corporate_actions.csv')
        (ref / 'astock_finance_dividend.csv').write_text('x')
        path, kind = find(tmp_path, 'cn_stock')
        assert path.endswith('astock_finance_dividend.csv') and kind == 'tushare'


# --------------------------------------------------------------------------- OSS-20

class TestOSS20BarsBeforeStart:
    def test_only_the_backtest_year_warns_that_the_first_day_will_not_trade(self, tmp_path, monkeypatch):
        """L1 容器首装时的情形：只拷了 2024 年行情、起点 2024-01-02 → 首根 bar 被日线收盘守卫过滤，首日不成交。"""
        m = _project(tmp_path, dividend='tushare')
        seen, reminders = _precheck(monkeypatch, m)
        w = '\n'.join(seen['warning'])
        assert '回测起点 2024-01-02 之前没有任何 cn_stock/1d 行情' in w and '不会成交' in w, w
        assert len(reminders) == 1 and '首个交易日没有成交' in reminders[0]

    def test_previous_year_data_means_no_warning(self, tmp_path, monkeypatch):
        m = _project(tmp_path, prev_year=True, dividend='tushare')
        seen, reminders = _precheck(monkeypatch, m)
        assert '之前没有任何' not in '\n'.join(seen['warning']) and reminders == []

    def test_start_after_the_first_bar_of_the_year_needs_no_previous_year(self, tmp_path, monkeypatch):
        m = _project(tmp_path, dividend='tushare')               # 行情 2024-01-02 起；起点挪到 01-03 就有前一根 bar
        seen, reminders = _precheck(monkeypatch, m, start='2024-01-03')
        assert '之前没有任何' not in '\n'.join(seen['warning']) and reminders == []

    def test_helper_covers_parquet_shard_and_timebased_layouts(self, tmp_path):
        import pandas as pd
        from finhack.trader.backtest.engine.backtest_engine import _has_bars_before_start as has_prev
        cb = tmp_path / 'kline' / 'codebased' / 'cn_stock' / '1d'
        cb.mkdir(parents=True)
        assert has_prev(str(tmp_path), 'cn_stock', '1d', '2024-01-02') is None          # 什么都没有：看不出来（交给「零行情」检查）
        pd.DataFrame({'time': pd.to_datetime(['2024-01-02', '2024-01-03'])}).to_parquet(cb / '2024.parquet')
        assert has_prev(str(tmp_path), 'cn_stock', '1d', '2024-01-02') is False
        assert has_prev(str(tmp_path), 'cn_stock', '1d', '2024-01-03') is True
        (cb / '2023.parquet').write_bytes(b'x')
        assert has_prev(str(tmp_path), 'cn_stock', '1d', '2024-01-02') is True          # 上一年分片在：起点前一定有行情
        (cb / '2023.parquet').unlink()
        (cb / '2024.parquet').unlink()
        day = tmp_path / 'kline' / 'timebased' / 'cn_stock' / '1d' / '2024' / '01' / '03'
        day.mkdir(parents=True)
        assert has_prev(str(tmp_path), 'cn_stock', '1d', '2024-01-02') is False         # 当年最早的日目录晚于起点
        (day.parent / '02').mkdir()
        assert has_prev(str(tmp_path), 'cn_stock', '1d', '2024-01-03') is True          # 01-02 的日目录在

    def test_reminder_is_printed_after_the_performance_line(self):
        """绩效行后面把提醒再打一遍（静态核对：那段代码就在「回测绩效」日志之后）。"""
        import re
        src = open(os.path.join(ROOT, 'finhack', 'trader', 'backtest', 'engine', 'backtest_engine.py'),
                   encoding='utf-8').read()
        perf = src.index('Log.logger.info(f"回测绩效 - 总收益')
        block = src[perf:perf + 1500]
        assert 'for _note in (getattr(self, \'_precheck_reminders\', None) or []):' in block
        assert 'Log.logger.warning(f"回测提示 - {_note}")' in block
        assert not re.search(r"corporate_actions 在 \{mid\.date\(\)\} 返回空", src), '旧的单日查询判空还在'
