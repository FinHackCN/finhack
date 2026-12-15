# -*- coding: utf-8 -*-
"""v18（2026-12-15）：finhack trader show --id=<instance_id> 能用了。

  B157  DefaultTrader 没有 __init__（加载器按 klass(args) 实例化 → TypeError: DefaultTrader() takes no arguments），
        show() 还走旧的 MySQL + 弹图路径（依赖已下线的 JQ 式 context）。现在读 data/backtest/<id>.pkl 打印绩效摘要与最近成交。
"""
import os
import types

import pandas as pd
import pytest


def _pkl(tmp_path, name='demo_inst'):
    d = {'instance_id': name, 'market': 'cn_stock', 'strategy': 'ma_cross', 'freq': '1d',
         'start_date': '2024-01-02', 'end_date': '2024-12-31', 'cash': 1_000_000.0, 'create_time': '2026-12-15T20:00:00',
         'performance': {'indicators': {'sharpe_ratio': 1.2, 'max_drawdown': -0.1}, 'win_ratio': 0.5, 'trade_num': 2,
                        'benchmark': {'total_return': 0.1}},
         'trades': [{'trade_time': '2024-01-02T15:00:00', 'side': 'BUY', 'symbol': '600000.SH', 'volume': 1000.0, 'price': 10.0, 'commission': 5.0},
                    {'trade_time': '2024-06-03T15:00:00', 'side': 'SELL', 'symbol': '600000.SH', 'volume': 1000.0, 'price': 12.0, 'commission': 6.0}],
         'daily_history': [{'date': '2024-01-02', 'total_assets': 1_000_000.0}, {'date': '2024-12-31', 'total_assets': 1_100_000.0}]}
    p = tmp_path / f'{name}.pkl'
    pd.to_pickle(d, p)
    return p


class TestB157TraderShow:
    def _trader(self, monkeypatch, tmp_path):
        from finhack.trader.default import default_trader as DT
        monkeypatch.setattr(DT, 'BACKTEST_DIR', str(tmp_path), raising=False)
        return DT

    def test_class_accepts_args(self, monkeypatch, tmp_path):
        DT = self._trader(monkeypatch, tmp_path)
        t = DT.DefaultTrader(types.SimpleNamespace(id='demo_inst'))          # 修前：TypeError: DefaultTrader() takes no arguments
        assert t.args.id == 'demo_inst'

    def test_show_prints_summary_and_recent_trades(self, monkeypatch, tmp_path, capsys):
        DT = self._trader(monkeypatch, tmp_path)
        _pkl(tmp_path)
        DT.DefaultTrader(types.SimpleNamespace(id='demo_inst')).show()
        out = capsys.readouterr().out
        assert '总收益: +10.00%' in out and '成交: 2 笔' in out and 'sharpe_ratio' in out
        assert 'SELL 600000.SH' in out and 'benchmark.total_return' in out

    def test_show_without_id_or_missing_file_exits_2(self, monkeypatch, tmp_path, capsys):
        DT = self._trader(monkeypatch, tmp_path)
        with pytest.raises(SystemExit) as e:
            DT.DefaultTrader(types.SimpleNamespace()).show()
        assert e.value.code == 2 and '用法' in capsys.readouterr().out
        _pkl(tmp_path)
        with pytest.raises(SystemExit) as e:
            DT.DefaultTrader(types.SimpleNamespace(id='nope')).show()
        assert e.value.code == 2 and '最近的回测' in capsys.readouterr().out
