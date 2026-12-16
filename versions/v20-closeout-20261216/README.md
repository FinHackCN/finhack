# v20-closeout-20261216 回滚快照

每个 `.before` 是改动前（提交 2877450）的文件，文件名是原路径把 `/` 换成 `_`。
回滚 = 把对应 `.before` 拷回原路径（其中被删除的：finhack/collector/tushare/helper_db.py）；新加的文件直接删除：finhack/widgets/templates/empty_project/strategy/README.md, tests/test_v20_table_replace.py, tests/test_v20_kline_corrupt.py, tests/test_v20_strategy_dirs.py。然后按流程预检、重启 dashboard（如果在跑）。

- `CHANGELOG.md`
- `README.md`
- `finhack/collector/tushare/astockbasic.py`
- `finhack/collector/tushare/astockfinance.py`
- `finhack/collector/tushare/astockindex.py`
- `finhack/collector/tushare/fund.py`
- `finhack/collector/tushare/futures.py`
- `finhack/collector/tushare/helper.py`
- `finhack/collector/tushare/helper_db.py`（已删除）
- `finhack/collector/tushare/tushare_collector.py`
- `finhack/core/core.py`
- `finhack/library/data.py`
- `finhack/library/db.py`
- `finhack/library/db_adpter/duckdb_adapter.py`
- `finhack/library/db_adpter/mysql_adapter.py`
- `finhack/library/db_adpter/sqlite_adapter.py`
- `finhack/trader/backtest/backtest_trader.py`
- `finhack/trader/backtest/core/data_center.py`
- `finhack/trader/backtest/engine/backtest_engine.py`
- `finhack/trader/backtest/engine/trade_center.py`
- `finhack/trader/backtest/markets/cn_fund/cn_fund_adapter.py`
- `finhack/trader/backtest/markets/cn_stock/cn_stock_adapter.py`
- `finhack/widgets/templates/empty_project/data/config/core.conf`
- `finhack/widgets/templates/empty_project/strategy/README.md`
