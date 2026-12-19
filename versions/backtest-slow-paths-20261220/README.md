# backtest-slow-paths — 2026-12-20 回滚锚点

回测三条慢路径的修复（多标的复权走整表版 / parquet 读取带过滤下推 / 1m 预加载配置开关接通）+ 整表版复权
在未排序输入上的修复。对应 CHANGELOG.md 的 `backtest-slow-paths — 2026-12-20` 条目。方案、证据与端到端对照：
`~/.helmopc-data/workspace/20261022_0204-9ad2/tasks/08-11月04日-18-42/artifacts/backtest-performance-optimization-plan.md`
（落地记录在同目录 `artifacts/backtest-perf-implementation-report.md`）。

- `*.before`：本次**修改过的已跟踪文件**在代码提交之前的**已提交版本**（`git show d7dc35c^:<path>`）：
  - `finhack_library_data.py.before` ← `finhack/library/data.py`
  - `finhack_trader_backtest_backtest_trader.py.before` ← `finhack/trader/backtest/backtest_trader.py`
  - `finhack_trader_backtest_core_data_center.py.before` ← `finhack/trader/backtest/core/data_center.py`
  - `finhack_trader_backtest_engine_backtest_engine.py.before` ← `finhack/trader/backtest/engine/backtest_engine.py`
  - `tests_test_preload_code_filter_pushdown.py.before` ← `tests/test_preload_code_filter_pushdown.py`
  注意：`.before` 是**提交态**快照，不含工作树里他人的未提交改动——直接 `cp` 回原位会抹掉那些改动；
  工作树有在途改动时请优先 `git revert`。
- `NEW_FILES.txt`：本批**新建**的仓内文件清单。回滚 = 删除这些文件。
- 快照不含生产数据、不含凭据。

提交（分支 main）：`d7dc35c` 代码 + 测试 → 本条目的 docs 提交。只 commit 未 push。

回滚：`git revert d7dc35c`（代码与测试一起回；测试文件是新增的，revert 会删掉）；或 `cp *.before 回原路径` +
删除 `NEW_FILES.txt` 所列文件。常驻服务（finhack server / dashboard）重启后加载。回滚后回测结果不变，
只是重新变慢（4 日 1m 探针回到 380s、全空 1m 查询回到整年读入 38~41 GB）。

行为影响（回滚即恢复）：
- 价格数值：没有影响（三条路径的返回值逐位一致）。
- `preload_data` / `preload_extra_months` 回滚后在命令行回测里重新变成不生效（配置读不到）。
- 引擎日志回到「额外预加载前 3 个月」（与实际加载的 1 个月不符）。

判定：
- `pytest tests/test_parquet_filter.py tests/test_klines_adjust_dispatch.py tests/test_parquet_cache_pushdown.py
  tests/test_preload_time_filter_pushdown.py tests/test_preload_config.py tests/test_preload_code_filter_pushdown.py`
  （78 例）；
- 4 日 1m 探针应在 1 分钟内跑完，启动日志有 `[预加载] 过滤下推:` 行，且没有「退回整文件读取」WARNING。
