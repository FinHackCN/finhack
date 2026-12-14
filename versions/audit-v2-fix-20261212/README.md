# audit-v2-fix — 2026-12-12 回滚锚点

回测引擎审计 v2 修复（P1 F10 + P2 F1/F2/F9/F4），对应 CHANGELOG.md 的 `audit-v2-fix — 2026-12-12` 条目。
修复报告：`~/.loadn-data/workspace/20261022_0204-9ad2/tasks/01-10月26日-02-53/artifacts/backtest-engine-audit-v2-fixes.md`。

- `*.before`：本次**修改过的已跟踪文件**在各修复提交之前的**已提交版本**（`git show <commit>^:<path>`）：
  - `finhack_library_market_context.py.before` ← `2552962^`（F10）
  - `finhack_trader_backtest_core_data_center.py.before` ← `68563e7^`（F1；提交只含 `_quotes_from_preloaded`
    函数内的 3 个 hunk，工作树里同文件的用户 S 系列 / 兄弟任务在途改动未被裹挟）
  - `finhack_trader_backtest_engine_trade_center.py.before` ← `1affaf9^`（F2/F4/F9 三连提交之前）
  注意：`.before` 是**提交态**快照，不含工作树里他人的未提交改动——直接 `cp` 回原位会抹掉那些改动；
  工作树有在途改动时请优先 `git revert`。
- `NEW_FILES.txt`：本次**新建**的文件清单（5 个单测文件）。回滚 = 删除这些文件。
- 快照不入生产数据、不含凭据。

提交（分支 new，按时间序）：`2552962` F10 → `68563e7` F1 → `1affaf9` F2 → `297c8af` F4 → `efb43ee` F9。

回滚：按需 `git revert <hash>`（单项或多项，互不依赖：F2/F4/F9 同文件但函数互不重叠）；
或 `cp *.before 回原路径` + 删除 `NEW_FILES.txt` 所列文件。常驻服务（finhack server / dashboard）重启后加载。

判定：
- `pytest tests/test_fee_consistency.py tests/test_quotes_fallback_visibility.py tests/test_match_data_failure_logging.py tests/test_rights_corporate_action.py tests/test_close_today_split.py`（39 例）；
- 默认配置零漂移：期货探针 v3/v7/v12/v19 锚点、ma_cross、cross_matrix cn_option/buyhold/1d MATCH 0.10bp；
- us/hk：对账 verdict 不变，收益绝对值因最低佣金 5→0 变化（新基线起点 2026-12-12）。
