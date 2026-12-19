# audit-v2-followup2 — 2026-12-20 回滚锚点

用户裁决第二批落地：① 1m/1d 预加载的代码过滤下推（F11）② hk/us 印花税与监管费向 adapter 规则表对齐（F10c）。
对应 CHANGELOG.md 的 `audit-v2-followup2 — 2026-12-20` 条目。对账/修复报告：
`~/.helmopc-data/workspace/20261022_0204-9ad2/tasks/01-10月26日-02-53/artifacts/backtest-engine-audit-v2-fixes.md`（§十一）。

- `*.before`：本次**修改过的已跟踪文件**在各提交之前的**已提交版本**（`git show <commit>^:<path>`）：
  - `finhack_trader_backtest_core_data_center.py.before` ← `c763c3c^`（F11）
  - `finhack_library_market_context.py.before`、`finhack_trader_backtest_backtest_trader.py.before`、
    `finhack_trader_backtest_engine_trade_center.py.before`、`tests_test_fee_consistency.py.before` ← `c32ee55^`（F10c）
  注意：`.before` 是**提交态**快照，不含工作树里他人的未提交改动——直接 `cp` 回原位会抹掉那些改动；
  工作树有在途改动时请优先 `git revert`。
- `NEW_FILES.txt`：本批**新建**的仓内文件清单。回滚 = 删除这些文件。
- 快照不含生产数据、不含凭据。

提交（分支 main，按时间序）：`c763c3c` F11 预加载过滤下推 → `c32ee55` F10c 印花税与监管费对齐 → 本条目的 docs 提交。
（前一批：`5a347d6` / `534bc42` / `b820e30` / `73aadd3`，见 `versions/audit-v2-followup-20261219/`。）

回滚：按需 `git revert <hash>`（两项互不依赖）；或 `cp *.before 回原路径` + 删除 `NEW_FILES.txt` 所列文件。
常驻服务（finhack server / dashboard）重启后加载。

行为影响（回滚即恢复）：
- F11 只改「读了多少」，不改读出来的内容——回滚后结果不变，只是 1m 单标的预加载重新变成整年全市场读入
  （v13a 实测 30 GB+ / 5 分钟不动）。
- F10c 改 us/hk 的扣费：回滚后 us factor_rt_us +4.24→+4.28 USD、hk factor_rt_hk +98.62→+98.17 HKD，
  `tests/test_fee_consistency.py` 的 F10c 段（31 例参数化展开）会红。

判定：
- `pytest tests/test_fee_consistency.py tests/test_preload_code_filter_pushdown.py`（63 例）；
- `bash tests/backtest_bugverify/run_verify.sh v13a`：应在 1 分钟内跑完且 `[VERIFY-v13a-visibility] OK`；
- `bash tests/backtest_bugverify/verify.sh full`。
