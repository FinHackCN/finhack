# audit-v2-followup — 2026-12-19 回滚锚点

回测引擎审计 v2 遗留项收口（P3 缩减分支 / verify.sh 重锚 / 探针补部署 / hk-us 佣金率对齐），对应
CHANGELOG.md 的 `audit-v2-followup — 2026-12-19` 条目。修复/对账报告：
`~/.helmopc-data/workspace/20261022_0204-9ad2/tasks/01-10月26日-02-53/artifacts/backtest-engine-audit-v2-fixes.md`（§九）。

- `*.before`：本次**修改过的已跟踪文件**在各提交之前的**已提交版本**（`git show <commit>^:<path>`）：
  - `finhack_library_market_context.py.before` ← `534bc42^`（佣金率对齐 F10b）
  - `tests_test_fee_consistency.py.before` ← `534bc42^`（对赌测试加在同一文件）
  - `tests_backtest_bugverify_verify.sh.before` ← `b820e30^`（ma_cross 重锚）
  注意：`.before` 是**提交态**快照，不含工作树里他人的未提交改动——直接 `cp` 回原位会抹掉那些改动；
  工作树有在途改动时请优先 `git revert`。
- `NEW_FILES.txt`：本批**新建**的仓内文件清单。回滚 = 删除这些文件。
- demo_project 侧（不在仓内、不在本快照）：`demo_project/strategies/{cn_stock/v2b_limitup.py,
  cn_stock/v8_order_value.py, cn_stock/v13a_1m_visibility.py, cn_stock/v13b_dividend.py,
  cn_stock/v14_suspend.py, cn_fund/v16_lunch_break.py}` 是从
  `tests/backtest_bugverify/strategies/` 原样复制（`cp -p`，未覆盖既有文件）；回滚 = 删除这 6 个副本。
- 快照不含生产数据、不含凭据。

提交（分支 main，按时间序）：`5a347d6` P3 缩减分支 → `534bc42` hk/us 佣金率对齐 + 对赌测试 →
`b820e30` verify.sh 重锚 → 本条目的 docs 提交。

回滚：按需 `git revert <hash>`（三项互不依赖）；或 `cp *.before 回原路径` + 删除 `NEW_FILES.txt` 所列文件。
常驻服务（finhack server / dashboard）重启后加载。

判定：
- `pytest tests/test_fee_consistency.py tests/test_sell_reduce_recompute.py`（28 例）；
- `bash tests/backtest_bugverify/verify.sh quick`：ma_cross 应为 -4.1320% / -41320.32 / 夏普 -1.51 / 回撤 -5.73% / 20 笔
  （回滚重锚后该步重新变红，属预期）；
- us/hk：factor_rt_us 净盈亏 +4.28 USD、factor_rt_hk +98.17 HKD 为对齐后新基线（回滚对齐后回到 +4.12 / +103.92）。
