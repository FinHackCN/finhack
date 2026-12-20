# audit-v2-followup3 — 2026-12-20 回滚锚点

用户裁决第三批落地：① 港股印花税「规则表 == 引擎」对赌（规则表 v2000 基线按裁决不动）② factorrsius_us_1d
零成交归因与修复（因子引擎指标输入的预热段）③ backtrader / zipline 宿主费率与内置引擎同源。
对应 CHANGELOG.md 的 `audit-v2-followup3 — 2026-12-20` 条目。对账/修复报告：
`~/.helmopc-data/workspace/20261022_0204-9ad2/tasks/01-10月26日-02-53/artifacts/backtest-engine-audit-v2-fixes.md`（§十二）
与 `artifacts/factorrsius-us-1d-no-trades-attribution.md`。

- `*.before`：本次**修改过的已跟踪文件**在各提交之前的**已提交版本**（`git show <commit>^:<path>`）：
  - `finhack_factor_default_indicatorEngine.py.before` ← `7fbc237^`（F12 预热段补全）
  - `tests_test_fee_consistency.py.before` ← `60f455d^`（新增港股印花税对赌）
  - `finhack_library_market_context.py.before`、`finhack_trader_backtest_engine_trade_center.py.before`、
    `finhack_trader_backtest_backtest_trader.py.before`、`finhack_trader_backtrader_backtrader_trader.py.before`、
    `finhack_trader_zipline_zipline_trader.py.before` ← `36c0335^`（F13 宿主费率同源）
  注意：`.before` 是**提交态**快照，不含工作树里他人的未提交改动——直接 `cp` 回原位会抹掉那些改动；
  工作树有在途改动时请优先 `git revert`。
- `NEW_FILES.txt`：本批**新建**的仓内文件清单。回滚 = 删除这些文件。
- 不在仓内、不在本快照的相关物：AAPL 的 2026 因子目录备份
  `work/backup_us_stock_2026_AAPL_20261220/`（只备份、未改动原文件）；给 conda finhack 环境装的 pytest
  在用户目录 `~/.local/lib/python3.12/site-packages`（`pip install --user pytest`）。
- 快照不含生产数据、不含凭据。

提交（分支 main，按时间序）：`7fbc237` F12 预热段补全 → `60f455d` 港股印花税对赌 → `36c0335` F13 宿主费率同源 →
本条目的 docs 提交。（前两批：`5a347d6`/`534bc42`/`b820e30`/`73aadd3` 与 `c763c3c`/`c32ee55`/`7abe8c8`。）

回滚：按需 `git revert <hash>`（三项互不依赖）；或 `cp *.before 回原路径` + 删除 `NEW_FILES.txt` 所列文件。
常驻服务（finhack server / dashboard）重启后加载。

行为影响（回滚即恢复）：
- F12 只影响「因子库只覆盖窗口后半段」的市场（当前只有 us_stock）：回滚后指标重算重新丢预热年；已落盘的 pkl 不变。
- `60f455d` 只加测试，无行为影响。
- F13 改变 backtrader / zipline 宿主在 us/hk 下的扣费（回滚后 bt/zipline 侧回到 A 股默认：万 3 / 最低 5 / 印花 0.1%、
  无监管费），对账 gap 回到 F13 前的数值；cn 系宿主与内置引擎行为不变。

判定：
- `pytest tests/test_factor_input_leading_fill.py tests/test_fee_consistency.py`（finhack-dev）；
- `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /root/anaconda3/envs/finhack/bin/python -m pytest tests/test_fee_parity_hosts.py`
  （backtrader / zipline 只装在 finhack 环境；用户站点的 zarr 会注册一个起不来的 pytest 插件，故要关自动加载）；
- `bash tests/backtest_bugverify/verify.sh full`；
- 明早验收：`demo_project/data/factors/matrix/us_stock/1d/2026/AAPL/RSI_0.pkl` 的首个有效日应回到 2026-01-02。
