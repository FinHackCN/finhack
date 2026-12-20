# hk-stamp-host-parity — 2026-12-20 回滚锚点

用户裁决第四批落地：① hk 规则表 v2000 基线印花税回改 0.0013 + 引擎 versioned 模式只读规则表（`a210c02`）
② 费率同源扩到 rqalpha / veighna / nautilus（`d54b305`）③ factorrsius_us_1d 归因收尾（非本仓：探针改严格 T-1、
us_stock 2026 指标强制重算，见会话 `artifacts/factorrsius-us-1d-no-trades-attribution.md`）。
对应 CHANGELOG.md 的 `hk-stamp-host-parity — 2026-12-20` 条目。

回滚 = `cp 本目录的 .before 文件回原位`（路径按下划线还原）+ 重启对应服务；两提交互相独立，可分别回滚。

- `*.before`：本次**修改过的已跟踪文件**在各提交之前的**已提交版本**（`git show <commit>^:<path>`）：
  - ← `a210c02^`（A1+A2：hk 印花税单一真源）
    - `finhack_trader_backtest_markets_hk_stock_hk_trading_rules_versions.py.before`
    - `finhack_trader_backtest_engine_trade_center.py.before`
    - `tests_test_fee_consistency.py.before`
  - ← `d54b305^`（C+：三宿主费率同源）
    - `finhack_library_market_context.py.before`
    - `finhack_trader_rqalpha_rqalpha_trader.py.before`
    - `finhack_trader_veighna_veighna_trader.py.before`
    - `finhack_trader_veighna_host.py.before`
    - `finhack_trader_nautilus_nautilus_trader.py.before`
    - `tests_test_fee_parity_hosts.py.before`
- `NEW_FILES.txt`：本批新增的已跟踪文件（无）。
