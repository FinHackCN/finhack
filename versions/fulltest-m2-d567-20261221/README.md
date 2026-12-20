# fulltest-m2-d567 — 2026-12-21 回滚锚点

用户裁决落地（全面测试 M2 班留下三条待裁决：「D5 路径穿越修了吧，D6、D7 修了吧」）：

1. **D5**：`DataInterface` 的 `codes` / `market` / `freq` 会原样拼进数据文件路径，`codes=['../../outside/leak']`
   能把数据目录之外的任意 `.csv` 当行情读出来——新增 `check_path_component`（只拦路径语义，不设字符白名单），
   接入 `get_klines` / `get_quotes` / `get_adj_factors` / `get_stock_list` / `get_trading_calendar` 与三个加载器入口。
2. **D6**：`get_klines` / `get_quotes` 的入参校验挪到兜底 `try` 之外，入参错了清晰报错，不再被吞成空 DataFrame；
   新增 `_norm_kline_date`，int `YYYYMMDD` / 非零填充 / 带时间的字符串与交易日历同口径，照常出数据。
3. **D7**：`get_adj_factors` 的日期过滤改用 `_to_yyyymmdd`；上界不再嵌在 `if start_date:` 里（单独给 `end_date` 原来不生效）；
   认不出的日期清晰报错，不再「警告 → 退到不过滤」。

对应 CHANGELOG.md 的 `fulltest-m2-d567 — 2026-12-21` 条目。分支 `test/20261221-storage-cache-m2-d567`（基于 `main@704ae03`）。

回滚 = `cp 本目录的 .before 文件回原位`（路径按下划线还原）+ 重启对应服务。

- `*.before`：本次**修改过的已跟踪文件**在修改之前的已提交版本（`main@704ae03`，即 `704ae03:finhack/library/data.py`）：
  - `finhack_library_data.py.before` ← `finhack/library/data.py`
  - `tests_test_m2_fulltest.py.before` ← `tests/test_m2_fulltest.py`（18 例；修后 51 例）
- `NEW_FILES.txt`：本批新增的已跟踪文件（本目录的 README / NEW_FILES 之外无新增源码文件）。

对赌：`tests/test_m2_fulltest.py` 新增 33 例，修前 23 红 → 修后 51/51 绿；真实数据对拍（只读）正常入参两版逐值一致。
