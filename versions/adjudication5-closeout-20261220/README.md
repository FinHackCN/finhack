# adjudication5-closeout — 2026-12-20 回滚锚点

用户裁决第五批落地（「1是 2是 3按你建议来」）：① verify v19b 两锚按当前加密行情数据重锚 ② 全面测试分支
`test/20261220-fulltest-m7-engine` 并入 main ③ M7-07 / M7-08 / E-1 按建议办；另 B3 复跑时发现并修掉 F12 首版缺口（F12b）。
对应 CHANGELOG.md 的 `adjudication5-closeout — 2026-12-20` 条目；基线 `1c3a1fd` → `0503476`（main，本地未 push）。

## 四个提交文件集两两不相交（合并提交 `ec937f7` 带入 5 个文件 + 2 个新测试）

| 提交 | 内容 | 文件 |
|---|---|---|
| `ec937f7` | 合并全面测试两班修复（M7-01~06 / R2-01~06） | `market_context.py`、`backtest_trader.py`、`engine/trade_center.py`、`models/enums.py`、`models/order.py`、新增 `tests/test_m7_fulltest_engine{,_r2}.py` |
| `09e0077` | verify.sh v19b 两锚重锚（数据变更，非代码） | `tests/backtest_bugverify/verify.sh` |
| `54fbc35` | F12b：因子预热补段与库段拼成一帧 | `factor/default/indicatorEngine.py`、`tests/test_factor_input_leading_fill.py` |
| `0503476` | M7-07 非正数量/金额拒单；M7-08 涨跌停价四舍五入至 tick；E-1 基金用 ETF 计算器（tick 0.001） | `engine/backtest_engine.py`、`markets/cn_fund/cn_fund_adapter.py`、`markets/cn_fund/etf_calculator.py`、`markets/cn_stock/cn_stock_calculator.py`、新增 `tests/test_m7_adjudicated.py` |

注：M7-08 与全面测试 m6 班（`c2afdc8`）是同一缺陷的两份同义修复；合并整理班 `14e7361` 解冲突时保留了 m6 版实现
（Decimal 乘法 + NaN 防护，默认 ROUND_HALF_UP，规则表的 ceil/truncate 不在其映射内同样落到四舍五入），`tests/test_m7_adjudicated.py`
原样保留为口径锚。

## 回滚

**按提交**（推荐，逆序）：`git revert 0503476` → `git revert 54fbc35` → `git revert 09e0077` → `git revert -m 1 ec937f7`
（合并提交必须带 `-m 1`，保留第一父链 main）。在 `0503476` 之后的 main 上回滚 `0503476` 时，`cn_stock_calculator.py`
可能与 m6 版冲突——冲突处保留现行（m6 版）即可，两者口径相同。

**按文件**：`cp 本目录的 .before 文件回原位`（路径按下划线还原）+ 删除 `NEW_FILES.txt` 列出的文件 + 重启对应服务。
`.before` 是本批**修改过的已跟踪文件**在 `1c3a1fd`（本批之前）的已提交版本。**文末清单里的文件不要按文件回滚**
（其后又被别的提交改过，按文件回滚会连带回退）。

## 回滚后的验证锚

- `tests/backtest_bugverify/verify.sh full`：回到 `09e0077` 之前则 v19b 两锚应为旧值（残值 53710.13、建仓 52846）——
  该差异来自加密行情数据变更，与代码无关，重锚前的锚点对当前数据已不成立。
- `ma_cross -4.1320% / -41320.32`：本批四提交前后不变（回滚后仍应命中）。
- `tests/test_m7_adjudicated.py`、`tests/test_m7_fulltest_engine*.py`：回滚对应提交后这些测试变红属预期（对赌用例）。
- 回滚 `0503476` 后对账用例 `comprehensive` 的 native 成交应回到 749 笔（两个涨停日的市价卖单重新被误拒）。

## 快照生成时刻 main = `14e7361`（本批之后又被改动的本批文件 4 个）

下列文件在 `0503476` 之后被后续提交（合并整理班 `14e7361` 等）再次改动——**不要用 .before 按文件回滚它们**（会连带回退后续改动），改用 `git revert`：

- `finhack/library/market_context.py`
- `finhack/trader/backtest/backtest_trader.py`
- `finhack/trader/backtest/engine/trade_center.py`
- `finhack/trader/backtest/markets/cn_stock/cn_stock_calculator.py`
