# M8 模拟盘升级：测试与验收（test/paper/）

> 对应计划：m8-paper-plan（M8-1/2/3 + 上线判据）。
> 全部使用真实生产数据（cn_stock 1d parquet，ma_cross 策略，2024-03-01~2024-06-30 ≈80 交易日）。

## 一键验收

```bash
cd /mnt/ssd2/finhack-dev && ./test/paper/run_m8_acceptance.sh
```

覆盖：M8-1d 三张表+回放 → M8-3a/3b 撮合语义 → M8-2d 对账 e2e →
M8-3c 校准管线 → **CLI 全链路**（`finhack trader run --vendor=unitrader
channel=paper paper_match=bar_replay`）→ 回放工具 CLI → 判据文档在库检查。

## 测试文件

| 文件 | 验收项 | 断言要点 |
|---|---|---|
| `test_paper_ledger.py` | M8-1b/1c/1d | 三张表六文件+meta 齐全、schema 列齐、80 日快照、**独立重放==快照**（现金/持仓/NAV 容差 0.01 元）、任一日重建、legacy+bar_replay 双模式 |
| `test_paper_matching.py` | M8-3a/3b | 防未来函数（当日下单当日不成交）、市价次日开盘+滑点、限价 open/触达/未触达三分支（买卖对称）、量比 0.15 截量跨 bar 续撮、停牌 bar、日终撤单（当日单不误伤）、撮合时资金不足截量不穿透、费用同参、**滑点公式与回测逐网格等价**、ledger 假设字段、legacy 回归 |
| `test_paper_reconcile.py` | M8-2a/2b/2c/2d | native 基线（CLI 子进程）×paper 双模式：≥20 日报表、配对价差可度量、FEES 分量非零、归因类别命中（MATCHING_ASSUMPTION/TIMING_DIFF）、前提校验、样本量说明 |
| `test_paper_calibration.py` | M8-3c | 同源自对拍价差恒 0（管线正确性）；+0.5% 扰动 → -50bp/REVIEW（阈值判定） |

## 实现代码位置（框架侧，demo_project 未动）

| 模块 | 职责 |
|---|---|
| `finhack/trader/unitrader/paper_ledger.py` | 三张表账本（原子双写 parquet+csv、run_meta、列校验） |
| `finhack/trader/unitrader/paper_replay.py` | 回放工具（模块+CLI：--list/--date/--validate） |
| `finhack/trader/unitrader/paper_reconcile.py` | NAV 对账（日差/成交配对/归因分解/50bp 告警/报表四件套） |
| `finhack/trader/unitrader/paper_calibration.py` | 校准对拍（paper 假设价 vs 实盘成交价分布，报告落 reports/） |
| `finhack/trader/unitrader/slippage.py` | 滑点模型（与回测 `_apply_slippage` 同公式同参数） |
| `finhack/trader/unitrader/channels.py` | PaperChannel 重写（legacy/bar_replay、埋点、bar 撮合） |
| `finhack/trader/unitrader/host.py` | bar 流回放、日界钩子、日终快照、warmup 预热窗 |
| `finhack/trader/unitrader/unitrader_trader.py` | run_id/账本/撮合参数装配 |
| `finhack/docs/模拟盘三张表schema.md` | schema v1 字段表（下游依赖，一次定稿） |
| `finhack/docs/模拟盘上线检查单.md` | 上线 go/no-go 判据 v1 |

## 关键语义（撮合假设口径，详见 schema 文档 §4）

- **legacy**：当日已知收盘价立即成交、零费用零滑点（接口同构验证，保持既有语义——
  compare 白名单口径不变）。
- **bar_replay**：T 日下单 → T+1 逐 bar 撮合；市价=bar 开盘+滑点；限价按
  open/high/low 触达；单 bar 量比 0.15 上限部分成交；撮合时资金/持仓不足截量；
  日终未成交撤单；费用/滑点与回测同参同源；全部假设写入 fills 表。

## 已知边界（如实声明）

1. **M8-3c 真实校准 BLOCKED**：实盘通道未接通，无真实成交可对拍（禁 mock 红线）。
   管线已就绪并用同源对拍验证；上线检查单第 5 项相应标记。
2. bar_replay 模式与回测的 NAV 差是**摩擦暴露的预期结果**（T+1 时点、量比、费用），
   对账报告将其分解进 TIMING_DIFF/FEES/PAPER_ONLY 等类别；残差
   （OTHER_UNATTRIBUTED）主导时按检查单要求人工归因，禁止调参凑收敛。
3. 调度仍为收盘后统一补放（既有语义）；策略在 bar_replay 下的决策视角为
   当日收盘、执行为次日 bar（真实 T+1 执行近似）。
