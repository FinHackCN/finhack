# 模拟盘三张表 Schema

> **适用读者**：运维与开发者 ｜ **前置**：用模拟盘对账，或读过模拟盘与实盘

> 适用于 `channel=paper`（unitrader vendor）的 orders / fills / snapshots 三张表。
> 落盘位置：`data/paper/{run_id}/`，每表双写 `parquet + csv`（原子写：先写临时文件再 `os.replace`）。
> 设计原则：**与回测结构化输出（`finhack/trader/vendor_common/base.py` 的 `VendorResult` 五表）同构**——orders ⊇ VendorResult.orders_df，fills ⊇ trades_df + 撮合假设字段，snapshots ≈ equity_df（账户行）+ positions_df（持仓行）合一张长表。对账器（`paper_reconcile`）只按本 schema 消费。

下表的字段名、顺序就是落盘文件的列（读一遍 `orders.parquet` 就能对上）。

## 0. run 元数据 `run_meta.json`

```json
{
  "run_id": "paper_20261216_232453750440_cn_stock_ma_cross_1d_legacy",
  "schema_version": "…",
  "channel": "paper",
  "match_mode": "legacy | bar_replay",
  "created_at": "ISO8601",
  "finished_at": "ISO8601",
  "ctx": {"vendor": "unitrader", "market": "…", "freq": "…",
          "start_time": "...", "end_time": "...", "strategy": "...",
          "cash": 1000000.0, "project_path": "..."},
  "matching": {"slip_type": "pricerelated|fixed|none", "slip_value": 0.001,
               "vol_ratio": 0.15, "fees": {"commission": 0.0003,
               "min_commission": 5.0, "stamp_tax": 0.001, "enabled": false},
               "entry_price": "same_day_close | next_day_bar_replay"},
  "trading_days": ["2025-09-01", "..."],
  "counts": {"orders": 134, "fills": 134, "snapshots": 83}
}
```

## 1. `orders.parquet` / `orders.csv` — 委托全生命周期（一单一行，最新状态）

| 字段 | 类型 | 说明 | VendorResult 对应 |
|---|---|---|---|
| order_id | str | 通道侧唯一委托号（`ut-000001`） | order_id |
| run_id | str | 所属模拟运行 | — |
| client_order_id | str? | 幂等键（策略传入） | — |
| symbol | str | 标的 | symbol |
| side | str | BUY / SELL（finhack 四值已经归一；原始值存 side_raw） | side |
| side_raw | str | 下单原始 side（BUY/SELL/SHORT_OPEN/SHORT_CLOSE） | — |
| position_effect | str? | OPEN / CLOSE / CLOSETODAY / CLOSEYESTERDAY | — |
| order_type | str | MARKET / LIMIT | type |
| price | float? | 限价单委托价（市价单为空） | price |
| volume | float | 委托数量（正数） | volume |
| filled_volume | float | 已成交数量 | filled_volume |
| avg_fill_price | float | 成交均价（0 = 未成交） | avg_fill_price |
| status | str | SUBMITTED → PENDING_NEW / NEW →（PARTIALLY_FILLED）→ FILLED / REJECTED / CANCELLED | status |
| reason | str? | 终态原因：`资金不足` / `持仓不足` / `无行情快照` / `日终未成交` / `撮合时资金不足` / `撮合时持仓不足` / `T+1规则拦截` / `涨跌停` / `停牌` … | — |
| ts_submit | str | 提交时间（ISO8601，回放日内的调度时刻） | submit_ts |
| ts_first_fill | str? | 首笔成交时间 | — |
| ts_update | str | 最后状态变更时间 | fill_ts |
| eligible_date | str | 可撮合起始日（bar_replay：下单日 + 1；legacy = 下单日） | — |
| n_fills | int | 成交笔数（部分成交计数） | — |

## 2. `fills.parquet` / `fills.csv` — 成交明细（一笔一行，含撮合假设标记）

| 字段 | 类型 | 说明 | VendorResult 对应 |
|---|---|---|---|
| fill_id | str | 成交唯一号（`{order_id}#{seq}`） | — |
| run_id | str | 所属模拟运行 | — |
| order_id | str | 关联委托 | order_id |
| symbol | str | 标的 | symbol |
| side | str | BUY / SELL | side |
| price | float | **成交价（假设价，已含滑点）** | price |
| volume | float | 成交数量 | volume |
| commission | float | 佣金（bar_replay 且 fees.enabled 时计提，legacy 为 0） | commission |
| tax | float | 印花税（同上） | tax |
| ts | str | 成交时间（撮合发生的回放时刻） | ts |
| bar_time | str | 撮合所依据的 bar 时间戳 | — |
| px_raw | float | 滑点前基准价（bar open 或 limit 价） | — |
| slip_bps | float | 滑点幅度（price vs px_raw，单位 bp） | — |
| assumption | str | 撮合假设标识：`legacy_close_v1` / `bar_open_v1` / `bar_limit_touch_v1` | — |
| liquidity_capped | bool | 是否被量比上限截量（bar.volume × vol_ratio） | — |
| unfilled_remaining | float | 本笔成交后剩余未成交量（0 = 全部成交） | — |

## 3. `snapshots.parquet` / `snapshots.csv` — 日终快照（账户行 + 持仓行合一张长表）

`kind` 列区分两类行。

**账户行（kind = `account`，每日一行，日终收盘后视角）**

| 字段 | 说明 |
|---|---|
| date | 交易日 YYYY-MM-DD |
| cash | 现金 |
| available | 可用资金 |
| market_value | 持仓市值（收盘价计） |
| nav | 净值 total = cash + market_value |
| n_positions | 持仓只数 |

**持仓行（kind = `position`，每日每持仓标的一行）**

| 字段 | 说明 |
|---|---|
| date / symbol | 交易日 / 标的 |
| volume | 持仓量 |
| available | 可用量（T+1 语义未启用时 = volume） |
| avg_price | 成本均价 |
| last_price | 日终标记价（当日收盘） |
| market_value | 该标的市值 |

账户行 symbol 为空串；持仓行 cash / nav 等账户列为空。回放器（`paper_replay --validate`）以此表与重放推演互为校验（现金 / 持仓 / NAV 容差 0.01 元）。

## 4. 状态机与撮合假设口径

```text
legacy 模式（接口同构验证，保持既有语义）:
  place_order →（资金 / 持仓 / 行情前端校验）→ FILLED（当日已知收盘价）或 REJECTED
  假设标识 legacy_close_v1；零费用、无滑点、无 T+1、无部分成交

bar_replay 模式（摩擦暴露）:
  place_order(D) → SUBMITTED → PENDING（eligible_date = D+1，前端校验失败即 REJECTED）
  D+1 起 bar 回放：on_bar 逐 bar 撮合
    MARKET: 首个有效 bar 的 open（+滑点）成交；bar.volume <= 0 跳过（停牌 / 无成交）
    LIMIT BUY:  open <= limit → 以 open 成交；否则 low <= limit → 以 limit 成交
    LIMIT SELL: open >= limit → 以 open 成交；否则 high >= limit → 以 limit 成交
    单 bar 成交量上限 = bar.volume × vol_ratio（默认 0.15，与回测同参），超出部分后续 bar 续撮
    撮合时资金 / 持仓不足 → 按可用量截量（0 则撤单，reason = 撮合时资金不足 / 持仓不足）
  on_day_end: eligible_date <= 今日 且未成交完 → CANCELLED（reason = 日终未成交）
  假设标识 bar_open_v1 / bar_limit_touch_v1；费用 / 滑点参数与回测同源（slip_type / slip_value）
```

滑点模型与回测 `trade_center._apply_slippage` 同一公式（买入上滑、卖出下滑；pricerelated / fixed），参数同源注入（`slip_type` / `slip_value`，默认 pricerelated 0.001）；等价性由仓库测试 `tests/test_paper_matching.py` 的 `test_slippage_equivalence` 对回测实现逐参数网格断言。

## 5. 对账产物（`data/paper/{run_id}/recon/`，由 paper_reconcile 生成）

- `recon_daily.csv`：date, nav_paper, nav_bt, diff_bp, cum_diff_bp, breach（超阈值标记）
- `recon_report.md`：汇总 + 告警 + 未成交原因分类 + 撮合假设差异分解
- `attribution.md`：逐差异事件归因（MATCHING_ASSUMPTION / TIMING_DIFF / FEES / DATA_DIFF / T_PLUS_1 / OTHER_UNATTRIBUTED），未归因差异禁止调参收敛

怎么用见 [模拟盘与实盘.md](模拟盘与实盘.md#3-与回测对账)，上线判据见 [模拟盘上线检查单.md](模拟盘上线检查单.md)。
