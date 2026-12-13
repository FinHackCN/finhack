# te-ir-collector-dedup — 2026-12-13（快照于 `versions/te-ir-collector-dedup-20261213/`）

来源：用户转来的两份外部审稿文档——
`finhack-te-ir-misalignment.md`（回测 TE/IR「错位一天」）与
`finhack-data-hub-quality.md`（数据中枢重复入库）。两份的核心指控逐条对照源码、
真实 pkl 与生产日志核实成立后才修；修前复现（红）、修后通过（绿）。

回滚 = 把本目录的 `.before` 文件拷回原位（文件名把 `/` 换成 `_`），
再删掉 `NEW_FILES.txt` 列的三个新文件，然后预检后重启 dashboard。

## 1. 回测的跟踪误差 / 信息比率按交易日逐日配对

**问题**（`trader/backtest/engine/backtest_engine.py::_calculate_benchmark_performance`）：
策略日收益有 N 个（首日是「首日总资产 / 初始资金 - 1」），基准日收益只有 N-1 个
（首日没有前收盘，`pct_change().dropna()` 丢掉）。原实现按长度从头截断
`strategy[:N-1] - bench[:N-1]`，等于拿策略第 t 天对基准第 t+1 天。
dashboard 的 `server/default/metrics.py`（`r[:n], b[:n]`）与 `server/default/api.py`
（基准净值曲线比策略曲线少一天）是同一个错位。

**实测**（三个真实 buyhold 回测 pkl + 真实沪深 300 行情，只读）：

| 年度 | 旧 TE | 对齐后 TE | 旧 IR | 对齐后 IR | 日收益相关系数 |
|---|---|---|---|---|---|
| 2022 | 41.33% | 26.32% | 0.027 | 0.043 | −0.006 → 0.689 |
| 2023 | 24.67% | 15.43% | −0.392 | −0.627 | 0.054 → 0.696 |
| 2024 | 32.18% | 19.14% | 1.011 | 1.700 | −0.005 → 0.649 |

旧值 = `np.std(returns[:241] - bench_returns, ddof=0) × √252`，逐位相等。

**改法**：新增 `finhack/library/return_alignment.py`（纯函数）。引擎把基准收盘价按
`daily_history` 的交易日历配对：基准在交易日 d 的日收益 = close[d] / close[d 的上一个
交易日] - 1，仅当两天都有真实收盘价；回测首日没有基准收益可配，不参与。拿不到日期
时退回「按位置、末一天对末一天」并打警告。pkl 的 `bench_returns` 仍是 N-1 个、含义不变
（第 i 个 = 第 i+2 个交易日的收益），新增 `bench_dates`。

**行为变化（须知）**：
- `indicators.tracking_error` / `information_ratio` 的数值会变（见上表）；依赖旧值的研报、
  排行榜、风控阈值需要重新出数。
- `benchmark.annual_return` 的年化期数由策略交易日数 N 改成基准首末收盘价之间的期数 N-1
  （2022 / 2023 / 2024 分别差 −0.0805 / −0.0474 / +0.0759 个百分点）。
- 跟踪误差只剩浮点残差（策略与基准同涨同跌，如指数复制）时，信息比率按 0 处理——
  否则「超额 / 1e-15」会算出十几位数。
- `benchmark.volatility` 改用基准自身的全部日收益（常规情况下与旧值相同）。
- dashboard：富指标、基准 / 超额净值曲线改成同日期配对；`alpha` / `beta` 现在能算出来
  （empyrical 0.5.x 返回 ndarray，原来只认 tuple，一直是空的）。

**测试**：`tests/test_te_ir_alignment.py`（42 例）。修复前 20 例红。

## 2. tushare 采集「先删当天、再追加」的删除必须真的执行

**问题**：`library/db.py::delete` 拿不到写入锁（等 5 分钟）或执行异常时只记一条 ERROR
就返回。`collector/tushare/astockprice.py` 的调用方不检查结果，照常打印「已删除」并追加
——2026-10-30 02:05 的 A 股日线就是这样变成 11,140 行（5,570 × 2）；
每日指标 / 复权因子 / 涨跌停价 / 资金流 4 张表同一天同样翻倍。
写后验证发现了行数翻倍，但只记日志就跳到下一天，下一天成功后把检查点推过去，
出问题的那天从此不再被重做。
周线 / 月线是另一条路：循环只追加不按日删，`getLastDateAndDelete` 只删 000001.SZ 一只
就返回最大日期，检查点丢失后从库里的最后一天重抓，全部代码再追加一份
（月末那几周被写成 ×2～×4）。

**改法**：
- `DB.delete(sql, connection, raise_on_fail=False) -> bool`：返回删除是否真的执行；
  `raise_on_fail=True` 时抛出。默认行为不变（别的调用方靠它「尽力删」）。
- `tsSHelper.deleteStrictly`：拿不到锁 / 异常时等 30 秒重试，3 次都不行返回 False。
- `daily`：删不掉就不写这一天；写完发现行数多于数据源（= 有重复）当场删除重做一次；
  有日期没写对时这次运行不再前移检查点（下次运行从检查点日期重做）；
  重试写入前清理部分写入的数据，清不掉不再追加。
- `weekly` / `monthly` / `getPrice`：每一天先删（全部代码）再写，写后核对行数，
  没写对不前移检查点。`index_daily` 与对账 apply 同一句写法一并改。
- 单日期修复模式（`daily` / `daily_basic` 的 `target_date`）：删不掉直接返回失败。

**行为变化（须知）**：锁被占住时当天可能少写（下一次运行补上），而不是带着重复行往前走。

**测试**：`tests/test_collector_delete_then_write.py`（16 例，临时 SQLite + 假锁重放事故）。
修复前 16 例全红。

## 3. 按日期区间加载因子时，结束日要整天包含

**问题**：`library/data.py` 的两个因子加载函数（`_load_matrix_factors`、`_iter_matrix_factors_by_code_chunk`）
先用 `_normalize_dates` 把结束日统一成 `YYYY-MM-DD`，再 `pd.to_datetime` 得到当天 00:00，
按 `index <= end_dt` 过滤——最后一天 09:30 的 bar 被截掉。指标引擎按年取区间（`YYYY0101`～`YYYY1231`），
年末那天没有输入，指标 / 估值 pkl 就缺这一天。向量因子那条路是字符串比较，time 带时刻时同样把最后一天滤掉。

**实测**（生产因子库，只读）：基础字段 `close.pkl` 2024 年 242 天、末日 2024-12-31；
`MA_0.pkl` / `pe_0.pkl` 241 天、末日 2024-12-30；2025 年同样；2023 年（末日 12-29）三者都是 242 天。

**改法**：结束时间取到当天 23:59:59（`normalize() + 1 天 - 1 秒`）；向量因子按日期前 8 位比较。
开始日不变。

**行为变化（须知）**：只影响「结束日是交易日」的区间——现在能加载到那一天的因子。
**已经缺 12-31 的历史 pkl 不会自动补上**，要对 2014 / 2015 / 2019 / 2020 / 2021 / 2024 / 2025 年重算指标 / 估值。

**测试**：`tests/test_factor_range_last_day.py`（8 例）。修复前 7 例红。

## 回归

| 树 | Python | 结果 |
|---|---|---|
| a07b03d（基线，不含本轮两个测试文件） | 3.13.5 | 771 passed / 1 failed |
| a07b03d + 前两项 | 3.13.5 | 829 passed / 1 failed |
| a07b03d + 前两项 | 3.11.16 | 764 passed / 2 skipped / 0 failed |
| a07b03d + 本快照（三项） | 3.13.5 | 837 passed / 1 failed（同上） |
| a07b03d + 本快照（三项） | 3.11.16 | 见本会话工作区 `logs/r7/full_py311.out` |
| a07b03d + 本快照（三项） | 3.12.9 | 见本会话工作区 `logs/r7/full_py312.out` |

那 1 个失败（`test_oob_hardcoded_paths::TestDashboardApi::test_import_no_longer_puts_author_paths_on_sys_path`）
在基线上同样失败：解释器本身装在 `/root/anaconda3/envs/finhack-dev` 下，撞上「作者路径」断言，
与本次改动无关。

## 未做（另案）

- 生产库里已有的重复行（约 10.7 万行）没有清——写采集库要用户点头。
- 生产因子库里已经缺 12-31 的指标 / 估值 pkl 没有重算（七个年份 × 全市场，重活，要用户点头）。
- `get_klines` 的 timebased 回退路径没有去重（`library/data.py` 有兄弟会话的在途改动）。
- `ggt_top10` 开头的删除、财务系列表、`baseCollector` 里同类的 `DB.delete` 写法未改。
- 取数抛异常时仍保存当天的检查点（那一天会永久缺口）未改。
