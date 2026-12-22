# 回测取数与「预加载」：真实参数与提速办法

> **适用读者**：跑全市场 / 分钟级回测觉得慢、内存吃紧的用户 ｜ **前置**：读过 [回测与策略.md](docs/回测与策略.md) 第 4、6 节
>
> 2026-12 之前的本页描述的是 2023 版引擎的 `preload_data` / `preload_extra_months` 两个开关——当前代码里**没有**这两个参数，照着配不会生效。本页按当前实现重写。

## 1. 引擎是怎么取数的

内置引擎（`--vendor=backtest`）在 `finhack trader run` 开跑时做三件事（`finhack/trader/backtest/engine/backtest_engine.py`）：

1. **预校验**（`_precheck_data`）：按 `market` / `freq` / `universe` / 区间扫 `data/market/kline/`，报告 universe 覆盖率、区间内有没有行情、基准有没有入库、坏文件；缺口大时在日志开头用 WARNING 列出来（`[数据预校验]`）。
2. **按标的加载区间内的行情**：策略给了 `self.universe` 就只加载这些标的；没给就按市场股票列表全量加载（`strategies/{市场}/{策略}.py` 的 `initialize` 里也能用 `self.get_stock_list()` 现取）。日线按年份读 CSV 或整年 parquet（单年份超过 100 个代码时自动走 parquet），分钟线读 timebased 目录的 `*_merged.csv` / parquet。
3. **按需取因子 / 参考数据**：策略里的 `get_quotes` / `get_klines` 走 `DataInterface`（`finhack/library/data.py`），带进程内缓存与 Redis / 文件缓存（`core.conf [cache] type`）。

所以「预加载多少」由 **`universe` 的大小** 和 **区间长短** 决定，没有单独的「预加载月数」开关。

## 2. 能调的参数（命令行 `key=value` 或 `data/config/args.conf [trader]`）

| 参数 | 默认 | 作用 |
|---|---|---|
| `universe` | 空 = 策略 / 市场默认 | 回测的标的池（逗号分隔）。**全市场几千只时最有效的提速手段就是给它几十只**；不填就按策略里的 `self.universe`，再没有就全量 |
| `freq` | `1d` | `1m` 分钟级回测读 timebased merged 文件，内存与耗时都高一个量级；日线回测别写成 `1m` |
| `market` / `start_time` / `end_time` | — | 决定扫哪些年份目录；区间越短越快（预校验也会先告诉你区间内有没有数据） |
| `benchmark` | `MARKET_CONFIG`（cn_stock 000300.SH） | 基准行情单独加载；没入库时不算基准 / 跟踪误差 / 信息比率（日志 WARNING） |
| `log_level` | `INFO` | 每个交易日都有一行 INFO；只想要结果用 `WARNING`（绩效四行不受影响） |

其它回测规则参数（手续费、滑点、`rule_list`、涨跌停口径 `rule_mode` / `FINHACK_RULE_MODE`）见 [回测与策略.md §6](docs/回测与策略.md) 与 [命令行参考.md](docs/命令行参考.md) 的「环境变量」表。

## 3. 提速：三件按性价比排序的事

1. **把 parquet 缓存建起来**：`finhack kline cache --market=<市场> --freq=1d` 把年份 CSV 转成整年 parquet——单年份标的多时引擎自动走 parquet，比逐个读 CSV 快得多；采集器采完会自动转，手工拷入 / `finhack demo init` 放进来的要自己转一次（模拟盘只读缓存，必须转）。
2. **给策略一个 universe**：`strategies/cn_stock/ma_cross.py` 的写法是 `self.universe = [...]`；或命令行 `universe=600036.SH,000001.SZ`。
3. **缩小区间**：先跑一年确认逻辑，再放大到全区间。

## 4. 内存与「按年读取」的两个开关

- 分钟级回测的内存主要是 timebased merged 文件：一个月全市场约几 GB，按机器内存决定区间长短；日线可以忽略。
- 怀疑行情读取漏数据时，用 `DISABLE_TIMEBASED_EARLY_EXIT=1` 关掉「按 timebased 目录判断某年是否新鲜、提前结束扫描」的优化，回退到完整扫描做对照（[命令行参考.md](docs/命令行参考.md)「环境变量」）。
- 行情文件读不出来（损坏 / 列数不对）时默认报错并点名文件（`corrupt_policy=error`）；要带着缺口继续跑用 `FINHACK_KLINE_CORRUPT_POLICY=warn` / `skip`，见 [数据格式.md](docs/数据格式.md)。

## 5. 外部引擎

`--vendor=rqalpha` / `backtrader` / `zipline` 等在子进程里跑，取数同样走 `DataInterface`；子进程用哪个解释器由 `FINHACK_VENDOR_PY` / `FINHACK_VENDOR_PY_<引擎>` 决定（引擎包装在别的环境里时用），zipline 的行情包位置由 `ZIPLINE_ROOT` 决定（默认 `~/.zipline`）。
