# FinHack® 炼金术

[![CI](https://github.com/FinHackCN/finhack/actions/workflows/ci.yml/badge.svg)](https://github.com/FinHackCN/finhack/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue)
![License](https://img.shields.io/badge/license-GPL--3.0-green)

> **当前状态（2026-12-15）**：持续修复中。最近一次在全新的机器环境里按本页实测（Ubuntu）：安装与仓库自带测试在 Python 3.11 / 3.12 / 3.13 各走了一遍（每次推送 CI 自动跑，macOS / Windows / Ubuntu 三个平台的冒烟 job 全绿）；从新建项目到 Web 界面的全流程在 Python 3.13 走了一遍。
> 本页所有截图与命令行输出都来自一次真实的演示项目（100 只 A 股、2019～2025 日线），演示数据的做法见 [docs/快速开始.md](docs/快速开始.md)。
> 2025-04 之前的旧主线保留在标签 `legacy-main-20250402`。

## 项目介绍

**FinHack®** 是一个易于扩展的开源量化投研框架：数据采集、因子计算、因子挖掘、因子分析、机器学习训练、策略编写、量化回测、模拟盘 / 实盘接入，全部在一条命令行（`finhack`）里串起来，并附带一个 Web 界面（dashboard）。

<div>FinHack®, an easily extensible quantitative finance framework, integrates a complete workflow for quantitative investment research in its current version, including data collection, factor computation, factor mining, factor analysis, machine learning, strategy development, and quantitative backtesting. In later stages, it will expand to include more data sources, trading instruments, analytical tools, and practical plugins, aiming to create an open, customizable, and high-level quantitative finance framework to aid Quants and researchers in related fields with their financial research work.</div>

项目以「炼金术」为名：目标是可以把自己的想法——一个因子、一个模型、一条规则——随时接进流水线里试，而不是被框架限定死。

![dashboard 走一遍：研究首页 → 因子分析 → 因子研究 → 回测报告 → 模拟盘](docs/assets/demo-dashboard.gif)

## 项目特点

- **一条命令走完**：`collector → factor → trainer → trader → server`，每一步的产出落在项目目录里，看得见、能复用。
- **没有 token 也能用**：内置免费的 A 股行情源（东方财富公开数据，经 akshare），也有 tushare 采集器；自己的数据渠道写个适配器就能接进来。三条路落成同一套文件，后面的流程完全一样。
- **公式形式的因子引擎**：Alpha101、Alpha191 两个因子集内置，写公式就能算因子；因子挖掘（遗传规划 / LLM）与因子分析（IC / 分层 / 相关性 / 换手 / 年度明细）都有现成命令和页面。
- **回测贴合 A 股规则**：涨跌停、T+1、停牌、最小价格变动单位、手续费与印花税都可配；动态复权（回测中按复权因子实时还原，避免前后复权的价格误差）。
- **策略只是普通 Python 类**：模板自带三份可直接运行的策略（买入持有、均线交叉、按模型预测选股），一个 `context` 字典 + 几个下单函数就是全部 API；回测、模拟盘、外部引擎对账共用同一套。
- **多进程**：回测、因子计算、训练都支持多进程，能用满服务器。
- **项目隔离**：每个 `finhack project create` 出来的目录是一套独立的配置、策略、指标与数据，适合多用户、多策略集。
- **存储可换**：行情 / 基础数据的采集库默认是一个 SQLite 文件（零安装），也可以换成 MySQL 或 DuckDB；框架自己的表在 MySQL。

## 项目许可

- 本项目采用 GNU 通用公共许可证 v3.0（GPL-3.0）和商业许可证双重许可。项目的默认公共许可证是 GPL-3.0。如果您希望以不兼容 GPL-3.0 许可证的方式使用本项目，您必须购买商业许可证。
- 要获取商业许可，请通过微信（woldywei）与我们联系，了解定价和更多信息。

## 环境要求

| 项 | 要求 | 说明 |
|---|---|---|
| 操作系统 | Linux（Ubuntu 实测） | Windows / macOS 在 GitHub 的 runner 上实测过「安装 + 关键模块导入 + 命令行冒烟 + 全量测试（macOS）」，真机上的全流程尚未跑过；已知仍依赖 POSIX 专有模块、在这两个系统上会失败的功能：dashboard 的部分写库接口与「停止采集」、tushare 日线采集模块。**macOS 安装后另需 `brew install libomp`**（见下面「安装」第 1 步的说明） |
| Python | **3.11 ～ 3.13**，其中 3.11 需 3.11.5 及以上 | 三个版本均实测：安装 + 自带测试 + 全流程。**3.10 及以下不再支持**（2026-12-12 起）：pillow / soupsieve / filelock 的安全修复版本要求 3.11+，留在 3.10 上只能装带已知漏洞的旧版，`pip install` 会直接提示 Python 版本不符 |
| | 暂不支持 3.14 | 见表下说明 |
| MySQL | 8.x（`script/docker.sh` 用的是官方 `mysql:latest`） | 框架自己的表（因子分析、模型、训练任务……）。`bash script/docker.sh` 一键起容器；**用自建的 MySQL 要先导入表结构**：`mysql -u root -p <数据库> < database/finhack_structure.sql`，再把 `db.conf` 的端口、口令改成你自己的 |
| Redis | 可选 | 缓存。不装也能跑回测，缓存自动降级为文件 |

**暂不支持 Python 3.14**：锁文件里 17 个带 C 扩展的依赖（numpy / pandas / scipy / matplotlib / lightgbm 依赖等）还没有 3.14 的预编译包，`pip install` 会转源码编译并失败。`setup.py` 的 `python_requires` 写了 `<3.14`，会直接提示 Python 版本不符；等依赖补齐 3.14 的包后再放开。

> PyPI 上的 `finhack` 是 2024-04 的旧版本，**请不要 `pip install finhack`**，从本仓库源码安装。

**持续集成**（`.github/workflows/ci.yml`，每次推送与 PR 自动跑，记录见 [Actions](https://github.com/FinHackCN/finhack/actions/workflows/ci.yml)）：

| job | 平台 | 内容 | 要求 |
|---|---|---|---|
| `pytest` | Ubuntu × Python 3.11 / 3.12 / 3.13 | 按下面的步骤安装 → 全部源码可编译 → 全量测试（零网络，不需要 MySQL / Redis / 行情）→ 命令行冒烟 | 必须通过 |
| `smoke` | macOS / Windows / Ubuntu × Python 3.12 | 安装 → 关键模块导入（项目外与项目内）→ 命令行冒烟（版本、帮助、新建项目、空项目 `factor run` 的指引） | 必须通过 |
| 〃 同一 job 的最后一步 | 同上 | 全量测试 | **观察项**：失败不影响结论，日志上传留档 |

## 安装（从源码）

```bash
git clone https://github.com/FinHackCN/finhack.git && cd finhack

# 1) 建环境并安装（conda 或 venv 任选其一）
conda create -n finhack python=3.12 -y && conda activate finhack      # 或: python3.12 -m venv .venv && source .venv/bin/activate
python -m pip install --upgrade pip    # 先升 pip：有些发行版 / 安装方式自带的 pip 版本很老，有已知漏洞
pip install -e .                       # 依赖按 requirements.txt 的锁定版本安装（约 2 分钟）
pip install -e ".[dev]"                # 可选：跑仓库自带测试（pytest）

# 2) （可选）免费数据源，无需任何 token（A 股行情，经 akshare）；务必在上一步之后再装
pip install -e ".[akshare]"            # 另有 yfinance / baostock，或 ".[datasources]" 全装

# 3) （推荐）一键创建 MySQL(127.0.0.1:3307) / Redis(127.0.0.1:6380) 容器，口令均为 finhack，与新项目默认配置一致
bash script/docker.sh                  # 需要本机有 docker；用自建的 MySQL / Redis 就跳过，但要先导入表结构（见上表），再改 db.conf

# 4) 验证
finhack --version                      # finhack 0.0.3.dev2
python -m pytest tests -q              # 可选：仓库自带测试（零网络；装了 .[dev] 即可跑，例数随版本变，三个 Python 版本结果一致）
```

> **仅 macOS**：`pip install -e .` 之后还要装系统库 libomp——pip 装的 lightgbm 在 macOS 上要动态加载它，缺了它 `import lightgbm`（也就是用 lightgbm 训练、或导入训练模块）直接报
> `OSError: dlopen(…/lightgbm/lib/lib_lightgbm.dylib): Library not loaded: @rpath/libomp.dylib`。Linux / Windows 不需要这一步。
>
> ```bash
> brew install libomp        # 没有 Homebrew 先按 https://brew.sh 装
> ```

安装做了什么：按 `requirements.txt` 的**精确锁定版本**装 120 个左右的包（`duckdb`、`QuantStats`、`yfinance` 等与长期运行的生产环境一致）；技术指标库 `TA-Lib==0.8.4` 用的是 PyPI 的预编译 wheel（自带 C 库，Linux / macOS / Windows、Python 3.10 ～ 3.15 都有包），不需要另装；源码以可编辑方式装进环境，`finhack` 命令随之可用。

更细的步骤、每个平台会遇到的报错，见 [docs/安装.md](docs/安装.md)。

## 十分钟跑通全流程

下面每一条都在真实项目里按原样执行过（2026-12-16，Ubuntu，Python 3.13；演示项目用 100 只 A 股 2019～2025 的日线；8 步全部退出码 0、日志里 0 条 traceback）。耗时取决于机器与数据量，这里只给量级。

```bash
# 1) 新建项目（框架命令都要在项目目录下执行，或用 -p 指定路径）
finhack project create -p ~/my_project && cd ~/my_project

# 2) 采行情 —— 没有 token 的路：先抓 50 只试跑，确认无误后去掉 limit 抓全市场（约 1 小时）
pip install -e ".[akshare]"                        # 在仓库目录下装过就不用再装
finhack collector run --vendor=akshare limit=50
#    有 tushare token 的路：把 token 填进 data/config/ts.conf，然后——
#    finhack collector run --vendor=tushare        # 全量采集：空库从 2000-01-04 起逐日补齐，要跑很久；积分低的 token 会有部分接口无权限（日志里写明）
#    已有行情文件的话，直接拷到 data/market/kline/ 也可以（格式见 docs/数据格式.md）

# 3) 行情 → 基础字段（开高低收、量额、复权因子……落到 data/factors/）
finhack factor init market=cn_stock                 # 不写 start_date/end_date = 全部历史
#    → 基础字段已入库：cn_stock/1d 成功 100 个标的（空行情 0，失败 0），用时 3s。

# 4) 算因子（内置 alpha101 公式集；结果 data/factors/matrix/cn_stock/1d/<年>/<代码>/alpha101_001.pkl …）
finhack factor run market=cn_stock task_list=alpha101   # 不写区间 = 有基础字段的年份全算
#    → 【finhack】alpha 公式 101 条：成功 82、失败 19（失败清单按原因归类：未实现算子 indclass 17 条、cap 1 条、清单笔误 1 条）

# 5) 训练一个模型（lightgbm；模型 → data/models/，预测 → 因子 pred_<model_id>，训练记录 → MySQL）
#    end_date 是「训练 + 验证」的终点；预测段 = [end_date, end_date + 3 年)。
#    预测段要有因子才算得出来：第 3、4 步的 end_date 要覆盖到预测段的终点（缺了会把训练期末的值一路填到底——日志会告警）。
#    训练完成时控制台会打出 model_id（下面的回测要用）。
finhack trainer run --vendor=lightgbm market=cn_stock freq=1d \
    start_date=20190101 valid_date=20220101 end_date=20231231 loss=l2 device=cpu \
    matrix_list=alpha101_001,alpha101_002,alpha101_003,alpha101_004,alpha101_005,alpha101_006,alpha101_007,alpha101_008,alpha101_009,alpha101_010
#    → Saved model: …/data/models/lgb_model_<model_id>.txt
#      pred 入库为因子: pred_<model_id> (48295 行)
#      score(IC)=0.0103 (479 个交易日)

# 6) 回测。模板自带三份策略，不用写代码就能跑出有进有出的曲线：
#    a) 均线交叉（5 日均线上穿 20 日买入、下穿卖出，最多持有 10 只）
finhack trader run --vendor=backtest strategy=ma_cross start_time=2024-01-02 end_time=2025-12-31
#      → 回测绩效 - 总收益: 80.78% (净盈亏 +807,818 元, 期末权益 1,807,818 元), 年化收益: 36.02%, 夏普比率: 1.00, 最大回撤: -29.40%
#        基准收益率 - 总收益: 33.58%   超额收益: 47.21%   跟踪误差 26.42%   信息比率 1.79   成交 516 笔
#    b) 用刚训练的模型选股：每个交易日买预测值最高的 5 只、持有 5 天（model_id 换成第 5 步打出的）
finhack trader run --vendor=backtest strategy=ml_topn model_id=<model_id> start_time=2024-01-02 end_time=2025-12-31
#    c) 买入持有冒烟（默认买 600036.SH，按资金买满；只验证链路）
finhack trader run --vendor=backtest start_time=2024-01-02 end_time=2024-06-28
finhack trader show --id=<回测结果已保存: …/<instance_id>.pkl 里的 instance_id>   # 命令行看一份已落盘回测的绩效摘要

# 7) 模拟盘（不对接任何交易网关、不下单；委托 / 成交 / 快照 → data/paper/{run_id}/）
finhack trader run --vendor=unitrader channel=paper market=cn_stock strategy=ma_cross \
    start_time=2025-09-01 end_time=2025-12-31
#    → [PAPER] run_id=paper_…_cn_stock_ma_cross_1d_legacy   [VERIFY-unitrader] orders_submitted=134 fills=134

# 8) Web 界面
finhack server run port=5055                       # 浏览器打开 http://localhost:5055/dashboard
```

![命令行走一遍：版本 → 体检 → 因子列表 → 回测 → 模拟盘](docs/assets/demo-cli.gif)

### 自己写策略

策略是 `strategies/{market}/{name}.py` 里一个带 `initialize(context)` 的类，模块末尾 `__strategy__ = 类名`。模板的均线交叉策略（`strategies/cn_stock/ma_cross.py`）去掉注释就是下面这些：

```python
import pandas as pd

class MaCrossStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}                       # 必须有：引擎按它分发事件
        config = config or {}
        self.fast = int(config.get('fast', 5))         # 命令行 key=value 会进 config：finhack trader run … fast=10
        self.slow = int(config.get('slow', 20))
        self.max_positions = int(config.get('max_positions', 10))
        self.universe = [...]                          # 供引擎预注册行情；也可以留空在 initialize 里按股票列表补

    def initialize(self, context):
        self.run_daily(self.rebalance, time="14:50")   # 每个交易日 14:50 调一次；还有 run_weekly / run_monthly

    def rebalance(self, context):
        today = context['current_dt']
        k = self.get_klines(self.universe, freq='1d', start_time=..., end_time=today, fields=['close'])   # 只到今天为止，防未来
        ma = k['close'].unstack('code').tail(self.slow).mean()
        for code, pos in context['positions'].items():  # 持仓：{code: {volume, avg_price, last_close, …}}，实时
            ...
            self.order_sell(context, code, pos['volume'])
        cash_each = context['account']['cash_available'] / n     # 账户：cash_available / total_assets / market_value，实时
        self.order_buy(context, code, lots * 100)
```

完整的策略 API（`context` 字段、`get_quotes` / `get_klines` / `get_factors`、下单与查询函数、A 股规则参数、结果文件）见 [docs/回测与策略.md](docs/回测与策略.md)。

几件上手的头一个小时就会遇到的事：

- **先小范围试**。`limit=50`（采集）、`codes=600036.SH,000001.SZ`（`factor init` / `factor run`，只算这两只）、`start_date` / `end_date`（圈一小段日期）——参数都可以直接跟在命令后面，写法 `key=value`、`--key=value`、`--key value` 三种等价，优先级高于配置文件。
- **训练用的标的太少时，IC 会显示 `0 个交易日`**。评分只对「同一天截面不少于 10 只」的交易日计算，两三只标的试跑出不来分数是正常的，模型和预测都已经生成（换成几十只标的就有分数）。
- **基准**：命令行与 dashboard 的默认基准都取 `MARKET_CONFIG`（cn_stock 是 `000300.SH`，其它市场见 `finhack/library/market_context.py`；加密市场是 `BTCUSDT`，采了现货 / 永续行情就能算。港股 / 美股默认写的 `HSI` / `SPX` 目前没有对应的指数行情可采，回测按「基准行情没入库」处理——要算基准得自己把指数日线采进来再指定代码）；要换就在 `data/config/args.conf` 的 `[trader]` 写 `benchmark=<代码>`，或在 dashboard 的回测页里选。基准行情没入库时绩效里不算基准收益 / 跟踪误差 / 信息比率（日志会说）。
- **缺东西时命令会直说**。缺前置数据（比如没跑 `factor init` 就 `trainer run`）、缺服务（MySQL / Redis 没起），命令会打印「缺什么、怎么办」并非零退出，不会静默产出空结果。
- 采集器第二次写同一天的数据时是「先删当天、再追加」；删没执行就不写这一天（不会出现同一天两份）。

## 命令一览

`finhack -h` 是完整列表；按模块（每个命令的参数、示例输出、退出码见 [docs/命令行参考.md](docs/命令行参考.md)）：

| 模块 | 常用命令 | 做什么 |
|---|---|---|
| `project` | `create` | 新建项目目录 |
| `collector` | `run` / `fix` / `stop` / `save` / `count` / `reconcile` | 采集（tushare / akshare）、修补缺失与异常、停止、导出 CSV、库统计、按代码与数据源对账 |
| `check` | `check` / `check --target=data` | 体检：环境、配置、数据连续性 |
| `kline` | `cache` / `stop` | 预生成 K 线缓存（parquet） |
| `factor` | `init` / `run` / `list` / `show` / `analys` / `analys_all` / `mining` | 行情入库、算因子、列因子、看因子、单因子分析、因子挖掘 |
| `trainer` | `run` / `auto` | 训练一个模型 / 自动批量训练 |
| `trader` | `run` / `auto` / `show` | 回测、模拟盘、实盘（按 `--vendor`）；定时跑；看结果 |
| `server` | `run` | 起 Flask server + dashboard |

参数写法：`finhack trader run --vendor=backtest market=cn_stock strategy=ma_cross`。帮助分三层：`finhack -h`（全部命令）、`finhack <模块> -h`（模块的动作与参数）、`finhack <模块> <动作> -h`（某个动作的参数、必填项、示例、退出码）；模块 / 动作 / `--vendor` 写错会列出可用项（退出码 2），必填参数缺了会说清怎么给。模块能配的全部参数见 `data/config/args.conf`。

## Web 界面

`finhack server run port=5055` 后打开 `http://localhost:5055/dashboard`——一个单页应用，左侧 15 个页面按「首页 / 因子 / 策略 / 模型 / 系统」分组。下面是演示项目里的真实截图（每页的说明见 [docs/Web界面.md](docs/Web界面.md)）。

| | |
|---|---|
| ![研究首页](docs/assets/dashboard-overview.png) | ![因子研究](docs/assets/factor-research.png) |
| **研究首页**：市场数、已分析因子、模型、回测、最佳夏普；研究流程五步各自的状态 | **因子研究**：WorldQuant 式深度分析——Testing 检查、IC / IR / 夏普、分位净值、IC 衰减、年度明细、相关性 |
| ![回测报告](docs/assets/backtest-report-charts.png) | ![模拟盘](docs/assets/paper-trading.png) |
| **回测报告**：编辑 → 一键回测，策略代码与净值 / 回撤 / 每日资产 / 交易记录并排 | **模拟盘**：委托 / 成交 / 快照三张表 + 净值与持仓曲线，可在多引擎间对账 |
| ![因子分析](docs/assets/factor-analysis.png) | ![模型训练](docs/assets/model-training.png) |
| **因子分析**：全市场因子的 IC / IR / 夏普 / 覆盖度 / 换手 / 得分榜，可筛选、进深度分析 | **模型训练**：LightGBM 单窗口 / 滚动 walk-forward、超参搜索、特征与标签可选 |

## 数据采集

本项目要开源给没有各种 token 的用户用，所以行情数据有三条路，**殊途同归**——最后都落成同一套文件、走同一套后续流程（因子 → 训练 → 回测）：

| 方式 | 适合谁 | 怎么做 |
|---|---|---|
| **内置采集器** | 有 tushare token，或想用免费源 | `finhack collector run --vendor=tushare` / `--vendor=akshare`（免费，无需 token） |
| **自己写适配器** | 有自己的数据渠道 | 继承 `BaseCollector`，只管取数，落盘口径由基类兜底：`{项目}/collector/{vendor}/{vendor}_collector.py` |
| **已有文件 / 自己写库** | 数据已在手上 | 按文件契约直接放到 `data/market/`，或按表契约写入项目库后 `collector save` 导出 |

三条路的文件格式、单位口径（**A 股日线是「手/千元」、分钟线是「股/元」**，喂错会静默产出错误数字）、
时区刻法、常见坑，全部写在 **[docs/数据源接入规范.md](docs/数据源接入规范.md)**。不想读文档也行：
`finhack.library.datasource_schema` 里有校验器，数据不合契约会直接告诉你哪不对。

关于 tushare 那条路的两点：`collector run` 是**全量**——十几步、全市场几千只、空库从 2000-01-04 起逐日补齐，首次要跑很久，之后每天只补新交易日（生产环境约一个半小时）；tushare 按积分给接口权限，积分低的 token 会有一部分接口报「没有访问该接口的权限」，采集器会跳过并在日志里写明是哪些，不影响其它表。

免费源（akshare）的两点：东方财富对单个 IP 限流，报 `Push2RateLimitError` 时等几分钟再跑，采集器支持断点续采；一个项目里已经有 1000 只以上该市场的数据时默认拒绝重跑（防覆盖），确认要覆盖加 `overwrite=true`。

**没有 token，五分钟跑通**：`pip install -e ".[akshare]"` → `finhack project create -p ~/p && cd ~/p` →
`finhack collector run --vendor=akshare limit=50` → `finhack factor init market=cn_stock` → `finhack trader run --vendor=backtest strategy=ma_cross`。

采集器用法、修补 / 统计 / 导出 / 对账命令、数据管理页，见 [docs/数据采集.md](docs/数据采集.md)。

## 数据库

- **采集库**（行情、基础数据，`data/config/db.conf` 的 `[tushare]` 节）：新项目默认 **SQLite 单文件** `data/db/tushare.sqlite`，不用装、不用配；采集任务写库的同时 dashboard、因子计算照常读。
- **框架库**（因子分析、模型、训练任务等，`[finhack]` / `[finhackcn]` 节）：**MySQL**，表结构在 `database/finhack_structure.sql`（`script/docker.sh` 自动导入；自建 MySQL 手动导一次）。
- **缓存**（`[redis]`）：Redis，可选。
- **DuckDB** 可以当采集库（`type=duckdb`），但不是默认：它同一时间只允许一个进程打开库文件、库文件格式不向下兼容、先删再写会让文件只增不减。已经用 DuckDB 建了库的项目，`python script/migrate_duckdb_to_sqlite.py <项目目录>` 一条命令迁回 SQLite。

怎么换后端、撞锁日志是什么意思、`DB` 接口的返回值约定、实测性能对比，都在 **[docs/数据库与存储.md](docs/数据库与存储.md)**。

## 项目结构

```
finhack/                      框架源码（pip install -e . 装的就是它）
├── core/                     命令行入口、参数解析、项目创建、模块加载
├── library/                  配置、日志、数据库适配器（SQLite / MySQL / DuckDB）、缓存、数据访问
├── collector/                采集器：tushare/、akshare/，以及落盘基类 baseCollector.py
├── factor/                   因子计算 / 分析 / 挖掘
├── trainer/                  模型训练与评估（lightgbm / sklearn）
├── trader/                   回测引擎（backtest/）、模拟盘与实盘（unitrader/）、外部引擎接入（rqalpha / backtrader / …）
├── server/                   Flask server 与 dashboard（Web 界面）
├── check/                    体检
└── widgets/templates/        finhack project create 用的项目模板（配置、指标库、三份示例策略）
tests/                        仓库自带测试（pytest，零网络）
docs/                         文档（见下）
script/                       docker.sh（一键 MySQL / Redis）、migrate_duckdb_to_sqlite.py 等
database/                     MySQL 表结构
examples/                     示例（如：把免费源的数据写进项目库）
versions/ + CHANGELOG.md      每次行为性改动的记录与回滚快照

<你的项目>/                   finhack project create 生成
├── .proj
├── data/
│   ├── config/               args.conf、db.conf、ts.conf、core.conf ……
│   ├── market/               行情：kline/（codebased、timebased）、reference/、list/
│   ├── db/                   采集库（默认 tushare.sqlite）
│   ├── factors/ models/ preds/ reports/ paper/ backtest/   各步骤的产出
│   └── cache/ logs/
├── strategies/{market}/      策略（模板自带 buyhold / ma_cross / ml_topn）
├── strategy/                 旧版实盘宿主的策略目录（新项目不用管，见其中 README.md）
└── indicators/               指标库（模板自带 cn_stock 的全部基础指标）
```

## 文档

| 文档 | 内容 |
|---|---|
| [docs/安装.md](docs/安装.md) | 环境要求、三平台安装步骤与各自会遇到的报错、MySQL / Redis（含自建 MySQL 导表结构）、验证安装、升级与回滚 |
| [docs/快速开始.md](docs/快速开始.md) | 十分钟全流程逐条讲解与真实输出、演示数据怎么来的、自己写第一份策略 |
| [docs/命令行参考.md](docs/命令行参考.md) | `finhack` 全部模块与动作：参数、示例、输出、退出码、已知问题 |
| [docs/Web界面.md](docs/Web界面.md) | dashboard 15 个页面逐一说明：看什么、怎么操作、截图 |
| [docs/数据采集.md](docs/数据采集.md) | 三条数据路径、内置采集器的用法（采集 / 修补 / 统计 / 导出 / 对账）、数据管理页 |
| [docs/因子.md](docs/因子.md) | 因子计算：init / run、公式语法与内置算子、指标库、因子分析 / 研究 / 挖掘、因子资产页 |
| [docs/模型训练.md](docs/模型训练.md) | trainer run / auto：特征与标签、三个日期、产物（模型 / 预测因子 / 训练记录）、模型训练与管理页 |
| [docs/回测与策略.md](docs/回测与策略.md) | 策略 API（context / 行情 / 下单）、A 股规则参数、结果与报告、回测中心 / 策略库 / 策略中心 / 多引擎对账 |
| [docs/模拟盘与实盘.md](docs/模拟盘与实盘.md) | 模拟盘：怎么跑、三张表、对账、上线前检查单；实盘通道接入 |
| [docs/数据库与存储.md](docs/数据库与存储.md) | 三个连接各自的角色、换后端、DuckDB 的限制、迁移脚本、`DB` 接口约定、性能参考 |
| [docs/数据源接入规范.md](docs/数据源接入规范.md) | 接入任何行情的三条路：文件契约、单位口径、时区刻法、落盘基类、常见坑、校验器 |
| [docs/数据格式.md](docs/数据格式.md) | 项目 `data/` 下各类文件的格式（K 线、因子、模型、预测、报告） |
| [docs/架构与扩展.md](docs/架构与扩展.md) | 一条 `finhack` 命令从入口到执行怎么走、模块 / vendor / 项目模板的加载、怎么加自己的模块与数据源 |
| [docs/常见问题.md](docs/常见问题.md) | 安装、采集、因子、训练、回测、Web 界面的常见问题 |
| [docs/模拟盘三张表schema.md](docs/模拟盘三张表schema.md) / [模拟盘上线检查单.md](docs/模拟盘上线检查单.md) | 模拟盘委托 / 成交 / 快照三张表的字段与状态机；上线前检查单 |
| [PRELOAD_CONFIG_GUIDE.md](PRELOAD_CONFIG_GUIDE.md) | 回测开始时预加载多少历史数据的配置 |
| [CHANGELOG.md](CHANGELOG.md) | 每次行为性改动的记录：改了什么、怎么判定、怎么回滚 |

更早的[快速入门（wiki）](https://github.com/FinHackCN/finhack/wiki/1%E3%80%81%E5%BF%AB%E9%80%9F%E5%85%A5%E9%97%A8)写于 2023-12，其中 Python 3.9 / `pip install finhack` / 手改端口的步骤已过时，以本页与 `docs/` 为准。

## 常见问题

- **`finhack` 命令找不到**：环境没激活，或者没在仓库目录下执行 `pip install -e .`。
- **`TA-Lib` 装不上**：锁的是 0.8.4，用的是 PyPI 的预编译 wheel，不需要另装 C 库；装不上多半是 Python 版本不在 3.11 ～ 3.13 里。
- **技术指标的值和以前（TA-Lib 0.6.x）或别的软件对不上**：库从 0.6 升到 0.8 后有五处是算法层面变了，不是算错——`MFI` 的取值、`MAXINDEX` / `MININDEX` / `MINMAXINDEX` 在窗口里最高 / 最低价出现多次时取后出现的那一次（以前取先出现的）、`STOCHRSI` 在 RSI 一段恒定（%K 分母为 0）的那一根给 0（以前给 100）、全平输入上的 `RSI` 给 50（以前给 0）；其余指标只有浮点末位差（相对量级 1e-10 以内）。`APO` / `PPO` 在模板里显式用 SMA，库默认值变成 EMA 不影响它。另外：行情里的缺失值（NaN / ±inf）会让指标变成坏值——输入里一旦有 NaN，`RSI` 从那一根起恒为 50、`ADX` 冻结在最后一个值、`CMO` / `STOCHRSI` 恒为 0（看起来像正常值，其实不是），`EMA` / `MACD` / `MFI` 之后全是 NaN（0.6.x 则是 RSI / ADX / CMO / BETA / CORREL / MFI 从那一根起全是 NaN）。所以时序指标按**缺失率**处理：输出区间内、本指标用到的输入列缺失的 bar 不超过 30% 时，把缺失的 bar 剔除后照常计算、照常入库（那几根不落值，日志 INFO）；超过 30% 时告警（WARNING，逐只 + 一组一条汇总）并拒绝入库——这只股票这组指标不算、不写文件，同组其它股票照常。门槛可用环境变量 `FINHACK_INDICATOR_NAN_RATE_MAX` 改（0～1，默认 0.30）。横截面（cs）与整帧对齐（mix）两类指标不在此规则内。
- **`pip install` 提示 Python 版本不符**：见上面「环境要求」——3.10 及以下、3.14 都不支持，`setup.py` 写死了范围。
- **训练后 `score(IC)=0.0000 (0 个交易日)`**：标的太少（截面不足 10 只的交易日不计分），见上面「十分钟跑通全流程」。
- **训练记录没进 MySQL / dashboard 的模型管理是空的**：MySQL 里没有表结构。框架表（auto_train / backtest / factors_analysis / …）缺失时训练 / 因子分析会按 `database/finhack_structure.sql` 自动补建（日志里「框架库缺表 … 已自动建好」）；仍为空多半是连错了库（看 `db.conf` 的 `[finhack]`）。
- **采集报 `Push2RateLimitError`**：东方财富限流了本机 IP，等几分钟再跑（断点续采，不会重抓）。
- **采集报「目标项目已有 N 只 … 的数据，默认拒绝」**：防覆盖护栏。第一次采集在写完列表后中断、行情文件一个都没有时也会触发，确认要覆盖加 `overwrite=true`。
- **日志里出现 `DuckDB 库文件 … 正被另一个进程（PID …）打开`**：只有把采集库配成 DuckDB 才会看到——另一个进程正在用这个库（DuckDB 同一时间只允许一个进程打开）。等它结束，或把 `db.conf` 里 `[tushare]` 改回 `type=sqlite`。
- **`factor init` 提示「其中 N 只 … 没有任何行情文件，已跳过」**：股票列表是全市场的，但只有部分标的有行情文件（比如 `limit=50` 之后）——这是正常的，有行情的标的照常算完；要算别的标的先把它们的行情采 / 拷进来。
- **`finhack check` 的矩阵标签是「行情年目录数 / 行情记录数(估)」**：说明项目没有采集库（免费源默认落文件），体检按 `data/market/kline/` 的行情文件统计（记录数是抽样估算），不是数据有问题。
- **MySQL 不可达**：命令会明确报错并说明怎么办，不再静默回退到内存库（确需旧行为：`FINHACK_DB_FALLBACK_SQLITE=1`）。
- **想固定用文件缓存**：把 `data/config/core.conf` 的 `[cache] type` 改为 `file`（或临时 `FINHACK_CACHE_TYPE=file`）。
- **alpha101 里有 19 个因子算不出来**：17 个用到 `indclass`（行业中性化）、1 个用到 `cap`（市值）——引擎尚不支持这两个算子；1 个是清单里的笔误（alpha101_079 多了一个右括号）。`factor run` 会跳过并在汇总里按原因归类，其余 82 个因子照常（已知问题，在 TODO 里）。
- **`factor mining --method=gplearn`**：锁定的 gplearn 0.4.2 与 scikit-learn 1.6 的 tags 协议不兼容，框架在入口处自动打兼容补丁（日志「tags 兼容补丁已应用」）；`stock25` / `stock300` 必须给；GPT / Kimi 两条路需要自己的 API key。

## 更新、回滚、参与开发

- 每次行为性改动都记在 [CHANGELOG.md](CHANGELOG.md)：改了什么、怎么判定、怎么回滚；回滚快照在 `versions/<名字>-<日期>/`。
- 跑仓库自带测试：`pip install -e ".[dev]" && python -m pytest tests`（零网络，不需要 MySQL / Redis / 行情）。
- 报问题请附：`finhack --version`、Python 版本、操作系统、完整命令与日志（`data/logs/`）。

## TODO List

- alpha101 中依赖 `indclass` / `cap` 的 18 个因子；`factor mining` 的 gplearn 路径（与 scikit-learn 1.6 的兼容）
- 期货、外汇、美股、数字货币的数据、回测与实盘（数据接入规范已就绪，行情源待补）
- Windows / macOS 的真机实测与 POSIX 依赖清理
- Python 3.14（等依赖的预编译 wheel 齐了放开 `setup.py` 的上限）
- 更多机器学习算法；策略市场、应用商店
