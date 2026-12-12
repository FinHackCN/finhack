# FinHack® 炼金术
- 2025-03-11
- **好消息：** 这个代码库我又开始更新了！
- **坏消息：** 我又要大改重构了，今天开始更新的代码，运行不了了！
- **如果成功：** 本项目将支持DuckDB、各种市场(A股、美股、期货、数字货币)的因子计算与挖掘、各品种及1m分钟级别的回测。
- **如果成仁：** 不用担心，我已经有后了，代码可以传给下一代，子子孙孙无穷匮也！总有一天可以成功的！ 





## 项目介绍
<div>FinHack®, an easily extensible quantitative finance framework, integrates a complete workflow for quantitative investment research in its current version, including data collection, factor computation, factor mining, factor analysis, machine learning, strategy development, and quantitative backtesting. In later stages, it will expand to include more data sources, trading instruments, analytical tools, and practical plugins, aiming to create an open, customizable, and high-level quantitative finance framework to aid Quants and researchers in related fields with their financial research work.</div>
<br/>
FinHack®，一个易于拓展的量化金融框架，它在当前版本中集成了<B>数据采集、因子计算、因子挖掘、因子分析、机器学习、策略编写、量化回测、实盘接入</B>等全流程的量化投研工作，后期它将拓展出更多的数据源、交易品种与分析工具与实用插件，力求打造一个开放的、可定制的、高水平的量化金融框架，助力广大Quant与相关学科工作者的金融研究工作。

## 项目特点
- 良好的拓展性，包括但不限于拓展自己的数据源、因子、AI模型、量化策略以及回测规则
- 可以支持公式形式计算类似Alpha101、Alpha191因子的计算引擎，并附带了这两个因子集
- 良好的环境隔离，可以通过项目目录的形式创建不同的策略集，适合多用户环境下的工作
- 回测系统中对A股规则的支持，包括涨跌停限制，T+1规则约束等，并可自定义约束规则
- 采用了动态复权的回测机制，避免了前后复权后存在较大价格误差的问题，优化了回测速度
- 内置了支持tushare的数据采集器，填写对应token后可一键采集tushare数据
- 支持多进程的回测和多进程的机器学习训练，可极限利用服务器算力

## 项目许可
- 本项目采用GNU通用公共许可证v3.0（GPL-3.0）和商业许可证双重许可。项目的默认公共许可证是GPL-3.0。如果您希望以不兼容GPL-3.0许可证的方式使用本项目，您必须购买商业许可证。
- 要获取商业许可，请通过微信(woldywei)与我们联系，了解定价和更多信息。

## 安装（从源码）

> PyPI 上的 `finhack` 是 2024-04 的旧版本，请不要 `pip install finhack`，从本仓库源码安装。

**环境要求**：Linux（Ubuntu 实测）、Python 3.11–3.13，且 3.11 需要 3.11.5 及以上（三个版本均实测：安装 + 自带测试 + 全流程）。**3.10 及以下不再支持**（2026-12-12 起）：pillow / soupsieve / filelock 的安全修复版本要求 3.11+，留在 3.10 上只能装带已知漏洞的旧版（`pip install` 会直接提示 Python 版本不符；需要 3.10 请用此前的提交）。
**暂不支持 Python 3.14**：锁文件里 17 个带 C 扩展的依赖还没有 3.14 的预编译包，`pip install` 会转源码编译并失败（所以 `setup.py` 的 `python_requires` 写了 `<3.14`，会直接提示 Python 版本不符）。
Windows / macOS 尚未在真机实测（核心命令行流程在「模拟 Windows 接口面」的走查里可通过）。已知仍依赖 POSIX 专有模块、在这两个系统上会失败的功能：dashboard 的部分写库接口与「停止采集」、tushare 日线采集模块。
MySQL 与 Redis 用于入库、训练与缓存；不装 Redis 也能跑回测（缓存自动降级为文件），一键创建见 `script/docker.sh`。

**持续集成**（`.github/workflows/ci.yml`，每次推送与 PR 自动跑，记录见 [Actions](https://github.com/FinHackCN/finhack/actions/workflows/ci.yml)）：

| job | 平台 | 内容 | 要求 |
|---|---|---|---|
| `pytest` | Ubuntu × Python 3.11 / 3.12 / 3.13 | 按下面的步骤安装 → 全部源码可编译 → 全量测试（零网络，不需要 MySQL / Redis / 行情）→ 命令行冒烟 | 必须通过 |
| `smoke` | macOS / Windows / Ubuntu × Python 3.12 | 安装 → 关键模块导入（项目外与项目内）→ 命令行冒烟（版本、帮助、新建项目） | 必须通过 |
| 〃 同一 job 的最后一步 | 同上 | 全量测试 | **观察项**：这两个平台的测试从未在真机上跑过，已知有测试依赖 POSIX 专有接口，失败不影响结论，日志上传留档，等清零后再转为必须通过 |

```bash
git clone https://github.com/FinHackCN/finhack.git && cd finhack

# 1) 建环境并安装（conda 或 venv 任选其一）
conda create -n finhack python=3.12 -y && conda activate finhack      # 或: python3.12 -m venv .venv && source .venv/bin/activate
python -m pip install --upgrade pip    # 先升 pip：有些发行版 / 安装方式自带的 pip 版本很老，有已知漏洞（12-12 在系统的 3.10 上实测到 pip 22.0.2）
pip install -e .                # 依赖按 requirements.txt 的锁定版本安装；可选: pip install -e ".[dev]"
pip install -e ".[akshare]"    # 可选: 免费 A 股数据源, 无需任何 token（另有 yfinance / baostock, 或 ".[datasources]" 全装; 务必在上一行之后再装）

# 2) （可选）一键创建 MySQL(127.0.0.1:3307) / Redis(127.0.0.1:6380) 容器，口令均为 finhack，与新项目默认配置一致
bash script/docker.sh

# 3) 新建项目（框架命令都要在项目目录下执行，或用 -p 指定路径）
finhack project create -p ~/my_project && cd ~/my_project

# 4) 行情数据，二选一：
#    a) 有 tushare token：编辑 data/config/ts.conf 填入，然后  finhack collector run --vendor=tushare
#    b) 没有 token：用免费数据源（东方财富公开行情，需 pip install -e ".[akshare]"）
finhack collector run --vendor=akshare limit=50           # 先抓 50 只试跑；确认无误后去掉 limit 抓全市场（约 1 小时）
#    已有行情文件的话，直接拷到 data/market/kline/ 也可以（格式见 docs/数据格式.md）

# 5) 走流程
finhack factor init market=cn_stock                       # 行情 → 基础字段入库（factor run 的前置步骤）
finhack factor run market=cn_stock task_list=alpha101     # 计算因子
finhack trader run --vendor=backtest                      # 回测（模板自带冒烟策略 buyhold）
finhack -h                                                # 完整命令列表
```

**常见问题**
- `TA-Lib` 用的是 PyPI 的预编译 wheel，不需要另装 C 库。
- 缺前置数据或服务时命令会明确提示「缺什么、怎么办」并非零退出；MySQL 不可达不再静默回退到内存库（确需旧行为：`FINHACK_DB_FALLBACK_SQLITE=1`）。
- 想固定用文件缓存：把 `data/config/core.conf` 的 `[cache] type` 改为 `file`（或临时 `FINHACK_CACHE_TYPE=file`）。

## 使用帮助
[快速入门](https://github.com/FinHackCN/finhack/wiki/1%E3%80%81%E5%BF%AB%E9%80%9F%E5%85%A5%E9%97%A8)（2023-12 版，其中 Python 3.9 / `pip install finhack` / 手改端口的步骤已过时，以本页为准）
 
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

**没有 token，五分钟跑通**：`pip install -e ".[akshare]"` → `finhack project create -p ~/p && cd ~/p` →
`finhack collector run --vendor=akshare limit=50` → `finhack factor init market=cn_stock` → `finhack trader run --vendor=backtest`。

![image](https://github.com/FinHackCN/finhack/assets/6196607/63870118-f7b0-473b-b8df-8bdbd748c018)

## 因子计算
![image](https://github.com/FinHackCN/finhack/assets/6196607/78786b5f-9520-4826-9fe1-9b1657c4d1cc)

## 因子挖掘
![image](https://github.com/FinHackCN/finhack/assets/6196607/4c99bfd8-2e90-4a2e-896c-0eb5b40146a9)

## 量化回测
![image](https://github.com/FinHackCN/finhack/assets/6196607/45210870-8167-425b-ba98-17d80d79ee7b)
![image](https://github.com/FinHackCN/finhack/assets/6196607/74e12eae-93fb-487c-a43f-92c79c8f75d6)
![image](https://github.com/FinHackCN/finhack/assets/6196607/19ce463e-9323-4f28-982b-17298c53e1d7)

## 实盘接入
![image](https://github.com/FinHackCN/finhack/assets/6196607/6bafbb9d-0798-4623-bddb-ae5d4f7e2fba)
![image](https://github.com/FinHackCN/finhack/assets/6196607/d84e4f1a-d950-49f6-afd9-c3632fe563d0)
![image](https://github.com/FinHackCN/finhack/assets/6196607/eacc7656-7161-4a81-8d1a-0a22cf85a76d)

## TODO List
- 增加更新提醒、公告通知
- 增加会员注册、数据下载
- 增加对期货、外汇、美股、比特币的数据、回测、实盘支持
- 增加多种及其学习算法的支持
- 策略市场、应用商店
