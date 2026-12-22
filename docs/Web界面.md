# Web 界面（dashboard）

> **适用读者**：新用户与进阶用户 ｜ **前置**：已能启动 `finhack server run`

`finhack server run port=5055` 后打开 `http://localhost:5055/dashboard`——一个单页应用（Vue + ECharts，静态资源随包发布，不需要联网加载任何 CDN）。读完本页你能知道每个页面看什么、怎么操作。

左侧 15 个页面按「首页 / 因子 / 策略 / 模型 / 系统」分组，顶栏是全局的市场 / 频率切换、搜索、收藏、最近通知。下面的截图来自一份演示项目（按 [快速开始.md](快速开始.md) 搭的 100 只 A 股项目），数据不同，图里的数字自然不同。

![dashboard 走一遍：研究首页 → 因子分析 → 回测中心](assets/web-dashboard.gif)

<video controls src="assets/web-dashboard.webm" width="100%"></video>

录屏是真实项目（演示数据包：100 只 A 股 + 8 个指数 2019～2025）在 1280×800 下的操作，GIF 限帧后 ≤2 MB；更清楚的画面看各页的静态截图（DPR=2）。

页面文件按「项目 `data/reports/dashboard.html` → 框架内置（`finhack/widgets/dashboard/dashboard.html`）」的顺序取，`/static/` 下的 js 同理；新建项目不再拷贝自己的副本，用的就是框架内置那份——所以 `pip install -e .` 升级后重启 `finhack server run`，页面就是最新的。

> **安全**：Web 界面没有登录鉴权，`finhack server run` 默认监听所有网卡（`host=0.0.0.0`）——同一网络里的任何人都能打开它、触发回测、删除因子 / 模型。只在本机用就加 `host=127.0.0.1`；要给局域网 / 公网用，自己加反向代理与访问控制，或用防火墙限制来源（见 [SECURITY.md](https://github.com/FinHackCN/finhack/blob/main/SECURITY.md)）。

## 首页

### 研究首页

![研究首页](assets/dashboard-overview.png)

- 顶栏五个数字：市场数、已分析因子（MySQL `factors_analysis` 的条数）、ML 模型、回测记录、最佳夏普（点击分别跳到对应页面）。
- 「调度器」一行是本机调度器（finhack-dc，另一个服务）的状态与任务数——没装就是灰的，不影响任何功能。
- **研究流程**：五个阶段的计数（数据 → 因子计算 → 因子分析 → 模型训练 → 策略），每一步亮了说明这一环已经有数据，点卡片直达对应环节；右上「一键全流程」在页面上串起算因子 → 分析 → 训练 → 回测。
- 最近回测 / Top 因子（按 score，cn_stock/1d 口径）：点一行进回测报告 / 因子研究。

## 因子

### 因子研究

![深度分析结果：Testing 检查 / 分位净值 / IC 衰减](assets/factor-research-depth.png)

![输入 alpha101_047 点「深度分析」](assets/web-factor-research.gif)

<video controls src="assets/web-factor-research.webm" width="100%"></video>

![因子研究](assets/factor-research.png)

WorldQuant 式的单因子深度分析：输入因子名与起止日期，点「深度分析」（因子多、标的多时要等一会儿）。

- **Testing 检查**：IC 绝对值、IR、夏普、覆盖率、换手率、IC 方向一致性、单调性、IC 自相关，每项给阈值与 PASS / FAIL。
- **Period**：IS（全段）/ OS（样本外，可调占比与分界日）。
- 指标卡：IC、IR、Sharpe、Score、Coverage、Skew、多空净值、换手率；下面是净值曲线、分位净值、IC 序列、IC 衰减（horizon）、因子分布、年度明细、分位单调性、与已分析因子的相关性。
- 齿轮按钮可切换分析参数（主周期、分档数等）。

### 因子分析

![因子分析榜](assets/factor-analysis.png)

![因子分析](assets/factor-analysis.png)

`finhack factor analys` / `analys_all` 入库的分析记录榜单：每个因子每个周期的 IC / IR / 夏普 / 覆盖度 / 换手 / 得分，按市场 / 频率 / 来源筛选，可按 IC 下限、只看 IC≥、只看因子等条件过滤；点表头排序；点「分析 ›」按该行的区间口径进因子研究；「删记录」删掉选中的分析记录。

### 因子挖掘

![因子挖掘](assets/factor-mining.png)

LLM（GPT / Kimi）或遗传规划（gplearn）生成公式 → 计算并分析 → 留档。需要自己的 API key（LLM 两条路）；gplearn 与 scikit-learn ≥ 1.6 的 tags 协议不兼容，框架在入口处自动打兼容补丁。页面本身：选方法 / 模型 / 提示词（autoalpha 等）/ 日期 →「开始挖掘」，下方「挖掘结果」列出挖出的公式与得分，可一键入库或进深度分析。

### 因子资产

![「新建因子」：输入公式直接入库](assets/dialog-new-factor.png)

「🩺 体检」扫因子库目录：坏文件、空 pkl、陈旧因子逐项列出来。

![因子库体检](assets/dialog-factor-health.png)

![因子资产](assets/factor-assets.png)

因子库的目录视图（纯目录扫描、不加载 pkl）：每个因子的类型（matrix / vector / pred）、起止年、代码数、占用、IC（有分析记录时显示）；「新建因子」直接写公式入库，「按 alphalist 重算」「🩺 体检」（因子体检：缺年、空值率、异常），批量删除。

### 指标管理

![指标管理](assets/indicator-manager.png)

点开一个模块进入源码编辑器（Monaco）：左侧函数清单，右侧源码，保存时语法校验 + 预检（`/api/indicator_precheck`，检测函数变动与受影响下游）+ 快照到 `.versions/`；改完要重算才生效。

![指标源码编辑器](assets/indicator-editor.png)

![保存前的变更预检：列出函数变动与受影响下游](assets/indicator-precheck.png)

项目 `indicators/` 下的指标模块（按市场 / 频率）：模块名、路径、指标数、入库数、最后修改；点模块看源码与该模块定义的指标；「批量计算」把选中模块的指标算入库，`__init__.py` / `all` 是分组清单；可新建模块、保存（带预检：语法、依赖字段、冲突）。

## 策略

### 策略库

![「新建策略」：起名 + 选模板（双均线 / 买入持有 / 空白）](assets/dialog-new-strategy.png)

![策略库](assets/strategy-library.png)

项目 `strategies/{market}/` 下全部策略文件：中文名、市场、频率、大小、最后修改、回测次数、最佳收益、最佳夏普；「打开」进编辑器，「中心」进策略中心，「克隆」「删」。

### 策略编辑器（也是回测页）

![策略编辑器](assets/strategy-editor.png)

左边 Monaco 编辑器（选策略、新建、自动保存、版本快照与对比），右边回测控制条：起止日期、初始资金、频率、「高级」（基准、标的池、手续费、滑点）、「网格」（参数网格）。「运行回测」后右边实时画权益曲线，结束后出完整报告：

| | |
|---|---|
| ![策略编辑器一键回测：源码 + 完整绩效指标](assets/backtest-report-charts.png) | ![quantstats 报告页](assets/backtest-report-quantstats.png) |

![从策略库打开 buyhold → 运行回测 → 看结果](assets/web-backtest-run.gif)

<video controls src="assets/web-backtest-run.webm" width="100%"></video>

报告内容：总收益 / 夏普 / 最大回撤 / 年化四张卡；「完整绩效指标」（基准相对、收益性、风险、交易四组）；净值曲线（策略 / 基准 / 超额）、回撤、每日资产 / 持仓 / 盈亏、交易记录（买卖、成交时间、数量、价格）；可切换 quantstats 报告、下载 pkl。报告对应的策略与编辑器里打开的不一致时，顶部会提示「直接改代码会改错文件」。

### 策略中心

![策略中心](assets/strategy-hub.png)

「这个策略做得怎么样」的答案页——按策略聚合：概览（回测足迹、最佳夏普、版本、对账）、全部回测（跨引擎时间线：native / paper / 外部引擎，收益 / 夏普 / 回撤 / 成交数，三类结果的收益与回撤同口径显示）、版本快照、对账报告。「一键验证」串起 native → 外部引擎 → 对账。

### 多引擎对账

![多引擎对账](assets/vendor-reconcile.png)

把同一策略同一区间跑到多个引擎（backtrader / rqalpha / zipline / veighna / nautilus / lean / freqtrade / unitrader paper），逐笔委托与日权益对账（MATCH / KNOWN_DIFF / MISMATCH）。上半是各引擎的安装情况（pip 包有没有装、能跑的模式），下半是对账报告与引擎结果（每份结果可下载、与 native 对账、删除）。外部引擎需要自己装对应的包；unitrader paper 不需要。

### 模拟盘

![从模拟盘页发起一次运行](assets/dialog-paper-run.png)

![某次运行的三张表：委托 / 成交 / 快照](assets/paper-trading-tables.png)

![点开「三张表」看委托、成交与日终快照](assets/web-paper.gif)

<video controls src="assets/web-paper.webm" width="100%"></video>

![模拟盘](assets/paper-trading.png)

`finhack trader run --vendor=unitrader channel=paper` 的每次运行一行（策略、撮合模式、区间、收益、期末权益、委托 / 成交 / 快照数）；「三张表 ›」看明细：净值 / 持仓 / 盈亏曲线，委托 / 成交 / 快照三张表（可复制 CSV、与 native 对账）；页顶「发起模拟盘」直接在页面上跑一次。

### 回测中心

![回测中心](assets/backtest-center.png)

全部回测记录（按策略名 / 市场 / 引擎 / 频率 / 夏普 / 收益 / 日期筛选，分页）：时间、策略、引擎、市场、收益、夏普、最大回撤、成交数、大小、区间；点一行进报告（编辑器同时切到这份报告所属的策略，有未保存的修改时不切并有提示）；勾选多条「对比」（收益曲线叠在一起）、「删」。直接跑一次见上面的编辑器。

## 模型

### 模型训练

![模型训练](assets/model-training.png)

![配好特征与日期点「开始训练」：任务日志实时滚动，训练完提示 RankIC](assets/model-training-run.png)

- 特征因子（手输或「选择」从因子库勾选）、算法（LightGBM / sklearn）、损失、标签（abs / rnd …）、市场 / 频率、三个日期（验证 / 训练 / 预测）、shift。
- LightGBM 超参：学习率、叶子数、估计器轮数、早停轮数等；「⚙ 超参搜索」。
- 特征预处理（cs_rank / cs_zscore / ts_rank / winsorize …）与训练模式：单窗口 / 滚动 walk-forward；「存模板」把当前配置存成模板。
- 「开始训练」后进度实时显示，结束打印 model_id；预测自动入因子库（`pred_<model_id>`），「模型管理」里能看到。训练记录进 MySQL 的框架库（库或表不存在会自动建）。

### 模型管理

![模型管理](assets/model-management.png)

已训练模型（接口上限 100）：今日新训练 / 今日 pred 产出 / 模型监控（调度任务 `model_monitor`）三张卡；表里每个模型的 model_id、IC、算法、市场、标签、shift、loss、特征数、特征、训练区间；点击行看预测曲线；「立即产出今日 pred」（每个交易日盘后对全部模型算一次预测）、「对比最近 20 个按 IC 排序」、按 model_id / label 搜索。

## 系统

### 数据管理

![数据管理](assets/data-management.png)

数据供应卡按源列「供什么 / 应到 / 最新到货 / 状态」：只接了部分源的项目，没接的源显示「未接入」而不是满屏红；按年份 CSV 落盘的数据（`finhack demo init`、手工拷入、`collector save` 导出）也认。

![没填 token 时点「增量采集」：任务失败提示直接是 CLI 打的「缺什么、怎么办」](assets/data-management-collect.png)

- 健康检查卡：0～100 分（`finhack check` 的报告），「重新检查」。没有采集库、行情按文件存放的项目按文件口径体检，不因「没有库」扣分。
- **数据供应**：每个行情源（QMT / 掘金 / tushare / akshare …）该哪天到、到没到——按近两个月的数据文件与交易日历推算；项目还没接过任何行情源时显示引导。
- **数据采集**：在页面上发起 tushare 采集（增量 / 全部、自动修复）；**K 线缓存重建**：按市场 / 频率 / 年份重建 parquet。
- 数据异常 / 同步检查点 / **市场对比矩阵**：每个市场每个频率的代码数、起止日期、最新日期、数据量、缓存与因子大小。
- 存储分布（按目录 / 按扩展名）。

### 定时任务

![定时任务](assets/cron-tasks.png)

本机调度器（finhack-dc）的任务表：任务名、类型、命令、最近 / 上次 / 上次结果、下次运行，「运行 / 停用 / 编辑 / 日志」，「新建任务」。调度器是另一个服务（finhack-dc，不在本仓库里），没装时这页为空、首页调度器状态为灰，其余功能不受影响。

## 常见问题

- **页面空白 / 静态资源 500**：dashboard 的 html / js 在 `finhack/widgets/dashboard/` 下，`pip install -e .` 装的是源码目录——如果是 git pull 之后出现的，重启 `finhack server run`；仍不行看浏览器控制台与 server 日志。
- **因子资产第一次打开是空的**：它在后台建目录索引（几秒），刷新即可。
- **回测页「运行回测」没反应**：看右下角任务日志；多半是没有行情 / 基础字段（先 `factor init`）或日期范围不在数据内。
- **多引擎对账页的引擎都是「未安装」**：外部引擎需要自己 `pip install` 对应包；unitrader paper 不需要。
- **改了代码界面没变**：dashboard 是进程内回测，必须重启 `finhack server run`（在跑的回测会中断）。
- **从回测中心点开报告，编辑器没有跟着切换**：点开报告时编辑器会自动切到报告所属的策略（标题与代码）；只有编辑器里有未保存的修改时才不切（防丢改动，这时有一条提示）——先保存，或点报告上方的「加载该策略代码」。
