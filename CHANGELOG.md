# finhack 引擎改动版本日志（实验纪律协议）

> 移植自 worldquant3 versions/CHANGELOG 模式（22 版验证有效）。
> 每次行为性改动记一条；**判定规则写死在条目里**，效果不好按「回滚」流程恢复。
> 快照在各 `vN-<name>/` 子目录；回滚 = `cp vN 内的 .before 文件回原位 + 重启对应服务`。
> 与 git 的关系：工作树长期承载多轮修复的未提交改动，本日志以文件快照为准做回滚锚点，
> 不强依赖 git commit（用户拍板提交时机）。
> 判定数据源：manifest（Phase 3 后）/ scheduler tasks/*.log / 因子树抽样对拍。
>
> 方案背景：`~/.loadn-data/workspace/20261022_0204-9ad2/tasks/03-10月27日-09-51/artifacts/unified-factor-indicator-engine-v2.md`（P0 快赢清单）

---

## nan-rate-guard — 2026-12-14（快照于 `versions/nan-rate-guard-20261214/`）

用户裁决「1 升；2 看率吧，低于 30% 就正常入库，高于 30% 告警后拒绝；3 修复不影响功能的就顺便修了，可能影响功能的就放着」。
先写测试、在修复前的代码（`14d33c0`）上确认是红的，再改到绿。

**改了什么:**
1. **时序指标输入里的缺失值按缺失率处理**（B106）。背景：TA-Lib 0.8 起输入里一旦有 NaN，库不再「之后全 NaN」而是给常数——
   0.8.4 上实测（`close` 第 150 根是 NaN）：`RSI` 从那一根起恒为 50、`ADX` 冻结在最后一个值、`STOCHRSI` 100 → 0、`AD`（volume 缺失）恒为 0，
   `EMA` / `SMA` / `ATR` / `MFI` 之后全 NaN，`MAXINDEX` / `WILLR` 会恢复；`+inf` 与 NaN 同样处理（`RSI` 同样恒 50，`SMA` 先是 inf 之后 NaN）。
   指标引擎原来把带缺失的帧原样喂给指标函数，落库的就是这些坏值，50 这种还看不出来。现在 `indicatorEngine.computeIndicator`
   的时序分支逐只股票、在调用指标函数之前判断：

   | 缺失率（输出区间内「本指标声明的输入列」任一为 NaN / ±inf 的 bar 占比） | 处理 |
   |---|---|
   | ≤ 30% | 剔除缺失的 bar 后计算，结果照常入库（那几根不落值；日志 INFO「已剔除后计算」） |
   | > 30% | 逐只 WARNING「拒绝入库」+ 一组一条汇总 WARNING；这只股票这组指标不算、不写文件，同组其它股票照常 |

   - 门槛 `indicatorEngine.nanRateMax()`：默认 0.30，环境变量 `FINHACK_INDICATOR_NAN_RATE_MAX` 可改（0～1，写得不合法用默认值）。
   - **看哪些列**（同日生产预检发现并修正）：引擎按「函数体里直接读 `df['列']`」解析输入列，`extend.PPSR` 这类先拼子帧再算的函数
     解析出来是空的。第一版这时退到「帧里的全部列」，而这条路径走行情接口加载的 8 列帧里有一根不相干的 NaN——PPSR 组 5,639 只
     全部被「剔除 1 根」、只有 1 根 bar 的新股 920113.BJ 被整只拒绝。现在列的确定顺序（`indicatorEngine._needColumns`）：
     解析出的输入列 → `@factor_node(inputs=…)` 声明的输入列 → 帧里有的开 / 高 / 低 / 收 / 量；都定不了就不做缺失率判断
     （`_missingMask` 对空列一律返回「不缺失」，不再把全部列当输入）。
   - 边界：缺失率只看输出区间（预热段里的缺失不计入，但同样会被剔除）；只看本指标声明的输入列（`RSI` 只用 close，volume 缺失与它无关）；
     横截面（cs）与整帧对齐（mix）两类指标不在此规则内；没有缺失值时落库的值与原来逐位相同。
   - 生产实测（只读，`cn_stock` 2026 / 2025 / 2024 / 2015 的 open / high / low / close / volume / amount）：**0 只标的有 NaN / inf**——
     规则对现有生产数据是空操作，只对以后出现的缺失（停牌补 NaN、别的市场、用户自己的数据）生效。
2. **文档里的作者机器路径**（审计「只列未改」项，按裁决只修不影响功能的）：
   - `finhack/trader/backtest/markets/` 下 4 份说明文档（`MULTI_MARKET_SUMMARY.md`、`hk_stock/HK_STOCK_README.md`、
     `us_stock/QUICK_REFERENCE.md`、`us_stock/README.md`）示例命令与目录树里的绝对路径改成仓库根目录下的相对路径；
     `examples/demo-project/README.md` 新增——说明它是 2023 年布局的历史快照、与当前版本不兼容不能直接跑、要能跑的项目用
     `finhack project create` 生成；`tests/test_oob_commit_hygiene.py` 加一条守护：`finhack/**/*.md`、`docs/*.md`、`README.md` 里
     不再出现作者机器路径。
   - 放着不动的（可能影响功能，或不是改个路径能解决的）：trainer 五个模块 `__main__` 调试块里的 `sys.path.insert`（作者专用的开发捷径，
     第二行指向生产项目的 `data/cache`，`runtime.constant` 从那来；这 5 个文件在生产工作树里有别的会话的在途改动）、
     `work/probe1m_runner.py` 与 `tests/backtest_bugverify/`、`tests/vendor_pipeline/`（要生产行情 / 生产项目才跑得起来的对账工具，路径就是它们的输入）、
     `tests/test_oob_stop.py` 里作为测试数据的命令行参数、`tests/archive/` 下的旧测试、代码注释里「原来是写死 … 的」这类出处说明、
     本文件两条历史条目的回滚命令、`versions/*/` 里的 `.before` 快照（本来就得与旧文件逐字节相同）。
3. **生产环境的 TA-Lib 已升到 0.8.4**（运维动作，不在这次提交的代码里；上一条写的是「生产解释器没有升级」）。生产上其实有**两份**安装：
   root 身份用环境 site-packages 里的 0.6.7（dc / nightly / dashboard 走这份），woldy 身份被 `~/.local/lib/python3.13/site-packages`
   里的 0.6.6 遮住（r10 与 r11 看到的是两份不同的安装）——两份都升到 0.8.4，两个身份各算一遍 2,400 列逐位相同。
   生产项目自己的 `ts_talib.py`（两份）换成仓库模板（APO / PPO 显式 `matype=0`），三份旧布局的 `ta_lib.py` 给 APO / PPO 补了 `matype=0`。
   升级前后对照（生产解释器，20 只真实股票 × 2,400 列）：1,158 列逐位相同、1,108 列末位噪声（≤ 4.9e-11）、**134 列实质不同，只在
   MFI / MFI_14_0 / MAXINDEX / MAXINDEX_120_0 / MININDEX / MININDEX_120_0**（清单里没有的 MINMAXINDEX / STOCHRSI 也不同）；
   不补 `matype=0` 的话 APO / PPO 会各 20 / 20 只实质变化。这 6 条指标在 `cn_stock` 2010～2026 的已落库值是 0.6.x 算的，
   已按年份全量重算（旧值留在项目的 `data/cache/pre_talib084_backup/`）；其余约 50 个函数只有末位差，不重算，当年文件由 nightly 照常重写。

**判定规则:**
- 新增测试：`tests/test_oob_nan_rate_guard.py` 17 例（库确实给常数 1、无缺失逐位不变 1、低缺失率 4、高缺失率 6、辅助函数 2、
  解析不出输入列时的三级回退 3）、`tests/test_oob_commit_hygiene.py` 文档守护 1 例。
- **修复前是红的**（未改的 `14d33c0`）：NaN 规则 15 / 17 红（另外 2 例是对照：库确实给常数、无缺失时行为不变），文档守护红；
  三级回退那 3 例在第一版修复（`acfc162`）上也是红的。
- 全量：本条目四个提交点的干净导出，Python 3.13 全量 1021 / 1022 / 1022 / **1025**；最终提交三版本各 **1025 passed / 0 failed**
  （基线 `14d33c0`：1007 / 1007 / 1007；串行）。
- 生产预检：以调度器同样的方式把当晚 `daily_indicators` 的计算那一步在当年区间上跑一遍（`cn_stock` 三个清单 + `us_stock`）。
  第一次跑（第一版规则）暴露了上面「看哪些列」的问题（PPSR 组 5,639 只剔除 1 根、920113.BJ 被拒）；修正后把这一组重算一遍，
  0 条「已剔除」、0 条「拒绝入库」；数字见本轮报告。

**回滚:** `cp versions/nan-rate-guard-20261214/*.before 回原路径`（文件名里的 `_` 对应原路径里的 `/`），删除 `NEW_FILES.txt` 所列文件。
只回滚规则、保留文档修订：只拷 `finhack_factor_default_indicatorEngine.py.before`——回滚后带缺失值的输入恢复成「直接喂给库」。
生产解释器的 TA-Lib 回退到 0.6.x：`pip install --no-deps TA-Lib==0.6.7`（0.6.7 / 0.6.6 的 wheel 与安装文件整包备份在
`/root/finhack_backup/talib-0.6.7-20261214/`、`talib-0.6.6-20261214/`），并把 6 条指标的历史值从 `data/cache/pre_talib084_backup/` 挪回。

---

## talib-pin-mysql-select-one — 2026-12-14（快照于 `versions/talib-pin-mysql-select-one-20261214/`）

用户裁决「TA-Lib 用新版并充分测试；修 B105 并充分测试；查提交里不该提交的内容；查示例配置全不全」。
每个问题先写测试、在修复前的代码上确认是红的，再改到绿。

**改了什么:**
1. **TA-Lib 钉到 `0.8.4`**（B104）：`requirements.in` / `requirements.txt` 从区间 `>=0.6.6` 改成精确版本（PyPI 预编译 wheel，自带 C 库，
   cp310～cp315 的 Linux / macOS / Windows 包齐全）。钉之前把生产的 0.6.7（C 库 0.6.4）与 0.8.4（C 库 0.8.4）逐函数、按模板的写法
   各算了一遍真实行情（20 只 × 3 年）与 36 种病态输入，**不逐位一致**，差异分三类：
   - 库默认值变了 3 处：`APO` / `PPO` 的 `matype` 从 SMA(0) 变成 EMA(1)，`BBANDS` 的周期从 5 变成 20。模板 `ts_talib.py` 的 APO / PPO
     原来不传 matype——换成新版就会从 SMA 变成 EMA，现在显式写 `matype=_n(p, 3, 0)`（名字里第四个参数可指定别的）；BBANDS 本来就显式传周期。
   - 算法层面不同（真实行情上会出现）：`MFI` 的取值（最大差 8.7 / 100）；`MAXINDEX` / `MININDEX` / `MINMAXINDEX` 在窗口里最高 / 最低价
     出现多次时取后出现的那一次（旧版取先出现的）；`STOCHRSI` 在 RSI 一段恒定（%K 分母为 0）的那一根给 0（旧版 100）；全平输入上的 `RSI`
     给 50（旧版 0）。这些指标生产清单里都有。
   - 浮点末位差：其余约 50 个函数相对整段量级 ≤ 1e-10；K 线形态、AROON、数学函数等逐位相同。另有 92 个新增函数，模板没用到。
   - NaN / inf：旧版遇到之后 RSI / ADX / CMO / BETA / CORREL / MFI / DI / STOCHRSI / WMA 从那一根起全部 NaN；新版 RSI 恒为 50、
     CMO / STOCHRSI 恒为 0（像正常值其实不是）、EMA / MACD / MFI 之后全 NaN、ADX / ATR / BETA / CORREL 窗口过后恢复（记 B106，
     喂给指标的行情不能带 NaN；生产 2024 年矩阵 5,439 只里没有 NaN 空档和 ≥10 天的平盘）。
   - 旧版 0.6.7 在这轮扫描输入下进程退出时 glibc 报堆损坏（`free(): invalid next size` / `corrupted size vs. prev_size`，Python 接不住；
   `nan` / `inf` / `flat` 场景单独跑也崩），新版同样输入退出码 0（记 B112）。
   - **生产解释器没有升级**（按事先约定：不逐位一致就不动），仍在 0.6.7；升级与否待定，升级时生产项目自己的 `indicators/*/ts_talib.py`
     里的 APO / PPO 也要补 `matype=0`，MFI / MAXINDEX 族 / STOCHRSI 的历史值会变。
2. **MySQL 适配器的 `select_one` 返回一行字典**（B105）：原来返回一行 DataFrame，`finhack check` 的 default_check、`db_analyzer` 的
   DatabaseAnalyzer 都按字典用（`result.get('cnt')` / `result['count']`），采集库配成 MySQL 时记录数 / 日期范围静默取不到。现在返回 dict，
   没有行返回 None，出错记 ERROR 返回 None（与 SQLite / DuckDB 适配器一致），只取第一行不把整个结果集读进内存，用完关连接。
   顺带：`select` 返回列表（原来是元组）；`select_to_df` 没有行时也带回列名；`table_exists` 只看 db.conf 里配置的那个库
   （原来不带 table_schema 条件，别的库里有同名表也算存在）。
3. **`finhack check` 的数据库一节三种采集库后端都能用**（B107）：原来只认 SQLite 文件（读 `path`、`os.path.exists`、`sqlite3.connect`、
   `sqlite_master`、`PRAGMA table_info`），采集库配成 MySQL / DuckDB 时直接报「数据库连接失败」、表清单为空。现在按 db.conf 的 `type` 分流：
   MySQL 用框架的 DB 接口 `SELECT 1` 探活；DuckDB 的库文件不存在按「不存在」报（存在才连，不把文件建出来）；表清单各走对应后端的 SQL；
   列名走新增的 `DB.get_table_columns`（三个适配器各自实现）。另：没采 `astock_price_daily` / `astock_price_daily_basic` 时不再每次体检
   留两条 `no such table` 的 ERROR（B111）。
4. **提交内容卫生**（审计 main 全树后修会被别人机器执行到或拷进别人项目里的）：`finhack/trader/lean/lean_bridge.py`、`lean_trader.py`
   不再写死作者机器上的目录（LEAN 源码位置取 `FINHACK_LEAN_SRC`，否则 `~/Lean`，找不到给中文指引；行情取当前项目的 `data/`；dotnet 取
   `DOTNET_ROOT` 或 `~/.dotnet`）；模板 `data/cache/` 下被跟踪的 3 个运行时生成文件（`runtime.py`、`runtime/constant.py`、
   `runtime/global_var.py`，里面是作者机器的路径）删除——`constant.py` / `global_var.py` 首条命令本来就会按 `constant.conf` 重新生成；
   框架内置 dashboard 的三条调度任务模板改成不含作者机器路径的通用命令；`script/package.sh` 末尾调试残留的一行删除；模板
   `testmodule/default/default_testmodule.py` 里的写死路径改用 `DATA_DIR` / `PREDS_DIR`，并让它真的读自己那两个演示键。
   审计结论：全历史 2,655 个 blob 里生产真值（tushare token / db 口令 / 调度器 api_token）0 次命中；密钥形态去掉 dashboard 第三方静态文件后
   11 处全是代码字面量或占位值。仍带作者路径、只列不改的：`examples/demo-project/`（2023 布局的旧示例）、`work/probe1m_runner.py`、
   `tests/backtest_bugverify/` 与 `tests/vendor_pipeline/`（需要生产行情才跑得起来的对账工具）、trainer 五个模块 `__main__` 调试块里的
   `sys.path.insert`、几份 README 类文档里的示例路径。
5. **示例配置补全**：模板 `args.conf` 原来有 29 个代码在读却完全没提的键、2 个死键、1 个死段。补了 `[kline]`（market / freq / year /
   force / append）与 `[collector-tushare]`（fix 的 auto / start_date / end_date）两段，akshare 段补 limit / backfill / overwrite / output / db /
   retry_waits / max_consecutive_failures，factor 补 codes / process_num / stock300 / stock25，trainer 补 freq / market / matrix_list / vector_list，
   trader 补 freq / universe / slip_value / channel / paper_match / match_mode / run_id，server 补 host；每个段开头写明对应的命令。
   去掉死键 `globalarg`、`features` 与没有对应命令行模块的 `[backtest]` 段（回测参数在 `[trader]`）。
6. **文档**：README 去掉「new 分支是主线」的说明、克隆命令不再带 `-b new`（main 已指向原 new 的内容，旧主线在标签 `legacy-main-20250402`），
   TA-Lib 说明写明版本并新增常见问题「技术指标的值和以前或别的软件对不上」；`docs/数据库与存储.md` 补 `DB.get_table_columns` 与 MySQL 的
   `select_one`；CI 只在 push 到 main 时触发。

**判定规则:**
- 新增测试 5 个文件 57 例：`test_mysql_adapter_select_one.py` 18（假连接 8 + DatabaseAnalyzer 2 + 真 MySQL 8，容器不可达则 skip）、
  `test_finhack_check_backends.py` 14（SQLite / DuckDB / MySQL 各 4 + DuckDB 不建文件 + MySQL 只看本库）、`test_talib_pin_and_template.py` 12、
  `test_oob_commit_hygiene.py` 9、`test_template_config_coverage.py` 4；`test_fresh_env.py` 的钉版本守护改为「没有区间依赖」，
  `test_ci_workflow.py` 的触发分支改为 main，`test_oob_template_indicator_library.py` 的 APO 参照值显式 `matype=0` 并补 PPO / EMA 口径。
- **修复前是红的**：未改的 `f06219a` 上 B105 文件 18 / 18、finhack check 后端 10 / 14、提交卫生 8 / 9、配置覆盖 4 / 4 红。
- 真库端到端：三个后端各新建项目、把 `[tushare]` 指过去、写入同样三张表，`finhack check target=data` 全部 rc=0、日志 0 条 ERROR、
  输出去掉路径后逐行相同；`select_one` 同一条 `SELECT COUNT(*)`：SQLite 0.12 毫秒、DuckDB 8.8 毫秒、MySQL 0.96 毫秒（本机测试容器）。
- 全量：最终提交的干净导出，Python 3.11 / 3.12 / 3.13 各 **1007 passed / 0 failed**（基线 `f06219a`：950 / 950 / 950）；
  本条目的 6 个提交点 3.13 全量 962 / 980 / 994 / 1003 / 1007 / 1007 全绿（串行）。
- 净室：三版本全新 venv 按新锁文件安装 rc=0、`pip check` 无冲突，装到 TA-Lib 0.8.4 / duckdb 1.3.2 / QuantStats 0.0.76 / yfinance 0.2.65；
  端到端（3.13）project create → factor init 1.3 秒 → alpha101 4.9 秒 → 训练 4.8 秒 → 回测 103 秒 → 模拟盘 0.6 秒 → Web 五路径 200，
  回测绩效行与 12-14 凌晨的基线逐字相同（总收益 0.0482%、基准 7.55%、跟踪误差 16.29%）。
- TA-Lib 差分的脚本与结果：`work/r11_talib_diff.py`（函数级 12,320 条共有记录）、`work/r11_talib_wrappers.py`（模板写法级 2,400 列：
  1,118 逐位相同、1,108 末位噪声、174 实质不同）、`work/r11_talib_api.py`（API 面）。

**回滚:** `cp versions/talib-pin-mysql-select-one-20261214/*.before 回原路径`，删除 `NEW_FILES.txt` 所列文件，`pip install -e .` 重装一次
（会装回 `ta-lib>=0.6.6` 区间解析到的版本）。

---

## default-db-sqlite-adapter — 2026-12-14（快照于 `versions/default-db-sqlite-adapter-20261214/`）

新项目的默认采集库从 DuckDB 改回 SQLite，DuckDB 适配器重写写入与查询路径，`DB.delete` 的失败语义补齐，
锁文件里手工追加的依赖钉到与生产一致的版本；README 与文档按本轮净室实测重写。
来源：2026-12-13 的 DuckDB 与 SQLite 对比实测（新项目默认库上一批全市场日线要 30～46 秒，tushare 全量采集走不通），
用户裁决「全部修」。每个问题先写测试、在修复前的代码上确认是红的，再改到绿。

**改了什么:**
1. **DuckDB 适配器**（`999cf35`）：写入改成「注册视图 + INSERT … SELECT」整批一个事务（先删再写一批 5,370 行 30.6 秒 → 0.09 秒；
   列类型按数据 float64 → DOUBLE、int64 → BIGINT，缺失写 NULL，不动调用方的 DataFrame，失败整批回滚，返回写入行数）；
   `select` / `select_to_list` 一次 execute（5,370 行 4.95 秒 → 0.02 秒）；ISNULL 按括号配对改写（原来是字符串替换，
   单参语义反转、带 IN (…) 时括号不配对）；`select_one` 返回 dict / None；库文件被别的进程占用时快速重试 1 秒后抛
   `DuckDBLockConflictError`（原来被 dbMonitor 当可重试错误拖 31 秒后给空结果）。
2. **失败语义**（`c73cd13`）：三个适配器的 `exec_sql` 成功返回 True、`delete` 据此返回真假，`DB.delete` 按返回值判断——
   原来 SQL 出错时也返回 True（`DELETE FROM` 不存在的表、列名写错），「先删当天再追加」的采集器会带着旧数据追加；
   「要删的表不存在」算成功（空库首采）；dbMonitor 记下被咽掉的异常、「已存在」只认 already exists / duplicate / unique
   constraint（原来「does not exist」也被当成已存在咽掉）；SQLite `select_to_df` 不丢同名列。
3. **默认库 / 迁移 / 钉版本 / 指引**（`ebcd518`）：模板 `db.conf` 的 `[tushare]` → `type=sqlite`、
   `path=data/db/tushare.sqlite`；`script/migrate_duckdb_to_sqlite.py` 把已建的 DuckDB 库迁回 SQLite（旧库只读、逐表核对、
   改配置前备份）；`duckdb==1.3.2`、`QuantStats==0.0.76`、`yfinance==0.2.65` 钉到与生产一致（锁文件里 4 个手工追加、
   没走 pip-compile 的条目，`ta-lib>=0.6.6` 留待定）；`project create` 的指引与 `finhack -h` 补上免费数据源路径和
   tushare 全量的量级说明（B90 / B91）。
4. **文档**：README 重写（环境要求、安装、十分钟跑通全流程、命令一览、数据库、项目结构、文档索引、常见问题）；
   新增 `docs/数据库与存储.md`；`docs/数据源接入规范.md` 更正默认库的说法。

**判定规则:**
- 新增测试 99 例（`test_duckdb_adapter_native_write` 22、`test_duckdb_adapter_query` 36、`test_db_adapter_failure_semantics` 23、
  `test_duckdb_lock_conflict` 5（真实子进程持锁）、`test_migrate_duckdb_to_sqlite` 11（真实命令行）、`test_fresh_env` +2）；
  **修复前是红的**：未改的 `9fe2b7c` 上四个适配器测试文件 86 例里 67 失败 + 2 错误。
- 全量：`ebcd518` 干净导出，Python 3.11 / 3.12 / 3.13 各 950 passed / 0 failed（基线 `9fe2b7c`：851 / 778 / 778）。
- 净室：三个版本全新 venv 按 README 安装，`pip install -e .` / `.[akshare]` / `.[dev]` 全部 rc=0，`pip check` 无冲突，
  装到 duckdb 1.3.2 / QuantStats 0.0.76 / yfinance 0.2.65；按 README 新建的项目默认库是 SQLite，写一批 / 先删再写 /
  建索引 / 点查全部正确。
- **已知未决**：DuckDB「采集在写时别的进程读不了」是引擎固有的（靠默认库改 SQLite 规避）；DuckDB 文件只增不减
  （B101，文档说明）；采集全败熔断后命令仍 rc=0（B89，依赖生产脚本语义）；`ta-lib` 钉哪个版本（生产 0.6.6 手工编译，
  新用户 0.8.4 自带 C 库）。

**回滚:** `cp versions/default-db-sqlite-adapter-20261214/*.before 回原路径`，删除 `NEW_FILES.txt` 所列文件，
`pip install -e .` 重装一次；`finhack/core/core.py.before` 若工作树里还有别的会话的在途改动，只还原本快照涉及的两段。

---

## datasource-contract — 2026-12-10（快照于 `versions/datasource-contract-20261210/`）

数据源接入规范：让任何行情（内置采集器 / 自写适配器 / 已有文件 / 自己写库 / DataCenter）落成同一套文件、
走同一套后续流程；并以 **akshare 作为首个无需 token 的免费源**打通「免费源 → 因子 → 回测」。
规范正文见 `docs/数据源接入规范.md`。

**改了什么:**
1. **文件契约 + 校验器**（新 `finhack/library/datasource_schema.py`）：四类文件的列/路径常量；
   **逐市场实测**的单位口径表（A 股日线「手/千元」、分钟线「股/元」等）；日线刻法表（与 tushare 导出器
   格式表逐字对照，有单测守漂移）；`validate_kline/list/adj/calendar`；量级自检（口径错位告警）。
2. **落盘基类**（`finhack/collector/baseCollector.py`，原为空占位）：`write_kline/list/adj/calendar`——
   校验 → canonical 口径换算 → 时区/刻法归一 → 原子写 → 与存量合并（新优先、重跑无重复行）→ 1m 单源同步
   merged → 失效旧 parquet → `build_cache()` 重建；`write_db()` 写项目库（canonical 自动换算成 tushare 口径，
   幂等按「票×交易日」精确删旧）。
3. **akshare 采集器**（新 `finhack/collector/akshare/`）+ `setup.py` 可选依赖 `.[akshare] / .[yfinance] /
   .[baostock] / .[datasources]`（钉 `pandas<3, numpy<3`：这些库依赖无上限，空环境会把 pandas 拉到 3.x）。
   成交量单位运行时自检；断点为区间语义（头部回补需 `backfill=true`）；单请求退避重试；已有 ≥1000 只
   该市场数据的项目默认拒跑（`overwrite=true` 放行）；`output=db` 写库模式。模板 `args.conf` 加
   `[collector-akshare]` 段。
4. **修复：命令行裸写法 `vendor=x` 时专属配置段静默失效**（`finhack/core/core.py`）：裸写法被
   `split_bare_kv` 摘走，预解析 `args.vendor=None` → 按 default 选段，`[module-vendor]` 读不到。
   实证危害：`finhack trader run vendor=qmt` 拿的是 `[trader]` 的回测初始资金 100 万而非 `[trader-qmt]` 的 1 万。
5. 示例 `examples/write_db_from_free_source.py`；`docs/数据格式.md` 更正复权因子日期列名（`trade_date` → `date`）；
   README「数据采集」改为三条路 + 无 token 五分钟跑通。

**判定规则:**
- 契约与基类：`pytest tests/test_datasource_schema.py tests/test_base_collector.py tests/test_datasource_e2e.py`
  （三条读取策略、前后复权、日历、增量重建）；写库往返 `tests/test_datasource_db_e2e.py`（写库→导出 与 直接写文件 逐值一致）。
- 采集器：`tests/test_collector_akshare.py`（全程 mock）；对生产 tushare 库只读比对——000001.SZ 28/28 日
  OHLC/成交量/成交额一致；北交所 92x 可取。
- 回归基线：全量 482 passed（基线 282）。
- **已知未决**：akshare 复权因子相对 tushare 有约 1.8% 的月内漂移，原因未查清，复权因子勿跨源混用
  （复权只用比值，自洽）。alpha101 有 21 个公式因引擎既有求值缺陷恒失败（与本次无关）。

**回滚:** `cp versions/datasource-contract-20261210/*.before 回原路径`，删除 `NEW_FILES.txt` 所列文件。

---

## M10-execution-link — 2026-11-04（快照于 `versions/M10-execution-link-20261104/`）

M10 体系链路与风控：finhack↔unitrader「研究→执行」自动化闭环（m10-signal-risk-plan.md
T1/T2/T4/T5；T3/T6/T7/T8 在 unitrader 仓与 finhack-dc，见各仓变更记录）。

**改了什么:**
1. **T1 通道强化**（channels.py UnitraderHTTPChannel）：
   - 重试分类——连接失败指数退避重试（默认 3 次）；读超时【不重试】抛
     `OrderTimeoutError`（状态未知，盲重发=重复订单风险，交执行器查单对账）；
     5xx 重试 1 次；4xx 不重试（风控 422 解析 `risk_code` 抛 `RiskLimitRejected`）。
   - 自动幂等键 `{prefix}-{YYYYMMDD}-{seq:04d}`；本地订单簿 `self.orders`
     （client_order_id → 回执）；`refresh_orders/get_trades/query_by_client_order_id/
     get_risk_config`（限额镜像，执行器预校验双保险）；`on_bar_price` 回放兼容。
2. **T2 目标持仓执行器**（新 `trader/unitrader/executor.py`）：
   `ReconcileExecutor.reconcile(target, prices)`——目标持仓 diff（先卖后买；
   卖出受 available/T+1 约束）+ 五类失败路径状态机（UNREACHABLE 中止本轮 /
   TIMEOUT 查单对议→NOT_FOUND 安全重发一次 / RISK_REJECTED 跳过标的 /
   PARTIAL 超时撤单残量下轮收敛 / ERROR 继续）；`halt_open` 熔断拒开仓守卫。
   验收：`test/m10/test_executor_failpaths.py` 7/7（五类注入+T+1+先卖后买+预校验）。
3. **T4 三态联调载体**：host `get_factors` 实装（DataInterface 读因子库，AITopN
   可用）；`build_result` 适配 http 通道（refresh_orders 回填+get_trades）；
   `reconcile_positions` 高层 API 入 vendor_common 绑定白名单（native 缺号进
   capability_gaps，策略 getattr 探测走逐单 fallback——通道无关）；M10TopN
   联调策略（demo_project/strategies/cn_stock/M10TopN.py，加策略文件属仓内惯例）；
   `test/m10/tri_state_compare.py` 三态对比脚本。
4. **T5 回撤熔断**（新 `trader/unitrader/risk_monitor.py`）：
   `DrawdownCircuitBreaker` 三级（warn 5%/reduce 8% 自动减仓 50%/halt 10% 停止
   开仓，阈值可配）+ 峰值跨进程持久化 + reset。减仓走执行器（天然过 T+1/限额——
   熔断不制造废单风暴）。演练：`test/m10/test_circuit_breaker.py` 2/2。

**为什么做:** 三体系联邦最大缺口——研究产出与执行系统之间无自动化通道
（m10-signal-risk-plan.md 背景）；「顺序即安全」：先事前限额（unitrader 侧 T3，
先行上线）再自动下单。

**基线:** unitrader_results M10TopN 三态（native 121 笔 -7.90% / paper 155 单
-13.89% / demo-http 30 单 10 交易日（跑参 2026-02-02~02-13）+0.45% 全确定
结局）——2026-11-04 实测（更正：原记 12 交易日有误；+0.45% 以本条当时记录
为准，原始 tri_state_report.json 已被后续重跑覆盖）。

**冒烟:** 单测 7/7+2/2+13/13（unitrader 仓）；paper 态 155 单 all_settled；
demo 态 30 单（REJECTED 4/CANCELLED 24/NEW 2，随机撮合语义下残量收敛）；
demo 适配器 generate_orders 自造单已关（曾污染联调资金——server_restart 日志）。

**KEEP 判定（观察窗 5 个交易日 ~11-11）:**
- tri_state 每日联调零人工（M10TopN 三态 5 交易日）；
- m10_reconcile（finhack-dc scheduler 19:50）差异样本全部可归因；
- 契约断言 test/m10/contract_assert.py 连续绿（version=1.1.0 四项）。

**ROLLBACK:** `cp versions/M10-execution-link-20261104/{channels,host,base}.py.before <原路径>`；
executor.py/risk_monitor.py 为新增文件直接 rm；策略文件独立无依赖；
unitrader 侧（risk/ 目录 + http_server/server 改动）按该仓 git diff 回滚。

**结果（回填）:** 冒烟全过；三态链路贯通。5 交易日连续验收由 scheduler 自动进行。

---

## P0-quickwins — 2026-11-01（快照于 `versions/P0-quickwins-20261101/`）

统一引擎方案 Phase 0 六项快赢（互不依赖、不动架构）。逐项实施，结果回填见各条。

**改了什么:** 见下方 0.1-0.6 分项
**为什么做:** 统一方案 Phase 0（v2 文档 §4）；六项均有独立事故/实锤背书
**基线:** indicators v2 链三段 rc=0（10-30）；shadowfix 38 因子 rc=0（10-30 03:16）；
indicators 链单次全量日志 4.8GB（33.4M 行 DEBUG）；890 条「未知指标类型: extend」ERROR
随 rc=0 收链；`/api/factor/create` 无任何质量门（常数因子可直接入库，min/max 撞名事故
alpha191_041≈-0.493 即此类）；dashboard 进程内重任务与 scheduler 链无跨进程互斥。

### 0.1 alphaEngine status 契约兑现
**What:** computeAlpha 三个 return 点补 `status` 键：成功 `ok` / 全区间空 `empty` /
异常 `error`（附 `error` 摘要与 traceback 首行）。L1388 注释承诺的契约自此兑现，
消费方（如 rebuild_shadowfix_calc.py 的 `r.get('status')!='error'` 分类）不再恒空。
**改:** finhack/factor/default/alphaEngine.py（3 处 return）

### 0.2 日志级别环境变量化
**What:** log.py 读 `FINHACK_LOG_LEVEL`（未设=DEBUG 保持原行为零变化）；设为
INFO/WARNING 即掐掉引擎海量 DEBUG。finhack-dc.service 加 `Environment=FINHACK_LOG_LEVEL=INFO`
——所有 scheduler 子任务（update_all/daily_indicators/factors_full_rebuild）stderr→tasks/*.log
全部瘦身。dashboard 暂保持 DEBUG（排障需要，日志量未成灾）。
**改:** finhack/library/log.py + /etc/systemd/system/finhack-dc.service

### 0.3 extend 8 指标修复（us_stock 链）
**What:** ①indicatorEngine 模块类型分派：`extend` 归入 `ts`（与 basics 特判同款）——
修「未知指标类型: extend」；②extend.py（_common 与 cn_stock 两份副本）上古 pandas API
现代化（pd.ewma/pd.rolling_sum/pd.rolling_mean/get_value/.ix/Volume 大写）+ EOM 函数
len(p) 参数 bug 修复 + STO 重复定义保留 SMA 版 + 死代码清理。产出列名 EMO/PPSR/PPR*/PPS*
**保持不变**（名单与已入库 pkl 兼容）。
**改:** finhack/factor/default/indicatorEngine.py + indicators/{_common,cn_stock}/x1d/extend.py

### 0.5 常数因子检测门
**What:** `/api/factor/create` 的 _trial_calc 后置检查：试算结果全 NaN 或 nunique<=1
或 std<1e-12 → 拒绝入库（400 带原因）。拦截「标量广播/真常数」类公式事故
（sum 撞 builtins 产全列和、min/max 撞名退化）。语义错配类（有方差但语义错）不在
本门范围——留给 Phase 1 算子注册表。
**改:** finhack/server/default/api.py（_trial_calc）

### 0.4 dashboard 重任务跨进程互斥（flock 收编）
**What:** update_all.sh 已有 flock 单实例锁；本轮将 monthly_factors_rebuild.sh、
daily_indicators.sh 加入同一锁文件，dashboard 的三个写库入口
（/run/compute_factors、/run/recompute_factor、/factor/create 异步入库段）用
fcntl 非阻塞抢同一锁，抢不到返回 409「数据链运行中」。双保险于 scheduler 组锁
（组锁管 scheduler 内部互斥，flock 管跨体系——dashboard 手动触发 vs 凌晨链）。
**改:** finhack/server/default/api.py + finhack-dc/{monthly_factors_rebuild,daily_indicators}.sh

### 0.6 本协议落地
**What:** versions/ + CHANGELOG.md 建立；P0 起所有引擎行为性改动入册。

**冒烟:** 各分项后附
**KEEP 判定（观察窗 ≥5 天，~11-06 评）:**
- 0.1: 任一失败因子在批量结果中可见 status='error'（下次批量跑日志/结果抽查）；
- 0.2: daily_indicators 次日 tasks/daily_indicators.log < 200MB（对照历史 GB 级）；
- 0.3: us_stock extend 8 指标补算落盘（EMO_0/PPSR_0/PPR1-3_0/PPS1-3_0 pkl 出现），
  「未知指标类型」ERROR 归零；
- 0.5: 构造常数公式 POST /factor/create 被 400 拒绝（带 std/nunique 原因）；
- 0.4: 链运行期间 POST /run/compute_factors 返回 409。
**ROLLBACK:** `cd /data/ssd2/finhack-dev/finhack && cp versions/P0-quickwins-20261101/<file>.before <原路径>`（逐文件），systemd 改动用快照 service 文件回贴 + daemon-reload + restart 对应服务。

**冒烟（2026-11-01 03:29-03:31 实测，全过）:**
- 0.5: 常数公式 `($close*0)`、`($close/($open-$open))` POST /factor/create → 400
  （nunique=1/std=0 原因返回，拒绝发生在追加清单前，无副作用）；alpha191 首式正常过门
  （初版 inf 门误拦偶发除零 → 已改 >5% 比例判定，修复后过）。
- 0.4: 外部持有 flock 时 /run/compute_factors、/run/recompute_factor 均 409（含持有者信息）；
  无锁时 recompute_factor 受理 → 任务 done（shape 92405）→ 锁正确释放（flock -n 探测通过）。
- 0.3: 函数级 39 项断言过（PPSR 序关系/EMO 预热位/数值复算/DONCH 与 rolling(20) 对照一致）；
  引擎级 save=False 按 (module,function) 分组验证：PPSR 组 7/7 + EMO 组 1/1 命中，624 行全有效，
  「未知指标类型」不再出现。
- 0.2: 默认无环境变量 DEBUG 可见（原行为保持）；FINHACK_LOG_LEVEL=INFO 时 DEBUG 被掐；
  dc 服务 Environment 注入后 scheduler 正常（active，任务清单可查）。
- 0.1: py_compile 过；运行时验证并入 KEEP 判定窗（需真实批量跑触发 error 路径）。
- 副作用说明：冒烟对 alpha191_001 重算 20250101-20250131（幂等覆盖写，同公式同值）。

**结果（回填）:** 冒烟 ALL PASS；KEEP 判定窗至 ~11-06（0.2/0.3 明晨 daily_indicators 后即可初判）

---

## P1-node-registry — 2026-11-01（快照于 `versions/P1-node-registry-20261101/`）

统一方案 Phase 1：节点契约与注册表（影子模式，不改任何引擎执行路径）。

**改了什么:**
1. 新增 `finhack/factor/default/nodeRegistry.py`：factor_node 装饰器（返回原函数，构造级零行为）+
   表达式节点（$col 依赖/67 算子白名单/formula_hash 稳定身份/cache_key 雏形）+ OPERATOR_LIB_SEMVER='1.1.0' +
   对拍（声明 vs 生产正则逐指标比对）+ 反查（已声明但名单未收录）。
2. 指标模块声明：ts_talib 94/94（生成器 85 + 多产出手工 9）、extend 13、basics 2（_common 与
   cn_stock 双副本同步）。virtual 基础字段豁免集（防 P2-e 误配）。

**为什么做:** 方案 v2 §4.2——正则猜源码的依赖图不可靠（本轮实证五类缺陷，见下），声明制
为 Phase 2 统一 DAG 的地基；影子模式零风险落地。

**本轮实证发现（对拍产出，全部带复现脚本）:**
- **P2-d（新）**: 函数内中途 return 触发 indicatorEngine L414-416 清空 indicator_code/return_fileds
  → PPSR 族 7 指标依赖列丢失（ref=[]）。P0-0.3 能算通纯因引用列恰全在基础字段。
- **P2-e（新）**: `split('=')[0]` 被 kwarg 污染——`pd.Series(..., name='SO%k')` 行的 name= 使
  df['high'] 被误判为赋值 → high_0 生产者张冠李戴成 STO、引用列反记成产出列（repro_high0_regex.py）。
- **澄清**: SMA 依赖 TEMA 是源码真设计（close→TEMA→SMA→T3 链），正则 ref=['TEMA'] 正确——
  前轮分析误判为缺陷 a，撤回。
- AROON 产出列 ARRONUP 系源码 typo 且已传染名单（ARRONUP_0 两市场收录）——保持兼容不改名。
- **10 对 alpha191/101 完全重复公式**（alpha191_007==alpha101_011 等，formula_hash 实锤）——
  冗余计算/存储，处置另行（候选：alpha101 侧标记 deprecated）。
- **12 个 join 型函数可用但名单从未收录**（STO/MassI/Vortex/KST/TSI/ACCDIST/FORCE/COPP/KELCH/
  STOK/DONCH/EOM 函数族）——缺陷 b 的量化。
- T3 组单组调用失败=既有数据问题（us 因子库无 2025 年+kline 读取走 csv 而 us 实为 parquet），
  与声明无关（v2 全链上下文 T3 曾成功；零行为验证 SMA 链通过为证）。

**基线（对拍）:** cn 203 指标显式声明 178（88%）/正则兜底 25（mix 型 DB 外部源）；us 171 中
162（95%）/9。剩余 diff 全为显式豁免：inputs_mismatch 7=PPSR 族（缺陷 d，声明为正确方）、
mix_external 16+1、declared_not_in_list 1 条（12 函数）。alpha 292 全量入册（cn）。

**冒烟（2026-11-01 03:44 实测全过）:**
- 零行为：us_stock 3 票 2026，PPSR 组 7/7+EMO+EMA+SMA 引擎级 save=False 输出与 P0 对照一致
  （624 行；SMA 306 有效=预热语义正常）。
- 验收单测 verify_p1.py 10/10（decorator 原对象/cache_key 区分度/快照完整性/94 声明计数）。
- strip_factor_node.py（括号配平状态机）dry 验证 94+13+2 处全识别——回滚通道可靠。

**KEEP 判定:** 影子模式无生产行为变化，验收即 KEEP；观察项=下次指标批量跑不受声明影响
（与 P0 KEEP 判定窗合并 ~11-06 复查）。

**ROLLBACK:**
- 声明层：`python versions/P1-node-registry-20261101/strip_factor_node.py`（strip 全部 @factor_node，
  机械可逆，dry 先行）。
- 注册表：`rm finhack/factor/default/nodeRegistry.py`（新增文件，无依赖方）。
- ⚠️ 流程教训：ts_talib/basics 改前版本未快照（快照目录只有 .at 改后版），回滚依赖 strip 脚本；
  后续改动一律先快照改前版。

**结果（回填）:** 验收单测 10/10 + 零行为对照通过；P1 完成。

### P1 补记（2026-11-01 04:05）
- mix 型外部源声明补齐：mix_myfactors.basic（15 列）、mix_ohlcv.ohlcv（9 列）——outputs 固化自
  生产正则 ret_fields（影子声明=现状固化）。终态覆盖：cn 193/203（95%）、us 163/171（95%）。
- **新发现（名单治理待拍板）**：financial 系（eps/dtEps/revenuePs 等 30+ 列）与 volumeprice 系
  （buySmVol/limit 等 20+ 列）的产出**完全未入任何名单**——DB 对齐型「可用未收录」家族
  （与 12 个 join 型函数同类），是否入库由用户决策（涉及计算量）。
- 验收复跑 verify_p1.py 10/10（快照更新后仍过）。

---

## E-indicators-onboard — 2026-11-01 04:25（快照于 `versions/E-indicators-onboard-20261101/`）

用户拍板三项入库执行（「是啊」= 全入）。

**改了什么:**
1. **join 族 12 指标入库（完成）**：extend.py 9 函数改造——列名规范（'Mass Index'→MassIndex、
   'Acc/Dist_ROC'→AccDist、'SO%k/%d'→SOK/SOD）、签名统一 (df,p)+`_params/_p1` 默认参守卫
   （p[0] 族名占位跳过+字符串 int 化，两处冒烟修正）、join→赋值式产出（正则可见）。
   STOK 弃用（与 STO 同列冲突）；DONCH 保留工具签名不入库。名单：cn/_common 各 +12。
2. **financial 105 列入库（完成）**：名单 cn +105；financeIndicator 对齐层重写——
   alignStockFactors 的 merge validate=one_to_one 被「同日多报告」炸穿（财务表 65.3 万行
   (code,ann_date) 重复 34.9 万=53%，年报+一季报同日公告等）→ 改为 CSV 直读 +
   ann_date+1（防未来函数）+ 同对齐日取 end_date 最新 + merge_asof(backward)（与原
   left-join+ffill 等价且公告前自然 NaN）。dispatch 特判 financial/volumeprice→mix。
3. **volumeprice 29 列暂缓（数据源缺失）**：astock_price_moneyflow/stk_limit CSV 不存在——
   名单撤下 29 行，待数据采集接入后重新入库。

**新实证（第六缺陷 P2-f）**: indicatorEngine 正则 `left=line.split('=')[0]`——行内无 '=' 时
left=整行，多行表达式的续行把右值 df['x'] 污染进产出列（SOK_0 解析出 ret=[high,low,SOK,SOD]
ref=[close] 实证）→ 修复 = 源码单行化（STO）；内嵌 def 扰乱 function_name（KST→'_roc'）→ 内联展开。
**指标源码「正则友好」三原则**确立：单行右值 / 无内嵌 def / 赋值式产出。

**冒烟（全过）:** 函数级 15/15（数值对照/包络序/默认+显式参/预热位）；引擎级 join 9 组
ALL PASS（us 3 票 624 行）；financial 引擎级命中（eps_0 396/441 非 NaN，111 列全产出）；
对拍终版 cn 320/us 183 全入册、diff 全豁免类；verify_p1 10/10。

**KEEP 判定（并入 07:05 终判 + 明晨观察）:** 今晨 daily_indicators：cn 306（+financial 105 首算）
+ us 183（join 12 首算）——新增指标 pkl 落盘、无新增 wrong/未知类型 ERROR。
**注意:** 新入库指标首算仅当年（2026）——**历史年份回填待办**（需单独补算链，参照 v2 链模式）。

**ROLLBACK:** 快照目录逐文件回贴（financial.py/indicatorEngine.py/extend×2/名单×2）；
nodeRegistry 豁免规则回退用 P1 目录 strip。

**结果（回填）:** 冒烟全过；07:05 终判含新指标观察。

**P0+E KEEP 判定结果（自动回填）:** PASS（日志 9MB / us extend pkl 8/8 / 未知类型 0
0；新指标观察见 keep_final 输出）
## M5-ml-overhaul — 2026-11-04（快照于 `versions/M5-ml-overhaul-20261104/`）

ML 训练模块八工作包全面落地（方案：任务 02 m5-trainer-plan.md A-H 全项）。

**改了什么:**
1. **新增 8 模块**（finhack/trainer/）：
   - `labels.py`（E）标签注册表：abs/mv 内置迁移 + rank_ret/excess_ret；getTrainData 按名查表
   - `processors.py`（D）处理器链：cs_mad/cs_zscore/cs_ranknorm（逐日截面，无状态）+
     ts_zscore（expanding 前向）——设计决策：全部无状态/前向型，天然防时点泄漏，
     pred 侧无需复用 fit 参数（D2 隐患根除）
   - `rolling.py`（B）walk-forward：一次加载全期切窗（vs 逐窗全量重读）、每窗 embargo
     shift 天、test 段拼接为 OOS pred_{run_md5} 入库（AITopN 可直接消费）、逐窗模型落盘
   - `recorder.py`（C）实验管理：train_runs/train_windows 新表 + auto_train 幂等加列
     （run_id/config_json/code_version/metrics_json/daily_pred，MySQL information_schema 探测后 DDL）
   - `evaluate.py`（F）评估标准件：IC/RankIC 序列+IR+胜率、IC 衰减（1/5/10/20d）、
     10 分位分组多空（年化/夏普/净值）、换手率；metrics_json 回写
   - `daily.py`（A）推理日更：daily_pred=1 模型逐日出 pred 行（T 日操作消费 T-1 特征预测，
     与全量 pred() shift(1) 语义一致）；前置校验（模型文件/特征新鲜度 lag≤4d/截面宽度）；
     增量写=load(当年+去年)+concat+同日 last 去重+save（幂等）；状态落
     data/logs/preds_daily_status.json
   - `search.py`（G）optuna TPE 超参搜索：数据一次加载内存复用（vs 每 trial 全量读）、
     目标=验证窗 spearman；结果入 train_runs + reports/search_{run}.json
   - `monitor.py`（H）漂移监控：freshness/coverage/KS/lagged IC（shift≤3）四指标 →
     train_monitor 表 + ALARM exit 2（复用 scheduler 飞书告警链）
2. **改造 3 文件**：
   - trainer.py：getTrainData +processors 参数、label 查注册表（旧 abs/mv 语义逐字等价，单测锚定）
   - lightgbm/sklearn trainer：start_train +processors；hash 兼容规则——processors 非空才
     追加后缀（旧参数 hash 不变、35368 行 auto_train 缓存命中不受影响）；Recorder 全链
     （new_run→训练→sync_model_row→finish_run，异常 run 标 error）
3. **API/功能入口**：functional.py +trainer_options/train_rolling/pred_daily/evaluate_model/
   search_hyper/compare_runs/daily_toggle/monitor_models；api.py +9 端点
   （/trainer/options、/model/evaluate|compare|daily_toggle|monitor、/models/daily_status、
   /run/train_rolling|pred_daily|search_hyper）
4. **WebUI**（dashboard.html）：训练页+标签下拉/processor 多选/滚动模式（train_len/valid_len/
   step）；模型管理页+日更状态四卡（日更模型数/今日产出/手动日更/漂移监控）、行内评估按钮
   （IC 时序/衰减/分组/多空四图抽屉）、多选对比抽屉、日更 ⚡ 开关；/models 补 daily_pred 列
5. **生产链**（finhack-dc）：train_pred_runner.py + model_monitor_runner.py；
   tasks.yaml +daily_preds（07:00，update_all_group wait，因子链后串行）+model_monitor
   （08:35，health_check 后）；19 任务热加载确认

**为什么做:** update_all 每日链无 train/pred 步（pred_{md5} 停在最后一次手动训练时点，
AITopN 消费旧预测）；实验不可复现不可对比；无评估标准件（对标 Qlib 工程面）。

**基线:** auto_train 35368 行（15 列）；trainer 无 processors/rolling/recorder；
pytest 现有 107 项不涉 trainer。

**冒烟/测试:** 单测 test/m5/test_m5_units.py 23/23（labels 逐字等价/processors 防泄漏双验证/
窗口衔接/DDL 幂等/IC 数值±1）；端到端 test/m5/test_m5_e2e.py（真实数据 cn_stock：
单窗 lgb+ridge+processors 分模型+rank_ret 新标签+rolling 3 窗 OOS+evaluate 回写+
pred_daily dry-run/真写/幂等+API 冒烟+5-trial 搜索）——结果回填见下。

**KEEP 判定（观察窗 ≥5 天，~11-09 评）:**
- daily_preds 任务连续 3 交易日 rc=0 且开启日更的模型 pred 因子尾行=当日；
- model_monitor 无误报 ALARM（空载 OK 已验证）；
- webui 训练页滚动训练一次成功（用户操作）；
- 现有 107 pytest 全绿不受影响。

**ROLLBACK:** `cd /data/ssd2/finhack-dev/finhack && cp versions/M5-ml-overhaul-20261104/<file>.before <原路径>`
（trainer 三件/functional/api/dashboard.html）；新增 8 模块直接删除（无外部依赖方）；
finhack-dc：tasks.yaml 删两任务 + 删两 runner（备份 tasks.yaml.bak-20261104）；
auto_train 新列保留无害（NULL/0 默认值）。

**结果（回填，2026-11-04 20:30）:**
- 单测 23/23；既有 pytest 回归 136/136 零破坏；
- E2E（test/m5/test_m5_e2e.py，真实数据 300 票抽样）25/28 + 复验（test_m5_recheck.py）
  A/B 段 8/8 + C 段 search PASS——3 个 E2E 失败全为断言参数错（step=180 实只 2 窗）与
  root 目录写权限（39 个 root:755 目录已 chown 对齐），非代码缺陷，复验全绿覆盖；
- 顺手修三枚：factorManager.saveFactors 恒返 df 不可作 bool（daily.py 改直调
  DataInterface.save_factors）；search 签名/内部调用不对称（code_list 半补丁）；
  LightGBM feature_pre_filter 与 optuna 动态 min_child_samples 冲突（Dataset params 关闭预过滤）；
- webui 线上：finhack-dashboard 重启后 4 新端点实测通；tasks.yaml 19 任务热载。

### M5-ml-overhaul 增补 — 2026-11-04 深夜（交叉测试阶段）

**What:** trainer/evaluate.py 两处增强：① evaluate_model 新增可选 start_date/end_date 参数
（rolling run 的 OOS pred 在 auto_train.end_date 之前——walk-forward test 段在全期尾部，
默认起点加载为空致分组段 KeyError，需显式传 OOS 区间；默认行为不变）；
② 分组多空段防御（窄截面/短区间分组不足时置空跳过而非崩溃）。
**Why:** 交叉测试（训练产物×回测引擎）中离线评估 rolling run 实测崩溃。
**KEEP:** 单测 23/23 零破坏；两 rolling run metrics_json 已回填；默认调用路径行为不变。
**测试:** test/m5/test_m5_units.py 全绿；交叉测试报告见任务 07 artifacts/
m5-backtest-cross-validation.md（八条引擎回测+三层对账七项核对全通过）。
**ROLLBACK:** 还原 evaluate.py 两处 diff 即可（无 schema/接口变更）。

### label-DSL 全市场对齐修复 — 2026-11-04 深夜（用户 WebUI rank_ret 训练失败）

**What:** labelEngine._compute 第 7 步回写对齐重写：旧逻辑仅在 res.index.equals(_df.index)
时才 reindex——rank/cs_* 等 DSL 算子输出按组重排后跳过对齐，(time,code) MultiIndex 序列
塞给 RangeIndex 输入帧 → setitem 炸 `incompatible index of inserted column with frame
index`（全市场 597 万行 rank_ret 实锤，300 票抽样不触发）。新逻辑统一按 (time,code) 标签
回写调用方行序 + 位对位还原调用方索引；labels.py 注册表版（legacy 路径）rank_ret/
excess_ret 同步对齐无关化（ndarray key 分组 + 显式 df.index 构造）。
**Why:** 用户在 WebUI 以 rank_ret 标签发起全市场训练（labellist 配置触发 DSL 接管）失败。
**KEEP:** DSL abs/rank_ret/excess_ret 合成面板逐位验证（vs 手算最大差 0.0）；
labelEngine/labels 双 selftest OK；M5 单测 23/23（顺带修复单测自身顺序依赖：DSL/注册表
两路径行序不同，sort_index 统一后比较）。
**已知无关项:** tests/test_unitrader.py::TestPaperChannel 1 失败为工作区 unitrader 未提交
改动（paper_* 系列）的行为漂移，stash 本修复后依旧失败，与本条目无关。
**ROLLBACK:** 还原 labelEngine.py 第 7 步与 labels.py 两函数即可（无 schema/接口变更）。
