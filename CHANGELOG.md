# finhack 引擎改动版本日志（实验纪律协议）

> 移植自 worldquant3 versions/CHANGELOG 模式（22 版验证有效）。
> 每次行为性改动记一条；**判定规则写死在条目里**，效果不好按「回滚」流程恢复。
> 快照在各 `vN-<name>/` 子目录；回滚 = `cp vN 内的 .before 文件回原位 + 重启对应服务`。
> 与 git 的关系：工作树长期承载多轮修复的未提交改动，本日志以文件快照为准做回滚锚点，
> 不强依赖 git commit（用户拍板提交时机）。
> 判定数据源：manifest（Phase 3 后）/ scheduler tasks/*.log / 因子树抽样对拍。
>
> 方案背景：`~/.loadn-data/workspace/20261022_0204-9ad2/tasks/03-10月27日-09-51/artifacts/unified-factor-indicator-engine-v2.md`（P0 快赢清单）


## 版本索引

> **面向用户的更新说明**在 [`.github/release-notes/`](.github/release-notes/)（Release 页面上显示的就是它，按版本写验证过什么 / 安装 / 已知限制）。
> 本文件其余部分是**工程日志**：每次行为性改动一条，带判定规则与回滚快照。想看「某个版本改了什么」，先看下表，再按批次名找条目。
> 下表由 `tests/test_changelog_index.py` 守着：「批次」一列里用反引号写的名字必须是本文件真实存在的条目；还没进任何版本的条目必须全部登记在「未发布」行；
> 「用户向说明」一列的站内链接必须是存在的文件。**发版时**：把「未发布」行里的批次挪进新的版本行，并写 `.github/release-notes/<tag>.md`（推 `v*` tag 的工作流会把它放到 Release 页）。

| 版本 | 发布日期 | 含本文件的条目（批次） | 用户向说明 |
| --- | --- | --- | --- |
| 未发布（`main`） | — | （无） | 发下一个 Release 时写 `.github/release-notes/<tag>.md` |
| [`v0.1.1`](https://github.com/FinHackCN/finhack/releases/tag/v0.1.1) | 2026-12-25 | `release-0.1.1` 及其下方、`release-0.1.0` 之上的全部条目：`wrapup-20261225`、`m3-16-concept-detail-lag`、`m3-14-15-rulings`、`fulltest-m6-r3`、`ledger-lows-20261224`、`seed-collect-followup`、`fulltest-m1-b11`、`fulltest-m5-followup`、`legacy-template-hosts`、`ml-trainer-review-fix` | [`v0.1.1.md`](.github/release-notes/v0.1.1.md) |
| [`v0.1.0`](https://github.com/FinHackCN/finhack/releases/tag/v0.1.0) | 2026-12-24 | `release-0.1.0` 及其下方的全部条目（首个正式版） | [`v0.1.0.md`](.github/release-notes/v0.1.0.md) |

---

## release-0.1.1 — 2026-12-25（第二个正式 Release：0.1.0 之后的修复版——收 0.1.0 发布后一天里的全面测试 / 夜链 / 用户裁决修复与两处安全加固；快照 `versions/release-0.1.1-20261225/`）

**改了什么:** ① `finhack/__init__.py` 的 `__version__` 从 `0.1.0` 改为 `0.1.1`；README 与 `docs/安装.md` 里 `finhack --version` 的示例输出同步
（`tests/test_fresh_env.py::test_docs_show_the_real_version` 守着）；`docs/assets/demo-install.gif` 重录（画面里是 `finhack 0.1.1`）。
② `.github/release-notes/v0.1.1.md`（Release 页面上显示的说明：修复了什么 / 验证过什么 / 安装 / 附件 / 已知限制）。
③ `CHANGELOG.md` 版本索引：「未发布」行里的 10 个批次（wrapup-20261225、m3-16-concept-detail-lag、m3-14-15-rulings、fulltest-m6-r3、ledger-lows-20261224、
seed-collect-followup、fulltest-m1-b11、fulltest-m5-followup、legacy-template-hosts、ml-trainer-review-fix）挪进 `v0.1.1` 行并指向说明文件。
④ `SECURITY.md`「支持的版本」的当前版本改 `v0.1.1`（链接仍是 releases/latest）。

**为什么:** 用户 12-25「看看还有没有未完成、未合并的分支，收个尾，然后发版」。v0.1.0（tag → `c226741`）之后 main 上累计 10 个批次：
影响数值的有 timebased 重复计数、regbeta 默认窗口前视、K 线缓存批次 schema（整年 parquet 建不出来）、复权取数稳定排序、读取层空值 / 非正值兜底；
安全上有 label 公式沙箱逃逸守卫与私密漏洞报告渠道；其余是模板旧宿主下线、体检口径、港股日历导出、文档与 CI。
Release 仍由推 `v*` tag 的工作流建（本机的 fine-grained 令牌没有 contents 写权限，REST 建 Release 是 403）。

**判定规则:** `test_docs_show_the_real_version`（README / 安装页示例 = 真实版本号）；`tests/test_release_workflow.py`（说明文件与版本号对应）；
`tests/test_changelog_index.py`（版本行指向的说明文件存在且含版本号；锚点之上没有未登记的条目）；全量 3004 passed / 46 skipped / 2 xfailed（发版提交的树上跑的；之后只改了本句数字，改后守卫复跑通过）；相关 43 个测试文件三版本（3.11 / 3.12 / 3.13）各 513 passed / 10 skipped；
Release = tag `v0.1.1` + 附件 `examples/demo-data/finhack-demo-cn_stock-2019-2025.tar.gz` 与 `.sha256`，发布后从 Release 页下载回来校验。
效果不好按回滚流程恢复（回滚 = 版本号改回 `0.1.0` + README / 安装页示例同步 + 删 tag 与 Release，见快照 README）。

## wrapup-20261225 — 2026-12-25（收尾：未并入分支与在途改动全部入库——regbeta 前视守卫与 label 沙箱逃逸守卫来自搁置五天的 m4-r2 分支；快照 `versions/wrapup-20261225/`）

**改了什么:** ① `finhack/factor/default/alphaEngine.py`：regbeta / sma / smean / covariance / correlation 的窗口 <1（含 regbeta 默认的 0 = 全样本回归 = 前视）
在求值前拒绝（FormulaEvalError，窗口必须 ≥1）。② `finhack/factor/default/labelEngine.py`：label 公式里的属性访问一律拒绝（eval 的空内建挡不住
`rank.__globals__['__builtins__']['print'](…)` 这类属性链）。③ 在途两批入库：模板旧宿主 qmt / sim / miniqmt 下线 + BaseLoader 宿主加载失败退出码 0 → 1
（legacy-template-hosts，12-19 做完）、recorder 自检只允许 sqlite 临时库（fulltest-m5-followup，12-21 做完）；`docs/配置参考.md` 按当前模板重新生成。
④ CHANGELOG 补记 fulltest-m1-b11 与 ml-trainer-review-fix 两条（代码早已在 main，只差条目）与 ml-trainer-review-fix 的快照目录。
⑤ M3-16（兄弟会话 `47af336`，停采表不判滞后）快进并入。⑥ 本条之后发 v0.1.1（见 release-0.1.1）。

**为什么:** 用户 12-25「看看还有没有未完成、未合并的分支，收个尾，然后发版」。盘点本地 31 条分支：29 条已并入 main；
`test/20261220-fulltest-m4-r2-coder` 的两个提交在 main 上按内容核对都没有——HTTP 因子路由那部分已由 D5「统一」另做（不取，避免两套并存），
剩下两处是真缺口：regbeta 两参写法 `regbeta($close,$open)` 就是一个前视因子（前缀不变性对拍截断前后最大差 0.93）且不经任何防泄漏守卫；
label 公式写属性链可在 server 进程里执行任意代码（修前实测 print 真的执行了）。live 工作树 52 个在途改动按回滚快照目录归到两批，
条目早已写好只是没提交（「提交时机由用户拍板」）。

**判定规则:** `tests/test_m4_r2_window_guards.py` 17 例——修前 10 红（9 个 0 / 负窗口写法与 regbeta 默认窗口；6 个合法窗口写法是守卫）；
`tests/test_m4_r2_label_attr.py` 4 例——修前 2 红（拒绝没发生、stdout 出现 ESCAPED）；模板 4 份 label 规格（abs / excess_ret / mv / rank_ret）零属性访问；
在途两批相关 9 个测试文件 161 passed / 5 skipped；`test_config_reference_is_generated_from_the_current_template` 修前红（模板去了 [trader-qmt]、
配置参考没跟上）修后绿。全量数字见 release-0.1.1 条目。效果不好按回滚流程恢复（`versions/wrapup-20261225/README.md`）。

## m3-16-concept-detail-lag — 2026-12-25（停采表 astock_market_concept_detail 不再被判「数据滞后」；仓外备案：merged / time2code 小价格精度、conv_1d 清洗对齐）

**改了什么:**
`finhack/check/default/default_check.py`：`TABLE_MAX_LAG_DAYS` 加 `'astock_market_concept_detail': None`——与 `hk_daily` 同一规则（已停采的表不判滞后）。
表状态过期线 / 检查点过期判定 / 进度条本来就用同一套阈值，一并生效。

**为什么:** 12-24 新口径（`m3-14-15-rulings`）下体检还剩 8 条告警，其中「`astock_market_concept_detail` 滞后 4 天」是对一张没人采的表判滞后：
采集线程在 `finhack/collector/tushare/tushare_collector.py` 里自 2025-06-11 起（提交 `5788277e`）就是注释状态，夜链每天不采；库里只有
2026-12-21 tushare 核查时用新写的 `dc_member` 逐板块实现一次性重建的单日快照（88,790 行、单一 `trade_date`、无索引、全仓没有下游引用）。
「滞后天数」只会随日历每天 +1，永远好不了，属于配置造成的假信号。

**判定规则:** 同一份生产数据跑 `finhack check`，`database` 类告警里不再有这张表的「数据滞后」；表状态 / 检查点按「不判滞后」显示正常。
对赌：`tests/test_check_calendar_lag_dirs.py` +2（共 27）：滞后 4 天不告警（改前红）；豁免与「采集线程仍是注释」绑定——谁重新启用采集，
这条会红，提醒把豁免一并删掉。全量 `pytest tests` 3060 passed / 35 skipped / 2 xfailed。

**没动 / 留给用户:** 要不要把这张表重新纳入每日采集是产品决定——新实现（按板块逐个取 `dc_member`）约 576 次接口调用 / 日，单测过了，
但没在夜链里无人值守跑过；启用时把 `tushare_collector.py` 那行注释放开、同时删掉本豁免。

**仓外（不在本仓库，仅备案）:** finhack-dc `merge_kline.py` 提交 `2591462`——merged 的数值落盘：`%.3f` 会写成 0.000 / -0.000 的非零值改留
8 位小数再去尾零，其余逐字节不变（期权 0.0001 一跳、美股涡轮、低价币原来在 merged 里就是 0.000；对赌 36 例，含一条「定宽字符串数组赋值被静默截断」
的回归）；历史 merged 的重做与 cn_option 2024 / 2025 按代码 CSV 的重跑由 finhack-m3 任务工作区的无人值守驱动执行。
`demo_project/scripts/convert_1m_to_1d.py`：聚合前丢掉开/高/低/收任一为空或 ≤ 0 的 1m bar（原件 `convert_1m_to_1d.py.bak-20261225`）。

**回滚:** `cp finhack/versions/m3-16-concept-detail-lag-20261225/default_check.py.before finhack/check/default/default_check.py`，然后重启 dashboard。

---
## m3-14-15-rulings — 2026-12-24（用户五条裁决落地：kline cache 分批 schema / 失败信号 / 参数校验误拦；行情读取层兜底；体检三条口径 + 报告写不出来要报错；快照于 `versions/m3-14-kline-cache-schema-20261221/`、`versions/m3-15-readlayer-20261224/`、`versions/m3-15-check-calendar-lag-20261224/`）

**改了什么:**
① `finhack/kline/default/default_kline.py`、`finhack/core/loader/kline_loader.py`（M3-14）：行过滤后的批次 `reset_index(drop=True)`——丢过行的批次多带一列
`__index_level_0__`、没丢过的不带，首批没有坏行时第二批一写入就 `Table schema does not match`，整个年份的 parquet 建不出来（finhack-dc 每晚 21:30 的
`parquet_1m` 自 12-20 起对 cn_stock 就是这样失败的）；`cache()` 在「有源文件却没建成 parquet」时返回 3、加载器转成退出码（原来 rc=0，调度日志记成 ✅）；
「没事可做」（年份目录不存在 / 没有 CSV / 缓存已是最新）仍返回 None、rc=0。
② `DefaultKline._validate_args`：B11（`fulltest-m1-b11`）的参数校验把磁盘上有数据的频率也当成拼错——us_stock / hk_stock 在市场表里只登记 1d，生产上一直有
1m 数据、finhack-dc 每晚显式 `--freq=1m` 重建，ff11468 合入后这一步退出码 4，脚本先删后建，两个市场当年 1m parquet 自 12-21 起缺失；现在磁盘上有该市场
该频率目录就不拦，目录也没有才按市场表判定。
③ `finhack/library/data.py`、`finhack/trader/backtest/core/data_center.py`（M3-15）：读取层兜底——开/高/低/收任一为空或 ≤ 0 的行不交给调用方，四条读取路径
同一口径（按代码 CSV、整年 parquet 缓存、timebased 日文件、回测预加载直接读文件的 4 处）。只过滤不改值；四个价格列不全就不判；没有坏行时原对象原样返回。
④ `finhack/check/default/default_check.py`：B11 非 `cn_*` 市场不再拿 A 股交易日历判「缺失交易日」（覆盖率 / 应有 / 实际交易日记 null、`calendar_compared=false`，
HTML 显示「无该市场交易日历，不做缺失比对」）；B12「数据滞后」阈值按表配置（`KEY_TABLES` 可写 `max_lag_days`，否则查 `TABLE_MAX_LAG_DAYS`，
`astock_finance_*` 120 天、名字带 monthly 的 45 天、带 weekly 的 21 天、`TABLE_MAX_LAG_DAYS` 另列 9 张（mainbz 240、top10 120、cb_call 45……），其余 3 天不变，
None = 不判（已停采的 `hk_daily`），表状态过期线 / 检查点过期判定 / 检查点进度条用同一套阈值；阈值取自生产库近 3 年相邻日期的最大间隔
（income 50 / balancesheet 43 / cashflow 81 / forecast 76 / mainbz 92 / index_weekly 13 / cb_call 39 天），再用同一份生产数据实跑复核；
B16 另 5 处 `'X' in dir()` 改 `globals()`；**报告保存**：第二轮做 HTML 机械转义时把一段 `.format` 模板里的 `{health}` / `{msg}` 换成了
`{self._e(health)}` / `{self._e(msg)}` → `KeyError: 'self'`，三份报告一份都写不出来且退出码 0——改回 f-string，`_save_reports` 返回成败，`_run` 写不出报告抛
`UserFacingError`（退出码 4）。
⑤ 仓外：finhack-dc `time2code.py`（提交 `edd8eca`，未 push）——按代码 1m CSV 写入时丢掉坏行，3 位小数会抹成 0 的非零值改留 8 位小数；
`demo_project/scripts/daily_check.py`：`daily_check_r2.patch` 落生产（目录名只认 ASCII 数字 9 处 + 回写报告原子替换）。

**为什么:** ① 12-20 起 cn_stock 2026 年 1m parquet 每晚被删后建不出来，回测回落到逐码读 CSV（慢且带坏行）；② 12-21 起 us_stock / hk_stock 也缺；
盘上存量坏行：1m 整年 parquet 303 万行、按代码 1m CSV 2,297 万行（cn_index 395002.SZ 整只 480/480 行读到 0 价），且每晚由别的进程重建的层在
写入端修好之前还会带进新的——用户裁决「写入时过滤 + 读取层兜底，两处都做」；④ 12-20 的体检报告 26 条告警里 18 条是「财务表 / 月频表滞后」与
「非 A 股市场休市日被算成缺失」，健康分被压到 22；本轮用同一份生产数据实跑对照：修前 22 条告警 / 34 分 / 报告没写出来，修后 8 条 / 76 分 / 三份报告写出。
另：12-21 合入后 `finhack check` 再没存下过报告（dashboard 一直显示 12-20 07:51 的那份，刷新任务却显示成功）。
⑤ 回源抽样：crypto 两个市场 89/89 行「价格为 0」其实源里是正价格、被 3 位小数抹成 0（低价币 / 期权 / 涡轮），不是无成交。

**判定规则:** `finhack kline cache --market=us_stock --freq=1m --year=2026 -p <项目>` 不再退出码 4；有源文件没建成时退出码 3、没事可做仍 0；
`get_klines` 的四条路径返回的行情里 OHLC 任一为空或 ≤ 0 的行数为 0；`finhack check` 在有非 `cn_*` 市场时间序列目录的项目上 `data/reports/check_report.{json,md,html}`
三份都更新、退出码 0，财务表滞后 ≤ 本表阈值不再告警。对赌：`tests/test_kline_cache_batch_schema.py` 6 例 + `test_kline_cache_invalid_args.py` +1（修前 5 红）、
`tests/test_kline_read_bad_rows.py` 9 例、`tests/test_check_calendar_lag_dirs.py` 25 例（修前 18 红）、`tests/test_check_report_saved.py` 2 例（修前 2 红）；
finhack-dc `test_time2code_bad_rows.py` 33 例（修前 33 红）。

**回滚:** `cp versions/m3-14-kline-cache-schema-20261221/{default_kline.py.before→finhack/kline/default/, kline_loader.py.before→finhack/core/loader/}`；
`cp versions/m3-15-readlayer-20261224/data.py.before finhack/library/data.py && cp versions/m3-15-readlayer-20261224/data_center.py.before finhack/trader/backtest/core/`；
`cp versions/m3-15-check-calendar-lag-20261224/default_check.py.before finhack/check/default/default_check.py`；然后重启 dashboard。
finhack-dc：`git -C /mnt/ssd2/finhack-dc revert edd8eca`；daily_check：原件在 finhack-m3 任务工作区 `work/repair/backup_m3-15_20261224/daily_check.py.before`。

---
## fulltest-m6-r3 — 2026-12-21 做完，2026-12-24 合入 main（全面测试 finhack-m6 第三轮：复权重复因子口径统一 / 预加载配置收紧 / 测试夹具不再废全局 time.sleep；快照于 `versions/fulltest-m6-r3-20261221/`）

**改了什么:** ① `finhack/library/data.py` 逐标的版 `_apply_adjustment` 三处排序改稳定排序（`kind='stable'`）：因子表同一代码同一天有重复行时取靠后的一条，
与整表版 `_apply_adjustment_fast`、与 `drop_duplicates(keep='last')` 一致。② `finhack/trader/backtest/core/data_center.py` 预加载配置收紧：`preload_extra_months`
认整数值的浮点写法（`3.0` / `'3.0'` / `'1e1'`，`2.9` 不猜）；命令行给 `None`（月数给空串）视为没给、不覆盖配置文件（`preload_data=` 空串仍是「关」）；
`settings` 里的 `None` 落到 `data_config`；月数上限 36（超出告警并按上限）。③ 测试夹具：`tests/conftest.py` 新增 `TimeProxy`（只替换 sleep 的 time 替身）与
`patch_tushare_collector_no_sleep`（按包里实际有的子模块扫）；4 个测试文件里 11 处「把全局 `time.sleep` 打桩成空操作」的写法全部换掉；
`finhack/library/db.py` 的 `DB.delete_strictly` 把 `import time` 提到模块顶部（语义不变）。④ 缓存清理线程：`DataInterface` 留线程句柄 `_cleanup_thread`，
`shutdown()` 等它退出（最多 5 秒）再关线程池。
**为什么:** ① 是全面测试第二轮登记的 B4：两版复权对「同码同日重复」取哪一条不一致（逐标的版用默认快排，结果看数据）。② 是 B5：配置写法的边界原来要么误判、
要么被命令行空值盖掉、要么没有上限。③④ 是第三轮查「整份全量卡住」：每个 `DataInterface` 实例一条关不掉的清理线程 + 采集器用例夹具废掉全局 `time.sleep`，
打桩期间醒来的清理线程集体空转（faulthandler 栈：85 条线程都在 `cleanup_expired`）。Event.wait 计时这一修法 2026-12-22 已由 `cleanroom-walkthrough` 批先行落地
（同一个根因），本批合并时保留那条实现，只并入句柄与等待退出。
**判定规则:** `tests/test_fulltest_m6_r3_20261221.py` 32 例——`shutdown()` 之后清理线程必须退出；全局 `time.sleep` 被打成空操作时清理线程 0.3 秒内不得空转
（修前 71,722 次）；整表版 == 逐标的版 == 「保留靠后一条」的去重表；预加载配置 25 例参数化；夹具覆盖采集器包里每个自己 `import time` 的子模块
（换回写死的子模块清单即红）。另 `tests/test_v19_data_safety.py` 1 例守卫：夹具运行期间全局 `time.sleep` 必须还是原函数。
**行为变化:** 因子表同码同日重复时逐标的版取哪一条（生产因子表实测 0 重复，现网结果不变）；预加载配置的边界写法；`shutdown()` 最多多等 5 秒。其余是测试。
**回滚:** 按 `versions/fulltest-m6-r3-20261221/README.md` 里的 9 行命令还原（`.before` 是 2026-12-24 合并前 main 的版本），再 `pip install -e .`、预检后重启 dashboard。

---

## ledger-lows-20261224 — 2026-12-24（台账里四条低位缺陷一批修掉：B83 timebased 不去重 / B130 基础字段名不认 *_hfq / B127 self 归类过宽 / B194 zipline bundle 指纹；SECURITY.md 私密报告渠道；CHANGELOG 版本索引；CI 的 macOS 冒烟；快照于 `versions/ledger-lows-20261224/`）

**改了什么:** ① `finhack/library/data.py::_load_timebased_klines`（B83）：timebased 路径合并前按月份顺序拼接（原来按线程完成顺序），
再对 (time, code) 去重、保留最后一条——与 codebased 主路径的 `drop_duplicates(keep='last')` 同口径；没有重复时不动数据。
② `finhack/factor/default/indicatorEngine.py`（B130）：`_BASE_FIELD_RE` 认 factor init 入库的 `open_hfq / high_hfq / low_hfq / close_hfq / vwap_hfq`
（可带数字后缀）；`volume / amount / returns` 的 `_hfq` 故意不认；`_isBaseGroup` 与 `_looks_like_base_field` 改用同一个判断；删掉被后一个定义覆盖的空 `BASE_FIELD_NAMES`。
③ `finhack/factor/default/taskRunner.py`（B127）：「公式里引用了 self」只认 `name 'self' is not defined`（单双引号都行）。
④ `finhack/trader/zipline/bundle_io.py`（B194）：bundle 数据指纹在「代码集合 + 行数」之外混入 (time, code) 索引与 OHLCV 值的逐行哈希之和。
⑤ `SECURITY.md` 与 `docs/安全策略.md`：私密报告渠道指向仓库的 Security → Report a vulnerability（API 实测 `private-vulnerability-reporting` 已开启），
删掉「TODO（待维护者补充专用邮箱）」占位符；`tests/test_docs_standard.py` 的 `KNOWN_PLACEHOLDERS` 清空（那条守卫按设计先红后绿）。
⑥ `CHANGELOG.md` 文件头加「版本索引」表（方案 B：工程日志不动、每条仍带判定规则与回滚快照；用户看的更新说明在 `.github/release-notes/<tag>.md`），
`docs/开发与测试.md` 补一句维护规则；`tests/test_changelog_index.py` 守着索引不漂移（批次名必须是真实条目、未发布条目必须登记、说明文件必须存在）。
⑦ `.github/workflows/ci.yml`：macOS 冒烟拆成 `macos-15-intel`（必须通过）与 `macos-latest`（arm64，`continue-on-error`）；
`docs-walkthrough.yml` 的 `quickstart-slim` 对 `macos-latest` 同样只加 `continue-on-error`；`tests/test_ci_workflow.py` 的矩阵断言同步。

**为什么:** ① 只有按日目录行情的项目走 `get_klines` 的回退路径、「1 分钟 + 50 只以上」直接走 timebased 时，日文件里同一行出现两次
（采集端「删除失败照常追加」类问题）或某天的文件里带着别的日期的行，会被重复计数（成交量翻倍、收益算错、回测撮合重复）——codebased
主路径一直有去重兜底，这边没有。② `*_hfq` 是 `finhack factor init` 真实入库的字段，出现在指标清单里时被记 ERROR「无法获取指标信息」，
实际是预期内的「不是指标」（`close_0` 这类早已按 debug 处理）；pe_ttm / dv_ratio / turnover_rate 是 tushare daily_basic 的列、factor init 不入库，
写进清单仍然报 ERROR——用例钉住这条不被顺手改掉。③ B127 在 12-15 记档时确实不可达，同日 B140 已把它提到最前；剩下的毛病是匹配太宽，
`name 'myself'` 未定义也会被归成「引用了 self」，汇总里指错方向。④ 同一窗口内行情被原地改写而代码集合与行数不变时，bundle 名不变、
zipline 复用旧 bundle 里的旧行情，没有任何提示；值哈希跨进程稳定（PYTHONHASHSEED 不同指纹相同），125 万行 0.39 秒。
⑤ 已发正式版却没有正规的漏洞报告入口。⑥ 工程日志约 2300 行、60 条，用户找不到「某个版本改了什么」；整体转 Keep a Changelog 要把 60 条
归并进一个大段，且与兄弟会话在顶部的在途插入正面冲突——改为加索引。⑦ GitHub 对 macOS job 的注释原文是「The job was not acquired by
Runner of type hosted even after multiple attempts」与「Due to capacity constraints, jobs targeting macOS arm64 runners may experience longer
queue times」：`macos-latest` 现在是 arm64，12-23 17:23Z 起连续多次 push 的 macOS job 都在创建后 15 分 03 秒被取消（runner 名为空），
抢到 runner 的那次安装与冒烟全部通过——不是代码问题，ci.yml 却每次显示红；Intel 池（`macos-15-intel`，`macos-13` 已于 2025-12-04 退役）作为必须通过的那一个。

**判定规则:** 对赌基线（未修）红 12 例：`tests/test_timebased_dedup.py` 5 例中 4 红（应为 4 行得 5 / 得 6、定点读 2→3、整表读 60→61），
变异 `keep='first'` 被「后文件赢」用例抓到；`tests/test_base_field_names_b130.py` 10 例中 4 红；`tests/test_classify_self_b127.py` 2 例中 1 红；
`tests/test_zipline_fingerprint_b194.py` 5 例中 3 红。修后四组全绿；相关既有测试（timebased / 因子 / 指标引擎 / zipline 宿主共 26 个文件）
三版本（3.11 / 3.12 / 3.13）各 396 passed / 5 skipped passed；三版本全量 py3.13 为 2896 passed / 47 skipped / 2 xfailed（在 main `25a4312` 加本批三个修复提交的树上跑的；之后只改了文档 / 索引 / CI 定义与本句数字，改后相关用例复跑通过）。`test_known_placeholder_in_security_md_is_still_there_and_still_the_only_one` 在只改 SECURITY.md 时红、
清空 `KNOWN_PLACEHOLDERS` 后绿；`tests/test_changelog_index.py` 在没有索引时 5 红、加索引后 5 绿；`tests/test_ci_workflow.py` 矩阵断言同步。
CI 的 macOS 结论要等推到远端后的那一轮（Intel 池能否稳定拿到 runner 是这一改动的实证）。
效果不好按回滚流程恢复（快照 README 列了每个文件与注意事项：回滚 SECURITY.md 要把占位符登记回 `KNOWN_PLACEHOLDERS`，回滚 CHANGELOG 索引要连同守卫测试一起删）。

**没动的:** B195 homepage（仓库 About 里的 Website 仍指向 2023 老 wiki 页名，现为跳转页；需要带 `repo` 范围的 classic 令牌或网页改）；
演示包 B 仍没有产出（GitHub 托管 runner 在海外，取不到东方财富的数据；要在能访问东财 / 新浪的网络下采）；台账新登记 B209（CI 的 macOS arm64 job 排队 15 分钟被平台取消）。

## fulltest-m1-b11 — 2026-12-21（kline cache 拼错参数假成功 → 报错退出码 4；快照 `fulltest-m1-b11-20261221/`）

**改了什么:** `DefaultKline.cache()` 开工前先校验显式给出的 `year`（4 位数字）/ `market`（框架市场表或磁盘上有目录）/ `freq`（该市场
`freq_support`），不合法抛 `UserFacingError`——CLI 原样打印、退出码 4、不出 traceback，`/api/run/kline_cache` 的任务随之显示失败。
另修：显式 year 但该年份目录不存在时 `os.listdir` 只接 PermissionError → FileNotFoundError traceback，改为 WARNING 跳过。

**为什么:** 全面测试 M1 第二轮 B11（独立进程实测）：`kline cache year=abcd` / `freq=5t` 只打 WARNING「没有处理任何数据」然后
rc=0「K线数据缓存完成」——拼错年份无人知晓，经 dashboard 触发时任务显示成功。用户裁决 A（报错并非零退出）。

**判定规则:** `finhack kline cache year=abcd -p <项目>` 退出码 4 且 stderr 含 `year='abcd'`；`year=2026 market=cn_stock freq=1d`
（没数据）仍 rc=0。对赌 `tests/test_kline_cache_invalid_args.py` 9 例（含 env -i 子进程实跑）。效果不好按回滚流程恢复：
`cp versions/fulltest-m1-b11-20261221/finhack_kline_default_default_kline.py.before finhack/kline/default/default_kline.py`。

---

## seed-collect-followup — 2026-12-24（seed-collect 首跑失败跟进：海外 IP 取不到股票列表 / 工作流假成功 / 空目录校验通过 / 包内布局错；快照于 `versions/seed-collect-followup-20261224/`）

**改了什么:** ① `.github/workflows/seed-collect.yml`：采集退出码紧跟命令取（`|| rc=${PIPESTATUS[0]}`、显式 `set -o pipefail`、每轮重置 rc）；
「一只都采不了」立刻停、不再重试三次各等 5 分钟，并写 `::error` 注释说明原因；打包布局改成 `<包名>/data/market/…`
（原来 `cp -r data/market "$NAME/data"` 把 market 复制成了 data，包放不进项目）；去掉 12-24 早上刚加的 push 触发与每周定时，只留手动触发。
② `script/validate_market_data.py`：一个 K 线文件都没有算错误、退出码 1（原来「0 个文件 0 行，错误 0」）。
③ `finhack demo init`：空壳包（没有任何 K 线文件）拒绝，退出码 4、一个文件都不放（原来以「0 个文件：0 错误」通过并提示下一步）。
④ 文档：《数据采集》第 2 节与《常见问题》写明 akshare 要在能访问东方财富 / 新浪的网络下跑。
⑤ 测试：新增 `tests/test_seed_collect_dryrun.py`（用假的 finhack 实跑工作流的采集 / 校验 / 打包三步：成功、限流后续采成功、
被拦立刻停、空项目校验失败、包内布局与 sha256）；`test_seed_collect_workflow.py` 改为只认手动触发并加脚本断言；`test_demo_init.py` 加空壳包用例。

**为什么:** 12-24 给 seed-collect 加了「采集器改动自动重采」后首跑即失败，日志把四件事暴露出来。GitHub 托管的 runner 在美国机房，
东方财富的股票列表接口对它返回空（`JSONDecodeError: Expecting value: line 1 column 1`），三次重试都一样——不是限流，是海外 IP
拿不到数据，自动 / 定时触发只会每次都红、白烧 runner 时间。工作流脚本 `if finhack collector run …; then …; fi; rc=$?` 取到的是 if 语句的
退出码（恒 0），三次都失败却被当成成功（采集器自己是对的：中止 → 退出码 3）。「按数据源接入规范校验」对一个没有任何行情的项目报
「0 个文件 0 行，错误 0」并退出 0，接着去打包才因 `data/market` 不存在而失败；读打包脚本时又发现 `cp -r data/market "$NAME/data"`
的包内布局少了 market 一层。同一个「0 个文件 = 0 错误」也在 `finhack demo init` 里：空壳包会被接受并提示下一步。

**判定规则:** `tests/test_seed_collect_dryrun.py` 5 例——修前 3 红（被拦场景：调用 3 次 + 睡眠 + 退出码 0；空项目校验 rc 0；打包布局）；
`test_demo_init.py::test_hollow_package_is_rejected` 修前红（rc 0 并提示下一步）；`test_workflow_shape` 改为 `on` 只有 `workflow_dispatch`。
相关 190 passed；`mkdocs build --strict` 通过。**没做到的**：演示包 B 仍然没有产出——GitHub runner 取不到东方财富的数据，要在能访问
东财 / 新浪的网络下跑（给仓库加一台 self-hosted runner 并改 `runs-on`，或在本机三步：`project create` → `collector run` →
`validate_market_data.py`，再把 `data/market` 打包）。效果不好按回滚流程恢复。

## release-0.1.0 — 2026-12-24（首个 Release：版本号 0.1.0；seed-collect 改了采集器就自动重采；推 `v*` tag 自动建 Release；快照于 `versions/release-0.1.0-20261224/`）

**改了什么:** ① `finhack/__init__.py` 的 `__version__` 从 `0.0.3.dev2` 改为 `0.1.0`（`setup.py` 与 `finhack --version` 都从这一处读）；README 与 `docs/安装.md` 里
`finhack --version` 的示例输出同步；② `.github/workflows/seed-collect.yml` 加 push 触发（main 上改了采集器 `finhack/collector/akshare/**`、
`finhack/collector/baseCollector.py`、`script/validate_market_data.py` 或这个文件时自动重采一次）；③ `docs/assets/demo-install.gif` 重录（画面里是 `finhack 0.1.0`）；
④ 新增 `.github/workflows/release.yml`：推 `v*` tag 就用 Actions 自带的令牌建 Release（说明取 `.github/release-notes/<tag>.md`，
同一个 tag 重推覆盖说明与附件（删了 tag 再推时原 Release 会被 GitHub 降成草稿，edit 带 `--draft=false` 重新发布——首发时第二次重推就撞上 422「Latest release cannot be draft or prerelease」）；⑤ `.github/release-notes/v0.1.0.md`（Release 页面上显示的说明）；
`docs/开发与测试.md` 第 8 节「发布」从「定下来以后补」改成真实步骤。

**为什么:** 2026-12-24 用户定「Release 改成 0.1」。此前包版本一直停在 `0.0.3.dev2`，也没有任何 `v*` tag / Release（自检 OSS-14）。
seed-collect 原来只有手动触发与每周一 02:00 UTC 定时：仓库外的维护者用的 fine-grained PAT 没有 Actions 写权限、点不了 Run workflow
（12-23、12-24 两次实测 403），演示包 B 的全功能验证一直卡在这一步——改成「代码变了就自动跑」，这次 push 本身就会产出第一份 artifact。
Release 同理：在本机用 REST 建 Release 也是 403（这枚 fine-grained 令牌没有 `contents` 写权限；平时的 push 走的是机器上的 SSH 密钥，
不经过它），改由工作流用 `GITHUB_TOKEN` 建——不需要任何人额外配令牌。

**判定规则:** `tests/test_seed_collect_workflow.py::test_workflow_shape` 加 push 触发断言、`tests/test_fresh_env.py::test_docs_show_the_real_version`
（README / 安装页的示例版本 = 真实版本号）——未修基线 2 红（`KeyError: 'push'`、文档 `0.0.3.dev2` ≠ `0.1.0`）；
`tests/test_release_workflow.py` 6 例（只认 `v*` tag、只有 `contents: write`、action 钉 SHA 且不保留凭据、建 Release + 传包、
说明文件与版本号对应）；`tests/test_workflow_shell_syntax.py` 对所有工作流的 `run` 脚本做 `bash -n`（release.yml 首跑时最后一行输出语句引号没配平，Release 与附件都已建好、job 却标红——这条守卫在当前提交上红）；文档 / 影像守卫 92 passed；`mkdocs build --strict` 通过。
Release = tag `v0.1.0` + 附件 `examples/demo-data/finhack-demo-cn_stock-2019-2025.tar.gz` 与 `.sha256`，由 `.github/workflows/release.yml` 建。
效果不好按回滚流程恢复（回滚 = 版本号改回 + 删 push 触发与 release 工作流，见快照 README）。

## ci-followup · 第六批 — 2026-12-23（push 后 CI 首跑暴露：预检「写了不报」回归 / sqlite 框架库 / 西文 Windows 中文转义 / 库连不上干等；快照于 `versions/ci-followup-20261223/`）

**改了什么:** ① `finhack/factor/default/preCheck.py`：`_db_exec` 改用带成败的 `DB.exec_ok`（原来写的是 `return DB.exec(...)`，而 `DB.exec` 按设计恒返回
None——只要这次调用写过库就当成「写失败」、返回空清单）；`_exact_factor_row` 取代 `where BINARY factor_name="x"`（MySQL 专有运算符，SQLite 上是语法错误）；
`_sql_str` 取代 `\'` / `\n` 转义（SQLite 不认反斜杠转义，指标代码里全是 `df['xxx']` 的单引号）；返回清单去重（新插入的行 `check_type` 就是 0，原来首调每个
新因子报两遍）；② `finhack/library/db.py` 新增 `DB.exec_ok`（成功 True / 出错或拿不到写锁 False，不抛；`exec` 委托它、照旧恒返回 None）；③ `finhack/library/monitor.py`
的 `dbMonitor` 加「跳闸」：口令 / 授权 / 库名不对第一次失败就抛 `DatabaseUnavailable`，服务不可达在 `get_connection` 这一层照旧重试 5 次后抛它，之后同一连接的
任何库方法立刻抛同一个（60 秒后放一次新尝试，长驻进程里库恢复后自愈）；内层已抛的，外层不再重试、不再改写成空结果。`user_error.DatabaseUnavailable`
（退出码 4 的 `UserFacingError`）；连接指引表挪到 `finhack/library/db_conn_hint.py`（`mysql_adapter` 原样再导出）；④ `finhack/core/command/finhack.py` 的
`_make_stdio_safe`：编不了中文的 stdout / stderr 改成 UTF-8（原来是 `backslashreplace`），改不了编码才退回转义；⑤ `docs/常见问题.md`「MySQL 不可达」按真实行为改写；
⑥ 测试：新增 `tests/test_precheck_reports_changes.py`（MySQL 测试容器 / SQLite 文件两种框架库，不打桩）与 `tests/test_db_unavailable_fast_fail.py`；
`TestPreCheck` 的假 DB 桩改成与真 DB 一致的返回值契约并补 `ensure_structure_tables` 桩；`test_oob_non_utf8_locale.py` +5；
`TestB22SklearnRun` 加「库连不上快速失败」端到端。

**为什么:** 12-23 push 后 CI 首跑：ci.yml 三个 Python 版本各 2 failed——都是 12-22 新增的测试在慢 runner 上超时（`trainer run --vendor=sklearn` 900 秒、预检桩测试
300 秒）。根因是框架库连不上时 dbMonitor 三层嵌套重试 5×5×5（本机复现：同一条命令 45 秒时还停在 `ensure_structure_tables` 的重试里）；docs-walkthrough 的
Windows 精简版红在 `grep "0 错误"`——西文 Windows 上被重定向的 stdout 是 cp1252，中文被写成 `\u6821\u9a8c…`，人读不了，按中文输出写的检查也匹配不到。
顺手核对生产：dashboard 重启后第一次调 `/api/indicator_precheck`，生产库 18:30 写入 23 行、接口回 `[]`——12-22 修 B9 时用 `DB.exec` 的返回值判成败引入的回归；
当时的对赌用返回 1 的假桩，桩契约与真 DB 不一致，所以没拦住。全新模板项目 + SQLite 框架库上预检一行都写不进（`BINARY` + 反斜杠转义）。

**判定规则:** `tests/test_precheck_reports_changes.py` 4 例（未修 3 红：MySQL `[] == [361 个名字]`、SQLite 0 行、没有 `exec_ok`）；`tests/test_db_unavailable_fast_fail.py`
7 例（未修在收集阶段就 ImportError）；`tests/test_oob_non_utf8_locale.py` 8 例（未修新增的 3 条红）；`test_docs_walkthrough_r2b_20261222.py::TestB22SklearnRun::
test_unreachable_framework_db_fails_fast_with_hint`（未修：本机 45 秒仍在三层重试、CI 900 秒超时；修后 33 秒结束、0 traceback、末尾说明「训练记录没有写进 MySQL」）；
分支全量 （py3.13）2850 passed / 44 skipped / 2 xfailed（收集数 2876 → 2893，+17 条新对赌；第一轮 4 红是模拟「库连不上」的用例把跳闸状态留给后面的用例，conftest 每条用例前后清空后消失）；py3.11 / py3.12 上本轮相关 8 个测试文件各 156 passed（含两条 CI 上超时过的用例）；`LANG=C finhack -h` 的输出是合法 UTF-8 的中文原文。效果不好按回滚流程恢复。

## docs-walkthrough-r2 · 第五批 — 2026-12-22（终验净室 · 文档数字重写 · 影像；快照于 `versions/docs-walkthrough-r2c-20261222/`）

**改了什么:** ① `finhack/server/default/tasks.py` 新增 `TaskFailure`（消息本身就是给用户看的，不带 traceback）；`api._cli_task` 失败时带回子进程最后几行
非日志输出；② `api._supply_scan` 在没有 timebased 日目录时退一步看 codebased 年目录（取最新年份目录里最近修改的文件读末行拿日期）；
③ `docs/快速开始.md` / `README.md` / `docs/回测与策略.md` / `docs/模型训练.md` / `docs/常见问题.md` 的回测 / IC / 成交数 / 无分红对照 / 耗时 / 日期戳
全部按 2026-12-22 的终验净室（全新 venv py3.13 + 新 HOME + 独立 MySQL/Redis + `demo init`）重写；④ `docs/assets/` 从 20 个影像换成 47 个：
15 页最新截图（DPR=2）+ 9 张弹窗 / 操作 / 报告截图 + 8 段终端录屏 GIF（安装验证 / 新建项目 / demo init / 基础字段与因子 / 训练 / 回测与 show /
模拟盘 / 体检）+ 4 段 Web 操作 GIF，单文件 ≤ 2 MB，各页嵌入；删掉 7.7 MB 的 demo-dashboard.gif 与 demo-cli.gif；`docs/文档规范.md` 加「§7 截图与录屏」；
`tests/test_docs_standard.py` 加影像守卫（英文 slug、被引用、≤ 2 MB、GIF ≤ 400 帧、快速开始 8 步各一段录屏）。

**为什么:** 终验净室的 Web 走查（控制台 0 错误、0 失败请求、0 个 4xx-5xx）截图暴露两个问题：数据管理页没填 token 点「增量采集」，右上角弹的是
「失败: … Traceback (most recent call last): File …/tasks.py」——子进程其实打印了「采集没有开始：ts.conf 里没有填 token · 把 token 填进 … · 没有 token：
用免费数据源」；同一页对按年份 CSV 落盘的项目（演示数据包 / 手工拷入 / `collector save` 导出）一律显示「这个项目还没有任何行情落盘」，而项目里
明明有 100 只、健康分 100（`_supply_scan` 只看采集器写的 timebased 日目录）。文档数字：第一批修了 B5（陈旧缓存）之后回测结果变了，
买入持有两年从「22.75%」变成 63.18%——旧数字在旧代码上复现、新代码 63.18%，是 bug 的产物，不是口径变化；无分红对照也从 96.19% 变成 18.33% / 51 笔。
旧 GIF 7.7 MB 让 README 首屏很重、内容也已过期。

**判定规则:** `tests/test_docs_walkthrough_r2b_20261222.py` +5（B26 ×3、B27 ×2）、`tests/test_docs_standard.py` +2（影像守卫）；分支全量全绿；
终验净室 17 步 rc 全 0、0 traceback（`finhack factor init` ok=100 rows=169032、ma_cross 42.2140% / 508 笔、ml_topn -5.7444% / 778 笔、买入持有
22.7525%（2024 上半年）/ 63.1790%（两年）、模拟盘 -12.5407% / 134 笔、`finhack check` 100 分）；`mkdocs build --strict` 通过；
Web 走查数据管理页的失败提示已是 CLI 的人话、数据供应卡列出「tushare 1d 导出 → cn_stock / cn_index 最新到货 12-31」。效果不好按回滚流程恢复。

## docs-walkthrough-r2 · 第二～四批 — 2026-12-22（S1.4 其余步骤集 + S1.5 Web 走查 + seed 包与 demo init；快照于 `versions/docs-walkthrough-r2-20261222/`）

**改了什么:** ① `finhack trainer auto` 由 `while True` 无限随机训练改为累计 `max_models`（`args.conf [trainer]` 默认 10；`0` = 不限）后结束并打汇总行，
`cli_spec` 登记参数与退出码，文档按真实行为改写，删模板里没有任何代码读的死目录 `factorlist/trainlist/`；② dashboard 训练后提示
「新模型已自动评估（RankIC=?）」改读 `/api/model/evaluate` 平铺返回的 `rank_ic`，并声明 `data:` favicon（原来每次打开控制台一条 `GET /favicon.ico 404`）；
③ 回测记录的 `server` 列由写死的作者机器名改为主机名；④ 既有计数断言 14→15（85be508 新增一处走统一入口的调用）、m11 闸测试改用仓库内按进程号命名的全新目录；
⑤ 新增 `finhack demo init`（`finhack/demo/`、`demo_loader`、`cli_spec` 登记）：按 `.sha256` 校验 → 安全解压（拒绝 `..` / 符号链接 / 多顶层）→
按数据源接入规范校验器逐文件验包（0 错误才拷贝）→ 放进项目 `data/market/`（已有文件默认不覆盖）；`source=` 可给本地包或 URL，不写则用仓库自带的
`examples/demo-data/finhack-demo-cn_stock-2019-2025.tar.gz`（6.0 MB：100 只 A 股 + 8 个指数 2019～2025 日线 + 列表 / 复权 / 分红 / 日历，
指数从采集库补到 2025-12-31、去掉生产文件里每行重复两遍的问题），再没有就从 Release 下载；`project create` 的下一步、`finhack -h`、四处「缺行情」提示都先推荐它；
⑥ `factor run` 重跑：窗口越过行情末日（默认到「今天」）时无数据区间不再被当成失败（82 个已存在被跳过 + 19 个算不出原来汇总成「全部失败」退出码 3）；
⑦ `factor mining --method=gplearn` 由无限循环改为 `max_rounds`（默认 1）有界，`min_n` / `max_n` 有默认值并登记，标的池只有一只时 `groupby.apply` 转置导致赋值崩溃改为 `groupby.shift`；
⑧ `SklearnTrainer` 补 `run()`（`trainer run --vendor=sklearn` 原来是 AttributeError），`algorithm=` 登记；⑨ `finhack run --steps=…,trader` 不写日期时不再把空串塞给 trader，
`YYYYMMDD` 自动转成 trader 要的 `YYYY-MM-DD`；⑩ 模拟盘只读 parquet：行情 CSV 在、缓存没建时提示 `finhack kline cache` 而不是「先采行情」；
⑪ `finhack/library/schema.py`：框架表自动建表按连接方言转换 DDL（sqlite / duckdb 认 `INTEGER PRIMARY KEY AUTOINCREMENT`、不认 `AUTO_INCREMENT` / `UNIQUE KEY` / `COMMENT`）、
按方言查表是否存在、库文件不存在时先建空文件再探；⑫ 新增 `.github/workflows/seed-collect.yml`（runner 上 akshare 免费源现采 30 只 → 校验 → 打包上传 artifact，限流重试 3 次）与
`script/validate_market_data.py`（规范校验器的命令行入口）。

**为什么:** 干净环境按文档跑其余步骤集（因子 / 训练 / 回测 / 外部引擎 / 模拟盘 / 存储 / 数据源 / 扩展 / 开发）与 Web 15 页：`trainer auto` 30 分钟不结束、模型一个接一个，
文档却写「按 trainlist 批量训练」；`factor run` 已算过的清单重跑退出码 3 还提示去 factor init；`factor mining` 与 `trainer run --vendor=sklearn` 都是 traceback；
`finhack run --steps=factor,trader` 不写日期 102 段 traceback；模拟盘在只有 CSV 的项目里把人引向采集；用户照「已有行情文件」那条路拷数据时没有一份可用的演示数据可拷——
`demo init` + 随仓库的 seed 包把这条路变成零网络、不用 token 的三条路之一。Web 走查抓到 RankIC=? 与 favicon 404。

**判定规则:** `tests/test_docs_walkthrough_r2_20261222.py` 23 例 + `tests/test_docs_walkthrough_r2b_20261222.py` 10 例 + `tests/test_demo_init.py` 15 例 +
`tests/test_seed_collect_workflow.py` 5 例全绿（第一批同一文件在未修的 006daef 上 13 红）；分支全量 2749 passed / 0 failed（第四批前）；干净环境实跑：
`trainer auto max_models` 结束并汇总、`factor mining` 1 轮结束、`sklearn` 训练出 IC、`run --steps` rc 0、模拟盘缺缓存 rc 4 且指向 `kline cache`、
`demo init` 760 个文件校验 0 错误。效果不好按回滚流程恢复（快照目录各 `.before` 还原 + 删除 NEW_FILES.txt 里的新文件 + 重启 dashboard）。

## docs-walkthrough-r2 — 2026-12-22（按文档逐条实跑第一批：模板示例模块、自定义模块帮助、指标预检、WARNING 下的结果行、compute、docker.sh；快照于 `versions/docs-walkthrough-r2-20261222/`）

**改了什么:** ① 模板 `testmodule/default/default_testmodule.py` 从 2023 遗留（十几个死方法、引用私有模型 id、import 已删除的
`indicatorCompute`）重写为文档「架构与扩展 §7」描述的最小模块，`loader/testmodule_loader.py` 按同一节示例重写，删 `1testmodule_loader.py`
与 `testmodule/default/testmodule.py`；② `finhack/core/core.py` + `cli_spec.py`：项目自定义模块的登记从「只认 `loader/<模块>_loader.py`」
扩到「`<模块>/<vendor>/<vendor>_<模块>.py`」，没有 Loader 时回退框架 `BaseLoader`（文档承诺「Loader 可选」此前走不通），
`finhack <自定义模块> -h` 渲染该模块的来源 / 动作 / `args.conf` 参数（原来打整份全局帮助），未知模块提示同步改写；
③ `finhack/factor/default/preCheck.py` 顶层 import 已删除的 `indicatorCompute` → 用到时再取（`_indicator_compute`），
`checkIndicatorsChange` 改用 `factorManager.iter_indicator_files()` 递归遍历按市场 / 频率分目录的指标库、SQL 去掉写死库名、
框架库不可用时一句说明并返回空清单；`factorManager.getIndicatorsList()` 同样改递归；④ 回测结束的「回测绩效 / 基准收益率 / 超额收益 /
回测结果已保存」四行由 INFO 日志改为直接 `print`；⑤ `factor compute` 未实现时由 `raise NotImplementedError` 改为一句人话 + 退出码 2；
⑥ `script/docker.sh` 端口 / 口令 / 容器名前缀 / 数据目录可用环境变量改（`FINHACK_DOCKER_MYSQL_PORT` 等），`FINHACK_DOCKER_YES=1`
免询问且已存在的容器复用、已有表跳过导入，非默认端口时结尾打印要改进 `db.conf` 的几行，交互 `read` 读到 EOF 视为「否」。

**为什么:** 干净环境按 `docs/命令行参考.md`「testmodule（模板示例模块）」与 `docs/架构与扩展.md` §7 实跑：`finhack testmodule run`
一段 `ModuleNotFoundError: No module named 'finhack.factor.default.indicatorCompute'` 的 traceback，rc 1；照文档删掉 Loader 再跑是另一段
`finhack.core.loader.testmodule_loader` 的 traceback；`finhack testmodule -h` 打的是全局帮助，看不出这个模块有什么动作、参数从哪来。
③ 的同一个死 import 让 `/api/indicator_precheck` 在任何环境（含生产）都返回「预检不可用」——它真正依赖的只有 `factorManager`；
修掉 import 后又在指标库新布局上 `IsADirectoryError`。④ 文档让用户「只想要结果就加 `--log_level=WARNING`」，实测 WARNING 下 rc 0 却
一行绩效都看不到（INFO 被一起掐掉；loguru 的 success 级别 25 也低于 WARNING 30，只能 print）。⑤ 文档说 compute「抛
NotImplementedError」——对用户就是一段 traceback。⑥ `script/docker.sh` 写死 3307/6380 且有两处交互 `read`，端口被占的机器没法用、
脚本 / CI 里没法跑。

**判定规则:** `tests/test_docs_walkthrough_r2_20261222.py` 17 例全绿（同一文件放到未修的 006daef 上 13 红）；相关回归
（test_v24_precheck_hints / test_fresh_env / test_v19_cli / test_v18_no_hardcoded_schema / test_webui_fulltest / test_v20_strategy_dirs /
test_cli_args / test_cleanroom_walkthrough_20261222）296 passed；新版 docker.sh 在本机实跑 `cr-r2-mysql` 13311（6 张表）+ `cr-r2-redis` 16383，
重跑幂等 rc 0。效果不好按回滚流程恢复（快照目录各 `.before` 还原 + 删除 NEW_FILES.txt 里的新文件 + 恢复 DELETED_FILES.txt + 重启 dashboard）。

## cleanroom-walkthrough — 2026-12-22（全新环境按快速开始走一遍暴露的六个问题；快照于 `versions/cleanroom-walkthrough-20261222/`）

**改了什么:** ① `requirements.in/.txt` 补 `cryptography`（钉 46.0.3，与生产一致），`finhack/library/monitor.py` 认出「环境缺东西」的
数据库错误并只说一句「缺什么、怎么办」；② `finhack/library/schema.py` 的框架表自动补建以「`SELECT 1` 真的拿到一行、建表后真的
查得到表」为准；③ `lightgbm_trainer.py` / `sklearn_trainer.py` 入库后回查 `auto_train`，失败时 run 标 degraded 并输出中文说明，
`score()` 在库里没有记录时按本次训练的参数照样评分；④ `finhack/trader/backtest/core/data_center.py` 的日线月缓存加逐标的新鲜度
自愈：请求标的的行停在旧日期时直连补齐（按缓存键 × 标的 × 参照日 × 口径去抖）；⑤ `finhack/trainer/trainer.py` 的
`getTrainData` 在装配数据前校验特征因子：因子里没有这些列、或训练区间内整行缺失超过一半 → `UserFacingError`（退出码 4）；⑥ `finhack/library/data.py` 的缓存清理线程等待改用
`threading.Event.wait`，`shutdown()` 时停下。

**为什么:** 干净 venv + 新 HOME + `git archive` 检出（Python 3.11 / 3.12 / 3.13）按 README / 快速开始原样走：`trainer run` 刷 78 段
`RuntimeError: 'cryptography' package is required…`、训练记录入不了库；紧接着打印「自动建库失败」却对 6 张表逐个说「已自动建好」；
命令仍 rc=0、没有一句「记录没进库」，IC 评分也跟着没了。三处的根因相同——`@dbMonitor` 把异常咽成空结果，`try/except DB.exec`
永远不触发。回测数字与文档对不上（ma_cross 80.78% → 54.98%）则定位到两件事：`c2afdc8` 把 A 股涨跌停价的取整改成四舍五入
（正确的修复，文档数字按修复后重生成）；以及涨跌停校验取「前收盘」走 `get_klines`，月缓存的新鲜度按整月最大时间判定，
601727.SH 在 09-30 拿到 09-05 的收盘、600895.SH 在 09-23 拿到 09-10 的——涨停价算错，真实可成交的订单被拒
（B01b 当年只修了撮合快照的当日 bar，没修这条窗口取数的路径）。⑤则是在验证脚本把 trainer 排在 factor run 之前时
撞出来的：10 个特征一个都不存在，训练照样「成功」。⑥则是修完前五项跑分支全量时撞出来的：卡在
`test_v19_data_safety.py` 的采集器用例十分钟——那个用例把 time.sleep 换成空函数，存活的清理线程忙等把主线程饿死；
未修的 main 上同样卡（是既有问题，不是前五项引入的）。

**判定规则:** `tests/test_cleanroom_walkthrough_20261222.py` 19 例全绿（同一文件放到未修的 main d5a208b 上 15 红）；
干净 venv 按新锁文件重装后 `trainer run` 0 traceback、`auto_train` 有记录、IC 评分打印；特征因子没算时 `trainer run` 退出码 4；ma_cross 回测里不再出现
「委托价 X 超过涨停价 Y」且 X 其实低于真实涨停价的误拒。回测结果会随 ④ 再次变化（补齐了此前读不到的行），文档数字以修复后为准。
效果不好按回滚流程恢复（快照目录里各 `.before` 还原 + `pip install -e .` + 重启 dashboard）。

## wiki-sync-action — 2026-12-21（wiki 改为推送后自动同步；纯新增，不改运行行为，无快照——回滚 = 删三个新文件并还原文档规范页）

**改了什么:** 新增 `script/wiki_sync.py`（仓库 `docs/` → GitHub wiki：页名 = 文件名、图片指向 main 的 `docs/assets/`、相对链接换成
wiki 页链接、2023 年的 11 个老页名保留为跳转、侧边栏按 `mkdocs.yml` 的 nav 生成、只读已提交的内容）与
`.github/workflows/wiki-sync.yml`（推送到 main 且改了 `docs/`、`mkdocs.yml`、脚本或它自己时自动跑，也支持手动重跑）；
`docs/文档规范.md` 的「维护」节写明同步方式与前提。

**为什么:** wiki 是独立的 git 仓库，不跟着 main 自动变；此前靠维护者在本机跑脚本手动同步（12-17 / 12-18 / 12-21 各一次），
难免滞后于文档站——文档站每次推送都自动重建。12-21 那次手动同步的第一版还直接读了工作区，混进了别的会话没提交的两页改动，
所以入库的脚本只读 `git show HEAD:`。推送 wiki 需要单独的令牌（内置 `GITHUB_TOKEN` 按设计只对本仓库有效）：仓库 secret
`WIKI_SYNC_TOKEN` 没配时工作流在「推送」一步失败并在摘要里写明怎么配，不假装成功。

**判定规则:** `tests/test_wiki_sync.py` 10 例全绿（转换规则含图片目录写死的期望值、老页跳转、侧边栏 = docs 页集合、无残留相对链接、
图片按完整路径存在且核对逻辑能报出不存在的图、`--dry-run` 不写文件、工作流触发条件 / 钉哈希 / 最小权限 / 没配令牌必须失败）；
对赌 12 个变异 12 杀。脚本在 main@4699c0d 上的输出与当天手动推送的 wiki（4a7cb27）逐文件一致，只有页脚措辞不同。
工作流本身的首次运行结果以 Actions 的「Wiki 同步」为准。

## json-recursion-py311 — 2026-12-21（CI 的 py3.11 job 红；快照于 `versions/json-recursion-py311-20261221/`）

**改了什么:** `finhack/server/default/api.py` 新增 `_json_silent()`——`request.get_json(silent=True)` 的版本无关版，额外把 `RecursionError`
吞成 None；读请求体的 5 处（`_json_object`、调度转发、`run/collector`、`run/kline_cache`、`run/backtest`）全部改走它。

**为什么:** Python 3.11 的 `json` 对深层嵌套抛的是 `RecursionError`，不是 `ValueError`（3.12+ 才是 ValueError，会被 Flask 的
`silent=True` 吞成 None）；一个 `b'[' * 3000` 的请求体就能让**每个写入口 500** 并在日志刷 traceback。CI run 50659626919 的
py3.11 job 实测 `test_webui_fulltest.py::test_write_routes_bad_bodies` 报 33 个写入口 × 500（3.12 / 3.13 job 是绿的）；最小复现：
3.11.16 + Flask 3.1.3 → `RecursionError: maximum recursion depth exceeded while decoding a JSON array`，3.13.15 → `JSONDecodeError`（被吞成 None → 400）。

**判定规则:** `tests/test_api_json_deep_nesting.py`（6 例：3000 层未闭合 / 2000 层合法但非对象 / 坏 JSON / 非 UTF-8 的写入口都必须 400 不 5xx；
深而合法的对象仍能解析）全绿，且 CI 的 py3.11 job 恢复绿。效果不好按回滚流程恢复（api.py 一个文件）。

## docs-standard — 2026-12-21（按《开源项目帮助文档编写规范》逐项对过；纯文档与检查，不改运行行为）

用户 12-21 定时任务：参考一份开源项目文档规范完善项目文档。盘点后补的缺口：

**新增 / 修改:**
1. 根目录：`SUPPORT.md`（求助顺序、报问题要附什么）、`CODE_OF_CONDUCT.md`（Contributor Covenant 2.1）；`CONTRIBUTING.md` 链到这两份与文档规范。
2. `.github/`：Issue 模板三分（问题报告 / 功能建议 / **文档问题**）、PR 模板（检查项里写明「改了行为就更新文档与 CHANGELOG」）。
3. 新页：`docs/配置参考.md`（**由 `script/gen_config_reference.py` 从项目模板生成**，每个键的名称 / 类型 / 模板默认值 / 说明；
   同名键按文件区分说明）、`docs/开发与测试.md`（开发环境、跑测试、先红后绿、分支与提交、CI 检查、文档怎么改、回滚、发布）、
   `docs/文档规范.md`（文档体系、一页怎么写、代码示例、验收清单、维护）、`docs/术语表.md`（文档里同一概念只用一种叫法）、
   `docs/贡献指南.md` / `docs/安全策略.md`（站内转页，正文在根目录）。
4. 既有 17 页每页标题下加「**适用读者** ｜ **前置**」；`docs/常见问题.md` 顶部加「先看这里：怎么定位问题」（退出码、日志位置、
   `--log_level=DEBUG`、`finhack check`、报问题附什么）；`mkdocs.yml` 导航与 `docs/README.md` 目录加新页；README「更新、回滚、参与开发」
   节补 CONTRIBUTING / SUPPORT / CODE_OF_CONDUCT 入口。
5. 检查固化：`tests/test_docs_standard.py`（10 例）——读者声明、唯一一级标题且不超过三级、代码块标语言、无占位符残留
   （`SECURITY.md` 的「专用邮箱待定」是已知项，单列一条测试盯着）、页间链接与图片都在、根目录必备文件、Issue / PR 模板、
   README 徽章 ≤ 5 且链接文档站 / 贡献 / 许可、**配置参考与模板一致**（模板改了文档没跟会红）。

**判定规则:** `python -m pytest -q tests/test_docs_standard.py tests/test_pages_site.py` 全绿；`mkdocs build --strict` 通过且产物自检 0 问题（24 页）。
效果不好按回滚流程恢复（纯文档：直接 revert 本提交）。

**没动、留给维护者定的:** README 仍 415 行、含「TODO List」路线图（规范建议深入内容移到 docs）；CHANGELOG 仍是本仓的「改动 + 判定 + 回滚」格式，
不是 Keep a Changelog；没有中英双语；文档站没有多版本切换（项目还没有正式 Release）；`SECURITY.md` 的私密报告渠道仍是待定。

## fulltest-m2-d567 — 2026-12-21（用户裁决：D5 路径穿越 / D6 吞异常 / D7 复权日期；快照于 `versions/fulltest-m2-d567-20261221/`；分支 `test/20261221-storage-cache-m2-d567`）

全面测试 M2（存储与缓存）班留下三条待裁决，用户 12-21 裁决「都修」：

**改了什么:**
1. **D5 路径穿越**：`DataInterface.get_klines / get_quotes / get_adj_factors / get_stock_list / get_trading_calendar` 的
   `codes` / `market` / `freq` 会原样拼进 `codebased/<market>/<freq>/<年>/<code>.csv`、`reference/<market>/…`——
   `codes=['../../outside/leak']` 能把数据目录之外的任意 `.csv` 当行情读出来。新增 `check_path_component`：只接受不含 `/`、`\`、
   不是 `.` / `..` 的非空字符串，其余清晰报错；三个加载器入口再校验一遍（纵深防御）。不设字符白名单（标的写法随市场变）；
   宿主的 `BTC/USDT` 在进 DataInterface 前已转成 `BTCUSDT`，不受影响。
2. **D6 吞异常**：`get_klines` / `get_quotes` 的入参校验挪到兜底 `try` 之外——`market=None/123`、`freq=None`、`start_date=''/'abc'/'2024-13-45'`
   原来抛在 `try` 里被 `except Exception` 吞成空 DataFrame（调用方分不清「没数据」和「入参错了」），现在清晰 `ValueError` / `TypeError`。
   新增 `_norm_kline_date`：int `YYYYMMDD`、紧凑串、非零填充 `2024-1-5`、带时间的字符串、datetime 统一归一成 `YYYY-MM-DD HH:MM:SS`
   （原来 int 直接 `len()` TypeError、非零填充 8 个字符被当紧凑串切坏后吞成空表）；`codes=None` 报错；`fields='close'` 当成一列而不是逐字符拆开。
3. **D7 复权因子日期**：`get_adj_factors` 的日期过滤改用 `_to_yyyymmdd`（与交易日历同口径）；上界原来嵌在 `if start_date:` 里，
   **单独给 `end_date` 不生效**（真实数据：`end_date=20240110` 修前返回全表 21,439 行，修后 19,306 行、最大日期 20240110）；
   认不出的日期（`-1`、`'abc'`、`2024`…）原来「警告 → 退到不过滤」静默返回全量因子，现在清晰报错。`''` / `None` 仍按「不设界」。

**判定规则:** `tests/test_m2_fulltest.py` 51 例全绿（本条新增 33 例，修前 23 红；其余 10 例是 int 日期等已被 P4 覆盖的护栏）。
全仓 `pytest tests`：**2680 passed / 40 skipped / 2 xfailed / 0 failed**（183s；跳过全是环境项：zipline / node / build_codebased_parquet 不在树旁等，与本条无关），
`compileall` EXIT=0。真实数据对拍（只读，demo_project）：正常入参修前修后逐值一致（日线 66 行、后复权 24 行、get_quotes、复权下界查询哈希全同；
股票列表 5930、日历 22 天不变），新增行为只在修后成立。效果不好按回滚流程恢复。

**回滚:** `cp versions/fulltest-m2-d567-20261221/*.before 回原位`（文件名下划线还原路径）+ 重启对应服务。

## fulltest-m5-followup — 2026-12-21（用户裁决「全部按推荐来」；快照于 `versions/fulltest-m5-followup-20261220/`）

**改了什么:**
1. `finhack/trainer/recorder.py`：`_selftest()` 开头加硬闸 `_assert_temp_db()`——连接名 `finhack` 不是 sqlite 临时库（path 在 /tmp 下）
   就直接 `RuntimeError`，一条 SQL 都不发（原来对生产 MySQL 建表 + INSERT + DELETE，全面测试登记为 O1）。判定口径
   `_conn_is_temp()` 与 `DbAdapterFactory.get_adapter` 读同一份 `db.conf`（`Config.get_config('db', conn)`），读不到配置按「不是临时库」处理。
   同一处把自检用的 `'selftest0'`/`'winmodel0'` 改成 32 位 hex——F2 白名单合入 main 后旧 id 会在 `finish_run`/`record_window` 被拒，
   自检本来就跑不过（全面测试补收漏项）。
2. `tests/test_m5_fulltest_entries.py`：+4 例（非临时库拒绝且零 SQL / 临时 sqlite 放行 / 真实配置 fail-closed / 自检 id 过白名单），
   D1 静态检查改为优先读仓外真身 `/mnt/ssd2/finhack-dev/test/m5/test_m5_units.py`。
3. 仓外（非本仓）`/mnt/ssd2/finhack-dev/test/m5/test_m5_units.py`：D1 硬闸已应用——`test_recorder` 先过闸，生产配置下打印
   「跳过（硬闸）」并继续跑其余用例（不再对生产库建表/增删）；窗口模型 id 改 32 hex。备份在快照目录。
**为什么做:** 用户 12-20 裁决四项全部按推荐执行：① 全面测试分支合入——已由合并整理班完成（`7ef9f93` 已是 main 祖先，本条不重复）；
② 仓外 M5 单测硬闸 patch 应用；③ O1 `_selftest` 同款硬闸；④ `preds_daily_status.json` 等 07:00 调度恢复（无动作）。
**验证:** main 工作树 `tests/test_m5_fulltest_entries.py` + `test_fresh_env.py` + trainer 相关 **112 passed**（新增 33 例全绿）；
变异对赌：去掉 `_selftest` 的闸调用 → 1 failed，还原 → 33 passed；仓外 `test_m5_units.py` 实跑 **18 passed / 0 failed**，
`test_recorder` 被硬闸跳过（消息含 `type=mysql host=192.168.8.115`）；`recorder._selftest()` 在生产配置下直接拒绝、零 SQL；
`test_m5_review_fixes` 36/36。
**行为变化:** `python -m finhack.trainer.recorder`（自检）在生产配置下从「对生产库做 DDL/增删」变为报错退出；要跑自检须把
`db.conf [finhack]` 指到 /tmp 下的 sqlite。仓外 M5 单测同理。
**ROLLBACK:** `cp versions/fulltest-m5-followup-20261220/finhack_trainer_recorder.py.before finhack/trainer/recorder.py`；
仓外文件 `cp versions/fulltest-m5-followup-20261220/test_m5_test_m5_units.py.before /mnt/ssd2/finhack-dev/test/m5/test_m5_units.py`。

## library-runtime-lazy — 2026-12-21（用户裁决「4 要」；快照于 `versions/library-runtime-lazy-20261221/`）

**改了什么:** `finhack/library/kline.py`、`data.py`、`ai.py` 原来在模块级 `from runtime.constant import *`——`runtime` 是项目里的包，
装好 finhack 后在项目外（`import finhack.library.data`、单测、Notebook）一 import 就 `ModuleNotFoundError: No module named 'runtime'`
（全面测试第一轮登记的 D5；`kline.py` 421 行 0 测试引用也有这个原因）。现在项目内照旧；项目外用 `runtime_paths.LazyProjectValue` 占位：
第一次被当路径用（str / os.fspath / f-string / 拼接）时才去 `runtime.constant` 取，没有项目就报 `UserFacingError`（说清去项目目录运行或设
`FINHACK_PROJECT_PATH`），绝不落到 `'None/…'` 这种路径上。`core/loader/*` 的同类写法没动——loader 只在项目内由命令行加载。

**判定规则:** `tests/test_library_importable_outside_project.py`（5 例：三个模块项目外可 import、项目外用路径是清晰报错、有项目时惰性值解析成真值）全绿；
修前 5 红。效果不好按回滚流程恢复。

## fulltest-integration-decisions — 2026-12-20（合并整理班：用户裁决落地；快照于 `versions/fulltest-integration-decisions-20261220/`；分支 `test/20261220-fulltest-integration`）

用户对合并整理班列出的 5 条行为分歧「全部按建议来」：

**改了什么:**
1. **整数日期口径统一成 m2 的归一化（P4）**：`library/data.py` 里我方 14 处「数字日期一律报错」的闸换成 `_norm_date`——
   整数 `YYYYMMDD` 归一成字符串再解析（以前被 pandas 当纳秒纪元、静默落到 1970 年），字符串（含带时间的）、datetime、None 原样；
   认不出（7 位数字、13 月、bool…）报带参数名的 `ValueError`。与 m2 的 `_to_yyyymmdd` 同口径。
2. **HTTP 通道「数量 / 价格非正」= 本地拒单返回 None（P2，取 m10）**：非有限 / 非数值才抛 `ValueError`；m9 的对赌按此改写。
3. **`cash=0` 让显式 0 生效（P1，取 m9）**、**回报 `filled_volume` 缺失按「状态不可知」人工接管（P3，取 m9）**、
   **`_is_id` 保留 100 字节上限（P5，取 m11）**：合并时已按此取法，无代码改动。
4. **策略文件不存在 → `UserFacingError`（退出码 4）**：与「没有任何行情文件」同一口径（用户侧原因），不再是一般的退出码 1。
5. **v19 子进程 CLI 用例不继承 pytest 进程里被 conftest 强制的空配置目录**：m11 的硬闸是进程级环境变量，会漏进
   `subprocess` 起的真实命令行（空项目里 `trader run` 于是先撞上「策略文件不存在」而不是「没有任何行情文件」的指引）。

**判定规则:** `tests/test_fulltest_r2_20261220.py::TestNormDateUnification`、`tests/test_fulltest_gw_20261220.py::test_http_non_finite_order_params_rejected_before_any_network_call`、
`tests/test_v19_oob_flow.py::TestZeroDataEndToEnd` 必须全绿。

## fulltest-coder-r2 — 2026-12-20（全面测试第二轮；快照于 `versions/fulltest-coder-r2-20261220/`；分支 `test/20261220-corelibrary-coder`，未合并）

第二轮：第 0 步「线上部署核对」补出 MySQL 测试硬闸（`06e4e98`）；把上一班只登记、不需要裁决的 8 条逐条修掉，
外加复核时发现的同类入口（`library/data.py` 里 18 处数字日期）。

**改了什么:**
1. `market_context.calculate_regulatory_fees`（D2）：费率 / 封顶 / 成交额统一 `_fee_number`——数字字符串按数字算，
   不是数字或不是有限数 → `UserFacingError`（原来：float 金额 TypeError、int 金额先做字符串重复再崩、NaN 静默返回 NaN）。
2. `library/data.py`（D3b）：18 处 `pd.to_datetime(start_date / end_date)` 前加 `_reject_numeric_date`——数字日期会被当纳秒纪元
   （`20200101` → 1970 年）静默读全量 / 读空，现在明确报错（与上一班 D3 同类同口径）。
3. `library/kline.inspectKline`（D4）：market / freq 只认字母数字下划线连字符（1~32），否则返回带 `error` 的结果；
   内部异常也写进 `error`，不再和「没数据」长得一样。
4. `datasource_schema.make_daily_time`（D6）：认不出的日期（`20230230` / `None` / `nan` / `null`）统一 `UserFacingError`
   并给出前几个原值（原来：一部分是 pandas 原始 ValueError、`nan` 静默出 NaT）。
5. `datasource_schema.normalize_kline_units`（D7）：`'1,200'` / `'--'` 这类非数值被置空时写进 notes（原来静默变 NaN）。
6. `core/classes/dictobj.DictObj`（D8）：构造传非字典 → `UserFacingError`；`to_json` 自引用 → `UserFacingError`、
   不可序列化的值按字符串写出（原来 AttributeError / RecursionError / TypeError）。
7. `library/config._read`（D9）：配置名为空或带目录 / `..` / `~` → `UserFacingError`（原来 None 名 TypeError，且能读到配置目录之外的文件）。
8. `project create`（CLI-2 / CLI-3）：`project_path=` / `-p ''` 空路径报「项目路径为空」而不是静默落到 `project_<时间戳>`；
   失败信息原因在前、路径截断在后（4000 字符的路径原来把提示全挤出屏幕），目标 是文件写「同名文件」，`/proc` 这类位置按「不可写」解释。

**判定规则:** `tests/test_fulltest_r2_20261220.py`（48 例）全绿；修前 42 红 / 6 绿。相关既有测试与全量见报告。效果不好按回滚流程恢复。

**仍然只登记（要用户裁决）:** CLI-1 未知参数被静默忽略（是否收紧）、`get_fees` 未知市场静默回落 A 股默认费率（是否改成报错 / 告警）、
`library/kline.py` 模块级依赖项目包 `runtime`（补测 / 迁出 / 删除）。

## fulltest-coder — 2026-12-20（快照于 `versions/fulltest-coder-20261220/`；分支 `test/20261220-corelibrary-coder`，未合并）

全面测试班（代码负责会话自测）在 `finhack/core` + `finhack/library` 上做边界值 + 随机输入深测，修两处确定性缺陷；其余 8 条只登记不改。

**改了什么:**
1. `finhack/library/return_alignment.py::to_date_key`：`float('inf')` / `-inf` 原来抛 OverflowError、`pd.NaT` 抛 ValueError——
   与「认不出返回 None」的约定不符；上游 `align_daily_returns` 因此在基准日期列混进一个 NaT 时直接崩
   （本应返回 None，由 `backtest_engine.py` 退回按位置对齐，见其 `pairs is None` 分支）。现在这两类都返回 None。
2. `finhack/library/parquet_filter.py::time_scalar`：数字边界原来被 pandas 当纳秒纪元（`1678752000` → 1970-01-01
   00:00:01.678、`20230101` → 1970 年），不报错、静默读空窗口或读全量；现在抛 `KlinePushdownError` 并说明用
   'YYYYMMDD' / 'YYYY-MM-DD' 字符串或 datetime。**行为变化**只影响把数字当边界传的调用方（仓内调用方都传字符串 /
   datetime，相关 9 个测试文件修后 218 passed / 23 skipped / 1 xfailed）。

**判定规则:** `tests/test_fulltest_coder_20261220.py`（17 例）必须全绿；修前 12 红 / 24 绿。效果不好按回滚流程恢复。

**只登记不改（全面测试报告 `fulltest/20261220-1502-finhack-dev/report.md`）:** `calculate_regulatory_fees` 对字符串费率 /
None 金额抛 TypeError、NaN 金额静默返回 NaN（仓内调用方都已转 float，不可达）；`inspectKline` 的 market / freq 不校验且吞异常
（仓内无调用方）；`library/kline.py` 模块级 `from runtime.constant import *`（项目外 import 即失败，421 行 0 测试）；
`make_daily_time` 对 `nan` 静默出 NaT；`_to_num` 把 `'1,200'` 静默变 NaN；`DictObj.to_json` 自引用 RecursionError；
`Config.get_config(None)` TypeError；`get_fees` 对未知市场名静默回落 A 股默认费率。
## fulltest-m3-r2 — 2026-12-20（第二轮；快照于 `versions/fulltest-m3-20261220/`，`*.r1` 是本轮改前）

全面测试第二轮：复核上一班的 10 条修复（9 条正确，1 条在并发下有洞），同类入口在 `demo_project/scripts/daily_check.py`
查出同根缺陷（补丁在测试班目录；该文件不在本仓库，未改生产）。

**改了什么:**
1. `finhack/check/default/default_check.py`
   - `_write_text_atomic` 的临时文件名加随机后缀；`run()` 用类级非阻塞锁，同进程第二次并发调用抛 `UserFacingError`。
     **判定规则**：两线程各写 60 次，报告文件必须是某一方的完整内容；HTTP `POST /check_report/refresh` 并发两次不再互相截断。
     **行为变化**：同进程里体检正在跑时再发起一次会被拒绝（命令行退出码 4）。
   - `_check_table_data_integrity`：取代码数量失败（代码表没有 `list_status` 列）时按设计回退 5000，不再让整张表的报告消失。
   - HTML 报告两处「存储位置」改用 `_check_database` 解析出的真实库路径（原来写死 `data/db/tushare.db`）。
   - 检查点 / 因子缓存扫描途中文件被删：跳过该文件，不再让体检崩。
   - HTML 报告里市场名 / 频率 / 年份 / 路径 / 表名 / 检查点字段 / 异常消息共 57 处插值统一转义（`_e()`）。
     **行为变化**：这些文本含 `<` `>` `&` `"` 时在 HTML 源码里是转义形式，页面上显示不变。
   - 删除三个没有调用点的推断方法（`_infer_market_from_path` / `_infer_freq_from_path` / `_update_market_file_stats`）。
2. `tests/test_finhack_check_backends.py`：MySQL 夹具每个进程一个库名（原来固定库名，两个 pytest 进程并发互相 `DROP DATABASE`）。

**没改的:** `CACHE_DIR` / `FACTORS_CACHE_DIR` 的 5 处 `in dir()`（待裁决；默认布局下回退值与模板值是同一路径）；
`POST /check_report/refresh` 的 409 幂等保护与 `os.chdir` 副作用（server 范围）。

**回滚:** `cp versions/fulltest-m3-20261220/*.r1 回原位 + 删除 tests/test_fulltest_m3_r2_20261220.py`。

## fulltest-m3 — 2026-12-20（快照于 `versions/fulltest-m3-20261220/`）

全面测试班（M3 数据质量与体检）在 `finhack check` 里查出并修掉 10 条确定性缺陷；对赌测试先红后绿
（`tests/test_fulltest_m3_20261220.py` 19 例 + `tests/test_fulltest_m3_db_guard.py` 1 例；首批 17 例修前 11 红 / 6 绿，
另 3 例是变异抽查的补测；全绿）。全量 pytest：修前 1739 passed / 1 failed / 37 skipped / 1 xfailed → 修后 1757 passed / 同 1 红 / 37 skipped / 1 xfailed
（那个红例 `test_backtest_without_kline_exits_4` 是基线自带，不属本批范围）。

**改了什么:**
1. `finhack/check/default/default_check.py`
   - 七处 `os.popen(f'find "{目录}" …')` / `du` 改成纯 `os.walk`（`_scan_dir`）：市场名、年份名不再进 shell。
     **判定规则**：目录名含反引号 / `$()` 时不得被执行；文件数与原 `find` 一致，大小口径与原 `du` 一致
     （目录大小量全部文件、按代码 CSV 只量 `.csv`、1024 进制 MB；`du` 量的是磁盘占用，小文件很多时数值会略有出入）。
   - `--target` 写错或没有有效目标 → `UserFacingError`（命令行打印消息、退出码 4）。**判定规则**：未知目标不得被
     静默忽略，上一份 `check_report.*` 不得因此被覆盖。空串 / 空白 / `all` 仍是全部，大小写与首尾空白容错保留。
   - 没有采集库配置的项目：连续性检查不再因 `DB.table_exists` 抛 `ValueError` 中断，整次体检跑完出报告。
   - 三份报告改为「内存生成 → 同目录临时文件 → `os.replace`」。**判定规则**：写入途中失败时旧报告必须原样保留。
     **行为变化**：以前 JSON 先写、Markdown / HTML 后写，后两者失败时 JSON 已经更新；现在三者同成同败。
   - `KLINE_DIR` / `KLINE_CACHE_DIR` 的「有没有定义」改用 `globals()` 判断（方法内的 `dir()` 看的是局部作用域，恒为 False）。
     **行为变化**：自定义了这两个目录的项目从此按配置扫；默认布局（`KLINE_DIR=DATA_DIR+"/market/kline/"`）不变。
     `DB_PATH` / `CACHE_DIR` / `FACTORS_CACHE_DIR` 的同类写法（9 处）没有一起改，见测试班报告 B16。
   - 非 `1d` / `1m` 的频率目录按目录名建统计桶（`_freq_bucket`），不再因 `KeyError` 被吞而漏统计；
     报告 JSON 的 `market_stats[*].files.*` 会多出 `5m` 这类键，`1d` / `1m` 的结构不变。
   - 年 / 月 / 日目录名只认 ASCII 数字（`_is_ascii_digits`）：`²` 不再让体检崩溃，全角数字不再污染日期范围与覆盖率。
   - 按代码 CSV 的「新鲜度」基准取 `min(现在, 该年 12-31)`，不再出现负数。
2. `tests/conftest.py`：数据库硬闸——测试进程只许连临时目录 / 本测试树之下的 SQLite、DuckDB，只许连本机 MySQL；
   同时封 `sqlite3.connect` 与 `sqlite3.dbapi2.connect`（Python 3.13 起后者才是 SQLAlchemy 用的）。`FT_DB_GUARD=0` 可关，仅用于对照复跑。

**没改的（登记在测试班报告）:** 非 A 股市场套 A 股交易日历、财务表 3 天滞后阈值、HTML 报告不转义、
三个无调用点的推断方法、另外 9 处 `in dir()`、基线自带红例 `test_backtest_without_kline_exits_4`。

**回滚:** `cp versions/fulltest-m3-20261220/*.before 回原位 + 删除 NEW_FILES.txt 列出的文件`。
## fulltest-m4-formula-entry — 2026-12-20（全面测试班产出；只在分支 `test/20261220-fulltest-m4-coder`，**未上线**，无 versions 快照）

对象：因子公式入口 `alphaEngine.calc()`（`/factor/trial`、`/factor/create`、公式清单批量链都经它）。四项修复 + 一项补回：
- `_preflight_formula` 拒绝一切属性访问：原 eval 的「空内建」沙箱可经 `df.__init__.__globals__['__builtins__']` 取回真内建 → 任意代码执行（公式入口未鉴权、server 默认绑 0.0.0.0）；含 lambda 的公式同样要查。
- `calc()` 的跳过名单改整词匹配：原 `$capex` / `$market_cap` / `$capacity` 被当成 cap 静默算成空 Series，而批量链没有这份名单、能算出来。
- `calc()` 对坏语法（含 ? 的三元）/ 非字符串入参 / 非数值结果统一抛 `FormulaEvalError`：原 1000 例随机畸形公式 112 例冒裸 SyntaxError / TypeError / RecursionError。
- `delay()` / `shift()` 用守卫解析出的整数期：`delay(x, 3.0)` 原本报 pandas 的错，`delta(x, 3.0)` 能算。
- 补回 2026-12-12 leak-guard-fix 的防泄漏对赌测试（当时只进了 versions/ 快照、没进 tests/；变异抽查：静态层 / delta 守卫 / 跳过名单三处变异既有测试各有 2–3 例失败，属性访问检查关闭则只有新增测试能抓到）。
判定规则：`python -m pytest -q tests/test_m4_fulltest_20261220.py` 须 76 passed；全量 pytest 不得少于修前的 1739 passed。
回滚：`git revert 2ebe419 c1b96f1`。未修待裁决：单条公式 `9**9**9` 让 worker 持续占 CPU（>20s，纯计算型 DoS）。
## fulltest-m6 — 2026-12-20（快照于 `versions/fulltest-m6-20261220/`）

全面测试（finhack-m6 班，由代码负责会话自测；测试分支 `test/20261220-fulltest-m6-coder`，未合并）找到并修复三条确定性缺陷。
对赌 `tests/test_fulltest_m6_coder_20261220.py` 29 例：未修 16 failed / 13 passed → 修后连同相关 12 个测试文件 148 passed。

- **parquet 下推的代码集合归一**（`finhack/library/parquet_filter.py`、`finhack/library/data.py`）：`build_kline_filter` 收到 ndarray / Index / Series 形式的代码集合时抛普通 `ValueError`，调用点只接 `KlinePushdownError`，于是被当成「年份文件读不出来」（默认策略报误导性错误，宽松策略静默返回空）；裸字符串被拆成一组单字符。属 12-20 下推（backtest-slow-paths）引入的回归。**判定规则**：同一份年份文件，codes 用 list / tuple / ndarray / Index / Series / 生成器读出的帧必须逐位相同。
- **撮合行情价必须是有限正数**（`finhack/trader/backtest/engine/trade_center.py::try_match_orders_sync`）：原来只查 `<= 0`，NaN / inf 能通过并以该价格成交，账户现金被写成 NaN；None 直接 TypeError。**判定规则**：`close` 为 NaN / inf / None / ≤ 0 时订单继续挂着、不产生成交、账户不变。
- **复权整表版保持价格列 dtype**（`finhack/library/data.py::_apply_adjustment_fast`）：float32 输入被提升成 float64，与逐标的版不等价。**判定规则**：≥30 只走整表版、<30 只走逐标的版，两版的帧必须逐位相同、dtype 相同。

只登记未修：因子表同码同日重复时两版复权结果不同（规格未定）；预加载配置的浮点写法 / 命令行空值覆盖 / 无上限；pyarrow 23.0.1 把 ms / us 带时区 time 列读回 naive（生产文件是 ns，不受影响）。

**第二轮（复核 + 收尾，同日）**——新增 2 处修复，对赌 `tests/test_fulltest_m6_r2_20261220.py` 28 例：未修时 15 failed / 11 passed（当时 26 例，另 2 例拒绝用例后补）→ 修后两轮测试文件 57 passed。

- **A股涨跌停价取整改为四舍五入**（`finhack/trader/backtest/markets/cn_stock/cn_stock_calculator.py`，**行为变更**）：原实现「涨停向下取整、跌停向上取整」并注释为交易所口径，与沪深交易规则（计算结果按四舍五入取至最小变动单位）和真实行情都不符——2024 年主板 14,999 个涨停样本里取整有影响的 7,317 个，实际价 = 四舍五入 7,262 个（99.2%）、= floor 仅 32 个；跌停 2,609 个里四舍五入 2,528 个（96.9%）、ceil 仅 31 个。按原实现约一半交易日涨停价低一分、跌停价高一分，涨跌停校验会拒掉真实可成交的委托（000002.SZ 2024-05-17 前收 8.18，涨停 9.00 被算成 8.99）。乘法改在 Decimal 里做（先走 float 再取整会把恰好的 .xx5 带偏）。本仓 ETF / 美股 / 加密规则表的 `rounding_method` 默认本来就是 round。**判定规则**：涨跌停价 = 前收盘价 × (1 ± 涨跌幅)，按四舍五入取至 0.01；前收盘价为 NaN 按「无前收盘」处理。**影响面**：涨跌停校验与封板判定——回测里贴近涨跌停的委托结果会变，合并前需由维护者确认是否接受基线变化。
- **`get_factors` / `get_adj_factors` 的代码集合归一**（`finhack/library/data.py`，上一班第 1 条的同类入口）：这两个公开入口对 codes 直接做真值判断，ndarray / Index / Series 形态抛「真值歧义」。**判定规则**：容器形态与 list 形态结果相同。
- **复核更正**：上一班的 float32 对赌测试是空的——因子夹具对整表版传来的 `codes=None` 抛错，整表版内部回退成逐标的版，带不带修复都通过。第二轮变异抽查（去掉 `astype`）暴露后已修夹具并加「整表版不得回退」断言，该变异现在会被抓到。缺陷本身成立（直接探针：无 `astype` 时整表版出 float64、与逐标的版不相等）。
- **收尾**：生产 `cn_stock_adj.csv` 1924 万行同码同日重复 = 0（上一班登记的重复因子项现网不触发）；仓内写入端不产出 ms / us 时区列（pyarrow 读回 naive 一项从仓内不可达）；夏令时缺口 / 歧义边界的拒绝路径已补确定性用例（含回拨日的两个 01:30）；公司行为处理器的 NaN 缺口从内置事件源不可达（上游按 `> 0` 过滤），登记不改。

## fulltest-gw-r2 — 2026-12-20（第二轮·复核 + 收尾；快照于 `versions/fulltest-gw-r2-20261220/`）

全面测试第二轮（M9 实盘网关）：复核上一班 9 类修复（分支尖端 93 passed 复现、同类入口补漏）+ 收尾上轮登记未修的
R7（http 读路径畸形响应）+ 新发现 6 类确定性缺陷；变异抽查补到 6 处（M4/M5/M6 既有测试 SURVIVED，已补杀手测试）。
**仍在测试分支 test/20261220-unitrader-gateway-gw，未合并。**

**改了什么:** `unitrader/channels.py` / `unitrader/host.py` / `vendor_common/base.py`（executor 本轮未改）
1. host 策略 API 在非 paper 通道上崩溃：`get_quotes` 直取 `channel.positions`、`get_trades` 直取 `channel.fills`——http 通道没有这两个属性，实盘下策略每次取价 AttributeError（被回调兜住 → 0 委托、退出码 0）。改为 getattr 容错 / 从服务端拉成交。
2. paper `connect` 配置校验（校验全过才落状态）：match_mode / slip_type 拼错此前静默接受（落零摩擦 legacy、滑点为 0）；vol_ratio ≤0/非有限、cash=NaN/负/非数值、负滑点一律 ValueError；cash=0 按字面生效（此前被当缺省沿用 100 万）。
3. symbol 类型守卫：paper 非字符串/空 symbol 不下单；http 发单前 ValueError（此前走到 .split 才 AttributeError，或把垃圾发给服务端）。
4. http：2xx 一律视为已受理（此前只认 200，201/204 被当失败 → 残量 → 下一轮重复下单）。
5. http 读路径加固（上轮 R7）：非法 JSON / 缺键 / 非对象行 → `ChannelProtocolError`（不再逃逸 AttributeError/TypeError）；查单与超时对账在「订单列表含畸形行且目标不在可解析行里」时报协议错误而不是 NOT_FOUND/None（执行器据此「安全重发」= 双单）；持仓行畸形显式报错不静默丢行；`refresh_orders` 不再把缺 order_id 的行回填到本地单；base_url 须为非空字符串。
6. host 回放泵：object 列里的 None/字符串/NaN/非正价 bar 不再炸整轮回放，跳过并计数（`_bad_frames`）。
7. `vendor_common.compute_summary` 年化：短跨度 × 大比值 OverflowError、期末为负 TypeError → 年化给 None（此前 host.build_result 在回放全部跑完后崩溃、结果不落盘）。

**为什么做:** 全面测试第二轮任务书与报告（`~/.helmopc-data/workspace/20261218_0247-5a3a/artifacts/fulltest/20261220-2003-finhack-m9-r2/report.md`）。
**冒烟:** 第二轮对赌测试 `tests/test_fulltest_gw_r2_20261220.py` 未修 68 红 → 修后全绿（logs/10_red.log、11_green.log）；既有 + 上一班测试零回归；修后全量见 logs/30_full_final.log。
**KEEP 判定（观察窗 ≥5 天）:** 实盘日志无 has no attribute positions/fills；paper 启动配置错即报错、无静默 legacy；ChannelProtocolError 条目均有对账记录；短周期模拟盘结果正常落盘。
**ROLLBACK:** `cp versions/fulltest-gw-r2-20261220/*.before` 回原位（channels.py / host.py → unitrader/，vendor_common_base.py → vendor_common/base.py）。



## fulltest-gw — 2026-12-20（快照于 `versions/fulltest-gw-20261220/`）

全面测试班 gw（M9 实盘网关：`finhack/trader/unitrader`）坐实的 9 类确定性缺陷修复 + 50 例对赌测试（含 2 条变异杀手测试）
（`tests/test_fulltest_gw_20261220.py`：未修 43 红 → 修后全绿）。**落在测试分支 test/20261220-unitrader-gateway-gw，未合并。**

**改了什么:** `channels.py` / `executor.py`
1. paper/http 通道入参守卫：委托量、委托价须为有限正数（NaN/inf/非数值此前以 FILLED 入账把账本变 NaN，或 NaN 被写进请求体）。
2. paper 行情帧守卫：`on_bar` / `on_bar_price` 对 NaN/inf/非正/非数值帧整帧丢弃（宿主回放泵无保护，此前 TypeError/ValueError 直接炸泵或以 NaN 价撮合）。
3. paper 量比上限 ≤0/非有限 = 本 bar 无流动性，挂单继续等（此前零量成交进 _fill_one：扣 5 元最低佣金后除以零崩溃；负量比反向成交凭空生仓）。
4. http：2xx 但回执不可解析 / 缺 order_id → OrderTimeoutError（状态未知，走幂等键查单对账；此前通用异常 / None 被执行器当「已结」→ 残量 → 下一轮重复下单）。
5. http：查单 / 对账 limit 200 → 服务端上限 1000（`orders_limit`，可配、钳到 1..1000）。
6. executor：目标 / 持仓量非有限数跳过并留痕（此前 int() 处整轮崩溃，对账报告连残量丢失）；限价参考价非有限正数退市价单。
7. executor：回报字段非数值 / 非 dict → TIMEOUT_SUSPECT（人工接管），不再崩溃。
8. executor：CANCELLING（撤单中）、PENDING 归在场单撤单锁量；词表外状态不再当归档终态。
9. executor：风控镜像畸形时预校验降级跳过（服务端兜底），不再炸整轮。

**为什么做:** 全面测试任务书与报告（`~/.helmopc-data/workspace/20261218_0247-5a3a/artifacts/fulltest/20261220-1634-finhack-m9/report.md`）；
依据 OrderTimeoutError 契约（状态未知必须查单对账）与 unitrader 服务端 OrderStatus 枚举（CANCELLING=撤单中仍在场）。
**冒烟:** 对赌测试未修红 / 修后绿（logs/40_red.log、41_green.log）；既有网关测试 149 passed（logs/42_green_existing.log）；修后全量见 logs/51_full_after_fix.log。
**KEEP 判定（观察窗 ≥5 天）:** paper 回放日志无 TypeError/ValueError 炸泵；执行器报告无 int()/float() 崩溃；TIMEOUT_SUSPECT 条目均有人工接管记录。
**ROLLBACK:** `cp versions/fulltest-gw-20261220/*.before` 回原位（逐文件对照路径名）。


## backtest-slow-paths — 2026-12-20（快照于 `versions/backtest-slow-paths-20261220/`）

用户批准按 `artifacts/backtest-performance-optimization-plan.md`（tasks/08-11月04日-18-42）的 A→C→B 落地；
落地时 F11（`c763c3c`）已把预加载的代码下推做掉，本批只补剩下的一半（时间范围）。

**改了什么:**
1. `DataInterface.get_klines` 的复权按标的数分派（`_apply_adjustment_auto`）：≥30 只走整表版 `_apply_adjustment_fast`，
   少于 30 只仍走逐标的版（阈值与 `factor/default/baseFields.py` 一致）。
2. 修 `_apply_adjustment_fast`：基准因子改在「还原行序之后」取（原来按时间排序后的行序取 anchor、按原行序取
   当日因子，输入没按时间排序时两者错位）。
3. 新增 `finhack/library/parquet_filter.py`：`build_kline_filter` / `time_scalar` / `KlinePushdownError`——把
   「时间窗口 + 代码集合」做成 `pq.read_table(filters=…)`，时间标量按文件 time 列的时区 localize。
4. `DataInterface._try_load_parquet_cache`（1m parquet 主路径 + 全空查询的兜底）带下推；带过滤的读取失败
   退回整年读，整年读失败仍走 `kline_corrupt_policy`。
5. `DataCenter`：新增 `_read_year_parquet`（取代 F11 的 `_preload_code_filter`），`_load_year_months` 与旧接口
   `preload_monthly_data` 都下推「月份范围 + code in universe」（期货只下推时间范围）。
6. 1m 预加载配置开关接通：`collect_preload_settings`（trader：命令行 > 配置文件，写进 `context['settings']`）、
   `resolve_preload_options`（dict / 对象两种语境）、`ensure_monthly_data_loaded(extra_months=None)`
   （显式 > 配置 > 默认 1）、引擎两处调用解析一次并把月数传下去、日志改说实际加载的月数。

**为什么:** 三条慢路径让「默认策略开前复权的 1m 回测」与「全空 1m 查询」慢到不可用——
- 前复权：逐标的版每只标的全表比较一次因子子表再 `update` 回写，O(标的数²)；500 只 × 90 天 47~49 秒（未复权 0.2 秒），
  策略每天一次 = 每个交易日白等一分钟（整表版 12-12 就有了，但只有因子基础字段在用）。
- parquet 兜底：整年 3.1 亿行全部物化后才在 pandas 侧过滤；20 个无行情代码的一次空查询 18~114 秒、峰值 38~41 GB，
  最后返回 0 行（窗口落在周末/节假日同样触发）。
- 1m 预加载：F11 只下推代码，500 只票仍要物化「这些票的整年数据」（≈2,800 万行）再按月过滤，单个年文件 17~117 秒。
- 配置开关：引擎与 DataCenter 都写 `hasattr(context, 'data_config')`，而命令行路径的 context 是 dict——
  配了 `preload_data: false` 照样预加载；日志写「额外预加载前 3 个月」，实际 1 个月。

**行为变化:**
- 价格数值不变：三条路径的返回值与修前逐位一致（见验证）。回测的成交 / 净值 / 绩效逐位一致。
- `preload_data` / `preload_extra_months` 现在在命令行回测里生效：`finhack trader run … preload_data=false` 或
  `preload_extra_months=0`（裸参数，也可写在 args.conf 的 `[trader-backtest]` / trader.conf）。默认（开启、
  当前月 + 前 1 个月）= 此前实际行为。
- 引擎日志「额外预加载前 3 个月」→「当前月 + 前 1 个月」（说的是实际月数）；预加载日志
  「代码过滤下推: …」→「过滤下推: 起~止 universe N 只 → M 行」。
- 读 parquet 时带过滤的读取失败 → 退回整年读并打 WARNING（不算「文件读不出来」）；整年读失败按
  `corrupt_policy`（默认 error 抛 UserFacingError，与修前相同）。过滤条件造不出来（时区认不出、边界落在夏令时缺口）同样退回整读。
- 多标的（≥30）的前/后复权 `get_klines` 改走整表版；整表版对带时区等对不上的输入仍自动退回逐标的版。

**验证（本机，load 10~19，绝对值偏高、只看同负载下的相对值）:**
- 真实整年文件（cn_stock 1m 2024.parquet，4.8 GB / 3.1 亿行），修前整读 vs 修后下推 **逐位一致**：
  `_try_load_parquet_cache` 500 码 × 8 日窗口 924,000 行 × 8 列、5 码跨年 18,000 行；预加载 2024-01 月缓存
  2,542,080 行 × 8 列。同负载：500 码窗口 121s → 72s、20 个无行情代码 114s → 0.6s、5 码跨年 225s → 22s、
  预加载单月 136s → 21s；峰值内存 37~41 GB → 6 GB。
- 前复权（真实数据）：500 只 × 90 天 front / back 与逐标的版逐位一致，47~49s → 1.0~1.9s；1m 子集（8 只 / 40 只，
  输入未按时间排序）逐位一致。
- 端到端 4 日 1m 探针（`finhack trader run --vendor=backtest market=cn_stock start_time=2024-01-02 end_time=2024-01-05
  freq=1m strategy=simple_1m_strategy cash=1000000`）：**380s → 37s**，启动 135s → 18s，每天 54~57s → 3.6~4.2s，
  峰值 8.5 GB → 6.7 GB；220 笔成交 / 4 天净值 / 7 项绩效与改前**逐位一致**；`preload_extra_months=0` 同样逐位一致（30s）。
- tests：新增 71 例 + 更新 7 例（`test_parquet_filter` 19、`test_klines_adjust_dispatch` 9、
  `test_parquet_cache_pushdown` 10、`test_preload_time_filter_pushdown` 7、`test_preload_config` 26；
  F11 的 `test_preload_code_filter_pushdown` 7 例按新形状更新）。对赌用例修前红（分派 3 例、兜底下推 3 例、
  时间下推 6 例）；整表版未排序输入 2 例「撤回修复 → 红 → 恢复 → 绿」验证过。
  全量 pytest **1751 passed / 5 skipped**。

**判定规则（回滚触发）:**
- `pytest tests/test_parquet_filter.py tests/test_klines_adjust_dispatch.py tests/test_parquet_cache_pushdown.py
  tests/test_preload_time_filter_pushdown.py tests/test_preload_config.py tests/test_preload_code_filter_pushdown.py`
  （78 例）不是全绿。
- 4 日 1m 探针（命令见上）超过 120 秒；或日志里不再出现 `[预加载] 过滤下推:`；或启动阶段出现
  「过滤下推失败，退回整文件读取」/「过滤条件构造失败」（下推被拒 → 退回整读：结果仍对，性能回到修前）。
- 任一回测里出现「应用复权（整表版）失败…改用逐标的版」且输入不带时区；或怀疑复权价不对——用
  `DataInterface._apply_adjustment`（逐标的版，原算法仍在）对同一条查询对照。

**登记（未带入，另行立项）:**
- `preload_data=false` 的按需加载模式此前在命令行里从未真正跑过；首次实跑第 3 天起 8 笔卖单因
  「不在市场数据中（可用标的只剩 2 只）」被跳过，结果与预加载模式不同（177 笔 vs 220 笔）——撮合行情在
  按需加载下只覆盖部分持仓标的，是该模式的既有问题，与本批无关（本批三处改动的返回值均逐位一致）。
- parquet 布局未动：行组横跨全年，时间条件在行组级裁不掉，几百只票的窗口查询仍要解码大半个文件
  （下推后剩 ~4~70 秒，取决于负载）。再往下降要改布局（按月切分 / 按时间排序重写，见 M6-3 基准）。
- `PRELOAD_CONFIG_GUIDE.md` 里的 YAML `data:` 段写法未改（文档比代码旧）；本批接通的是命令行 / args.conf 路径。

---

## m3-12-zero-ohlc — 2026-12-20（用户裁决：丢弃；快照于 `versions/m3-12-zero-ohlc-20261220/`）

**改了什么:**
1. 三处生产清洗从「OHLC 任一为空就丢」扩成「任一为空或 ≤ 0 就丢」：`collector/tushare/save.py::_process_dataframe_batch`
   （导 CSV / timebased）、`demo_project/scripts/build_codebased_parquet.py::drop_incomplete_ohlc`（建 parquet）、
   `kline/default/default_kline.py`（`_create_parquet` 批次过滤与 append 合并过滤）。`convert_timebased_to_codebased.py`
   （tb2cb）本来就按 `> 0` 过滤，没动。
2. 新增 `tests/test_zero_ohlc_rows.py`（4 例）+ `tests/test_kline_cache_dropna.py` 追加 3 例，共 7 例。

**为什么:** 上游对当天没有成交的合约 / 可转债给的不是空值，而是 open=high=low=0、close=昨收、vol=0。这种行能过 dropna，
原样进了三层：`futures_daily` 18,475 行（2026 年 18,434 行，占 cn_future 当年 parquet 的 7.9%）、`cb_daily` 11,732 行。
`get_klines` 读出来开高低就是 0（如 ZC2708.ZCE 2026 年库里 88 天、有成交 0 天）；撮合层对 0 价订单是「价格无效跳过」，
不会以 0 成交，但策略里用开/高/低的逻辑（止损、指标）会读到 0。

**行为变化:**
- 上述三条路径写出的 CSV / parquet / timebased 日文件不再含「任一价格 ≤ 0」的行（含负价格的价差合约，如 SCTASL.INE
  2025-09-03，按规则一并丢）；volume=0 / amount=0 但价格正常的行照留。
- 整年都是这种行的代码不再产生文件。夜链重导时这类代码的旧文件不会被重写、会留在目录里——需要人工移走（见下）。
- `datasource_schema.validate_kline` 与 `baseCollector.write_kline` 的既有校验（close≤0 / OHLC 关系不成立即报错）未改。
- `demo_project/scripts/convert_1m_to_1d.py`（夜链 conv_1d）仍只丢空值：当晚该文件正被别的会话改动，没碰；
  它产出的 1d 由 build_codebased_parquet 的过滤兜住，timebased 1d 源文件不在本次范围。

**验证:** 新测试 7 例先红后绿（改前 7 failed / 5 passed → 改后 12 passed）；全量 pytest `tests/` **1680 passed / 5 skipped**。
**判定规则（回滚触发）:** `pytest tests/test_zero_ohlc_rows.py tests/test_kline_cache_dropna.py -q` 不全绿；或
`python scripts/build_codebased_parquet.py --market cn_future --year 2026` 之后 parquet 里出现任一价格 ≤ 0 的行。

**同批数据操作（纯数据；备份在任务工作区 `work/repair/backup_m3-12_20261220/`，约 590MB）:**
- 影响面（改前扫描）：codebased 1d parquet 30,466 行（cn_cb 27 个年份共 11,732 / cn_future 18,475 / us_stock 259——
  含 GMEX 2025 年全年负价格 248 行）；timebased 1d 日文件 35,667 行（cn_cb 16,737 / cn_future 18,563 / hk_stock 98 /
  us_stock 259 / cn_index 10）；其余市场 0。DB 是上游镜像，未改。
- parquet 重建 34 个 (市场, 年份)：cn_cb 822,583 → 810,851 行、cn_future 629,881 → 611,406、us_stock 9,076,610 → 9,076,351；
  每个文件 = 原行数 − 坏行，且 = DB 好行键集合（tushare 市场）。
- CSV 重生成（cn_cb 2000–2024、cn_future 2024–2025）：1,616,291 → 1,022,182 行。cn_cb 2000–2010 原有 2,769 行坏行；
  cn_cb 2011–2024 原无坏行但每行重复两遍（tb2cb 产物），重生成后键集合不变、去掉重复（2013 / 2020 抽样逐值相同；
  2024 年 19 个键的旧值是错值，换成 DB 值）。整份都是坏行的 3 个文件移入备份（cn_cb/2005 的 125302.SZ、
  cn_future/2025 的 SCTASL.INE 与 SCTAS2510.INE）。
- cn_cb/2025 的 CSV 没动：无坏行，但有 29,455 个重复键和 11 个 DB 里没有的键——用 DB 覆盖会丢键，留待单独决定。
- timebased 1d：7,157 个日文件做外科过滤（只删坏行，其余行逐字节不变，原子替换，保留属主与权限）。
  cn_option 的 326 个期权空壳文件不在裁决内，未动。
- 2026 年份的 CSV / parquet：夜链（12-20 05:09 结束）后由后台脚本补做并回读对账——parquet cn_cb 77,379 → 76,350 行、
  cn_future 249,247 → 213,594 行（含 M3-9 已去的空值行），均 = DB 好行键集合；CSV cn_cb 76,350 行 / 458 个文件、
  cn_future 213,594 行 / 1,881 个文件，均 = DB 好行键集合；库里已没有的代码留下的 87 个旧文件（cn_cb 3 / cn_future 84）移入备份。
  us_stock 2026 parquet 2,821,121 → 2,821,120 行。夜链的 conv_1d 当晚又写出 1 行（us_stock ANGHW 2026-12-18，开=0 低=0），
  已外科删除。复扫：11 个市场日线 parquet 坏行 0、全部 timebased 日文件坏行 0；每日体检告警 0。
- 全量 pytest 合并态复跑（12-20 11:30）：**1751 passed / 5 skipped**。
- 没做的：1m 的 kline cache parquet 里还有 3,036,911 行同类坏行（cn_fund 1,057,291 / cn_stock 766,957 / cn_index 662,939 /
  global_cryptoswap 527,128 / cn_cb 18,960 / cn_future 3,576 / us_stock 60），重建量数十 GB，待裁决。

**ROLLBACK:** `cp versions/m3-12-zero-ohlc-20261220/*.before` 回原位（3 个源文件 + 1 个测试），删 `tests/test_zero_ohlc_rows.py`。
数据回滚：`codebased_hist.tar.gz` 解包覆盖 `data/market/kline/codebased/`；`timebased_1d/`、`stale_csv/` 按相对路径 `mv` 回。

## m3-11-collector-fix — 2026-12-19（用户裁决 14:42Z；快照于 `versions/m3-11-collector-fix-20261219/`）

**改了什么:**
1. `collector fix` 现在能按日期补「按交易日整批抓」的四张表：`tsAStockIndex.index_daily`（astock_index_daily）、
   `tsFund.fund_daily`（fund_daily）、`tsCB.cb_daily`（cb_daily）、`tsFuntures.fut_daily`（futures_daily）各加可选参数
   `target_date`（YYYYMMDD）。传了就只做这一天：取数 → 删库里这一天的旧数据（必须真的删掉）→ 写入 → 回读核对行数；
   不传时增量采集路径一行没改。
2. `tsSHelper` 新增两个静态方法：`fetchTradeDateData`（按 `trade_date=一天` 取一次；限流 / 其它异常最多重试 3 次、
   每次 15 秒；当天额度用完 / 无接口权限不重试；不抛异常）与 `replaceTradeDateData`（上面的单日期写入流程）。
3. `TushareCollector._fix_single_date_data` 改为按类属性 `SINGLE_DATE_METHODS` 判定（daily / daily_basic / index_daily /
   fund_daily / cb_daily / fut_daily 走单日期模式），不再对后四个方法调「不带日期的原方法」。
   `fix()` 里的市场→表→方法映射从函数内局部变量提为类属性 `FIX_DATA_MAPPINGS`（纯位置移动，内容未变），供守护测试逐表核对。
4. 新增 `tests/test_collector_fix_by_date.py`（63 例）。

**为什么:** 生产上 `astock_index_daily` 缺 7 个交易日（03-04~03-11、09-18），`finhack collector fix` 一个都没补上——
`_fix_single_date_data` 原来只认 `daily` / `daily_basic` 支持 `target_date`，其余落到「不带日期调用原方法」的兜底，
而这些方法是从全表最大日期往后抓的。临时库 + 假接口重放（`work/m3_11_fix/u1_replay_before.py`）：缺的一天没补上
（fixed=[] / failed=[缺日]），接口被调 **19,984 次**，库里最新一天的行被删掉且没回来；修后同一场景只调 **1 次**、
就是缺的那一天，其它日期一行没动。

**行为变化:**
- `collector fix` 遇到这四张表缺交易日：只动这一天，不再删最新交易日重抓。（原来：每重试一次就把最新日删掉重抓一遍，
  7 个缺失日 × 3 次 = 21 遍；若重抓失败把表清空，下一轮还会从 2000-01-04 全量重扫。）
- 数据源在指定日期没有数据、无视 `trade_date` 返回了别的日期、这一天旧数据删不掉、写入后行数与数据源不等 → 不写、返回 False。
- 额度用完 / 无接口权限不再被 `@tsMonitor` 当「未知异常」重试 10 次（原路径会）；限流与其它异常的重试有上限。
- `target_date=None`（默认）与 `collector run` 的增量采集路径：未改。

**验证:** 新测试 63 例先红后绿——改任何代码前 31 failed / 32 passed；只提升映射后仍是 4 个新方法真红
（`fixed_days == []`、最新日行数丢失）、`daily` / `daily_basic` 绿；改完全绿。相关的 4 个既有测试文件 75 passed。
全量 pytest `tests/` **1635 passed / 5 skipped**（带 `-x` 的一次在 `test_oob_hardcoded_paths` 一条用例上停下：单跑 8 passed、
不带 `-x` 的全量跑通过，顺序相关的偶发，与本批无关）。修后重放 `u1_replay_after.py`：fixed=[缺日]、接口 1 次。

**判定规则（回滚触发）:**
- `pytest tests/test_collector_fix_by_date.py -q` 不是全绿；或 `test_every_table_in_fix_is_repaired_by_date` 红（往 `fix()` 加了按日抓的表却没加单日期支持）。
- 生产上 `collector fix` 的日志里再出现「不支持按日期修复，改为调用不带日期的原方法」且方法是上面四个之一。
- 单日期修复的接口调用次数 > 修复的日期数（一个日期一次，除非发生了重试）。

**同批数据操作（纯数据，无代码改动；备份在任务工作区 `work/repair/backup_m3-11_20261219/`）:**
- timebased 空壳 4,638 个（cn_index 372 / cn_cb 345 / cn_fund 3,921；均为 1 行列错位、2026-03 批量写入）移到备份
  `timebased_shells/`（保持相对路径，sha256 逐一核对），同目录 merged 未动；245 个日目录因此不再有 csv。
- `codebased/cn_cb/1d/2010` 从 DB 重生成：20 个文件 2,819 行 == DB 完整键（原 5,126 行 = 2,563 键 ×2、少 256 键），
  取值最大差 0，与 parquet 键集合相等。
- `codebased/cn_future/1d/2026` 的 16 个 `.SHFE/.CFFEX` 外来命名陈旧文件（40 行列错位、07-18 写入；DB 里没有这些代码，
  同合约的 `.CFX/.SHF` 文件本就每晚从 DB 导出）移到备份；余下 1,965 个文件 232,028 行 == DB 完整键。
- 2026-09-12（周六）：`index_daily(trade_date=20260912)` 返回空，库里仍是 0 行（全表 2,769,616 未变）。
- 每日体检：告警 3 → **0**，无新增；读取冒烟 12/12（并存的日读 merged 行数相等，原只有空壳的日读到 0 行不报错）。

**ROLLBACK:** `cp versions/m3-11-collector-fix-20261219/*.before` 回对应原位（6 个文件，文件名里的 `_` 对应 `/`）
+ 删 `tests/test_collector_fix_by_date.py`。数据回滚：空壳与 16 个期货文件从备份目录按相对路径 `mv` 回
`data/market/kline/` 对应位置；cn_cb/2010 用备份目录里的 `codebased_before.tar.gz` 解包覆盖。

## legacy-template-hosts — 2026-12-19（快照于 `versions/legacy-template-hosts-20261219/`；用户裁决，推翻 v20 B173）

**改了什么:**
1. 项目模板 `finhack/widgets/templates/empty_project/trader/{qmt,sim,miniqmt}/`（40 个文件）移到快照目录（`MANIFEST.md5` 40 行）；
   模板 `trader/` 只剩 `__init__.py`（项目级覆盖 / 自定义 vendor 的占位）。模板 `data/config/args.conf` 去掉只给 qmt 旧宿主用的 `[trader-qmt]` 段。
2. 说明同步：模板 `strategy/README.md`（旧宿主一节改成历史说明）、`README.md`（两处）、`docs/回测与策略.md`、`docs/架构与扩展.md`。
3. 测试：`test_v20_strategy_dirs` / `test_v24_code_gaps` 里「旧宿主目录必须存在」改为「必须不存在」；
   `test_r14_backtest_fixes::test_qmt_context_default_matches_market_config` 下线（守护的模板 `miniqmt/context.py` 已不存在，
   基准默认值规则仍由同文件 `test_cli_default_benchmark_comes_from_market_config` 守护）；新增 `tests/test_legacy_hosts_closeout.py`（4 例）。
4. **BaseLoader 宿主加载失败退出码**：`finhack/core/loader/base_loader.py` 两处裸 `exit()`（退出码 0）→ `sys.exit(1)`
   + 一行【finhack】说明（「模块里没有类 X」「类 X 实例化 / 调用出错」两条路径）。

**为什么做 / 推翻 B173 的依据:** B173（v20，12-16）决定保留模板里的旧宿主，理由是「框架里没有，删了这些 --vendor 就没了」。
12-19 用模板真实新建项目实测：`finhack trader run --vendor=qmt|miniqmt` 宿主模块**能加载**（它们早已迁到现行
`finhack.core.loader.class_loader` 与 `finhack.library.db.DB`，不是 demo_project 里那套 mydb 断链代码），但类只有
`run(self, args=None)`、没有 `__init__(args)`，与 BaseLoader 契约不符 → `TypeError: QmtTrader() takes no arguments`，
而且进程**退出码 0**；`--vendor=sim` 因宿主文件名 `qmt_trader.py` 不合约定从来不可达。即：现有文件跑不起来，还以 rc=0
伪装成功——留在模板里只会让每个新项目带上它；代码在 git 与快照里都可找回。rc=0 是加载器自身的缺陷，一并修掉：
任何宿主加载失败都不该再被调度当成成功。
**行为变化:** 新建项目里 `--vendor=qmt|miniqmt|sim` → 「没有供给侧」提示、退出码 2（原来 qmt/miniqmt 是 TypeError + rc=0，
sim 本就 rc=2）；任何 vendor 的宿主类名不对 / 实例化失败 → 退出码 1（原 0）。已有项目不受影响（自己目录里的副本照旧
「项目优先」；demo_project 那套已另行归档，见「ml-trainer-review-fix 续二」）。
**验证:** 全量 pytest `tests/` **1572 passed / 5 skipped / 0 failed**（基线 1535 passed / 2 failed：2 个既有 failed 已由
71a1da9 修掉；本次净 +4 例）；docs 改动后复跑读文档 / 模板的 14 个测试文件 274 passed；新建项目实测 `--vendor=qmt` → rc=2
「没有供给侧 'qmt'」；自定义坏宿主（无 `__init__(args)` / 类名不对）→ rc=1 + 说明行（修前 rc=0）。
**ROLLBACK:** 见 `versions/legacy-template-hosts-20261219/README.md`（3 个目录 mv 回模板 + 9 个 `.before` cp 回原位 + 删新增测试；
只回滚退出码修复则只 cp base_loader 一行）。

## m3-10-data-fix — 2026-12-19（纯数据操作，无代码改动；用户裁决 12:20Z；备份在任务工作区，非本仓）

M3 数据质量第 10 批：补 DB `astock_index_daily` 的洞，并把 timebased 2025-09-17 之后的日子与下游两层对齐。

**做了什么:**
1. **补库**：2026-03-04、03-05、03-06、03-09、03-10、03-11 与 09-18 各写入 10,000 行——对指定日期走 collector 自己的
   写入路径（同一个 `index_daily(trade_date=日)` 调用、同一个 `drop_duplicates`、「先删该日旧数据且删除必须真的执行」
   再 `DB.safe_to_sql`）。全表 2,699,640 → 2,769,616 行（+69,976），逐日行数只有这 7 个日期变化；OHLC 完整行每天 2,063
   （03-10 为 2,061，09-18 为 2,121）。
2. **timebased 重导**：2025-09-17 ~ 12-30 的 69 个交易日 + 上面 7 天，用 `_process_dataframe_batch`（含 dropna）与
   `_save_csv`（原子写）按日期区间重写 merged。2025-09-16 及以前 444 个文件与备份逐字节相同（另一来源的 merged 没动）。
   国庆周 4 天（10-02/03/06/08）库里各只有 1 行，没写——1 行的 merged 会被体检当成空壳。
3. **下游重建**：`cn_index/1d/2026.parquet` 383,374 → **397,847** 行（== DB 完整行，键集合相等，OHLC 空值 0）；
   codebased 2026 的 2,334 个 CSV 重写，共 397,853 行（= 397,847 + 4 个 SHFE 外来文件的 6 行）。

**为什么没有直接跑 `finhack collector fix`:** 读过实现——`_fix_single_date_data` 对 `index_daily` 这类「按交易日整批抓」的
方法走的是不带日期的兜底调用 `method(pro, db)`，而 `tsAStockIndex.index_daily` 只从全表最大日期往后抓：补不到 3 月的洞，
反而每重试一次就把最新交易日（12-18）删掉重抓一遍。**待修**（未做）：给这类方法加 `target_date` 支持。

**数据变化（须知）:**
- 03-06 / 03-09 / 03-10 从各 8 行变为 2,063 / 2,063 / 2,061 行完整数据。
- 03-04 有 1 行、03-11 有 82 行在旧 merged 里有完整 OHLC，但上游现在不再给完整值（库里这 83 个键没有完整行）→ 重导后
  不在 timebased 里了，只留在备份；重叠的 2,172 行取值与上游完全一致。

**判定规则:**
- `work/m3_10_dbfill/t8_verify_layers.py`：DB 逐日行数仅目标日期变化；parquet == DB 完整行（行数 + 键集合）；timebased
  76 天 merged 行数 + 代码集合 + 取值 == DB；codebased CSV == DB 完整行 + 6 行外来。
- 读取冒烟：timebased 03-04~03-11 读到 12,376 行；codebased 两只指数 03-02~03-12 读到 9 个交易日；parquet 300 码 OHLC NaN 0。
- 每日体检：告警仍为 3 条（均为 2024–2025 存量空壳族），无新增。

**备份 / 回滚**（任务工作区 `20261022_0204-9ad2/tasks/06-11月04日-18-41/work/`）:
- 补库前目标日期的 24 行：`m3_10_dbfill/rows_target_dates_before.csv`（回滚 = 删这 7 天的行，03-06/03-09/03-10 再写回各 8 行）。
- 2025 目录：`repair/backup_m3-9_20261219/timebased_cn_index_1d_2025/`（541 个文件，`MANIFEST_timebased_2025.sha256`）；
  补库前的 parquet：`repair/backup_m3-9_20261219/parquet_post_m3-9_cn_index_1d_2026.parquet`。

**过程教训:** 给写库操作套短 `timeout` 会被杀在半途（03-09 一度只剩 9,630 行，靠「先删后写」重跑自愈）；
`build_codebased_parquet` 的 `LIKE '2026%'` 走不了索引，磁盘繁忙（load 24+）时全表扫描要十几分钟。

---

## m3-9-fix — 2026-12-19（快照于 `versions/m3-9-fix-20261219/`；另含 demo_project 脚本 1 个与生产数据回补，均非本仓）

M3 数据质量第 9 批：把「同一个市场 CSV 层干净、parquet 层大面积 NaN」的两条写入路径与 `collector save` 的口径对齐，
并修掉 timebased 日文件的优先名 bug。

**改了什么:**
1. **`finhack/kline/default/default_kline.py`（`finhack kline cache`）**：`_create_parquet` 写入前
   `dropna(subset=open/high/low/close)`（与 `collector/tushare/save.py::_process_dataframe_batch` 同一组列）；
   重命名前校验的 code 集合改按 dropna 之后实际写入的数据取（原按 CSV 文件名——整份都是空壳的 code 会让校验基准失真）；
   整批都是不完整行时跳过该批，全年没有一行可写则不产出文件；`_process_year` 现在看 `_create_parquet` 的返回值，
   没产出文件就如实报「未处理」（原来照样走验证并 return True）。append 模式合并时对同一组列 `drop_null`
   （顺带清掉旧缓存遗留的不完整行）；新文件全是不完整行时不追加、原文件不动。
2. **`finhack/library/data.py::_load_month_timebased`**：`{market}_kline_merged.csv` 存在且非空时优先，否则才用
   `{market}_kline_{freq}.csv`（原顺序相反；与 `data_center._resolve_tb_day_file`、`library/kline.py`、
   `convert_1m_to_1d` 的既有约定一致）。
3. **`demo_project/scripts/build_codebased_parquet.py`**（夜链 `build_parquet` 步；用户授权改 demo_project 脚本）：
   `from_db` / `from_timebased` 末尾加同一口径的 `drop_incomplete_ohlc`，并打印丢弃行数。
4. **新测试**：`tests/test_kline_cache_dropna.py` 5 例、`tests/test_timebased_merged_precedence.py` 5 例。

**行为变化（须知）:**
- parquet 不再是 DB / CSV 的逐行镜像：OHLC 不完整的行（tushare 只给 close 的指数、无成交的期货合约）不再进 parquet。
  依赖「parquet 里有这些 code 的行」的调用方会拿不到——它们原本只有 close。
- `kline cache` 遇到整年都是不完整行时不再生成 parquet（原来生成一个全是 NaN 的文件）。
- timebased 读取：同一天目录里空壳与 merged 并存时，现在读到的是 merged。

**为什么（实测数字）:**
- cn_index/1d/2026.parquet 与 DB `astock_index_daily` 2026 逐代码对账全等（行数、NULL 数 11,368/11,368；OHL 全空键
  1,283,360 两侧差集 0）→ NULL 来自采集而非导出；tushare `index_daily(trade_date=20261218)` 原始返回 9,458 行、
  7,229 行 OHL 为空，与 DB 当日逐值一致。分界日 2026-03-12（collector 改为按交易日整批抓，此前每天只有 234 个代码、零 NULL）。
- CSV 层干净是因为 `collector save` dropna：205 个有 merged.csv 的交易日，行数与代码集合 205/205 全等于「DB 完整行」。
- 影响面（改前实测）：2026 年只有 cn_index（1,283,477 行）与 cn_future（17,219 行）会变；cn_stock / cn_cb / cn_fund /
  global_fx 与 crypto / us_stock 的 timebased 源都是 0。存量 1m parquet 里只有 cn_fund/1m/2015（12,240 行）与
  cn_cb/1m/2025（1 行）含空值，重建时才会受影响。

**判定规则:**
- `pytest tests/test_kline_cache_dropna.py tests/test_timebased_merged_precedence.py`——两组各自先红后绿（改前 4 红 / 2 红）。
- 全量 `pytest tests`：**1557 passed / 5 skipped**。
- 重建后回读（不信「跑完」）：cn_index 2026 1,666,851→**383,374** 行、OHLC 空值 3,852,247→**0**；cn_future 2026
  249,247→**232,028**；cn_cb 2008–2010 各 −27 / −12 / −77；全部 == DB 完整行；行数未变的 18 个文件与改前备份逐值相等。
- timebased 回补：2025-12-31 ~ 2026-12-18 的 244 个 DB 完整交易日，merged 行数 + 代码集合 **244/244**；2026 树空壳 0；
  每日体检告警 5→3（两条 `parquet_nan` 消失）。

**遗留 / 待裁决（均未动）:**
- DB `astock_index_daily` 自身有洞：2026-03-04、03-05、03-11 整天 0 行，03-06 / 03-09 / 03-10 各仅 8 行，2026-09-18（周五）
  整天 0 行。这 5 天的 timebased merged 是从原件恢复的，codebased CSV 与 parquet 里没有；需 `collector fix` 重采。
- timebased cn_index 2024–2025 存量：2025-10-02 ~ 12-30 共 61 个交易日只有空壳、无 merged；2025-09-17 ~ 10-10 有 12 天的
  merged 只有 3~34 行（DB 完整行 233~236）。2024-01 ~ 2025-09-16 的 merged 来自另一来源（每日约 1,180 行，多于 DB 的 236），
  不能拿 DB 重导覆盖。
- `collector save` 的 codebased 年目录不清理已从 DB 消失的代码：cn_future/2026 有 16 个 07-17 的陈旧文件（40 行，列错位）；
  cn_cb/2010 的 CSV 每行重复两遍、且比 DB 少 256 个键。
- `build_codebased_parquet.write_parquet` 仍是原地覆写（非原子）。

**回滚:**
- 代码：`cp versions/m3-9-fix-20261219/finhack_kline_default_default_kline.py.before finhack/kline/default/default_kline.py`；
  `cp versions/m3-9-fix-20261219/finhack_library_data.py.before finhack/library/data.py`；删除上述两个新测试文件；
  `cp versions/m3-9-fix-20261219/demo_project_scripts_build_codebased_parquet.py.before ../demo_project/scripts/build_codebased_parquet.py`。
- 数据（任务工作区 `20261022_0204-9ad2/tasks/06-11月04日-18-41/work/repair/backup_m3-9_20261219/`）：改前 parquet 87 个文件在
  `parquet/`（`MANIFEST.sha256`）；原 timebased cn_index/1d/2026 目录 251 个文件在 `timebased_cn_index_1d_2026/`
  （`MANIFEST_timebased_2026.sha256`，另一份同内容副本为 mv 过来的原件）。

---

## daily-check — 2026-12-19（快照于 `versions/daily-check-20261219/`；体检脚本与夜链挂载在 demo_project，非本仓）

每日数据体检（M3 第 4 项）：把 2026-10/11 的一次性审计升级为每日规则，挂在 `update_all.sh` 辅助链。

**改了什么:**
1. **`demo_project/scripts/daily_check.py`（新，约 860 行）**：七类检查，每类对应一次真实事故——
   年度断层 `year_gap`（cn_future 21 年仅 2–5 文件/年）／csv 层丢失 `csv_layer_lost`（目录空但 parquet 有数据）／
   日文件空壳 `timebased_shell`（242 日文件/年但每日 1 行；同命名族聚合为一条，并指出完整数据在哪个兄弟文件）／
   `parquet_empty`·`parquet_missing_cols`·`parquet_nan`（OHLC NaN > 5%；大文件按 row group 抽首/中/尾，不全读）／
   `zero_byte`／到货落后 `freshness_lag`（相对本机最新到货日比较，免交易日历）／`stale_list_missing`（M3-6 名单未生成）。
   已知边界走白名单只记不报；从未有数据的空年份目录只记 info。
2. **告警语义**：只对「相对前一交易日新增」的异常告警（首日基线静默，持续异常不重复）；报告
   `data/checks/{date}/report.json` + `latest.json`，滚动 30 天；默认**不发**，夜链挂载行显式 `--webhook`。
3. **挂载** `update_all.sh`（M4-3 耗时监控之后、汇总之前，辅助链）：`TIMEOUT=900`，退出码 0/2/其他三路分派，
   任何结果都不计入数据链失败。
4. **`tests/test_oob_hardcoded_paths.py` 两条环境性假红**（作者本机开发安装下）：dashboard API 的 sys.path 断言由
   「全量不含作者前缀」改为「import **新增项**不含」（裸解释器启动即带 5 个命中：/root/anaconda3 下标准库与
   site-packages 4 个 + egg-link 注入的包路径 1 个，import 前后零新增）；vendor 子进程 runner 扫描剔除
   `package_dir()`（上一行刚断言它必须在场，原断言在本机自相矛盾）。
5. **`tests/test_daily_check.py`（新，7 例）**：全套对赌演练 + 白名单/滚动防误删/告警渲染/行计数/大文件抽样分支/退出码契约。

**首跑基线（2026-12-19，生产树，1.8s）发现——均非误报，待处置:**
- `cn_fund`/`cn_cb`/`cn_index` 的 1d 日目录里 `{market}_kline_1d.csv` 是 1 行空壳（cn_fund 2011 年 244/244），
  完整数据在 `_merged.csv`；而 `data.py:988` 的优先名恰是前者（存在即用）→ **timebased 加载路径会读到空壳**。
- `cn_index/1d/2026.parquet` OHLC NaN **77%**（128 万行有 close 与成交量但无 open/high/low，波及 9,118 个指数，CSI 系为主）。
- `cn_future/1d/2026.parquet` OHLC NaN 6.9%（NaN 行 99% 为 volume=0 的仅结算价远月合约；历史年 2005–2025 已按 csv
  口径重写为 0，当年由夜链产出未 dropna——口径不一致的遗留面）。

**判定规则:**
- `pytest tests/test_daily_check.py tests/test_oob_hardcoded_paths.py`；`python scripts/daily_check.py --drill`（12 项对赌）。
- 基线告警数：分类修正前 114（含 21 空目录 + 64 逐日空壳误刷）→ 修正后 **5**，逐条核实为真问题。
- 告警触达演练（本地接收器，同一 webhook 代码路径）：首日送达 / 次日不重复 / 修复后静默 / 通道不可达不崩溃。
- 挂载片段分派对赌：rc=0/2/7 三路 + `TIMEOUT` 超时保护。

**回滚:** 删除 `demo_project/scripts/daily_check.py`；`update_all.sh` 去掉「M3-4 每日数据体检」段
（或 `cp versions/daily-check-20261219/*.at` 覆盖）；本仓 `cp versions/daily-check-20261219/tests_test_oob_hardcoded_paths.py.before tests/test_oob_hardcoded_paths.py`，
删除 `tests/test_daily_check.py`。

---

## docs-site — 2026-12-18（无快照：只新增文档站配置，不改运行逻辑）

两件事：① GitHub wiki 从 2023-12 的老版同步到重写版；② 加 GitHub Pages 文档站。都不改任何一篇 `docs/` 文档的内容。

**① wiki**：老版 wiki 是 2023-12 的 11 页（首页写着「bug 比较多，未经过测试，仅供学习使用」），与重写后的 `docs/` 17 篇完全脱节。
现在 wiki = `docs/` 17 篇 + 目录页（Home）+ 侧边栏 + 页脚；11 个老页保留页名、内容改成一行跳转（旧链接不 404）；
图片指向 main 分支的 `docs/assets/`；文档之间的相对 `.md` 链接转成 wiki 页链接。wiki 是独立仓库（`FinHackCN/finhack.wiki`），
不随本仓库的提交走；`docs/` 以后有改动要重新同步一次。

**② 文档站**：`mkdocs.yml`（material 主题、中文搜索、离线包，导航与 `docs/` 目录一致）+ `.github/workflows/pages.yml`
（推送到 main 且改了 `docs/`、`mkdocs.yml` 或该工作流时触发：`mkdocs build --strict` → 产物自检 → 部署到
<https://finhackcn.github.io/finhack/>）+ `requirements-docs.txt`（钉实测版本：mkdocs 1.6.1 / material 9.7.7 / pymdown-extensions 12.3）。
四个 action 都钉到 40 位提交哈希；工作流权限只有 `contents: read` / `pages: write` / `id-token: write`。
`docs/` 里 4 处指向仓库根文件的相对链接（`../CHANGELOG.md` 这种）改成 GitHub 绝对链接——mkdocs `--strict` 不认出目录的相对链接。
README「文档」一节加入文档站与 wiki 两个入口。

**一次性设置**：仓库 Settings → Pages → Build and deployment → Source 必须是「GitHub Actions」（2026-12-18 经 API 核对已是）；
不是的话工作流会在 deploy 步报「Pages site not found」——那不是构建问题。

**怎么判定 / 验证**：
- 本地：`pip install -r requirements-docs.txt && python -m mkdocs build --strict --site-dir site` 通过；`tests/test_pages_site.py` 8 例守着
  触发条件 / 钉哈希 / 最小权限 / 导航覆盖全部文档页 / README 有文档站入口。
- 线上：推送后 Actions 里「Pages」工作流的 build 与 deploy 都成功；<https://finhackcn.github.io/finhack/> 返回 200，
  `sitemap.xml` 列出的页面逐个 200，`search/search_index.json` 存在。
- wiki：逐页打开无 404；页内链接都指向存在的 wiki 页；`docs/assets/` 的图片都能显示。

**回滚**：文档站 = `git revert` 加它的提交（或删掉 `mkdocs.yml` / `.github/workflows/pages.yml` / `requirements-docs.txt` /
`tests/test_pages_site.py`），站点会在下一次部署后变成 404；wiki = 在 wiki 仓库里 `git revert` 到 `161f494` 之前的提交。

---

## deps-and-zipline — 2026-12-17（快照于 `versions/v27-deps-and-zipline-20261217/`）

两件事一次提交：① typing-extensions 不再钉死、外部回测引擎进 extras（B191）；② 第 3 个外部引擎 zipline 宿主在按文档新建的项目里跑通（B189 / B190 的 zipline 部分、新登记 B193）。
每项都配了「修前红 → 修后绿」的测试：`tests/test_v27_dependencies.py`（17 例）在 1178ed0 上 13 红、4 例守卫通过，修后 17 例全绿；
`tests/test_v28_zipline_host.py`（23 例）在同一基线上 19 红、2 例守卫通过、2 例没装 zipline 跳过，修后 21 例全绿 + 2 跳过（装了 zipline-reloaded 3.2.1 的环境 23 例全绿）。
三版本全量：3.12（dev + akshare）1529 passed / 5 skipped；只装 `.[dev]` 的 3.13 1449 passed / 11 skipped；3.11 1449 passed / 11 skipped（各比上一版多 40 例 = 17 + 23，其中 2 例没装 zipline 时跳过）。

**① 依赖（B191）**：`requirements.txt` 里只有 typing-extensions 一个条目改成区间 `>=4.12.2,<5`（下限 = pip-compile 锁定的版本；其余条目仍精确钉死）。
修前 `pip install rqalpha` 会把它顶到 4.16 并报「finhack requires typing-extensions==4.12.2 … incompatible」；修后全新 venv 实测 `pip install -e ".[rqalpha]"` 无冲突、
`pip check` 干净。`setup.py` 新增 extras：`engines`（全装）与 `rqalpha` / `backtrader` / `zipline`（`zipline-reloaded`）/ `veighna`（`vnpy` + `vnpy_portfoliostrategy`）/
`freqtrade` / `nautilus`（`nautilus_trader`）——extras 名就是 `--vendor=` 的名字，lean 不是 pip 包；与 `cli_spec.EXTERNAL_ENGINES` 两处由测试守着不漂移。
没装引擎时的提示文案改成 extras 写法（在仓库目录下）+ 裸 pip 名。`tests/test_fresh_env.py` 里 B102 的守卫（install_requires 无区间依赖）放行这一个有意例外。
finhack 自己不用 typing-extensions 新于 4.12 的特性：4.12 与 4.16 两版都跑过全量
（4.16：依赖改动前 1410 passed / 10 skipped；含本次依赖与 zipline 改动的提交上 1456 passed / 12 skipped，跑了两遍数字相同——跳过的 12 例都是环境条件：
没装 akshare（6）/ backtrader（1）/ zipline（2）、默认库不是 SQLite（2），以及装了 rqalpha 所以测不了「没装引擎时的提示」那 1 例）。

**② zipline 宿主**：修前 `finhack trader run --vendor=zipline strategy=ma_cross …` 在 bundle 摄入时就断言失败
（`Got 112 rows … expected 117 rows`：窗口里 600584.SH 真实停牌 5 天，zipline 要求每只股票在自身首末日之间覆盖全部会话），回测根本起不来。
1. **bundle**：缺的会话按停牌补齐（开高低收沿用上一根、成交量 0；首日之前不补）；bundle 名加数据指纹（代码集合 + 行数的 sha1 前 8 位，**B193**）——
   修前同窗口不同 universe 的两次回测共用一个 bundle 名，第二次直接复用第一次摄入的数据（实测先跑 10 只、再跑默认 30 只，第二次跑的还是 10 只的 bundle）。
2. **取数（B189）**：主路径走 DataCenter（全市场时先取项目股票列表），读不到才退回整年 parquet 分片。
3. **策略契约（B190）**：context 与内置引擎同一契约（公共 `strategy_context`）；`get_quotes` 是代码为索引的快照；策略只建一次并用 `strategy_config_from_args`
   （命令行 key=value 与 `universe=` 进策略）；股票池 = 策略实例属性 → 命令行 → **dry-run 跑 initialize 探测**（与 backtrader 同一做法；模板 ma_cross 在 initialize 里才圈 30 只）→ 行情里前 10 只。
4. **撮合语义（实证，不强对齐）**：zipline 日线模式是「T 日 handle_data 下单、下一根 bar 开头撮合」，默认用 T+1 **收盘价**；宿主用自定义滑点模型改成 **T+1 开盘价**成交、不限量。
   策略看到的行情截至 **T-1 收盘**（T 日收盘后决策、T+1 开盘成交，不能拿 T 日收盘定 T 日要下的单）。与内置引擎「当日收盘价成交」差一天——逐日数字对不上是预期的。
5. **费率与成交表**：自定义佣金模型 = max(成交额 × 费率, 最低佣金) + 卖出印花税，参数与内置引擎同一来源、同一默认；成交表从 run_algorithm 的 perf 取真实成交
   （价格 = 成交价、佣金与印花税分两列），不再是「订单 = 成交、价格 = 提交价、佣金 0」的近似；日权益从 zipline portfolio 取（市值 = 总资产 − 现金）。
6. **文档**：README / 回测与策略 / 常见问题——zipline 改成「实测可用，需先装包」，写明成交时点差异与「其余三个外部引擎仍未验证」。

**怎么判定 / 验证**：
- 修前：`logs/v26/e2e/zipline_before.log`（bundle 摄入断言失败，退出码 1）。
- 修后（zipline-reloaded 3.2.1 + Python 3.13 + 净室项目拷贝）：`--vendor=zipline strategy=ma_cross` 显式 10 只 + max_positions=5：退出码 0，8.6371% / 48 单 / 47 笔 / 124 个权益点，
  佣金 3,847.23 + 印花税 6,389.69；默认路径（探测到 30 只、最多持 10 只）：5.2574% / 139 单 / 138 笔。成交价逐笔 = T+1 开盘价；订单 → 成交日期差 1 天（周末 3 天）。
- 与内置引擎对照（同策略 / 区间 / 10 只 / max_positions=5 / 默认费率）：只有第一天的下单相同（同样的标的、同样的股数），总资产从第一天起就差一笔手续费
  （内置当日成交扣费、zipline 日终还没成交）；第二个下单日（01-04）起股数就不同（内置买 000001.SZ 400 股、zipline 买 500 股），之后路径分叉；
  默认路径内置 10.48% vs zipline 5.26%（独立评审指出原文「两边下的单一样」夸大，按 `compare_zp_native_orders.txt` 改正）。
- 顺手核实并撤回：rqalpha 默认路径日志打「universe(10)」曾让我怀疑它只跑了 10 只——用基线跑一遍看成交表，实际交易的是 30 只（策略自己圈的），日志标签只是「取行情用的列表」，不是缺陷，没改。

**回滚**：`cp versions/v27-deps-and-zipline-20261217/<名字>.before <原路径>`（对应关系见快照目录的 README）。

---

## external-hosts-backtrader — 2026-12-17（快照于 `versions/v26-external-hosts-backtrader-20261217/`）

逐个修外部引擎的第 2 个：backtrader 宿主（rqalpha 见上一条）。修前实测：`finhack trader run --vendor=backtrader strategy=ma_cross …`
退出码 0、零报错，但**零成交、收益 0.0%**——命令行 `universe=` 被 dry-run 探测出的股票池盖掉，`get_quotes` 的形态让模板一只都买不进。
每项修复都配了「修前红 → 修后绿」的测试：`tests/test_v26_backtrader_host.py`（12 例），在上一版 0afa77e 上（装了 backtrader）11 例红、
1 例守卫通过；修后 12 例全绿。三版本全量：3.12（dev + akshare）1491 passed / 3 skipped；只装 `.[dev]` 的 3.13 1411 passed / 9 skipped；3.11 1411 passed / 9 skipped（各比上一版多 12 例；
其中「费率换算」一例没装 backtrader 时跳过）。

**改了什么：**
1. **B189 取数**：全市场时先取项目的股票列表再走 DataCenter（`DataCenter.get_klines(codes=None)` 必抛 TypeError，回退路径拿到 None 也什么都不读）。
2. **B190 策略契约**：给策略的 context 与内置引擎同一契约（公共 `vendor_common.strategy_context`，并认 backtrader 的空头标志）；
   `get_quotes` 改成「代码为索引的当日快照」、`get_klines(fields=)`、`get_stock_list` 取项目列表；策略只建一次并用 `strategy_config_from_args`
   （命令行 key=value 与 `universe=` 进策略；保留「dry-run 跑 initialize 探测股票池」，回测未开始时账户按初始资金给）；
   策略看到的回测时刻 = 任务登记的时刻，并加与内置引擎同口径的日线收盘守卫。
3. **B190（续）backtrader 特有的三处**：费率走它自己的佣金方案（双边佣金 max(成交额 × 费率, 最低佣金)、卖出加印花税；原来写死 0，
   参数与内置引擎同一来源、同一默认值）；日权益在「下一根 bar 开盘前」记（cheat_on_close 的成交在那之前才入账，原来当日权益比成交晚一天）、
   持仓按上一根 bar 的收盘价估值（`next(T)` 里 `data.close[0]` 已是 T 日收盘，原来第一天就对不上），回测结束按当根收盘补记最后一天；
   「订单未成交（资金不足 / 已撤销 …）」日志行、成交表记佣金、费率口径记进结果 `meta.transaction_cost`。
4. **文档**：README / 回测与策略 / 命令行参考 / 常见问题 与命令行帮助示例——backtrader 改成「实测可用，需先 pip install backtrader」，其余五个仍「未验证、暂不建议使用」。

**已知差异（未修，与 rqalpha 相同，用户决定不强对齐）**：现金不够时内置引擎整单拒单，backtrader / rqalpha 只成交买得起的一部分，
之后两边路径分叉；分红送股、滑点、成交量比例没有接入。

**怎么判定 / 验证**：
- 全新 venv（Python 3.13）+ backtrader 1.9.78.123 + 净室项目拷贝：`--vendor=backtrader strategy=ma_cross` 退出码 0、策略回调 0 次异常；
  显式 10 只 + max_positions=5：0.5443% / 57 单 / 53 笔 / 118 个权益点；默认路径（策略自己圈的 30 只、最多持 10 只）：10.5798% / 141 单 / 136 笔。
- 与内置引擎对照（同策略 / 区间 2024-01-02～06-28 / 10 只 / max_positions=5 / 关滑点与量比）：两边默认费率时 01-02～01-26 总资产逐日差额不超过 0.0025 元（权益保留 4 位小数的舍入）、
  01-29 起分叉；两边零费用时到 01-29 差额为 0、01-30 起分叉——与 rqalpha 的两组对照同一位置、同一金额。默认路径：内置 10.4849% vs backtrader 10.5798%，01-24 前逐日相同。
- 修前对照：同一命令修前零成交（`logs/v26/e2e/backtrader_before*.log`，在任务目录，不入库）。

**回滚**：`cp versions/v26-external-hosts-backtrader-20261217/<名字>.before <原路径>`（对应关系见快照目录的 README）。

---

## external-hosts — 2026-12-17（快照于 `versions/v25-external-hosts-20261217/`）

README 写着 `finhack trader run --vendor=rqalpha` 直接可用，但这个外部引擎从没在干净环境里跑通过；本轮补验把它修到能跑，
并与内置引擎做了逐日对照（台账 B188～B192）。其余六个外部引擎只登记了目录、没有验证，也还有同样的缺口，文档里已改为「暂不建议使用」。
每项修复都配了「修前红 → 修后绿」的测试：`tests/test_v25_external_hosts.py`（22 例），在上一版 037e5e1 上 19 例红、
只有 3 例「修前修后都应绿」的守卫用例通过；修后 22 例全绿。三版本全量：3.12（dev + akshare）1480 passed / 2 skipped；
只装 `.[dev]` 的 3.13 1400 passed / 8 skipped；3.11 1400 passed / 8 skipped（各比上一版多 22 例）。

**改了什么：**
1. **B188 外部引擎没装时给指引**（`cli_spec.EXTERNAL_ENGINES` / `missing_engine()`，`core.do_action` 在 `trader run` 之前查）：
   七个外部引擎的引擎包都不在默认依赖里、又是在函数里懒加载，没装时原来打两遍 traceback、退出码 1。
   现在打印该装哪个包（`pip install rqalpha` 等）并以退出码 2 结束；项目里自带这个 vendor 的宿主时不查，`list / show / stop` 不查。
2. **B189 rqalpha 宿主的取数**：主路径原来调 `DataCenter.get_klines(codes=None)`（必抛 TypeError），每次静默退回只认整年 parquet
   分片的私有加载器，指数更是只读分片——按文档新建的项目里指数是「年份目录 + 每只一个 CSV」，rqalpha 一开跑就
   `InstrumentNotFound: 000300.XSHG`。现在全市场时先取项目的股票列表再走 DataCenter；指数走 `DataCenter(market=cn_index)`，
   读不到才退回分片（老项目不受影响）。
3. **B190 rqalpha 宿主与策略的契约**（新增 `vendor_common.strategy_context`）：给策略的 context 原来只有 `current_dt / g /
   scheduled_tasks`，按 README 写的策略读 `context['account']['cash_available']` 直接 KeyError、读 `context.get('positions', {})`
   永远是空；`get_quotes` 返回 (time, code) 行而不是「代码为索引的当日快照」；`get_stock_list` 退化成已加载的 10 只；
   策略用空配置二次实例化，命令行 `key=value` 与 `universe=` 到不了策略；策略在 14:50 就拿到当根收盘价。
   现在 context 与内置引擎同一契约（settings / account / positions），`get_quotes` / `get_klines(fields=)` / `get_stock_list`
   照内置引擎的形态，策略只建一次并用 `strategy_config_from_args`，universe = 策略属性 → 命令行 → 行情里有数据的前 10 只，
   策略看到的回测时刻 = 任务登记的时刻，并加与内置引擎同口径的日线收盘守卫（收盘前当日 bar 不可见）。
4. **B190（续）费率与内置引擎同一来源**：原来写的 `base.commission_multiplier: 0` 是无效键，rqalpha 实际一直按自带的
   0.08% / 最低 5 元 / 印花税 0.05% 收。现在把 `open_commission` / `close_commission` / `close_tax` / `min_commission`
   换算成 rqalpha 的倍数（`mod.sys_transaction_cost`），默认值与内置引擎相同；当时的费率口径记在结果 `meta.transaction_cost`。

**已知差异（未修，台账 B192）**：现金不够时内置引擎整单拒单；rqalpha 在下单时按较早的价格校验、成交按当日收盘价，
只成交买得起的一部分（其余不再成交），之后两边路径分叉。分红送股、滑点、成交量比例没有接入；基准固定为沪深 300，只支持 A 股日线。
`pip install rqalpha` 会提示 typing-extensions 的版本冲突（B191，实测不影响回测）。

**怎么判定 / 验证**：
- 新增测试在上一版上红、本版上绿（数字见上）；受影响的既有套件（采集退出码 / v19 命令行 / v24）全绿。
- 全新 venv（Python 3.13）+ 按文档新建的项目（净室 my_project 的拷贝）+ rqalpha 6.5.1：`finhack trader run --vendor=rqalpha strategy=ma_cross`
  退出码 0、策略回调 0 次异常；默认标的池 9.3081% / 145 单 / 140 笔 / 118 个权益点。
- 与内置引擎对照（同策略 / 区间 2024-01-02～06-28 / 10 只 / max_positions=5 / 关滑点与量比）：两边默认费率时 01-02～01-26
  总资产逐日差额不超过 0.0025 元、01-29 起分叉；两边零费用时 01-29 前差额为 0、01-30 起分叉。分叉机制：01-29 两边下单相同（买 000001.SZ 34,900 股 + 买 000099.SZ 37,600 股），内置引擎第二笔整单拒单、留着约 33 万元现金；
  rqalpha 第二笔只成交 35,700 股（按当日收盘价买得起的部分）、日终现金只剩 940.69 元（零费用组 1,416 元），次日没钱再买。
  （更正：本条与上面的已知差异原写成「rqalpha 两笔都成交、超买」，与成交表不符——独立评审指出后按成交表改正。）
- 没装引擎时实测只打三行中文、退出码 2、没有 traceback。

**回滚**：`cp versions/v25-external-hosts-20261217/<名字>.before <原路径>`（对应关系见快照目录的 README）。

---

## oss-fixes — 2026-12-17（快照于 `versions/oss-fixes-20261217/`）

开源项目自检第二轮：把已登记未修的功能缺陷与文档缺口一并修掉（台账 B176、B179～B186；自检清单 OSS-01 / 02 / 03 / 15 / 16 / 20）。
每项都配了「修前红 → 修后绿」的测试：`tests/test_v24_code_gaps.py`（19 例）+ `tests/test_v24_precheck_hints.py`（11 例），
在上一版 8dfec75 上 30 例里 28 例红、只有 2 例「修前修后都应绿」的通过；修后 30 例全绿。
三版本全量：3.12（dev + akshare）1458 passed / 2 skipped；只装 `.[dev]` 的 3.13 1378 passed / 8 skipped；3.11 1378 passed / 8 skipped（各比上一版多 30 例）。
文档自检 0 FAIL / 0 WARN。

**改了什么：**
1. **B176 删除项目模板里的旧版 rqalpha 宿主副本**（`finhack/widgets/templates/empty_project/trader/rqalpha/` 三个文件）。
   框架加载宿主时「项目里的文件优先」，这份 2023 年的老转接头（读 `strategy/`）一直遮蔽着框架自带的新版（读 `strategies/{市场}/`）——
   新项目里 `finhack trader run --vendor=rqalpha` 实际跑的是老版、找不到 `strategies/` 里的策略。删掉后新项目直接用框架宿主；
   在此之前建的项目自带的副本不受影响（仍优先，删掉即可）。README / docs 四处与模板 `strategy/README.md` 的说明改成历史说明。
2. **B179 回测中心 / 首页回测列表 / 策略中心点开一份报告时，编辑器跟着切到报告所属的策略**（dashboard 新增
   `openBacktestReport` / `syncEditorToReport`：只读同步——不清报告、不动回测区间与引擎、不退出模型回测模式；编辑器里有未保存的修改时不切并提示）。
   原来报告是 ma_cross 的、编辑器标题与代码还停在上一个策略，只剩一条错位提示条和手动按钮。
3. **B180 读一个不存在的 SQLite 采集库不再把它建出来**（`sqlite_adapter.py`）：库文件不在时读操作（SELECT / table_exists / column_exists）
   直接按「没有」返回、不落任何盘；父目录改到真正连库时才建；写操作（采集入库 / 建表）照旧建库。
   原来 `finhack check` 在没有采集库的项目里跑一遍，项目就「有」了一个 0 表的 `tushare.sqlite` 和 `-shm`。
4. **B181 训练数据为空 → `UserFacingError`**（lightgbm 与 sklearn 两个训练器）：命令行打印「训练数据为空：…请依次检查…」、退出码 4、不出 traceback
   （原来是 ValueError：一屏 traceback + 退出码 1）。README / 命令行参考的退出码表、常见问题、模型训练同步。
5. **B182 `factor calc` 旧动作下线**：实现类上去掉这个方法，命令按「动作不存在」处理（退出码 2、列出可用动作），
   并由 `cli_spec.RETIRED_ACTIONS` 补一句「已由 factor run task_list= 取代」（原来不给 `formula` 是裸 AttributeError）。
6. **B183 `factor analys_all` 不再把 `open` / `close` / `*_hfq` / `returns` 这些基础字段和 `pred_<模型id>` 当因子分析**：
   跳过并打一句「跳过 N 个非因子项」；要单独看用 `factor analys --factor=<名>`（原来价格水平类「因子」在榜单前排霸榜）。
7. **OSS-16 / OSS-20 回测预检提示**（`backtest_engine.py::_precheck_data`）：
   - 分红送股：原来只拿区间中点那一天去查、查到空就告警——没有分红文件的项目与有文件的项目打同一句「corporate_actions 在 … 返回空」。
     现在直接看文件：不在 → 写明路径与影响；在 → 数区间内的除权除息记录，为 0 才提示（有事件不误报）。
   - 回测起点之前没有前序行情 → 提示「首个交易日拿不到前一根 bar、不会成交」（日线收盘守卫是有意的防未来设计，不改撮合）。
   - 这两件事在回测结束的绩效行后面再提一遍（`回测提示 - …`）：预校验那几行在几千行日志的最上面，用户对着结果数字时早翻不到了。
   仍是 warning 模式，不阻断回测；演示项目 ma_cross 80.7818% / 516 不变。
8. **文档补缺**：
   - 快速开始 §0：三条数据来源不再说「后面完全一样」——分红送股文件（`astock_finance_dividend.csv`，回测入账分红只认它；akshare 免费源没有这一步）
     与「已有行情文件这条路跑模拟盘前先 `finhack kline cache`」两件事单列；§7 / §9 / 模拟盘与实盘 / 数据格式 §1.5 同步；
     §3 把 `open_0 / close_0` 从 `factor init` 的产物里拿掉（它们是第 4 步 `factor run` 算的）；§4 / §6 的示例换成真实输出；§6 加「回测起点之前要有行情」。
   - 回测与策略 / 常见问题 / Web界面 / 因子 / 命令行参考 / 模型训练：B179～B183 与预检提示的行为说明同步。
9. **`.gitleaksignore`**：回滚快照 `versions/oss-fixes-20261217/tests_test_fresh_env.py.before` 里带着测试夹具的假口令
   （与第 1 轮同类的 gitleaks 假值——测试文件本身早已在仓库里），登记指纹后 gitleaks 恢复 0 命中。

**怎么判定 / 验证**：
- 新增测试在上一版上红、本版上绿（数字见上）；相邻套件（v20 策略目录 / v19 命令行 / v18 策略中心单位与体检 / v18b / v18 因子分析日期）全绿。
- dashboard 内联脚本 `node --check` 通过；B179 的五个行为用例用 node 直接执行页面里的真实函数。
- 全新环境按新版快速开始走 1～8 步（不加文档以外的补救）：ma_cross 80.7818% / 516、ml_topn 1.3194% / 774、买入持有 22.7525%、模拟盘 -12.5407%，
  与文档逐字相同（逐步的命令 / 退出码 / 日志留在交付报告里，不入库）。
- `finhack check` 之后项目里没有 `tushare.sqlite`；`factor calc` 退出码 2；只拷当年行情 + 无分红文件的项目回测日志里出现两条预检提示与绩效行后的「回测提示」。

**回滚**：`cp versions/oss-fixes-20261217/<名字>.before <原路径>`（对应关系见快照目录的 README）；回滚 dashboard.html 后重启 `finhack server run`。

---

## oss-hygiene — 2026-12-17（快照于 `versions/oss-hygiene-20261217/`）

开源项目自检（第一轮复核 + 可安全修复项）。不改任何运行逻辑；三版本全量测试无失败（3.12 含 akshare / MySQL 用例 1428 passed / 2 skipped；
只装 `.[dev]` 的全新 3.11 / 3.13 venv 各 1348 passed / 8 skipped——akshare 相关测试模块整模块跳过未收集）。

**改了什么：**
1. **环境变量一节**（`docs/命令行参考.md`）：源码里实读 19 个环境变量，文档原来只提到 8 个——补齐一张表（取值 / 作用 / 不设时的默认），
   含 `FINHACK_FACTOR_FORCE`、`FINHACK_RULE_MODE`、`FINHACK_LABEL_ENGINE`、`DISABLE_TIMEBASED_EARLY_EXIT`、`FINHACK_VENDOR_PY*`、
   `FINHACK_DC_TASKS_YAML` 等；`docs/README.md` 与 README 的索引行同步。
2. **Web 界面的安全边界**（`docs/Web界面.md`）：dashboard 没有登录鉴权、`finhack server run` 默认监听所有网卡——原文档没提；
   补一段「只在本机用就 `host=127.0.0.1`，对外要自己加访问控制」。
3. **新增 `SECURITY.md` / `CONTRIBUTING.md`**：支持范围（只修 main）、私密报告渠道（**TODO：待维护者补专用邮箱**，暂走 README 的联系方式）、
   已知安全边界；贡献流程（开发环境、测试、PR 要求、风格、提交信息）。
4. **CI 三个 action 钉到 commit SHA**（checkout / setup-python / upload-artifact；SHA 取自各仓库 tag 当前指向）。
5. **打包元数据**：`setup.py` 声明 `license='GPL-3.0-only'`（原来没写）。
6. **`LICENSE.txt` 换成标准 GPL-3.0 英文原文**——原文件是加了中文译文、改过 URL 的版本，GitHub 识别成 NOASSERTION；
   中英对照版改名 `LICENSE.zh-CN.txt` 保留。
7. **`.gitleaksignore`**：gitleaks 扫近 200 个提交命中 5 条，逐条人工复核都是假值（`versions/` 留档快照里的旧测试 ×2、测试里的缓存键名与
   monkeypatch ×2、vendored monaco ×1）——登记指纹，修前 5 → 修后 0。

**验证**：文档自检 0 FAIL / 0 WARN；三版本全量测试无失败（数字见上）；gitleaks 5 → 0；`pip show finhack` 的 License 字段 = GPL-3.0-only。

## v21-docs-refresh — 2026-12-16（快照于 `versions/v21-docs-refresh-20261216/`）

文档全量重写与截图重拍（用户指令：README 与 `docs/` 全部重写、截图全部换成最新版本），顺带修掉重拍过程中坐实的两处显示 / 打分问题。
每处都有「修前红 → 修后绿」的测试：`tests/test_v18_dashboard_hub_units.py` +1 例、`tests/test_v18b_open_items.py` +1 例（基线 9979f4d 上 2 红）。

**改了什么（按影响从大到小）：**
1. **文档**：README 修订 7 处（截图出处、退出码表的 1 / 2 行〔`trainer run` 训练数据为空是 ValueError → 1，不是 2〕、命令一览补 `run` / `helper`、
   第 6 步回测输出改成重放日志原文〔补「盈利日占比」等〕、缺数据举例、TA-Lib 条目精简并指向 docs）；`docs/` 17 篇按当前代码逐篇重写——
   命令行参考补「写错了会看到什么」（空项目实测输出）并把 `factor init` 没有产出的退出码从 2 更正为 3；快速开始的数字全部改成 12-16 重放日志原文；
   模拟盘三张表 schema 按真实落盘的列名核对；数据源接入规范更正「`factor init` 不传区间只处理近年」的过时说法；体检打分口径、整表替换、
   SQLite 损坏自愈、策略目录等口径与代码对齐。
2. **截图**：`docs/assets/` 18 张 PNG + 2 个 GIF 全部重拍——演示项目是按 README「十分钟跑通全流程」搭的 100 只项目（库记录补回后数字与 README 逐字相同），
   dashboard 页面取框架内置的最新版（1440×900 @2x；GIF 1000×625）。
3. **B177 dashboard 策略中心「全部回测」的回撤单位**：vendor 行（外部引擎 / 模拟盘的 VendorResult）的 `max_drawdown` 与 `total_return` 一样是百分数，
   B156 只把收益除了 100——回撤大 100 倍（−19.14% 显示成 −1914.59%）。修：同样除以 100，与 native 同口径。
4. **B178 `finhack check` 健康分**：没有采集库（或库是空的）的文件口径项目，B144 已按行情文件填了矩阵，但打分还按 `status != ok` 扣 30 分、
   `health_issues` 写「数据库状态异常」——免费源默认落文件的项目恒为 70 分。修：`mode == 'files'` 且文件口径有数据时不扣；真按库口径而库状态不对时照旧扣。

**行为变化：** 只有上面两处的显示 / 打分；回测、因子、训练、采集逻辑不变。生产项目自带的 `data/reports/dashboard.html` 是自己的副本，
B177 要在那边生效需把框架内置的 `dashboard.html` 拷过去或删掉项目副本（「项目优先」）。

**没有修的（登记在台账）：** 从回测中心直接点行打开报告时编辑器的标题 / 代码停在别的策略（报告本身是对的；文档里已写明绕法）；
`finhack check` 探测 SQLite 采集库时会把不存在的库文件建出来（0 表）；`trainer run` 训练数据为空走 traceback（退出码 1）而不是 `UserFacingError`；
`factor calc` 是裸 AttributeError 的旧动作；`factor analys_all` 把 `open` / `close` 这类基础字段也当因子分析。

**验证：**
- 文档自检 `v21_doc_check.py`：README + 17 篇的相对链接 / 图片 / 作者机器路径 / 已证伪说法 / 守护断言 0 FAIL。
- 三版本全量：见下方「测试」行。

**测试：** 三版本全量（`/tmp` 副本、净室解释器、PYTHONPATH 指向副本）：**1428 passed / 2 skipped ×3**（3.11 / 3.12 / 3.13；上一版的 1426 + 本轮 2 例新测试）。
文档相关守护测试（`test_oob_commit_hygiene` 的文档无作者路径、`test_v20_strategy_dirs` 的策略目录说明、`test_fresh_env` / `test_talib_pin` / `test_ci_workflow` 对 README 的断言）都在其中。

**怎么回滚：** 文档与图片在提交前用 `versions/v21-docs-refresh-20261216/` 里的 `.before`（图片的二进制旧版在 git 的上一个提交里）；
代码两处（`finhack/widgets/dashboard/dashboard.html`、`finhack/check/default/default_check.py`）与两条测试把对应 `.before` 拷回原路径，然后按流程预检、重启 dashboard。

---


## v20-closeout — 2026-12-16（快照于 `versions/v20-closeout-20261216/`）

收尾 v19 留给用户定的三项（B173 / B174 / B175）。每项都有「修前红 → 修后绿」的测试：`tests/test_v20_table_replace.py` 28 例、
`test_v20_kline_corrupt.py` 23 例、`test_v20_strategy_dirs.py` 8 例；基线 2877450 上 55 红 / 3 绿（绿的那 3 例是「干净数据照常跑 /
旧宿主目录保留」的守护）。

**改了什么（按影响从大到小）：**
1. **B174 行情文件「在但读不出来」不再静默变成残缺数据**（`finhack/library/data.py`、`trader/backtest/core/data_center.py`、
   回测引擎 / 撮合中心 / 市场适配器）：年份 CSV、整年 parquet 分片、timebased 日文件存在但读不出来（损坏 / 没有读权限 /
   列数不对）时，原来只打一条 WARNING 就跳过，回测、因子计算在缺了一段的数据上照常进行、结果里看不出。现在按
   `data/config/core.conf` 的 `[kline] corrupt_policy` 处理，三种都支持：`error`（默认）抛 UserFacingError——退出码 4、
   消息写明是哪个文件、怎么修，年份 CSV 坏时先从整年 parquet 分片按年核对把这段补回；`warn` 带着缺口继续、命令结束前
   列出坏文件；`skip` 保持原来的行为。环境变量 `FINHACK_KLINE_CORRUPT_POLICY` 可临时覆盖。
   列数变多的坏文件 read_csv 不报错而是把第一列当成索引、整体错位——按「匹配到的行一行都解析不出」判定；被截断的坏行
   （时间解析不出 / 没有收盘价）运行时丢弃并每文件告警一次（原来 NaN 行会原样进入行情）。
   回测链路里 39 处只接 Exception 的 try 加了 `except UserFacingError: raise`——否则坏文件时回测照常跑完、退出码 0。
   **行为变化：带着坏行情文件的项目，回测 / 因子计算从「无声地少一段」变成退出码 4；要旧行为把 corrupt_policy 设成 skip。**
   日线 CSV 全量 + 2026 年分钟线 CSV 共 218,324 个，读不出来 0 个、坏行 0 个；278 个分片里 210 个全量读（NaN 行合计 4,071）；扫描期间正被 nightly 重建的 cn_stock/1m/2026.parquet 在重建完成后复查通过（全量读 0 NaN 行）
2. **B175 整表替换失败不再「假成功」，上浮到退出码 3**（`finhack/library/db.py`、三个适配器、`collector/tushare/*`）：
   适配器每一步看结果——exec_sql 失败会被 dbMonitor 咽成 None，原来照样打「成功」并 return True，MySQL 最坏的一种会把
   已改成 `_old` 的原表删掉（旧数据没了、新数据卡在临时表、日志写着成功）。现在两个名字在一条 RENAME 里一起改，上次在
   中间断掉留下的 `_old` 先改回来；`DB.replace_table` 按事实判定（目标表在、临时表已不在）并登记失败；采集器 14 处替换
   统一走 `tsSHelper.replaceTable`；`TushareCollector.run()` 结束时汇总「有 N 张表这次没有更新」→ 退出码 3。
   删除从没被 import 过的旧版辅助类 `finhack/collector/tushare/helper_db.py`（带着同样的问题，全仓零引用）。
   **行为变化：tushare 采集里有表替换失败时退出码 3（原来 0）；dashboard 的采集任务会标红。**
3. **B173 两个策略目录写清楚**：模板新增 `strategy/README.md`——`strategy/` 是旧版实盘宿主读的、`strategies/{市场}/` 是
   回测 / 模拟盘读的，接口不同、文件不能互搬，并说明模板 `trader/` 下的旧宿主副本；建项目后的提示指过去。旧宿主目录按决定
   保留；模板 `trader/rqalpha` 遮蔽框架新版 rqalpha 宿主一事登记为 B176（说明已写进 README，是否删除待定）。
4. 文档：README / 快速开始 / 回测与策略 / 数据格式 / 数据采集 / 常见问题同步（见 docs 提交）。

**验证：**
- 三版本全量：1426 passed / 2 skipped ×3（3.11 / 3.12 / 3.13；v19 的 1368 + 59 例新测试）
- 净室端到端（基线树 vs 修后树，同一脚本）：40 项里 39 项逐字相同（策略 / 区间 / 绩效 / 成交 / 日权益），唯一不同的是 LightGBM 模型文件摘要（模型文本末位浮点抖动；总收益 0.12781194 两边一致）
- README 十分钟流程在修后树上重放：8 步 rc 全 0、0 条 traceback；6a 回测 80.7818% / +807,818.14 与修前逐字相同（第 2 步 akshare 仍被东方财富限流，用预置行情）
- 生产 demo_project 只读扫描（策略取 skip、逻辑同修复后）：日线 CSV 全量 + 2026 年分钟线 CSV 共 218,324 个，读不出来 0 个、坏行 0 个；278 个分片里 210 个全量读（NaN 行合计 4,071）；扫描期间正被 nightly 重建的 cn_stock/1m/2026.parquet 在重建完成后复查通过（全量读 0 NaN 行）

**回滚：** `cp versions/v20-closeout-20261216/ 里的 .before 回原位`（新加的 `strategy/README.md`、`tests/test_v20_*.py` 直接删，
`helper_db.py` 从 `.before` 拷回），然后按流程预检、重启 dashboard。

---

## v19-full-review — 2026-12-16（快照于 `versions/v19-full-review-20261216/`）

全面复核（三路独立审计：净室流程 / 代码健壮性静态深审 / 文档一致性，主会话逐条用可复现证据核实）坐实 **28 处**未登记缺陷，
分三批修掉，每处都有「修前红 → 修后绿」的测试（`tests/test_v19_data_safety.py` 24 例、`tests/test_v19_cli.py` 27 例、
`tests/test_v19_oob_flow.py` 21 例；基线 e7c95e6 的干净导出上 62 红 / 8 绿，另 2 例在基线上会卡进真实进程池、未能跑完）。README「十分钟跑通全流程」在新项目上
按原样重放：8 步全部退出码 0、日志 0 条 traceback（修前第 3→4 步必断）。
**基线:** e7c95e6 干净导出三版本 1296 passed ×3；本轮最终 tip 的验证见文末。

**改了什么（按影响从大到小）：**
1. **R5 `get_quotes` 慢路径的未来函数**（`finhack/library/data.py`、`finhack/trader/backtest/core/data_center.py`）：
   `DataInterface.get_quotes` 的日线窗口含未来 7 天、分钟慢路径按「绝对时间最近」在 ±5 分钟里找；回测引擎
   `DataCenter.get_quotes` 缓存路径为空时落到这里，返回值 index=code 又绕过引擎尾部的「双重保险」——回测停在 T 日，
   长停牌 / 尚未上市的标的拿到 T+4 的收盘价（实证）。现在只返回不晚于查询时刻的 bar；引擎侧按收盘守卫 / 分钟可见性
   （`_visible_query_time`）把查询时刻再收一次。**行为变化：只影响「窗口内没有可见 bar」的边缘标的；标准回测逐笔不变（见验证）。**
2. **R6 `get_klines` 的「首根 K 线回退」**（`data_center.py::get_klines`）：过滤后为空就对所有频率返回窗口首根——日线在
   周一 / 节后早盘（start_time 缺省扩到「回测时刻 − 2 天」，前两天是周末）把**当日收盘价**交给策略（实证：周一 09:00 返回
   当日 15:00 的 bar）。现在日线再向前取 12 天过滤后返回，仍无可见数据返回空（分钟线同理，不再拿未来 bar 顶替）。
3. **SQLite「损坏自愈」删数据**（`finhack/library/db.py`、`db_adpter/sqlite_adapter.py`）：锁冲突 / IO 错误会先删 -wal / -shm
   再删库文件（丢掉尚未 checkpoint 的事务、整库清空），重建那行 import 的还是不存在的 `AdapterFactory`。现在只有确证损坏
   （malformed）才把 db / -wal / -shm 整组挪到 `.corrupt.<时间戳>` 备查后重建（挪不动就原样不动）；IO 错误不动任何文件。
4. **采集缺口永久化**（`finhack/collector/tushare/astockprice.py`、`helper.py`）：R1 `getPrice`（复权因子 / 每日指标 / 涨跌停价 /
   资金流等 8 个按日接口）取数失败日被存成检查点、循环继续 → 永久缺口（B84 只改了 daily）；R2 `ggt_top10` 额度用尽 / 出错的
   那一段「日 × 市场」被记成已处理、下次跳过；R3 `daily` 写后核对留 5% 容差（1000 行只落 960 行也算成功并前移检查点）；
   R4 `getLastDateAndDelete` 把「查询出错」当成「空表」退回 20000104 全量重抓（适配器吞掉了异常，bug 3 的保护是死代码——
   现在 SQLite / DuckDB 适配器把咽掉的异常记到 `monitor.last_db_error()`）。**行为变化：失败日 / 写 incomplete 的日子不再被越过，
   下次运行从它重做（与 B84 的设计一致）。**
5. **N1 `collector fix` / `run` 不验证 token**（`tushare_collector.py`、`finhack/core/loader/collector_loader.py`）：空库无 token
   时按「近 10 年 × 每个自然日」逐日重试，几个小时不停（实证：45 秒内 210 行 token 报错且不终止）。现在开工前一次探测，
   token 为空 / 无效 / 无权限 → 说清怎么办、退出码 3；表还不存在（从未采集）只报告不逐日修；鉴权 / 当天额度失效、连续 10 个
   日期失败即停；外汇日历只按工作日。**`collector fix` 失败时退出码 3（原来 0）。**
6. **S1/S2 采集线程**（`tushare_collector.py`、`finhack/library/thread.py`）：并发上限按 `is_alive()` 数而线程那时还没 start，
   88 个线程一次全部启动；线程「最大运行时间」只立一个没人读的标志，卡死时主线程永远 join。现在滑动窗口启动（上限 20）、
   每个线程最多等到时限 + 5 分钟，超时算失败。
7. **CLI 入口**（新 `finhack/core/cli_spec.py`；`core.py`、`base_loader.py`、`class_loader.py`、`default_trader.py`）：每个模块 / 动作
   有自己的帮助（`finhack factor -h`、`finhack factor run -h`；原来 8 个模块的 `-h` 是同一份全局帮助）；模块 / 动作 / `--vendor`
   写错 → 列出可用项并退出码 2；必填参数缺失说清怎么给；登记过的参数支持 `--key value`（空格写法，原来不认）；
   `finhack trader`（旧版实盘宿主缺配置）提示该用 `--vendor=backtest / unitrader`；库代码抛 `UserFacingError`
   （新 `finhack/library/user_error.py`）→ 命令行原样打印、退出码 4、不出 traceback。
8. **开箱流程**（`baseFields.py`、`taskRunner.py`、`backtest_engine.py`、`unitrader/host.py`、`library/schema.py`、模板 `args.conf`）：
   ① `factor init` 不写日期 = 全部历史（原来 `DataInterface.get_klines` 缺省起点写死 2024-01-01，只入库两年）；② 一行行情都没有时
   3 行指引 + 退出码 3（原来 24 万行刷屏）；③ `factor run` 不写区间 = 有基础字段的年份全算（模板原来写死 2016～2023——
   README 第 3→4 步必断；引擎的 `timeSplit` 不认空串，空区间由 `runTask` 补齐）；区间与库里年份没有交集时写明库里有哪几年、
   怎么改；④ 回测 / 模拟盘零行情：退出码 4 + 指引（原来回测 rc 0 假成功、模拟盘裸 traceback）；⑤ MySQL 的库本身不存在时按
   db.conf 自动建库（原来 75 段 traceback）；⑥ 行情读取把「这一年 / 这月没有文件」从 WARNING 降为 DEBUG。
9. **docker.sh**：两个容器只绑 127.0.0.1（原来 `-p 3307:3306` = 0.0.0.0，root/finhack 暴露在所有网卡上）；数据目录固定在仓库根
   `database/mysql-data`、`redis-data` 并加入 .gitignore（原来跟着当前目录走、未被忽略）。
10. **文档**：README 十分钟跑通（第 3、4 步的区间说明与实测数字）、`因子.md` / `快速开始.md` 的基础字段口径（`close` / `close_0`
    是前复权、`*_hfq` 才是后复权——原文写反了）、`命令行参考.md`（三层帮助、kline / mining 的过期「已知问题」）、`数据采集.md`
    （列表失败的退出码）、测试例数不再写死、帮助文案去掉内部编号（B10）、测试的跳过提示不再指向不存在的 `work/r8_infra.sh`。

**没有修的（如实列出）：** `strategy/` 旧版实盘宿主目录与 `strategies/` 并存（旧宿主仍读前者，删了会断老用户；B173）；
`getDataAndReplace` 的表替换失败只记 ERROR、下游继续读旧表（B175）；codebased 行情某个年份文件损坏时只打一条 WARNING、
返回残缺数据（B174）——后两项改法涉及「报错还是降级」的取舍，待用户定；`collector reconcile / count` 只看采集库（设计如此，
文档已写明）；B124 / B141 / B142 等上一轮留给用户裁决的项不变。

**怎么判定：** 三个测试文件 + 端到端重放（`/tmp/fh-v19/logs/readme_fix2/`：8 步 rc 全 0；6a 均线交叉回测 总收益 80.7818% /
基准 33.58% / 跟踪误差 26.42% / 516 笔，与修前逐项相同）。

**怎么回滚：** `cp versions/v19-full-review-20261216/*.before 回原路径`（文件名里的 `_` 还原成 `/`），删除新增的
`finhack/core/cli_spec.py`、`finhack/library/user_error.py`、`tests/test_v19_*.py`，重启 dashboard。

**验证：** 见本条目下方的「验证」行（三版本全量 + 净室端到端 digest 对 12-12 基线）。

---

## v18-docs-fixes — 2026-12-15（快照于 `versions/v18-docs-fixes-20261215/`）

开源文档全面重写（README + `docs/` 14 篇，素材在 `docs/assets/`：18 张 2x 截图、2 个 GIF，全部来自一份可复现的演示项目），
顺带修掉重写过程中实测坐实的 14 处缺陷（其中 5 处是用户看过登记清单后裁决「能修就修」的）。每处都有「修前红 → 修后绿」的测试
（`tests/test_v18_*.py` 7 个文件 + `tests/test_v18b_open_items.py`，共 42 例），HEAD 89d495b 的干净导出上这些测试全红。
**基线:** 89d495b 干净导出三版本 1259 passed ×3；本轮最终 tip 见下方「验证」。

**改了什么（按影响从大到小）：**
1. **B148 回测 context 实时状态**（`finhack/trader/backtest/engine/backtest_engine.py`）：`_process_event_sync` 每个事件分发前
   `_sync_context_state()` 把撮合中心的账户 / 持仓写回 `context['account']` / `context['positions']`。原来 `positions` 从不存在、
   `account` 恒为初始资金——按 README 写的策略从不卖出、每次调仓按 100 万下单再被「资金不足」拒掉（ma_cross 实测 0 笔卖出、
   3,919 次拒单，净值曲线其实是「首日买入后一直持有」）。**行为变化：读 context 的策略结果变（这才是策略本意）；不读 context
   的策略逐笔不变。** 判定：`tests/test_v18_context_state_sync.py`。
2. **B150 模拟盘宿主与回测同构**（`finhack/trader/unitrader/host.py`、`unitrader_trader.py`）：`_fh_context` 补 settings / account /
   positions；`get_quotes` 以 code 为索引、按 fields 裁列；策略 config 走 `strategy_config_from_args`。原来 context 只有
   `{current_dt, g}`、策略 config 固定 `{}`——README 式策略在模拟盘每天 KeyError、0 委托、rc=0。判定：`tests/test_v18_strategy_config_and_paper_context.py`。
3. **B151 命令行参数进策略 config**（`finhack/trader/vendor_common/base.py::strategy_config_from_args`，回测与 unitrader 共用）：
   `params='{json}'` 打底 + 命令行 key=value 覆盖。README 承诺的「top_n=10 universe=… 直接覆盖 config」此前不成立。
4. **B153 SQL 不写死库名**（`factorAnalyzer.py` / `default_trader.py` / `preCheck.py` / `default_server.py` 共 8 处）：
   `INSERT INTO \`finhack\`.\`表\`` → 不带库前缀，按 db.conf 的默认库解析。原来 db≠finhack 的项目里因子分析 / 回测记录写进别的库。
   生产 db=finhack，行为不变。判定：`tests/test_v18_no_hardcoded_schema.py`。
5. **B147 factor analys 透传日期 + alphalens 兜底**（`default_factor.py`、`factorAnalyzer.py`）：`analys` / `analys_all` 不再丢掉
   start_date / end_date（缺省近三年）；`alphalens()` 收日期、时间戳归一到日（原来 OHLCV 09:30 与因子 00:00 对不上）、
   排名类因子并列导致等频分箱失败时自动改等宽 5 档；MaxLossExceededError 不再冒成 traceback + rc=1。判定：`tests/test_v18_factor_analys_dates.py`。
6. **B152 模板常量补 KLINE_DIR / STRATEGIES_DIR**（`widgets/templates/empty_project/data/config/constant.conf`）+ dashboard 三处导入兜底：
   新项目 `/api/data_coverage` 等 500。判定：`tests/test_v18_template_constants.py`（模板必须定义代码 import 的每个常量名）。
7. **B154 模拟盘 get_quotes 未来函数**（`host.py`）：没有持仓的标的原来取整段行情最后一根（回测结束日价格），改为当前时间
   当日及之前的最后一根；buyhold 买满在模拟盘从「委托全拒」变成正常成交。测试并入 B150 文件。
8. **B157 `finhack trader show`**（`trader/default/default_trader.py`）：补 `__init__(args)`（原来加载器实例化直接 TypeError），
   `show()` 改为读 `data/backtest/<id>.pkl` 打印绩效摘要与最近成交。判定：`tests/test_v18_trader_show.py`。
9. **B156 策略中心单位**（`widgets/dashboard/dashboard.html`）：vendor / paper 行的 total_return 是百分数，与 native（小数）同列显示
   时大 100 倍（−12.54% 显示成 −1254%）。判定：`tests/test_v18_dashboard_hub_units.py`。

**模板新增：** `strategies/cn_stock/ma_cross.py`（均线交叉）、`ml_topn.py`（按模型预测选股，README 示例改写为可运行版本——原示例
第一行 import 就失败）；`buyhold.py` 改为默认按资金买满（留 2% 手续费余量），不再「100 股 → 净值一条直线」；
`args.conf [trader]` 补策略参数说明。

**文档：** README 重写；新增 `docs/安装.md`、`快速开始.md`、`命令行参考.md`、`Web界面.md`、`数据采集.md`、`因子.md`、
`模型训练.md`、`回测与策略.md`、`模拟盘与实盘.md`、`架构与扩展.md`、`常见问题.md`、`docs/README.md`；删除过时的
`回测引擎.md`（空文件）、`加载流程.md`、`加载流程-全.md`、`数据获取.md`、`因子计算.md`；`数据库与存储.md` 补自建 MySQL 导表结构。

10. **B143 akshare 取股票列表失败**（`collector/akshare/akshare_collector.py`、`core/loader/collector_loader.py`）：原来异常一路冒到命令行（整条 traceback +
    退出码 1）。现在说明原因与怎么办（网络 / 代理 / 限流，可手工提供列表文件）、`aborted` → 退出码 3、不请求任何行情、不写任何文件；
    Loader 的中止提示改为打印采集器给的 `abort_reason`。
11. **B144 `finhack check` 文件口径**（`check/default/default_check.py`）：采集库不存在 / 没有表时不再报「数据库不存在」，按 `data/market/kline/` 的行情文件
    填同一张对比矩阵（年目录数、抽样估算的记录数、起止日；标签写成「行情年目录数 / 行情记录数(估)」），股票列表按 `reference/<market>/<market>_list.csv`
    数（只记 info）；「股票列表仅 0 只」只在采集库里真有 astock_basic 表时才查。演示项目：67 分 → 100 分。顺手把市场统计结构抽成 `_new_market_stats()`
    （体检先查库后扫目录，文件模式补建的条目要用完整结构）。
12. **B145 `factor init` 跳过无行情标的**（`factor/default/baseFields.py`）：按股票列表取标的时先按「任一年份目录有该标的的行情文件」过滤，一句汇总
    （演示项目全市场列表 5929 只 → 5829 只跳过，日志 28,039 行 → 7 行）；一个文件都没有时不过滤，保留原来的「先采集」报错路径。
13. **B146 框架表自愈**（新 `finhack/library/schema.py`；`trainer/recorder.py`、`factorAnalyzer.analys`、`preCheck` 接入）：用到 auto_train / backtest /
    factors_analysis / factors_list / factors_mining / rqalpha 之前，缺的表按 `database/finhack_structure.sql` 自动补建（只执行 CREATE TABLE，
    dump 里的 DROP / SET 不碰；MySQL 不可达不记缓存、下次再试）。空库上 `trainer run` 实测：6 张表自动建好、训练记录入库、0 条 1146。
14. **B155 gplearn × scikit-learn ≥ 1.6**（`factor/default/factorMining.py::_gplearn_sklearn_compat`）：gplearn 0.4.2 的 SymbolicTransformer / Classifier 还用旧的
    `_more_tags`，且 BaseEstimator 排在 TransformerMixin 之前 → sklearn 1.6 取 tags 时 super() 没有实现者，`fit` 第一步就崩。入口处给三个估计器类补
    不依赖 super() 的 `__sklearn_tags__`、删掉 `_more_tags`（只影响 sklearn 的 check_estimator）。不动依赖版本。

**仍未修（文档里写明）：** alpha101 里依赖 `indclass` / `cap` 的 18 个因子；`factor mining` 不给 `stock25` / `stock300` 会 AttributeError；`reconcile` / `count` 只看采集库。

**验证:** 三版本全量 1296 passed ×3（1259 + 37）；演示项目端到端：factor init → alpha101 → trainer → ma_cross / ml_topn / buyhold 回测 →
三条模拟盘 → dashboard 18 页截图；空库 trainer run（B146）、全市场列表 factor init（B145）、文件模式 finhack check（B144）各实测一遍。

**怎么回滚:** `versions/v18-docs-fixes-20261215/` 里每个 `.before` 拷回原路径（文件名把 `_` 换回 `/`），删除新增的策略 / 测试 / docs，
重启 dashboard。B148 单独回滚会让「读 context 的策略」回到不卖出状态，不建议单独回。

---

## audit-v2-fix — 2026-12-12（快照于 `versions/audit-v2-fix-20261212/`）

回测引擎审计 v2 修复（审计报告 `~/.loadn-data/workspace/20261022_0204-9ad2/tasks/01-10月26日-02-53/artifacts/backtest-engine-audit-v2.md`，
修复报告同目录 `backtest-engine-audit-v2-fixes.md`）：P1 F10 费率双源 + P2 F1/F2/F9/F4 共五项，
每项独立 commit（分支 new：`2552962` F10 / `68563e7` F1 / `1affaf9` F2 / `297c8af` F4 / `efb43ee` F9）
+ 单测 + 突变检验（实现换回修前 → 锚定用例全红、对照用例全绿）。
**基线:** 改前 pytest 533 passed；ma_cross -4.1320% / -41320.32 / 20 笔（verify.sh 写死的
-4.1541% 锚自 d1f2334 起已过期，非本轮引入）；us factor_rt_us 净盈亏 -5.72 USD、hk factor_rt_hk
+96.38 HKD；期货探针 v3/v7/v12/v19 锚点在案。

**改了什么:**
1. **F10 最低佣金双源（P1）**（`finhack/library/market_context.py`）：hk_stock / us_stock 的
   `min_commission` 5.0→0.0，与 adapter 规则表对齐。MARKET_CONFIG.fees 经
   `backtest_trader._apply_market_defaults` 注入 settings，是撮合扣费的**唯一实际来源**——
   adapter 规则表的 0.0 从未进扣费路径，us 回测买 1 股 AAPL 单边被收 5 USD（万 3 应 0.06，
   高估 ~80 倍）。cn 系 5 元与 crypto 0 不动；券商实有最低佣金时 CLI `min_commission=` 覆盖。
   **行为变化：所有 us/hk 回测收益绝对值变（小额订单不再被 5 元兜底），对账 verdict 不变。**
2. **F1 get_quotes 第四路径可见性**（`finhack/trader/backtest/core/data_center.py::
   _quotes_from_preloaded`，仅该函数，hunk 级提交未裹挟同文件在途改动）：两处 `tlv <= time` →
   `_filter_future_data`（1m 严格 <；1d 日线收盘守卫）。月缓存是未过滤快照且返回 index=code
   绕过尾部「双重保险」→ 前三路径 miss 的边缘标的（timebased-only）拿到当根 bar（S2 漏网）。
3. **F2 撮合行情失败静默**（`…/engine/trade_center.py::try_match_orders`）：get_klines 抛异常 →
   WARNING（标的/频率/时间窗/异常摘要/受影响订单数），连续 ≥3 次升 ERROR，成功归零；空结果
   （窗口内无 bar）不算失败；单标的提取失败留 debug 痕迹。撮合语义零变化。
4. **F4 配股事件**（`…::handle_corporate_action`）：rights 在 gate 前显式分流——持仓打 INFO
   「配股不处理（回测视为放弃认购）」，不入防重复集合（原：无处理、无日志且标「已处理」）。
5. **F9 平今/平昨拆分计费 + 买入批次台账**（`…::_calculate_commission / _close_today_volume /
   _update_position_sync`）：买入批次台账全市场记账（含空头开仓）；卖出 FIFO 消费（T+1 维持
   「先扣 available 再 FIFO 冻结批次」原逻辑；T+0 新增直接 FIFO——此前从不记账，平今判定恒
   False）；平今量按与消费同序的 FIFO 计算，平今/平昨两段分别计费，min_commission 整笔只兜底
   一次。**平今费率未配置（conf/OrderCost 默认 0）或与平昨相同 → 整单按平昨费率、单次乘法
   （与历史逐位一致）**；显式配置 >0 且 ≠ 平昨才启用拆分（否则 crypto 当日回转会整笔免佣）。
   拆分顺序为 FIFO（平昨优先，与 API 默认 `close_today=False` 一致），非「平今优先」。

**判定规则:**
- 单测 39 例：`pytest tests/test_fee_consistency.py tests/test_quotes_fallback_visibility.py
  tests/test_match_data_failure_logging.py tests/test_rights_corporate_action.py
  tests/test_close_today_split.py`；pytest 全量 580 passed（工作树，含他人在途新增）/ 529 passed
  （仅提交态的干净 worktree）。
- 零漂移组（默认配置）：期货/永续探针 v3/v3b/v5/v7/v12/v19/v19b + ma_cross 完整日志在
  「修前 worktree / 修后 worktree / 真实工作树」三路归一化逐行相同；bugverify 在册探针
  v1/v2/v4/v6/v9/v11a-d/v17/v18/v20 修前修后逐行相同；cross_matrix cn_option/buyhold/1d
  MATCH 0.10bp 不变；crypto 1m（top10_cryptospot/swap_1m）、期货 short_hold/realistic、
  cn_stock realistic/momentum_topn/top10/comprehensive（914 笔级，native 产物 JSON 逐字节相同）
  的 native 与 bt 收益逐字相同。
- us/hk 组：cross_matrix 4 用例 + 对账 A/B 10 用例共 14 例 verdict/branch 零变化（MATCH 13 / KNOWN_DIFF 1），
  native 收益按最低佣金消失同向变化（如 top10_us_stock_1d -1.56%→-0.59%），gap 多数变小；
  invariant_checker 15/15 通过。

**已知未修（记档，见修复报告）:** ①`DataCenter.get_quotes` 缓存 miss 后直调
`data_interface.get_quotes`（library/data.py 分钟分支 `<= target_time`、1d +7 天窗）= S2 漏网的
第五路径（公共 DataInterface API 语义，未动）；②`_execute_trade_sync` 持仓不足缩减分支
`trade.amount` 未按缩减后数量重算；③adapter 规则表佣金率与 MARKET_CONFIG 口径差（us 0 vs 万 3、
hk 千一 vs 万 3，属用户口径选择）；④verify.sh：ma_cross 锚过期、v2b/v8/v13a/v13b/v14/v16 探针
策略未部署到 demo_project（full 档基线即红）；⑤top10_cn_future_1d native 侧同代码连跑成交笔数
7/8/9 波动（既有非确定性）；⑥cn_stock_1d_realistic / momentum_topn 在仅提交态即 MISMATCH
（unexplained，修前修后同值）。

**回滚:** 五项均为独立 commit——按需 `git revert <hash>`（单项或多项）；或
`cp versions/audit-v2-fix-20261212/*.before 回原路径`，删除 `NEW_FILES.txt` 所列文件。
常驻服务（finhack server / dashboard）重启后加载。

---

## strategy-fix-S1S2S3 — 2026-12-12（快照于 `versions/S2S3-deadcode-adj-20261212/`）

策略模块审查修复（审计报告 `~/.loadn-data/workspace/20261022_0204-9ad2/tasks/08-11月04日-18-42/artifacts/strategy-module-audit.md`，
S1 未复权信号 / S2 无数据代码卡死 / S3 陈旧因子值 / S4 PIT 口径标记 / S5 北交所换码）。
**基线:** 改前 pytest 533 passed；strategy_matrix 7 策略 native（ma_cross 20 笔 -4.132%、momentum_topn 25 笔
-0.9679%、cn_stock_1d_realistic 103 笔、comprehensive **900s 超时 FAIL**、cn_fund_test、cn_future、donchian）；
bugverify all 54 条 VERIFY 行；cross_matrix native ma_cross 18 笔 +2.1788%。

**改了什么:**
1. **#13 timebased 回退对「无数据代码」的退化**（`finhack/trader/backtest/core/data_center.py`）：
   data_interface 返回空时原实现对窗口内每个日文件整表 `pd.read_csv`（cn_stock 1m 单文件 95MB/0.51s，
   月窗口 ≈11s/码）且回退仍空时不留任何痕迹——未上市新股/北交所 920 换码段这类死代码每次查询重来一遍
   （simple_1m_strategy 1m 回测第 2 天即卡死，RSS 35GB）。新增：`_tb_day_codes` 日文件码集备忘
   （(路径,mtime,size)→code 集合，有界 LRU 128，只解析 code 列）+ `_tb_candidates` 预检（目标码不在任何
   日文件 → 跳过整表解析）+ `_tb_record_missing`（回退后仍无数据且窗口完整覆盖整月 → 记入月负缓存，
   与回写路径同语义；单日/部分窗口不登记）。timebased-only 标的（#13 原用例 cn_option）路径不变。
2. **策略级信号复权口径**（data_center.py + `trader/backtest/backtest_trader.py`）：
   `get_klines` 默认 `adj_type='none'` 且无全局兜底，85/161 策略文件的信号算在未复权价上（ma_cross 默认池
   十年 167 个信号不一致标的日 100% 落在除权后窗口）。新增 `set_signal_adj_type()` + `get_klines_for_strategy()`；
   backtest_trader 把 `strategy.get_klines/get_kline` 绑到后者——**不带 adj_type 的策略查询继承策略口径，
   引擎内部撮合/涨跌停/盯市仍直接调 get_klines 永远原始价**（曾试改 get_klines 缺省值，会波及 9+ 处
   引擎内部不带参调用，已撤回）。默认 'none'，零行为变化。
3. **策略库**（`demo_project/strategies/`，git 外）：`simple_1m_strategy`（配置默认）选股池由
   `get_stock_list()[:500]`（代码表按上市时间倒序=「最新上市 500 只」，2024 年 425/500 无数据）改为
   PIT 在市池+起始年有行情+确定性采样，信号走前复权（`params='{"signal_adj_type":"none"}'` 可回退）；
   `AITopNStrategy` 与 `rsel_pred/lowpe/rsi` 选股由 `groupby('code').last()` 改为最新截面
   （`universe_utils.latest_cross_section`，AITopN 留 `selection='last'` 还原旧行为）；
   `universe_utils` 新增 `filter_data_available` / `latest_cross_section` / `clear_pit_caches`，
   `listed_filter` 在 list_date 缺失率>5% 时标记 `listed_filter_partial`（cn_fund 87.2%，行为不变只改标签）；
   13 个策略补显式 `__strategy__` 导出（与原类名扫描回退逐文件核对一致）；3 个文件补 level；README 重生成。

**验证（修复后 vs 基线，除声明项外逐字一致）:** pytest 577 passed / 3 failed——3 失败为兄弟任务 01:34 新建的
红测 `test_close_today_split.py`（TradeCenter 平今手续费算术，基线时不存在，与本次改动无关；本次新增
`test_data_center_timebased_fallback.py` 8 例全绿）；PIT 单测 12→16 全绿；ma_cross 原生回测**逐笔成交一致**
（20 笔 -4.132% 期末 958,679.68）；bugverify 54 行一致；cross_matrix native 一致；rsm 三格 native 笔数一致
（5/15/24）。声明项：comprehensive_test_strategy **900s 超时 FAIL → PASS**（749 笔；其随机池含死代码，修复后
日志 170 条码集预检跳过解析）；cn_fund_test 1207→1212 笔属运行间非确定性（未设种子 `random.shuffle`，
同代码三跑 -12.88%/-8.59%/-15.08%）。实跑：simple_1m_strategy 4 日 1m 由「第 2 天卡死」→ 354s 完成 rc=0；
AITopN 2021-2023 陈旧预测 293/3330（8.8%）→ 0，累计收益 -57.08% → -48.48%。
**未尽:** DataInterface 对「全是死码」的查询走 flat parquet 兜底（实测 72s/37.7GB/次，`library/data.py`
`_load_codebased_klines` 兜底段）——不在本次批准范围，建议同款码集预检；北交所 920 换码别名闸门未达标
（规则映射唯一率 72.8%<95%），停在评估未接入取数链路。
**KEEP 判定（观察窗 ≥5 天）:** 1m 回测日志不再出现成片的「读取…数据失败」+ 无 900s 超时的 comprehensive；
默认策略选股池 100% 有数据；AITopN/rsel 调仓日志无「因子样本不足」激增。
**ROLLBACK:** `cd /mnt/ssd2/finhack-dev/finhack && cp versions/S2S3-deadcode-adj-20261212/<file>.before <原路径>`
（data_center.py / backtest_trader.py 两个文件）；策略库侧用各文件内保留的口径参数回退
（`signal_adj_type=none` / `selection=last`），或恢复 strategies/.versions 快照。常驻服务（dashboard）需重启加载。

---

## storage-cache-fix — 2026-12-11（快照于 `versions/storage-cache-fix-20261211/`）

存储与缓存模块审计修复（审计报告 `~/.loadn-data/workspace/20261022_0204-9ad2/tasks/05-11月04日-18-38/artifacts/storage-cache-audit.md`，
S1–S9 实证缺陷）：**1m 回测不再看到未来 bar / 请求复权不再静默返回未复权价 / Parquet 缓存中断不再静默丢数据**。
流程：红测证诊断（修复前 15 红）→ 修复 → 红测全绿 + 全量回归 + 真实数据对拍。

**改了什么:**
1. **S1 Parquet 缓存「中断恢复」静默丢数据**（`finhack/kline/default/default_kline.py`）：
   中断不再写 `.recovery` 断点（原「断点续传」只写剩余文件，60 个 code 中断重跑只剩 10 个，
   且 mtime 变新永不重建）；恢复分支遇旧残留 `.recovery` 改为**全量重建**；重命名前用
   `iter_batches` 只读校验「行数==累计读取行数且 code 数==成功读取的 CSV 数」，不一致拒绝替换目标；
   `_verify_parquet` 改取样校验（原为取 10 行样本整表读入数 GB）；`_append_to_parquet` 改
   `.merge.tmp` + `os.replace` 原子替换（原直接覆写目标，中途失败损坏缓存）。
2. **S2 1m 快速路径返回未来 bar**（`finhack/trader/backtest/core/data_center.py`）：
   价格字典/日级缓存/月缓存三条快速路径统一「严格 < 回测时间」口径（bar M 收盘于 M+1，
   分钟 M 只能看到 ≤M−1 的 bar；键与窗口平移到上一分钟）；删除「首根 K 线」fallback
   （盘前 09:20 拿到 09:30 bar 的 close 1.671、10:13 拿到当根 1.666 的实证）；撮合
   `get_minute_prices` 同口径 + `_loaded` 防递归（删 fallback 后防死循环）+ 修掉月缓存缺失时
   `return {}` 短路（既有缺陷：兜底链路不可达，首次调用永远空手而归）。
3. **S3 1m 快速路径忽略 adj_type**（同文件）：新增 `_adj_skips_fast_path`——复权请求跳过
   只存原始价的价格字典/日级缓存（get_quotes 两条快速路径与 get_klines 日级分支四处守卫），
   落到已按 `@front/@back` 分键的月缓存/DataInterface 复权链路（修复前 back 请求返回
   11.45 未复权价，真值 220.64）。
4. **S4 get_klines 不按请求时间过滤**（`finhack/library/data.py`）：入口统一按请求时间
   精确裁剪（时区归一后与请求同钟面可直接比较，覆盖 timebased/CSV/回退全部路径）；
   CSV 路径去掉 `normalize()` 整天放宽。修复前 6 分钟窗口返回 14,400 行（crypto 越界 8h54m）。
   **S4 配套（验证阶段发现并修复的自引入回归）**：`DataCenter.get_klines` 把加载结果原样回写
   月缓存，而月缓存自愈只按日期粒度判定——S3 守卫 + S4 裁剪叠加后，「1m 复权」窄窗口首查
   会把回测当日截断在首查时刻写进月缓存，同日更晚的宽窗口查询命中月缓存丢中间 bar
   （实测 10:13 首查后 11:00 再查只到 10:13，丢 10:14~10:59）。修复：加载窗口右端落在
   回测当日时扩到当日末尾（月缓存对回测当日始终是完整快照，历史日仍精确裁剪；返回策略前
   仍由 `_filter_future_data` 截断，无未来函数）。
5. **S5 Parquet 精度**：写入端（`default_kline.py`）价格列 float64（原 float32，dtype 随
   code 数漂移且污染撮合/账务）；volume 按市场区分——crypto 保 float64 小数（原取整把
   BTCUSDT 0.28~0.49 写成 0），整数股数市场仍取整 Int64；读取端（`data.py`）对存量
   float32 parquet 价格列兜底 `astype('float64')`。**存量 parquet 未重建**——旧文件靠读取端
   兜底，彻底生效需按年重建（`finhack kline cache market=… freq=… year=… --force`）。
6. **S6+S8 复权基准与性能**（`data.py::_apply_adjustment`）：首/末因子从本查询已加载的
   symbol_adj **按日期排序**取（原按文件行序 `iloc[0]`，cn_stock_adj.csv 2000 年前是后补行，
   788/6178 个 code 后复权价被等比低估 1.1~9 倍）；去掉每标的 2 次重复全表调用（1874 万行
   copy+isin，实测 0.3s/标的）。
7. **S7 日历**（`data.py::get_trading_calendar`）：`is_open==1` 过滤移出日期分支——无日期
   参数不再返回 3,864 个周末；带日期行为不变。
8. **S9 缓存对象别名**（`data.py::get_klines/get_quotes`）：缓存命中返回 `.copy()`，先完成
   索引修复与 dtype 优化再入缓存（原 put 原对象后被就地改、命中直接返回缓存对象，调用方
   就地修改即污染缓存）。

**判定规则:**
- 红测：`pytest tests/test_storage_cache_fix.py`（17 用例：S1 中断重跑 60 code 不丢 ×2、
  S2 盘前/当根/撮合/月缓存 ×4、S3 复权 ×1 + 同日窄→宽窗口不截断 ×1、S4 timebased/CSV ×2、
  S5 crypto+guard ×2、S6 前后复权基准 ×2、S7 日历 ×2、S9 污染 ×1；修复前 15 红 1 绿，
  月缓存截断回归在仅含 S1–S9 修复的版本上为红）。
- 回归：全量 `pytest tests -q` 533 passed 全绿（修复前基线 490 passed；增量为本任务红测
  17 + 并行任务新增用例，无失败）。
- 真实数据对拍（`work/verify_real_fix.py`，只读，159218.SZ/000001.SZ/600881.SH 真值直读
  日文件与复权表，12/12）：盘前回落前日收盘、10:13 只见 10:12 bar（1.671）、撮合同值、
  back=220.64 与 DataInterface 真值一致、S4 裁到 360 行、parquet 价格 float64、
  日历无周末、40 只复权加载 <10s、缓存不被污染。
- 边界用例（`work/verify_edge_cases.py`，8/8）：午休/非整分钟回溯、**crypto 00:10 不取当日
  08:00 未来首根**（审计中仅推断，此处实证）、真实数据同日窄→宽不丢 bar、整天请求不变、
  日线盘中只见 T−1、策略 API 日历无周末。
- 写入端（`work/verify_cache_cli.py`，真实 CSV 沙盒，11/11）：crypto volume 小数保留
  （源 992 行 <0.5，输出 0 行被写成 0）、逐值无损、append、旧 float32 文件 append 回退
  全量重建、中断后重跑全量。
- **修复前后回测对照**（隔离项目，修复前包取自 `versions/…/*.before`）：日线
  `cn_stock_daily_test` 策略输出 **883/883 行逐字一致**；1m `cn_fund_1m_test` 自测通过数
  相同、ERROR/Traceback 均为 0、WARNING 186→157，成交 504→495 笔（取价由当根 bar 改为
  上一根已收盘 bar 的连锁结果）。验证报告见
  `~/.loadn-data/workspace/20261022_0204-9ad2/tasks/05-11月04日-18-38/artifacts/storage-cache-fix-verification.md`。
- **已知行为差异**：①1m `get_klines` 返回窗口可含前一交易日尾盘段（DataCenter 既有
  lookback；修复前复权请求误走日级缓存而未显现，back 与 none 行数可不同）；②复权
  `get_quotes` 改走月缓存慢路径（25 标的 6ms/次 vs 快速路径 0.2ms）；③引擎「智能加速」
  在无挂单时段跳过 bar 事件，`handle_bar` 调用次数随挂单状态变化（既有机制）。
- **已知未决**：①存量 Parquet 仍为 float32/Int64 schema，按年 `--force` 重建后才完全符合
  S5 写入端修复（读取端已兜底 float64；crypto volume 在旧文件里仍是取整值）；②S14（盘前
  get_klines 返回当日首根，自述含 10~30 分钟前瞻）与 S16（DataInterface.get_quotes 回溯取
  bar）为审计低危项，本次未动，盘前 get_quotes 现回落到前日收盘（历史价），不再给当日
  未来 bar；③月池含当月无数据标的时反复「标的覆盖不全」重载为既有问题（S11/S13），未动。

**回滚:** `cp versions/storage-cache-fix-20261211/*.before 回原路径`，删除 `NEW_FILES.txt` 所列文件。

---

## exec-fix — 2026-12-11（快照于 `versions/exec-fix-20261211/`）

评审驱动全面修复（评审报告 `~/.loadn-data/workspace/20261022_0204-9ad2/tasks/06-11月04日-18-41/artifacts/dec-review-20261210.md`）：
M8/M10 实盘链 2 处放行前必修 + M5 训练 1 处关键缺口 + bool 字符串陷阱根治 + 次级 9 项。

**改了什么:**
1. **超时重发双单风险（实盘，最高优先）**：`query_by_client_order_id` 此前经 `refresh_orders()`
   走默认缓存读——30s Redis 盲窗内 NOT_FOUND 假阴性，叠加 executor 重发换新幂等键 → 真实双单。
   现 `refresh_orders(refresh=True)` 强制回源并内置 3 次退避重试（channels.py:815-845）。
2. **撤单失败静默吞（实盘）**：executor `_classify` 撤单异常/返回 False 静默 pass 后按成功归档，
   残量继续成交则账实漂移无告警 → 显式 `CANCEL_FAILED` 结局（executor.py:273-293）。
3. **UNKNOWN 状态误撤**：状态不可知（查单失败兜底）不再当在场单撤掉，改 `TIMEOUT_SUSPECT`
   人工接管（executor.py:296-303）。
4. **查单失败 note 误写**：查单对账失败时 note 保留真实原因，不再被误写为「通道无查单能力」
   （executor.py:258-262）。
5. **risk_monitor 重启回填**：持久化 halted 后 executor.halt_open 同步恢复（旧：重启后「停止开仓」
   失效到下一次 check）；`classify` equity≤0 有峰值时判 halt（旧：normal——归零权益反而触发
   「回撤修复」解除熔断）（risk_monitor.py:59-63,88-100）。
6. **paper run_id 防撞**：秒级时间戳加微秒+随机后缀，同秒并发不再互撞目录
   （paper_ledger.py:52-66；显式传 ts 保持确定性）。
7. **daily 推理口径漂移（训练关键缺口）**：日更推理未回放训练 processors 链（processors 训练的
   模型特征口径漂移，预测静默劣化）——从 auto_train.config_json 提取并回放（daily.py:150-161,
   77-96）；同时去掉 fillna(0)（对齐训练保 NaN 语义，P1-B6；sklearn 分支保留 fillna(0) 与
   SklearnTrainer.pred 一致）。
8. **bool 字符串陷阱根治（与 64105ff 同族）**：append_args 的 conf/CLI 值经 `_coerce_bool_like`
   统一转换（仅精确 'true'/'false'，大小写不敏感，其余原样）——实证危害：kline cache 配置
   append=false 仍走 append 短路，对已存在 parquet 的年份重建静默无效（core.py:94-111,136-141）。
   akshare 契约测试断言随语义更新（with_adj 'true'→True，_as_bool 本就兼容）。
9. **recorder JSON 有损转义**：`.replace("'", '"')` 改写内容里的单引号字符（数据有损）→
   `_json_sql_safe`（ensure_ascii + 单引号转 u0027 转义，json.loads 无损还原，SQL 字面量安全）
   （recorder.py:27-39 + 四调用点；monitor.py 同步）。
10. **rolling 落盘验证**：saveFactors 吞错无失败信号 → 落盘后回读抽验，失败置 save_failed
    （rolling.py:214-225）。
11. **次级**：monitor lag_days=0 falsy 误伤落 NULL（显式 None 判断）；lookout_days→
    lookback_days_values 拼写修正（留旧名别名）；daily 裸 except 打日志；evaluate 死代码清理；
    search va_times 死变量清理 + 共享实例单线程约定注释。

**验证阶段补修（2026-12-11，C1 影响面动态实测）:**
12. 以 `_coerce_bool_like` 开/关对照跑生产 conf 的 13 组 CLI 命令：**真实被转换的键仅 3 个**
    （`append`/`force`@kline、`replace`@trainer+trader）；`background` 是 argparse store_true
    原生 bool（与 C1 无关）；`simulation_mode` 经 merged_config 直读 conf 不经 append_args（安全）。
    三键下游全扫发现两处 `.lower()` 对真 bool 崩——已修：tushare `_handle_quality_warnings`
    （CLI `auto=true` 裸写法触发）、default_trader `run()` 的 replace 判断（vendor=default 路径）。
13. **行为变化须知**：trainer `replace` 旧值 'False' 为 truthy → 缓存命中分支从未生效
    （每次 `trainer train` 都强制重训）；修复后 conf `replace=false` 按意图生效——**同参数
    重跑默认命中已有模型跳过训练，需重训显式传 `replace=true`**。

**判定规则:**
- 新增 31 例：`pytest tests/test_executor_lifecycle.py tests/test_risk_monitor_paper.py tests/test_fix_batch_20261210.py`
- 全量：**513 passed**（基线 490）；bugverify 8 探针 all 跑通且语义逐项核对（v1 未来函数/
  v2 跌停拒卖/v3·v3b 5bp/v4 做空准入/v5 限价不成交/v6 除净/v7 盯市差额常数）——
  append_args 改动触及所有 CLI，探针是行为回归的主防线。
- 行为兼容：outcome 新值 CANCEL_FAILED/TIMEOUT_SUSPECT 无外部枚举依赖（仅进报告 by_outcome）；
  akshare `_as_bool` 对真 bool 本就兼容（契约测试断言随语义更新）。

**回滚:** `cp versions/exec-fix-20261211/finhack_*.before 回原路径`（`_` 还原为 `/`），
删除 NEW_FILES.txt 所列三个测试文件。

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

---

## leak-guard-fix — 2026-12-12（快照于 `versions/leak-guard-fix-20261212/`）

M4-1 防泄漏引擎审计修复（审计报告 tasks/03 artifacts/factor-system-audit-20261211.md P0+P1）。

**改了什么:** ①面A 静态层：`_assert_factor_domain` 扫描前 `$`→`_S_`（原对含 `$` 公式 ast.parse 必
SyntaxError 直接 return，负期扫描从未对生产公式生效）；扫描名单 shift/delay 扩入 delta。
②面B 运行期：`delta()` 加与 delay 同款负期守卫（原直接 groupby.diff 不经守卫——`delta($close,-1)`
真实前视泄漏，第 0 行用到明日价）。③P1：`_CURRENT_DOMAIN` 进程级列表改 threading.local
（dashboard 多线程下 label/factor 域串扰）。label 域 delta/delay 负期对称放行（_domain 契约不变）。
**为什么做:** 防泄漏承诺对真实公式失效；生产 292 公式负期零命中（库干净）但防线为零。
**基线:** 修复前 `delta($close,-1)` 值 [-1,-1,-1,-1,-1,nan]（泄漏）；静态层对 `$` 公式全放行；
selftest 四条均为 shift/delay/fwd 无 delta。
**KEEP 判定:** test/test_leak_guard.py 全绿（修复前红≥6）；selftest/M5 23/engine tests/verify_p1 10
全过；292 公式 _prep_formula 全放行；修复前后 20 公式数值 allclose。
**ROLLBACK:** `cp versions/leak-guard-fix-20261212/alphaEngine.py.before finhack/factor/default/alphaEngine.py`
+ 重启 dashboard。
**冒烟/验证（2026-12-12 01:37-02:10 实测，全过）:**
- test/test_leak_guard.py（新，14 例）：**红测**（对 .before 快照独立加载）FAIL 8——静态层 4 +
  delta 运行期 2 + 线程安全 1（真实泄漏方向 a=OK b=OK）+ mp 1；**绿测** 14/14。
- 回归套件：labelEngine._selftest OK；test/m5 23/23；test_alpha_engine_fix 4/4（含真实数据跨年
  computeAlpha 105 万行）；test_factor_cross_market 4/4（hk/crypto）；verify_p1 10/10；
  registry 快照 alpha 292 条算子/inputs/hash diff 0。
- S7：cn_stock alpha 292 条 _prep_formula 全放行；全市场 alphalist 14 文件 1653 行负期零命中。
- S8：修复前后 20 条生产公式（alpha191/101 各前 10，22 算子覆盖）NaN-aware allclose 20/20。
- 顺带修复：test_alpha_engine_fix.py / test_factor_cross_market.py 的 mock 缺 loadFactorsAuto
  （computeAlpha 自市场适配起改调生成器，两测试此前恒失败——BEFORE/HEAD 同报，非本次回归）；
  补 `loadFactorsAuto` 生成器 mock 后恢复有效。P0-0.1 的 status 契约让该陈旧 mock 一眼可诊。
- 探针细节：`delta($close,0-1)` 算术负数静态放行、运行期 delta 守卫兜底拒（设计如此）；
  label 域 delta/shift 负期对称放行且值正确（labels.py 'mv' 契约不变）。

**结果（回填）:** KEEP——修复有效（红→绿）、零回归（数值 20/20 + 既有套件全绿）。

## ml-trainer-review-fix — 2026-12-19（快照于 `versions/ml-trainer-review-fix-20261219/`）

ML 训练模块整体审查修复（审查报告任务 07 `artifacts/ml-trainer-code-review.md`）。

**改了什么:**
P0 断链（两处，同一条链路）：`Trainer.getPredData` 被 9 处调用点以旧式 3 位置参数
`getPredData(model_id, start, end)` 调用（框架 `trader/default/function.py:load_preds_data` + 项目内
qmt/sim/miniqmt/testmodule），对 5 必填签名必 TypeError；且返回 MultiIndex 帧而 `pred()` 用
`df[['code','time']]` 取列 → KeyError。现 getPredData 内部识别旧式调用并纠偏（首参 32 位 hex）、
market/freq 缺省取 global_var.args、返回带 time/code 列的帧；`load_preds_data` 改显式关键字调用并按
`auto_train.algorithm` 分派 lgb / sklearn（rolling run 给明确报错指向 pred 因子）。
P1 七项：①推理口径统一——getPredData 对 config_json 非空的新模型保 NaN 并回放训练期 processors
（历史 0 填充模型保留 fillna(0) 旧行为）；②processors 回放新增 MultiIndex 面板入口
`run_processors_panel`（原直接传 MultiIndex 帧给 cs_mad/cs_ranknorm/ts_zscore 必 KeyError），
ts_zscore 标 `stateful=True`，日更遇之 skip 并写明原因；③monitor lagged IC 放开 `shift<=3` 限制
（主流 shift=5/10 模型此前永无 IC 监控）；④search 目标由全验证集「池化 spearman」改为逐日 rank IC
（原口径被牛熊日截面水平差主导，与 best_valid_rankic 名实不符）；⑤移除 norm 半成品（train 不做 /
valid 做 / pred 全期统计三口径分叉）；⑥auto_train 入库失败 run 标 `degraded` 而非 `ok`；
⑦model_id 拼 SQL 前过 `recorder.assert_model_id` 白名单（DB 门面无参数化）。
P2：早停键名兼容 `early_stopping_rounds`；入参日期统一 `_norm_date` 剥 '-'；`auto_train.param` /
rolling param 走 `_json_sql_safe`；monitor `_lagged_ic` 收益列名 close→ret、异常与落库失败不再
`except: pass`；`extract_processors` 上收 processors.py（daily 与 getPredData 共用）。

**真实数据实锤的隐藏 bug（审查读代码未发现）:** `monitor._lagged_ic` 的
`df[df.index.get_level_values('time')==t0]['close']` 布尔筛选后 MultiIndex (time,code) 两层都保留，
`c1/c0` 按索引对齐时两边 time 不同、交集为空 → 全 NaN → 恒 `len(j)<30` 返回 None——**lagged IC
在真实数据上从未算出来过**（单测桩掉本函数时看不出来）。改 `xs(level='time')` 取截面。

**为什么做:** 用户要求「按审查建议修复，充分验证，确保不引入回归」。

**基线（修复前）:** 新增回归测试 `test/m5/test_m5_review_fixes.py` 31 红 / 2 绿；
pytest 全量 2 failed（test_oob_hardcoded_paths 两例，环境既有）/ 1535 passed / 5 skipped。

**KEEP 判定:** test_m5_review_fixes **36/36**；既有 test_m5_units 23/23；labelEngine / labels /
processors / recorder 四套 selftest OK；pytest 全量修复后 **2 failed / 1535 passed / 5 skipped
——与修复前逐项相同，零回归**。

**冒烟/验证（2026-12-19 真实数据）:**
- load_preds_data 函数级：真实 lgb 模型 29c750df 旧式调用端到端推理，返回含 pred/time/code 且非常数；
  sklearn 模型分派到 SklearnTrainer.pred。
- 两条推理路径口径：getPredData→pred 与 pred_daily 对 5577 只票逐票对照 **max|A−B| = 0.0**
  （临时开 daily_pred、dry_run、验完恢复）。
- monitor：shift=5 的两个 rolling 模型 lagged IC 首次算出（−0.032 / +0.103）。
- search 2-trial（300 票真实数据）跑通，best_valid_rankic=0.0111。
- rolling 日更：12-10 批的 train_windows 最新窗文件定位对两个 rolling run 均有效（审查报告
  P1#3「rolling 无法日更」为误判，已撤回）。

**未能按原计划验证:** default vendor 旧风格回测——`demo_project/strategy/` 与 `examples/` 已不存在，
无策略文件即 exit 2；项目内 `trader/{qmt,sim,miniqmt}/function.py` 在 import 阶段因
`finhack.library.mydb` 缺失而不可加载（既有、demo_project 禁改，另行处理）。

**ROLLBACK:** `cd /data/ssd2/finhack-dev/finhack && for f in versions/ml-trainer-review-fix-20261219/*.before;
do cp $f <对应路径>; done`（11 文件：trainer/ 10 个 + trader/default/function.py）+ 重启 dashboard。
注意：带横线日期入参现在规范化后参与 hash，与旧写法训练的同参模型 hash 不同（WebUI 一直传
无横线日期，不受影响）。

### ml-trainer-review-fix 续 — 旧宿主 function.py 副本下线（2026-12-19，用户裁决选项 0）

**改了什么:** demo_project（非本仓）内三份旧版实盘宿主副本 `trader/{qmt,sim,miniqmt}/function.py` 归档至
`demo_project/trader/_archive/{qmt,sim,miniqmt}_function.py.legacy-20261219`（附 README + 归档前 md5）。
原位置不再有该模块——效果等同下线；因 demo_project 不在任何 git 仓库下（物理删除不可恢复），采用
`.legacy` 后缀归档而非删除，`mv` 回去即可还原。
**为什么做:** 三份副本 `import` 即失败（`finhack.library.mydb` 自早期提交 eb1f4e3 起已不存在），且其
`load_preds_data` 含本条目已修复的 P0 断链；用户裁决「迁移到框架版 function.py，下线项目级副本」。
**冒烟（import，每个对象独立子进程）:** 归档前 旧副本 3/3 FAIL(mydb)、引用方 9/9 FAIL（6 mydb + 3
`finhack.library.class_loader` 缺失）；归档后 旧副本 3/3 FAIL(module not found)、引用方仍 9/9 FAIL
（失败点前移）——**无任何模块由可用变为不可用**；框架版 `load_preds_data` 端到端归档前后一致
（33464 行，pred_std 0.005150146128896241）；test_m5_review_fixes 36/36。
**不在本次范围（遗留）:** `qmt/ sim/ miniqmt/` 其余文件与 `trader/rqalpha/rqalpha_trader.py` 同根因断链
（mydb / class_loader），未动；`--vendor=qmt|sim|miniqmt` 本就不可用，下线后报模块找不到。
**ROLLBACK:** 见 `_archive/README.md`（三条 mv）。

### ml-trainer-review-fix 续二 — 旧版实盘宿主整组归档（2026-12-19，用户裁决选项 0「整组归档」）

**改了什么:** demo_project（非本仓）内 `trader/{qmt,sim,miniqmt}/` 三个目录的全部文件（13+12+12）+
`trader/rqalpha/rqalpha_trader.py`，共 38 个文件（191,829 字节），镜像移入
`demo_project/trader/_archive/legacy_hosts_20261219/<原相对路径>.legacy-20261219`（附 `MANIFEST.md5` /
`MANIFEST.files.tsv`；`__pycache__` 一并移入）；`trader/{qmt,sim,miniqmt}` 移空后 `rmdir`。全程只 `mv` 不删，
文件内容与 mtime（2025-07-25）未动，md5 38/38 核对一致。
**为什么做:** 同根因断链——宿主入口第 3 行 `from finhack.library.class_loader import ClassLoader`（已被
`finhack/core/loader/class_loader.py` 取代）、`calendar.py`/`rqalpha_trader.py` 依赖已不存在的
`finhack.library.mydb`。归档前冒烟 38 个模块 19 个不可导入（含全部宿主入口），可导入的 19 个只是无业务依赖的
叶子（`__init__/client/context/dictobj/qmtClient/qmt_pb2*`），框架、test、demo_project 其余目录、finhack-dc
均无外部引用（`mysql_project/` 有同款副本；本仓项目模板里的 qmt/sim/miniqmt 是**另一套**，见文末更正）。
**顺带修正的一处遮蔽:** `ClassLoader.get_module` 项目级优先，`finhack trader run --vendor=rqalpha
--project_path=<demo_project>` 一直加载到旧 `rqalpha_trader.py` 并在 import 处崩——本仓
`api/functional.py::backtest_vendor_subprocess` 的注释正是为此绕开 CLI。归档后 CLI 落到框架自带的
`finhack/trader/rqalpha/rqalpha_trader.py`（finhack env 实测到达其策略文件检查）。
**冒烟（每个对象独立子进程；CLI 用不存在的策略名，只会早退）:** 归档后 38/38 module not found（预期）；保留件
`trader`、`trader.rqalpha.append_code` 前后均 OK；CLI `--vendor=qmt|miniqmt` 从 rc=1 `class_loader` traceback
变 rc=2「没有供给侧」提示，`--vendor=sim` 前后同为 rc=2，`--vendor=rqalpha`（finhack-dev env）从 traceback
变框架「外部引擎 rqalpha 没有安装」提示；对照 `--vendor=backtest` 前后逐字相同（策略不存在 rc=1）；框架版
`load_preds_data` 前后一致（33464 行，pred_std 0.005150146128896241）；test_m5_review_fixes 36/36；冒烟期间
demo_project 零新增文件。还原演练（临时目录、README 原样命令）：38/38 md5 一致。
**未处理（用户裁决 2026-12-19 晚）:** `trader/rqalpha/append_code.py` 保留（孤儿但不碍事）；`mysql_project/` 同款副本不动。
**更正（同日晚，执行裁决前核实）:** 本条初版写「本仓项目模板 `widgets/templates/empty_project/trader/{qmt,sim,miniqmt}`
是同一套断链代码、`finhack init` 仍会复制进去」——**错了**，那是按 grep 命中的同名 import 结构推的，没逐文件核对。
核实（md5 逐文件比对 + 用模板真实新建项目冒烟）：模板这 40 个文件里 33 个与 demo_project 归档件 md5 相同，7 个不同——
三份 `*_trader.py`（2026-02-03）已迁到现行 `finhack.core.loader.class_loader`，三份 `calendar.py` 已迁到 `finhack.library.db.DB`，
`miniqmt/context.py`（2026-12-15，R14 基准修复）；模板里**没有** `mydb` / 旧 `class_loader` 依赖。它们是 v20 B173「按决定保留」
的旧宿主（`tests/test_v20_strategy_dirs.py`、`test_v24_code_gaps.py` 锁住目录存在，`test_r14_backtest_fixes.py` 读模板
`miniqmt/context.py`）。实际状态是「能 import、跑不起来」：新建项目里 `finhack trader run --vendor=qmt|miniqmt` 加载宿主成功，
但 `QmtTrader()/MiniqmtTrader()` 无 `__init__(args)`，与 BaseLoader 契约不符 → `TypeError: … takes no arguments`，且进程
**rc=0**；`--vendor=sim` 因宿主文件名 `qmt_trader.py` 不合约定不可达；三份 `function.py` 与 demo_project 归档件 md5 相同
（仍含本条目已修的 P0 `load_preds_data` 写法）。用户随后裁决移除——**已执行**，见顶部「legacy-template-hosts」条目（推翻 B173 的依据与找回办法在那里）。
**ROLLBACK:** 见 `_archive/README.md`（一段 for 循环 mv 回 38 个文件 + `md5sum -c` 校验）。

## audit-v2-followup — 2026-12-19（快照于 `versions/audit-v2-followup-20261219/`）

回测引擎审计 v2 的遗留项按用户裁决收口：P3 缩减分支、verify.sh 重锚、探针补部署、hk/us 佣金率口径；
F9 平今/平昨拆分顺序保持现状（FIFO、平昨优先，与 API 默认 close_today=False 一致），不改。

**改了什么:**
- P3（`5a347d6`）：`_execute_trade_sync` 期货/合约「持仓不足缩减卖出量」分支的 fill_amount / tax 按实际成交量
  重算——此前 trade.amount、order.filled_amount、avg_fill_price 按申请量虚高，trade.tax 与实扣 total_cost
  口径不一致（现金结算走 trade.volume，不受影响）。tests/test_sell_reduce_recompute.py 3 例（修前 2 红）。
- hk/us 佣金率向 adapter 规则表对齐（`534bc42`，F10b）：`MARKET_CONFIG` 的 hk open/close 万 3 → 千一
  （HKStockMarketAdapter stock 0.001）、us 万 3 → 0（USStockMarketAdapter stock/etf 0.0）。原万 3 是
  A 股口径的占位值。CLI 显式费率仍最高优先。
- verify.sh ma_cross 基线重锚（`b820e30`）：-4.1541% / -41540.74 → **-4.1320% / -41320.32**（夏普 -1.51 /
  最大回撤 -5.73% / 盈利日占比 31.25% / 20 笔）。
- 探针补部署（demo_project 侧，不入仓）：v2b / v8 / v13a / v13b / v14 / v16 六个策略从
  `tests/backtest_bugverify/strategies/` 原样复制到 `demo_project/strategies/`，`verify.sh full` 自 12-12 起
  首次能全量执行。

**重锚依据:** 实值自 d1f2334（B01b，2026-12-10）起即为 -4.1320%，12-12 与 12-19 在 HEAD 两次实测同值、
跨 30+ 提交稳定 7 天；P3 修复前后去掉 `[性能]` 汇总行（该行输出顺序不定）后 446 行日志逐行相同。

**为什么做:** 用户裁决（2026-12-19）：待裁决事项按建议办——重锚批准并要求记录依据；探针补部署批准；
F9 顺序保持现状；佣金率口径对齐并补对赌测试。

**基线（改前）:** pytest 全量 1557 passed / 5 skipped；us factor_rt_us 净盈亏 +4.12 USD、hk factor_rt_hk
+103.92 HKD；`verify.sh quick/full` 基线即红（ma_cross 锚过期 + 6 个探针未部署）。

**KEEP 判定:** `tests/test_fee_consistency.py` 25/25——新增对赌两条：全市场「MARKET_CONFIG 开/平佣金率 ==
adapter 规则表主产品费率」参数化 9 例 + 数值侧 2 例（us 200 USD → 0、hk 16000 HKD → 16，CLI 显式费率仍优先）；
对齐前 4 红（hk/us 各两例）。探针：us +4.28 USD（+0.16 = 两边万 3 佣金）、hk +98.17 HKD（-5.75 = 千一与
万 3 之差）；ma_cross -4.1320% 不变。`verify.sh full` 实跑：**新锚 ma_cross 命中**，v1/v2/v3/v4/v9/v8/v11a-d/
v12/v13b/v14/v16/v18/v2b/v19/v19b/v20 锚点全过；两处红——①pytest 步 1 failed / 1571 passed，红的是
`test_legacy_hosts_closeout.py`（同日另一批在途改动的未提交新测试，模板 args.conf 正在改，与本批无关）；
②v13a（cn_stock 1m）：预加载把整年 parquet（`codebased/cn_stock/1m/2024.parquet`）全量读入
（data_center.py「按年份批量加载」自 d875b54 起无过滤下推），单标的 3 日窗口吃到 30 GB+ 仍在涨、日志
5 分钟不动，为保共享机器手动终止——待立项（按 code 做过滤下推 / row group 裁剪）。

**未带入 / 另行立项:** adapter 规则表里的监管费（us sec_fee / trading_activity_fee、hk 交易费/征费/交收费）
本表无对应字段；hk 印花税本表 0.0013 vs adapter 默认 0.001（versioned 模式按历史税率）；cn_cb / cn_index
的 close_tax 两源不一致（本表 0.0 / adapter 0.001）。

## audit-v2-followup2 — 2026-12-20（快照于 `versions/audit-v2-followup2-20261220/`）

用户裁决第二批落地：① v13a 整年预加载立项修；② 未带入的费种向 adapter 规则表对齐（us 监管费、hk 交易费/
征费/交收费；印花税以规则表为单一真源），规则表本身没写的费种只登记、不自造。

**改了什么:**
- F11（`c763c3c`）：`DataCenter._load_year_months` 把 `code in universe` 下推给 Parquet 读取器
  （`pq.read_table(filters=[[('code','in',…)]])`，扫描时只保留命中行）。此前整年全市场 parquet 全量
  `read_table`→`to_pandas` 后才在 pandas 侧过滤；codebased parquet 的 row group 横跨全年、code 的
  min/max 统计覆盖几乎整个代码空间（cn_stock 1m 2024：4.5 GB / 332 组 / 3.1 亿行，按统计裁剪命中
  331/332 组）——按 row group 裁不掉。无 universe / 期货（按 base code 匹配）不过滤，与原路径逐字相同；
  过滤下推被文件拒掉时退回整读。
- F10c（`c32ee55`）：`MARKET_CONFIG` hk 印花税 close_tax 0.0013→**0.001**（规则表 stamp_tax_sell），
  补双边交易费 0.00005 / 交易征费 0.000027 / 交收费 0.00002（封顶 200 HKD）；us 补卖出侧 SEC 费
  0.0000131 / 交易活动费 0.000119。引擎 `TradeCenter._calculate_tax` = 印花税 + 新增
  `_calculate_regulatory_fees`，口径同 HK/US CommissionCalculator（us 两项带 adapter 计算器的上下限
  [0.01, 5.9565] / [0.0001, 5.95]——规则表未单列，登记在方法注释）。`_apply_market_defaults` 把新键注入
  settings；未配置的市场监管费恒 0、费率字典逐键不变。

**为什么做:** v13a 是 verify full 自 12-19 探针补部署后唯一还红的一处（预加载 30 GB+ 仍在涨、5 分钟日志
不动，为保共享机器手动终止）；费种对齐是审计 v2「费率双源」的收尾——规则表是单一真源。

**基线（改前）:** verify full ❌（pytest 外部在途 1 例 + v13a）；pytest 1571 passed；单标的 1m 预加载整读
4.5 GB parquet；us factor_rt_us +4.28 USD、hk factor_rt_hk +98.17 HKD（F10b 后）。

**KEEP 判定:**
- F11：单标的过滤读实测 **0.2s / 峰值 RSS 0.36 GB / 57,840 行**；v13a 探针 **28s 跑完、RSS 峰值 ~5.5 GB、
  `[VERIFY-v13a-visibility]` / `[VERIFY-v13a-schedule]` OK**。tests/test_preload_code_filter_pushdown.py 7 例
  （对赌 4 例修前红 / 对照 3 例绿；突变——关掉过滤后对赌 4 红、对照 3 绿）。
- F10c：tests/test_fee_consistency.py 25→**56**——对赌①印花税与监管费逐键等于规则表；②引擎「佣金+税费」
  == adapter 自带计算器 total_fee（金额 100~1,000,000 × 买卖，覆盖下限/上限夹逼）+ hk 交收费封顶；对照：
  cn_stock / cn_future / cn_fund / crypto 监管费恒 0。突变（换回修前形态）：对赌 21 红、其余 35 绿。
- 探针：us factor_rt_us +4.28→**+4.24 USD**（卖出 SEC 费下限 0.01 + TAF）；hk factor_rt_hk
  +98.17→**+98.62 HKD**（印花税降 0.0003 − 双边费 0.000194，按成交额）。
- native↔bt 对账 A/B（us/hk 10 例，对照 12-12 基线）：9 例 verdict/branch 不变（MATCH 8、KNOWN_DIFF 1），
  gap 随 native 侧新费小幅变动（如 top10_hk 2.19→1.27bp）；1 例 `factorrsius_us_1d` MATCH(2 笔)→
  NO_TRADES(0/0)——在 F10c 之前的干净 worktree（c763c3c）上同样复现、两引擎同变，非本批引入，另行归因。
- pytest 全量 **1673 passed / 5 skipped**；ma_cross -4.1320% / -41320.32 不变。
- `verify.sh full`：**✅ ALL GREEN（exit 0；日志 /tmp/verify.v4hnCZ）**——pytest 1673 passed / 5 skipped +
  全部探针锚点（含 v13a、12-19 补部署的 v2b/v8/v13b/v14/v16）+ 新锚 ma_cross。自 12-12 留档的
  「verify quick/full 基线即红」以来首次全绿。

**登记 / 未带入（不自造）:**
- 规则表 hk `COMMISSION_VERSIONS` v2000 基线 `stamp_tax_sell=0.001` 与其注释「2021 年从 0.13% 下调」及
  v20210801 增量「从 0.0013 降至 0.001」矛盾（2021-08-01 前应为 0.0013）——未改表；引擎 versioned 模式的
  hk 历史税率暂仍走 `_calculate_tax` 里的时间表，待表基线修正后再切到「只读规则表」。
- backtrader / zipline 外部宿主的佣金模型只带佣金 + 印花税，未带监管费——对账 gap 量级约
  hk 双边 0.000097×金额、us 卖出 0.0000131×金额 + TAF。
- adapter 的 us `trading_activity_fee` 在计算器里按成交额计（真实 FINRA TAF 按每股）——按规则表/计算器
  现状带入，不改语义。

## audit-v2-followup3 — 2026-12-20（快照于 `versions/audit-v2-followup3-20261220/`）

用户裁决第三批（12-20 升级授权「建议明显更优的直接按建议办」）：① hk 规则表那一行——基线不动，补「规则表值 ==
引擎值」对赌；② factorrsius_us_1d 零成交立项归因；③ 外部宿主按 adapter 规则表对齐、补对赌测试。

**改了什么:**
- F12（`7fbc237`）：因子引擎 `indicatorEngine._load_inputs` 在因子库只覆盖窗口后半段时，把窗口前段用 `get_klines`
  补上（库里有的时间段仍以库为准；K 线也补不出时只给库里的数据并告警）。回退路径抽成 `_klines_frame` 与补段共用。
- `60f455d`：港股印花税对赌——2021-08-01 起规则表 == 引擎 versioned 模式（都是 0.001）；2021-08-01 之前的不一致
  （规则表 v2000 基线写 0.001、真实为 0.0013）以 strict xfail 登记。v20210801 增量的值本来就是真实值，无需改。
- F13（`36c0335`）：`resolve_market_fees`（CLI 显式 > cn 系 conf > 市场默认）与 `calculate_regulatory_fees`
  抽成纯函数，内置引擎（`_apply_market_defaults` / `TradeCenter._calculate_regulatory_fees`）与 backtrader /
  zipline 宿主共用——两个宿主此前只读 args、拿不到就落 A 股默认（万 3 / 最低 5 / 印花 0.1%），us/hk 下与内置引擎
  不同源；zipline 的成交表把监管费与印花税同列「税费」。

**为什么做:** factorrsius_us_1d 自 12-13 起两引擎零成交；宿主费率不同源让对账 gap 里一直混着一项可消除的差异；
费率单一真源是审计 v2 的收尾。

**归因（factorrsius_us_1d，详见会话 artifacts/factorrsius-us-1d-no-trades-attribution.md）:** 数据管线回归，非回测
读取问题。`461981c`（12-10）把指标输入改成「因子库优先，库里只要有一条就不再回退 K 线」；us_stock 因子库只入库了
2026 一年，而指标窗口从上一年起算 → 2025 预热年静默丢失 → 默认周期 90 的 RSI / MA / ATR 等在 2026 开头 89~90 根
全是 NaN（us_stock 13,060 只同病，ADX 到 09-21、T3 整年空；close / open / volume 基础字段全有值）。12-12 那份
pkl 是 10-30 首算的（当时库里为空、走 K 线直读，1 月有 20 个有效值），12-13 起每日重算走库路径 → 全 NaN。
codebased us_stock 1d 2025 的 AAPL 250 行无 NaN，带 2025 预热算 RSI(90)：2026-01-02~04-30 有效 82/82。

**基线（改前）:** 对账 us/hk 10 例里 factorrsius_us_1d 为 NO_TRADES（12-12 为 MATCH 2 笔）；bt 宿主在 us/hk 下按
A 股默认扣费（top10_us gap −0.94bp、factorrt_us_1m −0.97bp）。

**KEEP 判定:**
- F12：tests/test_factor_input_leading_fill.py 5 例（对赌 3 例修前红 / 对照 2 例绿；突变 3 红 / 2 绿）；相关因子测试
  98 passed。cn_stock 等整库在的市场不触发补段、行为不变。
- `60f455d`：tests/test_fee_consistency.py 58 passed + 1 xfailed（strict）。
- F13：tests/test_fee_parity_hosts.py 26 例——三方对赌 native == bt == zipline（hk/us × 买卖 × 金额 100~1,000,000）、
  宿主取市场默认、CLI 覆盖仍优先、cn_stock 宿主费率字典逐键不变；finhack 环境 58 passed（含 test_v26 / v28 既有
  用例），突变（宿主换回修前实现）22 红 / 36 绿。对账 A/B（us/hk 10 例）：verdict 10/10 不变、native 逐字相同、
  gap 收敛（top10_us −0.94→0.11bp、factorrt_us_1m −0.97→0.06bp、holiday_us −0.1→0.01bp）。
- pytest 全量 **1758 passed / 28 skipped / 1 xfailed**；ma_cross -4.1320% / -41320.32 不变。
- `verify.sh full`：**✅ ALL GREEN（exit 0；日志 /tmp/verify.pHdz60）**——pytest 1758 passed / 28 skipped / 1 xfailed +
  全部探针锚点 + ma_cross 新锚。

**登记 / 未带入:**
- 规则表 v2000 基线 0.001（2021-08-01 之前真实为 0.0013）按裁决未改；versioned 模式的 hk 印花税仍走引擎内时间表
  （结果对，两份来源并存）。
- us_stock 因子 pkl 的预热要等下一次指标重算才落地：每日 05:45–06:26 的 us_stock 指标任务不在 `update_all` 的
  `[factors]` 步骤里、调用方未定位；`finhack factor run market=us_stock task_list=all` 的 task_list 指的是 alphalist
  公式清单（us_stock 没有），定向重算未执行。明早验收：AAPL `RSI_0.pkl` 首个有效日应回到 2026-01-02；在那之前
  factorrsius_us_1d 仍是 NO_TRADES。AAPL 的 2026 因子目录已备份（会话 work/ 下），原文件未动。
- rqalpha / veighna / nautilus / lean / freqtrade 宿主未做费率同源。
- 给 conda finhack 环境装了 pytest（`pip install --user`）；该环境用户站点的 zarr 注册了一个起不来的 pytest 插件，
  跑测试要 `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`。

## hk-stamp-host-parity — 2026-12-20（用户裁决第四批；快照于 `versions/hk-stamp-host-parity-20261220/`）

用户裁决（12-20 晚）：① hk 规则表 v2000 基线回改 0.0013，引擎 versioned 模式改「只读规则表」；② factorrsius_us_1d
零成交立项归因（允许用当前因子引擎重算 us_stock 2026 因子后复跑；探针改「只取回测当日之前的因子末值」并重锚）；
③ 费率同源扩到 rqalpha / veighna / nautilus（lean / freqtrade 另开一轮）。cn_stock 的 versioned 印花税硬编码不动。

**改了什么:**
- A1（`a210c02`）：`hk_trading_rules_versions.py` v2000 基线 `stamp_tax_sell` 0.001 → 0.0013（原值把 2021-08-01
  下调后的税率当成了基线，2021-08-01 之前的港股回测少收 0.03 个百分点的印花税）；注释对齐。
- A2（`a210c02`）：`TradeCenter._calculate_tax` 的 versioned 港股分支改为 `_hk_versioned_stamp_rate`——只读 adapter
  规则表 `COMMISSION_VERSIONS['stock']`，按日期缓存；查不到（早于首个版本 / 表被改坏 / 缺键）回退
  `settings.close_tax`，不抛异常。引擎内第二份硬编码时间表删除；A 股分支保留硬编码。
- C+（`d54b305`）：`library/market_context.py` 新增纯函数 `split_trade_fee` / `calculate_trade_fee`（与
  `TradeCenter._calculate_commission + _calculate_tax` 逐位同口径）。rqalpha：`_fee_schedule` 取
  `resolve_market_fees` 市场默认，运行期把 mod 注册的股票 `TransactionCostDecider` 换成按费率表逐笔算的 decider；
  veighna：引擎 rates 置 0，宿主影子账本 `_trade_fee` 逐笔扣费并回填成交表；nautilus：零费
  `MakerTakerFeeModel(0, 0)` 换成 `FeeModel` 子类（按计价币精度取整）。
- B（非本仓）：`demo_project/strategies/us_stock/factor_rsi_us_probe.py` 改严格 T-1（只取回测当日之前的因子末值）；
  us_stock 2026 指标用 `FINHACK_FACTOR_FORCE=1` 强制重算（提交时仍在后台跑，收尾见会话归因报告）。

**判定规则（验证）:**
- `tests/test_fee_consistency.py`：港股印花税历史税率 5 例（2021-07-31 → 0.0013、2021-08-01 → 0.001）+
  单一真源对赌（改规则表基线引擎跟随）修前红、修后绿；versioned 税额回归锁与默认模式对照不变。
- `tests/test_fee_parity_hosts.py`：新增 6 组（纯函数 == 内置引擎 4 市场 × 5 金额 × 买卖；三宿主费率表同源与
  CLI 优先；rqalpha decider / veighna `_trade_fee` / nautilus 费用模型逐笔 == 内置引擎）。基线 `e96d59b` 上 46 红；
  修后 finhack 环境 125 passed / 2 skipped、finhack-dev 环境 45 passed。
- 默认配置零漂移：全量 pytest 1768 passed / 28 skipped（a210c02）；hk 探针 factor_rt_hk +98.62 HKD、us
  factor_rt_us +4.24 USD、ma_cross -4.1320% / -41320.32 不变；端到端 A/B（cn_stock ma_cross 2024-03-01~06-30）
  rqalpha 逐字相同（-1.0918% / 989082.47）；veighna 1.0467% → 0.8096%、nautilus -0.7463% → -0.9594% 为预期变更
  （修前零费）。`verify.sh full` 仅 v19b 两红：加密行情数据漂移（建仓价 52846 → 54484），基线 `e96d59b` 逐字相同，
  与本批无关，锚点待数据定案后重锚。
- 回滚：`cp versions/hk-stamp-host-parity-20261220/*.before 回原位`（见该目录 README）。

## adjudication5-closeout — 2026-12-20（用户裁决第五批「1是 2是 3按你建议来」；快照于 `versions/adjudication5-closeout-20261220/`）

用户答复上一轮三项待裁决：① verify v19b 两锚按当前数据重锚；② 全面测试分支合并；③ 遗留项按建议办——
M7-07 `order_value / order_volume` 非正数量/金额改拒单、M7-08 涨跌停价按交易所口径四舍五入、E-1 基金改用自己的 ETF
计算器（tick 0.001）。另：B3 复跑时发现 F12 修复本身不完整（补段与库段分帧），一并修掉。

**改了什么:**
- 合并 `ec937f7`：`test/20261220-fulltest-m7-engine`（两班全面测试 4 提交）并入 main——撮合拒单解冻、坏行情防御、
  断点恢复（OrderStatus 伪成员 / `_frozen_amount` 落盘）、拆股保 T+1 冻结、公司行为拒 NaN·inf、撤单不改终态。
- `09e0077`：`verify.sh` v19b 两锚重锚（建仓价 52846→54484、残值 53710.13→55927.52、强平收盘价 61000.0→62487.9）。
  在 `e96d59b` 的临时 worktree 上同一探针逐字相同——加密行情数据变了，不是代码引入。
- `54fbc35`（F12b）：`indicatorEngine._load_inputs` 的预热补段与因子库段**拼成一帧**再交给指标函数。F12 首版
  （`7fbc237`）把补段、库段分成两帧先后 yield，而消费端逐帧独立算指标：2025 段单独算一份、2026 段又单独算一份
  （开头 89 根仍 NaN，且后者落盘覆盖前者）。实证：us_stock 全市场强制重算后 AAPL `RSI_0` 的 2026-01~04 仍 81/81 NaN。
  补段不存在时保持逐帧流式（1m 按需 / 大库内存行为不变）。
- `0503476`：M7-07——`order_value` 金额 ≤0 / NaN·inf / 非数、`order_volume` 数量 ≤0 / NaN·inf 一律拒单（原来 0 会被
  「至少 1 手」变成买 1 手；正数不足一手仍买 1 手，既有设计保留）。M7-08——`StockPriceCalculator._round_limit`
  涨停、跌停都按「四舍五入至最小变动单位」（原涨停 floor / 跌停 ceil，与交易所口径相反；浮点乘积先 round 到
  8 位小数再做 Decimal 四舍五入，避免 .5 边界被二进制尾差判错）。E-1——`ETF_TICK_SIZE = 0.001`，
  `ETFPriceCalculator._round_price` 对基金固定 tick 0.001 + 四舍五入（原沿用股票表的 tick 0.01 / 科创创业 ceil /
  北交 truncate）；`cn_fund_adapter.validate_order` 改调 `ETFPriceCalculator.calculate_limit_prices`，封板容差半个
  tick（0.0005）。

**判定规则（验证）:**
- 合并后全量 pytest 1896 passed / 35 skipped（`ec937f7`）；HEAD `0503476` 全量 pytest **1927 passed / 30 skipped / 0 failed**。
- F12b：`test_leading_fill_is_merged_with_library_into_one_frame` HEAD 红 → 修后绿（`test_factor_input_leading_fill.py` 7 绿）；
  对照例锁「无补段仍逐帧流式」。
- `tests/test_m7_adjudicated.py`：HEAD 上 9 红 → 修后全绿；M7-08 千例 oracle（主板 10% / 科创 20% / 创业 20%）、
  E-1 千例 oracle（ETF tick 0.001）+ 基金 adapter 0.001 网格判定；既有 `tests/markets/test_cn_stock_calculator.py`
  的锚值无一落在 floor/ceil 与四舍五入有区别的格点上，不变。
- **verify**（三处代码态，如实记录——main 于 23:57:56 被合并整理班快进到 `14e7361`）：
  - 首跑 `verify.sh full` ✅ ALL GREEN（00:00 结束）：pytest 段在 `0503476`（**1927 passed / 30 skipped / 0 failed**），
    探针尾段与 ma_cross 已在 `14e7361`。v2 跌停拒卖、v2b 涨停拒买、v20 科创板起买、v11b 非整手/零股拒单均命中；
    ma_cross **-4.1320% / -41320.32 不变**（默认配置零漂移）。
  - `14e7361` 干净 worktree 整跑（verify 等价三段，包路径自证）：探针 24/24 + verify.sh 原文 32 条断言全过、ma_cross 锚命中；
    pytest **2645 passed / 35 skipped / 2 xfailed / 2 failed**——两个红都是 m11 班的 `tests/test_m11_db_isolation_gate.py`
    （期望 DB 隔离闸抛 ValueError 未抛），在本机常规环境下的环境依赖用例，与本批无关。
  - `14e7361` live 工作树（含兄弟在途改动）：pytest 2660 passed / 31 skipped / 2 xfailed / 1 failed（同上 m11 用例之一，
    断言生产文件 `data/db/tushare.sqlite` 不存在而本机它真实存在）；探针与 ma_cross 全过。
  - 参照：合并整理班在沙箱 HOME 环境对同一提交的全量为 2561 passed / 47 skipped / 2 xfailed / 0 failed。
- **基线 `1c3a1fd` vs 修后 A/B（同机同日，两侧包路径自证；修后侧 = main `14e7361` 的工作树——main 在 23:57:56 被合并整理班
  快进，A/B 在其后运行，故对比范围 = 本批四提交 + 合并整理班并入的全部全面测试分支）**：
  - bugverify 24 个探针归一化逐行对比：**23 个逐字相同**；唯一差异 v11d「对已成交单撤单」由「撤单成功 ret=True」变
    「撤单被拒：已是终态 FILLED，ret=False」——合并进来的 R2-04，verify 断言两种返回值均为无害。
  - cross_matrix cn_stock / cn_fund（buyhold、donchian × 1d/1m，8 例）：前后 **CHANGED 0**（MATCH 6 + NO_TRADES 2，MISMATCH 0）。
  - native↔bt 对账用例 8 例（cn_stock 4 + 期货 2 + crypto 1m 2）：7 例前后逐字相同；**`comprehensive` native 侧
    749→751 笔**（权益 +255.04 元，verdict 仍 KNOWN_DIFF/cascade_attributed，bt 侧不变）——**预期变更（M7-08）**：
    000002.SZ 2024-04-29（前收 7.15，×1.1=7.865）与 2024-05-17（前收 8.18，×1.1=8.998）两个涨停日，旧实现把涨停价
    floor 成 7.86 / 8.99，市价卖单以当日真实涨停价 7.87 / 9.00 做「不得超涨停价」校验时被误拒；四舍五入后通过
    （不在跌停价，不触发封板拒卖），卖出旧持仓成交。另有 R2-04 状态差异（已成交单被撤单后状态保持 FILLED，成交不变）。
  - us/hk 10 例（对照 F13 批留档 `/tmp/patrol_ab_f13`）：9 例前后逐字相同（MATCH 8 + KNOWN_DIFF 1）；探针 us
    factor_rt_us +4.24 USD、hk factor_rt_hk +98.62 HKD 不变；**`factorrsius_us_1d` NO_TRADES(0/0) → MATCH(2/2，gap 0.05bp)**。
- **因子预热落地**：us_stock 2026 指标强制重算第二轮（修后代码，183/183 任务，EXIT=0）后，AAPL `RSI_0.pkl` 首个有效日
  回到 **2026-01-02**、2026-01-02~04-30 **82/82 有效**（修前 81/81 NaN），全年 243/243 无 NaN；与带 ≥4 年预热的 talib
  独立重算最大差 2.5e-4（递推已收敛）。数值与 10-30 旧 pkl 不同（2026-01-30：52.671729 vs 51.848289）是因 B58 把递归类
  指标预热定为 周期×8 根（旧 pkl 只带 2025 一年），属既定口径；买入判定（<53）在首个决策日不变。
- M7-08 的实现归属：与全面测试 m6 班（`c2afdc8`）是同一缺陷的两份同义修复；合并整理班 `14e7361` 解冲突时保留了 m6 版
  （Decimal 乘法 + NaN 防护，默认 ROUND_HALF_UP，规则表的 ceil / truncate 不在其映射内同样落到四舍五入）。本提交的
  `tests/test_m7_adjudicated.py` 原样保留为口径锚，合并后仍绿。
- 登记（未动）：规则表 `LIMIT_PRICE_CALCULATION_VERSIONS` 里科创/创业 `rounding_method: ceil`、北交 `truncate`、
  以及「股价 ≥ 200 元 tick 0.10」分段——与交易所「四舍五入」表述不符、出处不明；合并后（m6 版）计算器会读
  `rounding_method`，但表里的 ceil / truncate 不在取整映射内、同样落到四舍五入（tick 分段仍被 `_get_tick_size` 使用），
  待下一班核实后清表。
- 登记（早于本批，待归因）：`cn_future_realistic` 对账用例 bt 侧 177 个交易日零信号零成交（native 3 笔），基线与修后
  相同；12-12 留档为 3/1 KNOWN_DIFF(schedule_divergence)。`cn_stock_realistic` / `momentum_topn` / `top10_cryptoswap_1m`
  的既有 MISMATCH 前后不变（保留立项项）。
- 回滚：见 `versions/adjudication5-closeout-20261220/README.md`（合并提交用 `git revert -m 1 ec937f7`）。
