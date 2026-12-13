# default-db-sqlite-adapter — 2026-12-14（快照于 `versions/default-db-sqlite-adapter-20261214/`）

来源：2026-12-13 的 DuckDB 与 SQLite 对比实测（`artifacts/duckdb-vs-sqlite-analysis.md`）——新项目默认的采集库
是 DuckDB，按 README 走 tushare 全量采集在它上面走不通（写一批全市场日线 30～46 秒），顺带查出适配器 9 条缺陷
（台账 B88、B95～B103）；用户裁决「全部修」。每个问题都先写测试、在修复前的代码上确认是红的，再改到绿。

对应提交：`999cf35`（DuckDB 适配器）、`c73cd13`（失败语义）、`ebcd518`（默认库 / 迁移 / 钉版本 / 指引）、
以及其后的文档提交。

## 1. DuckDB 适配器（`999cf35`）

| 问题 | 修之前 | 修之后 |
|---|---|---|
| 先删当天、再写一批全市场日线（5,370 行 × 11 列） | 30.6 秒：pandas 对非 SQLAlchemy 连接走 SQLite 兜底路径，`executemany` 逐行写，DuckDB 每行自动提交一次刷盘 | 0.09 秒（5 次中位数）：DataFrame 注册成视图后 `INSERT … SELECT`，整批一个事务 |
| 列类型 | 按 SQLite 方言建表，`float64` / `int64` 都是 4 字节（40.8 读回 40.79999923706055）；int64 里超过 21.47 亿的值整批报错、前面的行已落库 | 按数据建表（`DOUBLE` / `BIGINT`），2^53+1 保真；一批里有一行放不下整批回滚 |
| 缺失值 / 调用方 DataFrame | NaN 写成 0、None 写成空串、date 对象转字符串，并原地改了调用方的列类型 | 一律写 NULL（与 SQLite 适配器一致），不动调用方的 DataFrame |
| `select` / `select_to_list` | 在每一行的循环里又执行一遍整句 SQL 取列名：5,370 行 4.95 秒 | 一次 execute：0.020 秒 |
| `ISNULL(x)` | 字符串替换成「x IS NOT NULL」（答案相反）；语句里另有右括号时括号不配对，语法错误被吞成空结果 | 按括号配对改写（`(x) IS NULL`），嵌套函数、表达式、字符串字面量里的都不出错 |
| `select_one` | 返回一行 DataFrame，调用方按字典用，`finhack check` 在 DuckDB 库上静默取不到记录数 | 返回 dict / None |
| 表已存在时的返回值 | pandas 的 -1 / -2 | 写入行数 |
| 库文件被别的进程占用 | dbMonitor 把锁冲突报错（末尾带 …/connect/concurrency）当可重试，等 31 秒后返回空结果 | 适配器先快速重试 1 秒，仍不行抛 `DuckDBLockConflictError`（写明占着的是哪个 PID），按原语义返回空结果但不拖 31 秒 |

DuckDB 1.3.2 / 1.5.4 / 2.0.1 上行为一致；2.0 起「结果没取完就 register」会报错，所以 execute 之后统一 `fetchall()`。

## 2. 失败语义（`c73cd13`）

- **`DB.delete` 删没删看得出来**。原来适配器的 `exec_sql` 出错时不抛（dbMonitor 记一条 ERROR、返回 None），
  `DB.delete` 不看返回值一律算成功——实测「`DELETE FROM` 不存在的表」「列名写错」在 SQLite 与 DuckDB 上都返回 True。
  r7 修的「先删当天再追加」防线在这种失败形态下是漏的。现在三个适配器的 `exec_sql` 成功返回 True、`delete` 据此返回真假。
- **「要删的表不存在」算成功**：空库第一次采集时表还没建（全量从 2000-01-04 起逐日先删再写），没有旧数据可删。
  只认「报错里的表名 == `DELETE FROM` 的表名」（SQLite / DuckDB / MySQL 三种报错写法）。靠 dbMonitor 新记的
  `last_db_error()`（线程局部）区分。
- **dbMonitor 的「已存在」误判**：原来错误信息里带 exist 或 duplicate 就直接当已存在、不记日志返回 False，
  「table does not exist」被咽掉。现在只认 already exists / duplicate column / duplicate entry / duplicate key / unique constraint。
- **SQLite `select_to_df` 丢同名列**：`SELECT a, a`、自连接只剩一列。改成直接按列建 DataFrame，普通查询逐值不变。

## 3. 默认库、迁移、钉版本、指引（`ebcd518`）

- 模板 `db.conf` 的 `[tushare]`：`type=sqlite`、`path=data/db/tushare.sqlite`（生产长期用的就是它）。DuckDB 的三条限制
  （进程级文件锁 / 格式不向下兼容 / 先删再写文件只增不减）写在模板注释里，详见 `docs/数据库与存储.md`。
- `script/migrate_duckdb_to_sqlite.py`：已用 DuckDB 建了库的项目迁回 SQLite（旧库只读、逐表核对行数 / 每列非空数 /
  数值列的和、改配置前备份、`--dry-run` / `--keep-config` / `--target`）。
- 锁文件里 4 个手工追加、没走 pip-compile 的条目：`duckdb==1.3.2`、`QuantStats==0.0.76`、`yfinance==0.2.65`
  （与生产一致；新用户原来装到 2.0.1 / 0.0.86 / 1.7.0）。`ta-lib>=0.6.6` 保留区间，待定。
- `project create` 的指引与 `finhack -h`：采集写成两条路（免费源 `akshare limit=50` / tushare 全量与量级说明），
  写明默认采集库，补上 `trainer run` / `server run`（B90 / B91）。

## 4. 判定

- 新增测试 99 例：`test_duckdb_adapter_native_write.py`（22）、`test_duckdb_adapter_query.py`（36）、
  `test_db_adapter_failure_semantics.py`（23，SQLite 与 DuckDB 各一份）、`test_duckdb_lock_conflict.py`（5，真实子进程持锁）、
  `test_migrate_duckdb_to_sqlite.py`（11，真实命令行）、`test_fresh_env.py`（+2：钉版本防线、指引文案）。
- **修复前是红的**：未改的 `9fe2b7c` 上，四个适配器测试文件 86 例里 67 失败 + 2 错误（写入 13 / 22、查询 35 / 36、
  失败语义 17 / 23、锁 4 / 5）。
- **全量**：`ebcd518` 干净导出，Python 3.11 / 3.12 / 3.13 各 **950 passed / 0 failed**（基线 `9fe2b7c`：851 / 778 / 778）。
- **净室**：三个版本全新 venv 按 README 安装，`pip install -e .` / `.[akshare]` / `.[dev]` 全部 rc=0，`pip check` 无冲突，
  装到 duckdb 1.3.2 / QuantStats 0.0.76 / yfinance 0.2.65 / akshare 1.20.78 / TA-Lib 0.8.4；`project create` 出来的项目
  默认库是 SQLite，写一批 / 先删再写 / 建索引 / 点查全部正确。
- **没有修的**：DuckDB「采集在写时别的进程读不了」是引擎固有的（靠默认库改 SQLite 规避）；DuckDB 文件只增不减（B101，
  文档说明）；采集全败熔断后仍 rc=0（B89，依赖生产脚本语义，待用户定）。

## 5. 回滚

`cp` 本目录的 `.before` 文件回原路径（文件名把 `_` 换回 `/`），再删掉 `NEW_FILES.txt` 列的文件；
`pip install -e .` 重装一次让锁文件生效。

**注意**：`finhack_core_core.py.before` 是提交前的仓库版本。工作树里若还有别的会话的在途改动（12-14 有
`_coerce_bool_like` 那一处），不要整文件覆盖，只还原本快照涉及的两段（`PROJECT_NEXT_STEPS` 与 `_show_full_help` 里
collector 的几行）。已经迁到 SQLite 的项目不受回滚影响。
