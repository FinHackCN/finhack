# talib-pin-mysql-select-one — 2026-12-14（快照于 `versions/talib-pin-mysql-select-one-20261214/`）

用户裁决：「TA-Lib 用新版，充分测试；修 B105 并充分测试；查提交里不该提交的内容；查示例配置全不全」。
每个问题先写测试、在修复前的代码（`f06219a`）上确认是红的，再改到绿。正文见 `CHANGELOG.md` 同名条目。

## 1. TA-Lib 钉到 0.8.4（B104）

钉之前做的差分（生产 0.6.7 / C 库 0.6.4 对 0.8.4 / C 库 0.8.4，两边 numpy 2.2.3、pandas 2.2.3 同版）：

| 层面 | 结论 |
|---|---|
| API 面 | 新增 92 个函数、无删除；库默认值只变 3 处——APO / PPO 的 `matype` 0(SMA)→1(EMA)，BBANDS 的 `timeperiod` 5→20；158 个共有函数的 lookback / 输入输出列名 / 分组全同 |
| 函数级（36 种输入 × 158 函数 × 若干参数组，12,320 条共有记录） | 真实行情上 APO / PPO（默认 matype 变了）、MFI（最大差 8.7）、MAXINDEX / MININDEX / MINMAXINDEX（平局：旧取先出现、新取后出现）、STOCHRSI（RSI 恒定段那根 100→0）实质不同；其余约 50 个函数只有浮点末位差（相对整段量级 ≤ 1e-10）；K 线形态 / AROON / 数学函数等逐位相同 |
| 模板写法级（`ts_talib.py` 的 96 个函数按引擎的调用方式在 20 只真实股票上算，2,400 列） | 1,118 列逐位相同、1,108 列末位噪声、174 列实质不同——APO、PPO、MFI、MFI_14_0、MAXINDEX(_120_0)、MININDEX(_120_0)、MINMAXINDEX、STOCHRSI（生产清单 `woldy` / `all` / `paper` / `woldy_extra` 里都有） |
| NaN / inf | 旧版：RSI / ADX / CMO / BETA / CORREL / MFI / DI / STOCHRSI / WMA 从那一根起全部 NaN；新版：RSI 恒为 50、CMO / STOCHRSI 恒为 0、EMA / MACD / MFI 之后全 NaN、ADX / ATR / BETA / CORREL / WILLR 窗口过后恢复。全平输入 RSI：旧 0、新 50。空输入：旧版部分参数抛 `TA_BAD_PARAM`，新版返回空数组 |
| 进程稳定性 | 旧版 0.6.7 在这轮扫描输入下退出时 glibc 报堆损坏（`free(): invalid next size` / `corrupted size vs. prev_size`），`nan` / `inf` / `flat` 场景单独跑也崩；新版退出码 0 |

模板的应对：`APO` / `PPO` 显式 `matype=_n(p, 3, 0)`（名字里第四个参数可指定别的）；BBANDS 本来就显式传周期。
`requirements.in` / `requirements.txt` 钉 `TA-Lib==0.8.4` / `ta-lib==0.8.4`；`tests/test_talib_pin_and_template.py` 守钉版本、模板不依赖库默认值、
SMA / STDDEV / RSI 对照手算、MAXINDEX 平局口径、NaN 后 RSI 恒 50 的现状（B106）。
**生产解释器没有升级**（约定：不逐位一致就不动）。

## 2. MySQL 适配器与 `finhack check`（B105 / B107 / B108 / B111）

| 问题 | 修之前 | 修之后 |
|---|---|---|
| `select_one` | 返回一行 DataFrame；调用方按字典用，采集库配成 MySQL 时记录数 / 日期范围静默取不到 | 返回 dict，没有行 None，出错记 ERROR 返回 None；只取第一行 |
| `select` | 返回元组 | 列表（与另外两个适配器一致） |
| `select_to_df` | 没有行时返回没有任何列的空表 | 带回列名 |
| `table_exists` | 不带 table_schema 条件，别的库里有同名表也算存在 | 只看 db.conf 里配置的库 |
| `finhack check` 数据库一节 | 只认 SQLite 文件（path / exists / sqlite3.connect / sqlite_master / PRAGMA），MySQL / DuckDB 直接报连接失败 | 按 `type` 分流：MySQL `SELECT 1` 探活，DuckDB 库文件不存在不建出来；表清单 / 列名各走对应后端（新增 `DB.get_table_columns`） |
| 没采关键表时的体检日志 | 每次多两条 `no such table` 的 ERROR | 先 `table_exists` 再查 |

## 3. 提交内容卫生

`work/r11_git_audit.py` 审计 main 全历史（2,655 个 blob）与当前树：生产真值 0 次命中；密钥形态去掉第三方静态文件后 11 处全是代码字面量或占位值；
被跟踪却匹配 `.gitignore` 的 0 个。修了会被别人机器执行到或拷进别人项目里的：lean 两个文件的写死路径、模板 `data/cache/` 下 3 个运行时生成文件、
dashboard 三条调度任务模板、`script/package.sh` 的一行调试残留、模板 testmodule 的写死路径。其余（旧示例、对账工具脚本、文档示例路径）只列不改。

## 4. 示例配置

`work/r11_config_audit.py`（AST 扫描代码对参数对象的读取，对照模板 `args.conf`）：修前 29 个键代码在读而模板完全没提、7 个只以注释示例给出、
2 个死键、1 个死段；修后 0 个没提（35 个以注释示例给出）、0 个死键。`tests/test_template_config_coverage.py` 守着。

## 5. 判定

- 新增测试 5 个文件 57 例（18 / 14 / 12 / 9 / 4）+ 4 个既有测试文件的守护更新；修复前 `f06219a` 上：B105 18 / 18 红、finhack check 后端 10 / 14 红、提交卫生 8 / 9 红、配置覆盖 4 / 4 红。
- 真库端到端：三个后端 `finhack check target=data` 全部 rc=0、0 条 ERROR、输出逐行等价。
- 全量与三版本净室：见 CHANGELOG 条目与本轮报告 `artifacts/talib-b105-main-merge-20261214.md`。

## 回滚

`cp versions/talib-pin-mysql-select-one-20261214/*.before 回原路径`（文件名里的 `_` 对应原路径里的 `/`），删除 `NEW_FILES.txt` 所列文件，
`pip install -e .` 重装一次。模板 `data/cache/` 下被删除的 3 个生成文件不要恢复（它们只是旧布局的残留）。
