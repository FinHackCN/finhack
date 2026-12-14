# nan-rate-guard — 2026-12-14（快照于 `versions/nan-rate-guard-20261214/`）

用户裁决：「1 升；2 看率吧，低于 30% 就正常入库，高于 30% 告警后拒绝；3 修复不影响功能的就顺便修了，可能影响功能的就放着」。
先写测试、在修复前的代码（`14d33c0`）上确认是红的，再改到绿。正文见 `CHANGELOG.md` 同名条目。

## 1. 时序指标输入里的缺失值按缺失率处理（B106）

TA-Lib 0.8.4 实测（`close` 第 150 根是 NaN）：`RSI` 从那一根起恒为 50、`ADX` 冻结在最后一个值、`STOCHRSI` 100 → 0、`AD`（volume 缺失）恒为 0，
`EMA` / `SMA` / `ATR` / `MFI` 之后全 NaN，`MAXINDEX` / `WILLR` 会恢复；`+inf` 与 NaN 同样处理。直接喂进去落库的都是坏值，50 这种还看不出来。

规则（`indicatorEngine.computeIndicator` 的时序分支，逐只股票、在调用指标函数之前）：

| 缺失率（输出区间内「本指标用到的输入列」任一为 NaN / ±inf 的 bar 占比） | 处理 |
|---|---|
| ≤ 30%（默认；`FINHACK_INDICATOR_NAN_RATE_MAX` 可改，0～1） | 剔除缺失的 bar 后计算，结果照常入库（那几根不落值；日志 INFO「已剔除后计算」） |
| > 30% | 告警（逐只 WARNING「拒绝入库」+ 一组一条汇总 WARNING），不算、不写文件；同组其它股票照常 |

- 没有缺失值时行为与原来逐位相同（落库的值 = 同起点直调 TA-Lib）。
- 缺失率只看输出区间；预热段里的缺失不计入，但同样会被剔除。
- 只看本指标用到的输入列：`RSI` 只用 close，volume 缺失与它无关。引擎按「函数体里直接读 `df['列']`」解析输入列，解析不出的
  （`extend.PPSR` 这类先拼子帧再算的）→ `@factor_node(inputs=…)` 声明的输入列 → 帧里有的开 / 高 / 低 / 收 / 量 → 都没有就不做判断。
  （第一版退到了「全部列」：生产预检时 PPSR 组 5,639 只被不相干的一根 NaN 误剔了 1 根、新股 920113.BJ 被误拒，当天修正。）
- 横截面（cs）与整帧对齐（mix）两类指标不在此规则内（它们的 NaN 是另一回事：截面上缺股票、对齐不上）。
- 生产实测（`work/r12_prod_nan_probe.py`，只读）：cn_stock 2026 / 2025 / 2024 / 2015 的 open / high / low / close / volume / amount 里
  **0 只标的有 NaN / inf**——规则对现有生产数据是空操作，只对以后出现的缺失（停牌补 NaN、别的市场、用户自己的数据）生效。

新增 `indicatorEngine.nanRateMax` / `_numericFrame` / `_missingMask` / `_nanRate` / `_dropMissing`。

## 2. 作者机器路径：文档里的顺手修，其余放着

- 修：`finhack/trader/backtest/markets/` 下 4 份说明文档（`MULTI_MARKET_SUMMARY.md`、`hk_stock/HK_STOCK_README.md`、
  `us_stock/QUICK_REFERENCE.md`、`us_stock/README.md`）示例命令与目录树里的绝对路径改成仓库根目录下的相对路径；
  `examples/demo-project/README.md` 新增——说明它是 2023 年布局的历史快照、不能直接跑、要跑用 `finhack project create`。
  `tests/test_oob_commit_hygiene.py` 加一条守护：`finhack/**/*.md`、`docs/*.md`、`README.md` 里不再出现作者机器路径。
- 放着（可能影响功能，或不是「改个路径」能解决的）：
  - trainer 五个模块（daily / evaluate / monitor / recorder / rolling）`__main__` 调试块里的 `sys.path.insert`——作者专用的开发捷径，
    第二行指向生产项目的 `data/cache`（`runtime.constant` 从那来），没有它真跑不起来；且这 5 个文件在生产工作树里有兄弟会话的在途改动。
  - `work/probe1m_runner.py`、`tests/backtest_bugverify/`、`tests/vendor_pipeline/`——要生产行情 / 生产项目才跑得起来的对账工具，路径就是它们的输入。
  - `tests/test_oob_stop.py` 里作为测试数据的命令行参数、`tests/archive/` 下的旧测试、代码注释里「原来是写死 /mnt/… 的」这类出处说明。
  - `CHANGELOG.md` 两条历史条目的回滚命令（`cd <作者机器上的仓库目录> && cp versions/…`）——历史记录，且该文件有兄弟会话的在途改动。
  - `versions/*/` 里的 `.before` 快照（本来就得与旧文件逐字节相同）。

## 3. 判定

- 新增测试：`tests/test_oob_nan_rate_guard.py` 17 例（库行为 1、无缺失 1、低缺失率 4、高缺失率 6、辅助函数 2、解析不出输入列时的三级回退 3）
  + `test_oob_commit_hygiene.py` 文档守护 1 例。
- **修复前是红的**（未改的 `14d33c0`）：NaN 规则 15 / 17 红（另 2 例是「库确实给常数」与「无缺失时行为不变」的对照），文档守护红；
  三级回退 3 例在第一版修复（`acfc162`）上也是红的。
- 全量：见 CHANGELOG 条目。

## 回滚

`cp versions/nan-rate-guard-20261214/*.before 回原路径`（文件名里的 `_` 对应原路径里的 `/`），删除 `NEW_FILES.txt` 所列文件
（`examples/demo-project/README.md`、`tests/test_oob_nan_rate_guard.py`、本目录）。只回滚规则、保留文档修订的话，只拷
`finhack_factor_default_indicatorEngine.py.before`。回滚后 TA-Lib 0.8.4 下带缺失值的输入恢复成「直接喂给库」（RSI 恒 50 等坏值会落库）。
