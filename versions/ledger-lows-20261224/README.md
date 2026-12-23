# ledger-lows-20261224 · 台账里四条低位缺陷一批修掉 + SECURITY.md 私密报告渠道 + CHANGELOG 版本索引 + CI 的 macOS 冒烟 · 2026-12-24

基线：`main` @ `25a4312`（本目录各 `.before` 文件就是这一版）。四个缺陷分三个提交（B127 与 B130 同一个提交），文档 / 索引 / CI / 快照在最后一个提交里。

- **B83 `finhack/library/data.py`**（`_load_timebased_klines`）：timebased 路径合并前按月份顺序拼接，再对 (time, code) 去重、保留最后一条
  （与 codebased 主路径同口径）；没有重复时不动数据；去掉不再用的 `as_completed` 导入。对赌 `tests/test_timebased_dedup.py`（新，5 例）。
- **B130 `finhack/factor/default/indicatorEngine.py`**：`_BASE_FIELD_RE` 认 factor init 入库的 `open_hfq / high_hfq / low_hfq / close_hfq / vwap_hfq`
  （可带数字后缀；`volume / amount / returns` 的 `_hfq` 故意不认）；`_isBaseGroup` 与 `_looks_like_base_field` 用同一个判断；删掉被覆盖的空 `BASE_FIELD_NAMES`。
  pe_ttm / dv_ratio / turnover_rate 不是基础字段，写进清单仍报 ERROR（用例钉住）。对赌 `tests/test_base_field_names_b130.py`（新，10 例）。
- **B127 `finhack/factor/default/taskRunner.py`**：「公式里引用了 self」只认 `name 'self' is not defined`。对赌 `tests/test_classify_self_b127.py`（新，2 例）。
- **B194 `finhack/trader/zipline/bundle_io.py`**：bundle 数据指纹混入 (time, code) 索引与 OHLCV 值的逐行哈希之和（跨进程稳定；125 万行 0.39 秒）。
  对赌 `tests/test_zipline_fingerprint_b194.py`（新，5 例）。**注意**：指纹算法变了，已有 `~/.zipline` 里按旧指纹命名的 bundle 不会再被命中——下一次回测重新摄入一次，属预期。
- **SECURITY.md / docs/安全策略.md**：私密报告渠道指向仓库的 Security → Report a vulnerability（API 实测已开启），删掉「TODO 专用邮箱」占位符；
  `tests/test_docs_standard.py` 的 `KNOWN_PLACEHOLDERS` 清空。对赌：只改 SECURITY.md 时 `test_known_placeholder_in_security_md_…` 红、清空后绿。
- **CHANGELOG.md**：文件头加「版本索引」表（方案 B：工程日志不动；用户看的更新说明在 `.github/release-notes/<tag>.md`）+ 本批条目；
  `docs/开发与测试.md` 补维护规则与发版步骤的一句。守卫 `tests/test_changelog_index.py`（新，5 例）。
- **CI**：`.github/workflows/ci.yml` 的 macOS 冒烟拆成 `macos-15-intel`（必须通过）与 `macos-latest`（arm64，`continue-on-error`）；
  `docs-walkthrough.yml` 的 `quickstart-slim` 对 `macos-latest` 只加 `continue-on-error`；`tests/test_ci_workflow.py` 矩阵断言同步。
  原因：GitHub 对 macOS job 的注释原文「The job was not acquired by Runner of type hosted even after multiple attempts」——arm64 池容量紧张，
  排队 15 分钟被平台取消；`macos-latest` 现在是 arm64。

## 回滚

把本目录各 `.before` 文件按文件名还原到仓库根（`_` 换回 `/`；**`dot-github_…` 是原本以点开头的 `.github/…`**），删除 `NEW_FILES.txt` 里的 5 个新文件
（`DELETED_FILES.txt` 为空），然后：

- `pip install -e .`；**预检后**重启 dashboard（`finhack/library/data.py` 与 `indicatorEngine.py` / `taskRunner.py` 在它进程内加载）。
- 只想撤其中一条：按上面的文件对应关系只还原那一个文件 + 删它的对赌测试；四个修复互不依赖。
  - 撤 B194 不需要重启任何常驻服务（zipline 宿主按需加载）。
  - 撤 SECURITY.md 的改动时，把 `tests/test_docs_standard.py` 一并还原（否则占位符守卫红）。
  - 撤 CHANGELOG 版本索引时，连同 `tests/test_changelog_index.py` 一起删，并把 `docs/开发与测试.md` 里「登记版本索引」那一条与发版步骤的那句还原。
  - 撤 CI 改动只影响工作流定义，下次 push 生效；撤回后 ci.yml 的 macOS job 会回到「排队超时被取消、整个工作流显示红」的状态。
