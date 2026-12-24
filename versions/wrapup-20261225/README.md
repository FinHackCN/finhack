# wrapup-20261225 · 收尾：未并入分支与在途改动全部入库 · 2026-12-25

基线：`main` @ `daf9ddb`。用户 12-25「看看还有没有未完成、未合并的分支，收个尾，然后发版」。本目录只收**本收尾批自己改的文件**；
在途两批（legacy-template-hosts / fulltest-m5-followup）各有自己的快照目录，M3-16 的快照在 `finhack/versions/m3-16-…/`（兄弟会话）。

| 提交 | 内容 | 对赌 |
|---|---|---|
| `5099436`（cherry-pick 自 `test/20261220-fulltest-m4-r2-coder @ fd3c1fd`） | `alphaEngine.py`：regbeta / sma / smean / covariance / correlation 窗口 <1 一律拒绝（regbeta 默认 0 = 全样本回归 = 前视） | `tests/test_m4_r2_window_guards.py` 17 例，修前 10 红 |
| `7f21002`（取自同分支 `1404f34` 的 labelEngine 部分） | `labelEngine.py`：label 公式里的属性访问一律拒绝（沙箱逃逸） | `tests/test_m4_r2_label_attr.py` 4 例，修前 2 红（print 真的执行了） |
| `d89ed73` | 模板旧宿主 qmt / sim / miniqmt 下线 + BaseLoader 退出码；`docs/配置参考.md` 按模板重新生成 | 见 `versions/legacy-template-hosts-20261219/README.md` |
| `3620aed` | recorder 自检只允许 sqlite 临时库 | 见 `versions/fulltest-m5-followup-20261220/` |
| CHANGELOG（本目录所在提交） | 补记 fulltest-m1-b11 / ml-trainer-review-fix 条目、在途 4 条、收尾条目；索引「未发布」行登记 | `tests/test_changelog_index.py` |

## 回滚

把本目录各 `.before` 文件按文件名还原到仓库根（`_` 换回 `/`；`dot-` 前缀是原本以点开头的路径段），删除 `NEW_FILES.txt` 里的 2 个新文件，然后：

- `pip install -e .`；**预检后**重启 dashboard（`alphaEngine.py` / `labelEngine.py` 在它进程内加载）。
- 只撤 regbeta 守卫：还原 `finhack_factor_default_alphaEngine.py.before` + 删 `tests/test_m4_r2_window_guards.py`。
  撤回后 `regbeta($close,$open)`（默认窗口 0）重新是一个前视因子。
- 只撤 label 守卫：还原 `finhack_factor_default_labelEngine.py.before` + 删 `tests/test_m4_r2_label_attr.py`。
  撤回后 label 公式里的属性链可以取回真内建（server 进程内任意代码执行）。
- `docs_配置参考.md.before` 只在模板的 `[trader-qmt]` 段被恢复时才需要一起还原。
- `CHANGELOG.md.before` 是 `daf9ddb` 的已提交版本（不含在途 6 条与本收尾条目）；回滚 CHANGELOG 时索引守卫会要求未发布行与之同步。
