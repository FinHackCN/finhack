# release-0.1.0-20261224 · 首个 Release：版本号 0.1.0 + seed-collect 改了采集器就自动重采 + 推 `v*` tag 自动建 Release · 2026-12-24

- **版本号**：`finhack/__init__.py` 的 `__version__` 从 `0.0.3.dev2` 改为 `0.1.0`（`setup.py` 与 `finhack --version` 都从这一处读）；README、`docs/安装.md`
  的示例输出同步；`docs/assets/demo-install.gif` 重录（画面里是 `finhack 0.1.0`）。
- **seed-collect 工作流**：加 push 触发——main 上改了 `finhack/collector/akshare/**`、`finhack/collector/baseCollector.py`、
  `script/validate_market_data.py` 或这个工作流文件时自动重采一次（原来只有手动触发 + 每周一 02:00 UTC）。
  行为变化：以后每次合并采集器改动都会占用一个 Ubuntu runner 约 10～20 分钟（akshare 免费源，无 token）。
- **release 工作流**（新文件 `.github/workflows/release.yml`）：推 `v*` tag 就用 Actions 自带的 `GITHUB_TOKEN` 建 Release（说明取
  `.github/release-notes/<tag>.md`，没有就自动生成）并上传 `examples/demo-data/` 里的演示数据包与 `.sha256`；同一个 tag 重推覆盖说明与附件。
  Release 说明在 `.github/release-notes/v0.1.0.md`（新文件）；发版步骤写在 `docs/开发与测试.md` 第 8 节。
- **release.yml 首跑修正**：最后一行输出语句引号没配平（Release 与附件都已建好、job 标红），拆成两条不嵌套引号的命令。
  第二次重推 tag 时撞上 422（删 tag 会把原 Release 降成草稿）：「已存在」分支的 `gh release edit` 加 `--draft=false`。
- 守卫 +10：`tests/test_workflow_shell_syntax.py`（对所有工作流的 `run` 脚本做 `bash -n`）、`tests/test_seed_collect_workflow.py::test_workflow_shape`（push 触发的分支与路径）、`tests/test_fresh_env.py::test_docs_show_the_real_version`
  （README / 安装页的示例版本 = 真实版本号）、`tests/test_release_workflow.py` 6 例。
- `.gitleaksignore` 多 1 行：本快照里 `tests/test_fresh_env.py` 的备份副本带着测试夹具的占位口令（第 421 行），登记指纹免得审计误报。

回滚 = 把本目录各 `.before` 文件按文件名还原（`_` 换回 `/`；**`dot-` 开头的是原本以点开头的文件**：`dot-github_…` → `.github/…`，
`dot-gitleaksignore.before` → `.gitleaksignore`）+ 删除 NEW_FILES.txt 里的 4 个新文件，然后 `pip install -e .`（版本号变了，可编辑安装重新登记一下）。
Release 与 tag `v0.1.0` 是 GitHub 上的对象，回滚本提交不会删掉它们——要撤就在 Releases 页删掉 Release、`git push origin :refs/tags/v0.1.0` 删 tag。
