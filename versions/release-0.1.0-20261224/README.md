# release-0.1.0-20261224 · 首个 Release：版本号 0.1.0 + seed-collect 改了采集器就自动重采 · 2026-12-24

- **版本号**：`finhack/__init__.py` 的 `__version__` 从 `0.0.3.dev2` 改为 `0.1.0`（`setup.py` 与 `finhack --version` 都从这一处读）；README、`docs/安装.md`
  的示例输出同步；`docs/assets/demo-install.gif` 重录（画面里是 `finhack 0.1.0`）。
- **seed-collect 工作流**：加 push 触发——main 上改了 `finhack/collector/akshare/**`、`finhack/collector/baseCollector.py`、
  `script/validate_market_data.py` 或这个工作流文件时自动重采一次（原来只有手动触发 + 每周一 02:00 UTC）。
  行为变化：以后每次合并采集器改动都会占用一个 Ubuntu runner 约 10～20 分钟（akshare 免费源，无 token）。
- 守卫 +2：`tests/test_seed_collect_workflow.py::test_workflow_shape`（push 触发的分支与路径）、`tests/test_fresh_env.py::test_docs_show_the_real_version`
  （README / 安装页的示例版本 = 真实版本号）。

回滚 = 把本目录各 `.before` 文件按文件名还原（`_` 换回 `/`；`dot-github_` 开头的是 `.github/` 下的文件，本批没有新增 / 删除的文件），
然后 `pip install -e .`（版本号变了，可编辑安装重新登记一下）。Release 与 tag `v0.1.0` 是 GitHub 上的对象，回滚本提交不会删掉它们——
要撤就在 Releases 页删掉 Release、`git push origin :refs/tags/v0.1.0` 删 tag。
