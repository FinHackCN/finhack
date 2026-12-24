# release-0.1.1-20261225 · 第二个正式 Release（0.1.0 之后的修复版）· 2026-12-25

基线：收尾提交 `50a428f`（本目录各 `.before` 就是这一版）。用户 12-25「看看还有没有未完成、未合并的分支，收个尾，然后发版」。

- `finhack/__init__.py`：`__version__` 0.1.0 → 0.1.1（唯一出处；`setup.py` 与 `finhack --version` 都从它读）。
- `README.md`、`docs/安装.md`：`finhack --version` 的示例输出改 0.1.1（`tests/test_fresh_env.py::test_docs_show_the_real_version` 守着）。
- `docs/assets/demo-install.gif`：在净室里重录（`pip check` → No broken requirements found.；`finhack --version` → finhack 0.1.1）。
- `.github/release-notes/v0.1.1.md`（新文件）：Release 页面上显示的说明。
- `SECURITY.md`：「支持的版本」的当前版本改 v0.1.1。
- `CHANGELOG.md`：`release-0.1.1` 条目；版本索引里「未发布」行的 10 个批次挪进 `v0.1.1` 行。

Release 本身由推 `v0.1.1` tag 触发 `.github/workflows/release.yml` 建（附件 = `examples/demo-data/` 里的演示数据包与 `.sha256`）。

## 回滚

版本回滚 = 把本目录各 `.before` 按文件名还原（`_` 换回 `/`；`dot-` 前缀是原本以点开头的路径段）+ 删 `NEW_FILES.txt` 里的说明文件 + `pip install -e .`。
已发布的 Release 要撤：Releases 页删掉 v0.1.1，再 `git push origin :refs/tags/v0.1.1`；版本索引把 `v0.1.1` 行的批次挪回「未发布」行
（`tests/test_changelog_index.py` 会提醒）。只撤说明文字或 GIF 不影响代码。
