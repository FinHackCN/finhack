# docs-walkthrough-r2c-20261222 · 第五批：终验净室数字重写 + 影像（47 个）+ B26 Web 失败提示 + B27 数据供应扫描 · 2026-12-22

- B26：tasks.TaskFailure / _cli_task 带回子进程最后几行；B27：_supply_scan 回退 codebased 年目录。对赌 +5；全量 2845 passed。

回滚 = 把本目录各 `.before` 文件按文件名（`_` 换回 `/`）还原 + 删除 NEW_FILES.txt 里的新文件 + 按 DELETED_FILES.txt 恢复删除的文件，
然后 `pip install -e .`、重启 dashboard（改了 core.py / cli_spec.py）。

影像（docs/assets/*.png / *.gif）不放进快照：旧图在 git 历史里（提交 74c4830 及之前），回滚用 `git checkout 74c4830 -- docs/assets/<文件>`。
