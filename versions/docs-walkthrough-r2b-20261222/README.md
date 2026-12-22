# docs-walkthrough-r2b-20261222 · 第四批（S1.4 其余步骤集抓到的问题）：B20 factor run 重跑越界不再全部失败 / B21 mining 有界 / B22 sklearn run / B23 run --steps 日期 / B24 模拟盘缺缓存提示 / B25 sqlite 方言建表；第三批 demo init 与 seed 包 · 2026-12-22

- 对赌：test_docs_walkthrough_r2b_20261222.py 10 例、test_demo_init.py 15 例、test_seed_collect_workflow.py 5 例；相关回归 94 passed；分支全量 2769 passed（第五批前）。

回滚 = 把本目录各 `.before` 文件按文件名（`_` 换回 `/`）还原 + 删除 NEW_FILES.txt 里的新文件 + 按 DELETED_FILES.txt 恢复删除的文件，
然后 `pip install -e .`、重启 dashboard（改了 core.py / cli_spec.py）。
