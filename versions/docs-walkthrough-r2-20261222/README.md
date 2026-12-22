# docs-walkthrough-r2-20261222 · 按文档逐条实跑第一批 · 2026-12-22

- ① 模板 testmodule 重写为最小模块（删 1testmodule_loader.py、testmodule/default/testmodule.py）；
- ② core.py / cli_spec.py：自定义模块登记扩到 `<模块>/<vendor>/` 目录、无 Loader 回退 BaseLoader、`finhack <自定义模块> -h` 渲染帮助；
- ③ preCheck 惰性导入 + 递归遍历指标库 + 库不可用一句说明；factorManager.getIndicatorsList 递归；
- ④ 回测结束四行结果改 print（`--log_level=WARNING` 下仍可见）；
- ⑤ `factor compute` → 一句说明 + 退出码 2；
- ⑥ docker.sh 支持 `FINHACK_DOCKER_*` 环境变量与 `FINHACK_DOCKER_YES=1`。
- 对赌：tests/test_docs_walkthrough_r2_20261222.py 17 passed（未修 006daef 上 13 红）；相关回归 296 passed。

回滚 = 把本目录各 `.before` 文件按文件名（`_` 换回 `/`）还原 + 删除 NEW_FILES.txt 里的新文件 + 按 DELETED_FILES.txt 恢复删除的文件，
然后 `pip install -e .`、重启 dashboard（改了 core.py / cli_spec.py）。
