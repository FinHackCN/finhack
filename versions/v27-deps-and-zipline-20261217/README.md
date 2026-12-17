# v27：依赖放宽 + 外部引擎 extras；v28：zipline 宿主跑通——2026-12-17

两轮一起提交。修改前的版本取自 1178ed0（.before 文件 = 该提交的内容）。

回滚（按需挑着做）：
- 改动过的文件：`cp versions/v27-deps-and-zipline-20261217/<名字>.before <原路径>`（对应关系见文件名：路径分隔符换成下划线，中文名的 docs 用下划线连）。
- 新增的测试文件：删 `tests/test_v27_dependencies.py` 与 `tests/test_v28_zipline_host.py`。
- `tests/test_fresh_env.py` 的守卫放行了 typing-extensions 这一个区间依赖：回滚 requirements.txt 就要把这个守卫一起退回（否则它反过来红）。
- `requirements.txt` 回滚到 `typing-extensions==4.12.2` 后，已装外部引擎的环境 `pip check` 会重新报冲突（引擎依赖的版本更新）。
- 整包回滚：`git revert <本次提交>`；按文件回滚用上面的 `cp`，并删掉两个新增的测试文件。
- 没有改页面、没有改数据文件、没有重启任何服务；`~/.zipline/data/` 下旧的无指纹 bundle 目录可以删（不再被命中）。
