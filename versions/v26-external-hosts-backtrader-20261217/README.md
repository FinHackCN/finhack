# v26：外部引擎宿主（backtrader 跑通）——2026-12-17

逐个修外部引擎的第 2 个（第 1 个是 rqalpha，见 `versions/v25-external-hosts-20261217/`）。修改前的版本取自 0afa77e。

回滚（按需挑着做）：
- 改动过的文件：`cp versions/v26-external-hosts-backtrader-20261217/<名字>.before <原路径>`（对应关系见文件名：路径分隔符换成下划线，中文名的 docs 用下划线连）。
- 新增的测试文件：删 `tests/test_v26_backtrader_host.py`。
- 整包回滚：`git revert ddcc4b5`（以及其后只改文档的更正提交，见 CHANGELOG）；按文件回滚用上面的 `cp`，并删掉新增的测试文件。
- `finhack/trader/vendor_common/base.py` 里新增的 `code_list` 与 `strategy_context` 对空头的识别是公共件——rqalpha 宿主也在用 `strategy_context`，只回滚这一个文件会把它一起退回；要退就整包退。
- 没有改页面、没有改数据文件，回滚后不需要重启任何服务。
