# oss-fixes-20261217 回滚快照

开源项目自检第二轮的功能缺陷与文档缺口修复（见 CHANGELOG「oss-fixes — 2026-12-17」）。修改前的版本取自 8dfec75。

回滚（按需挑着做）：
- 改动过的文件：`cp versions/oss-fixes-20261217/<名字>.before <原路径>`（对应关系见文件名：路径分隔符换成下划线，中文名的 docs 用下划线连）。
- 模板里的旧版 rqalpha 宿主副本（本轮删掉的三个文件）：把 `template_trader_rqalpha_*.before` 按下面的名字拷回
  `finhack/widgets/templates/empty_project/trader/rqalpha/`——`__init__.py`、`append_code.py`、`rqalpha_trader.py`。
- 新增的两个测试文件：删 `tests/test_v24_code_gaps.py`、`tests/test_v24_precheck_hints.py`。
- 改了 dashboard.html：回滚后要重启 `finhack server run` 页面才变（进程内）。
只回滚代码不回滚文档（或反过来）也可以，两边互不依赖；但回滚 B180（SQLite 读操作不建库）不需要动任何数据文件。
