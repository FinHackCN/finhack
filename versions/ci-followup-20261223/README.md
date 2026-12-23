# ci-followup-20261223 · 第六批：push 后 CI 首跑跟进（预检写了不报 / sqlite 框架库 / 西文 Windows 中文转义 / 库连不上干等） · 2026-12-23

- **preCheck**（`finhack/factor/default/preCheck.py`）：`_db_exec` 改用带成败的 `DB.exec_ok`（12-22 修 B9 时引入的回归：`DB.exec` 恒返回 None，
  只要这次调用写过库就返回空清单）；`_exact_factor_row` 取代 `where BINARY factor_name="x"`、`_sql_str` 取代 `\'` / `\n` 转义（SQLite 框架库下
  原来一行都写不进）；返回清单去重（原来首调每个新因子报两遍）。
- **DB.exec_ok**（`finhack/library/db.py`）：成功 True / 出错或拿不到写锁 False，不抛；`exec` 委托它、照旧恒返回 None。
- **dbMonitor 跳闸**（`finhack/library/monitor.py` + 新文件 `finhack/library/db_conn_hint.py` + `user_error.DatabaseUnavailable`）：
  框架库连不上时原来三层嵌套重试 5×5×5（一条命令干等十几分钟）；现在口令 / 授权 / 库名不对第一次就抛 `DatabaseUnavailable`（退出码 4 的
  `UserFacingError`），服务不可达在 `get_connection` 这一层照旧重试 5 次（约 31 秒）后抛它，之后同一连接立刻抛、60 秒后放一次新尝试；
  外层不再重试、不再改写成空结果。
  **行为变化**：库中断超过约 30 秒的长任务会带着「数据库连不上 [host:port/库] … 怎么办」快速失败，而不是干等几分钟后自己恢复——
  夜间任务依赖「库重启几分钟内自己扛过去」的话，回滚本批。
- **_make_stdio_safe**（`finhack/core/command/finhack.py`）：编不了中文的 stdout / stderr 改 UTF-8（原来 `backslashreplace`）。
- 文档：`docs/常见问题.md`「MySQL 不可达」按真实行为改写。对赌 +17（`tests/test_precheck_reports_changes.py` 4、`tests/test_db_unavailable_fast_fail.py` 7、
  `tests/test_oob_non_utf8_locale.py` +5、`test_docs_walkthrough_r2b` +1）；`tests/conftest.py` 每条用例前后清跳闸状态。

回滚 = 把本目录各 `.before` 文件按文件名（`_` 换回 `/`）还原 + 删除 NEW_FILES.txt 里的新文件（本批没有删除的文件），
然后 `pip install -e .`、**预检后**重启 dashboard（它进程内 import 了 `monitor.py` / `preCheck.py` / `core/command/finhack.py`；重启前照例先在备用端口预检）。
注意：回滚后 `tests/test_precheck_reports_changes.py` 等 3 个新测试文件已随 NEW_FILES.txt 删除，其余既有测试回到修前状态。
