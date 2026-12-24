# fulltest-m6-r3-20261221 · 全面测试 finhack-m6 第三轮（复权重复因子口径统一 / 预加载配置收紧 / 测试夹具不再废全局 time.sleep）· 2026-12-21 做完，2026-12-24 合入 main

- **复权**（`finhack/library/data.py`）：逐标的版 `_apply_adjustment` 三处排序改稳定排序（`kind='stable'`）——因子表同一代码同一天有重复行时
  取文件中靠后的一条，与整表版 `_apply_adjustment_fast`、与 `drop_duplicates(keep='last')` 的约定一致。生产因子表实测 0 重复，现网结果不变。
- **预加载配置**（`finhack/trader/backtest/core/data_center.py`）：`preload_extra_months` 认整数值的浮点写法（`3.0` / `'3.0'` / `'1e1'`，`2.9` 仍不猜）；
  命令行给 `None`（月数给空串）视为没给、不覆盖配置文件（`preload_data=` 空串仍是「关」，原语义）；`settings` 里的 `None` 落到 `data_config`；月数上限 36。
- **缓存清理线程**（`finhack/library/data.py`）：Event.wait 计时这一修法 main 上已经有（2026-12-22 `cleanroom-walkthrough` 批先落地，查到的是同一个
  「整份全量卡住」的根因）。本批只并入两点：留线程句柄 `self._cleanup_thread`；`shutdown()` 等它退出（最多 5 秒）再关线程池。
- **测试夹具**（`tests/conftest.py` 与 4 个采集器 / 环境用例文件）：新增 `TimeProxy`（只替换 sleep 的 time 替身）与 `patch_tushare_collector_no_sleep`
  （按包里实际有的子模块扫）；「把全局 `time.sleep` 打桩成空操作」的写法全部换掉——全局打桩期间，同进程里靠 sleep 计时的后台线程会集体空转。
  `finhack/library/db.py` 的 `DB.delete_strictly` 把 `import time` 提到模块顶部（语义不变，为了能只给本模块换替身）。
- 对赌：`tests/test_fulltest_m6_r3_20261221.py` 32 例 + `tests/test_v19_data_safety.py` 1 例守卫（夹具运行期间全局 `time.sleep` 必须还是原函数）。

**行为变化**：只有两处——因子表同码同日重复时逐标的版「取哪一条」从看数据变成取靠后一条；预加载配置的边界写法（见上）。其余是测试与线程收尾，不改回测结果。

回滚 = 在仓库根目录执行下面 9 行（把各 `.before` 还原 + 删除本批唯一的新文件；本批没有删除的文件），然后 `pip install -e .`、
**预检后**重启 dashboard（它进程内 import 了 `finhack/library/data.py`）。文件名里的 `_` 不能简单换回 `/`——`data_center.py`、
`test_fresh_env.py` 这类文件名自己就带下划线，所以要按下面的对照来：

```bash
D=versions/fulltest-m6-r3-20261221
cp "$D/finhack_library_data.py.before" finhack/library/data.py
cp "$D/finhack_library_db.py.before" finhack/library/db.py
cp "$D/finhack_trader_backtest_core_data_center.py.before" finhack/trader/backtest/core/data_center.py
cp "$D/tests_conftest.py.before" tests/conftest.py
cp "$D/tests_test_collector_delete_then_write.py.before" tests/test_collector_delete_then_write.py
cp "$D/tests_test_collector_fix_by_date.py.before" tests/test_collector_fix_by_date.py
cp "$D/tests_test_fresh_env.py.before" tests/test_fresh_env.py
cp "$D/tests_test_v19_data_safety.py.before" tests/test_v19_data_safety.py
rm tests/test_fulltest_m6_r3_20261221.py
```

注意：`.before` 是 **2026-12-24 合并前 main（657c591）的版本**。分支上 12-21 存的那份快照是按 `704ae03` 存的——合并后照它回滚会连带撤掉 main 这三天的
别的改动（`data.py` 的 D8 缓存键 / `coerce_time`、`db.py` 的 `exec_ok`、`data_center.py` 的月缓存新鲜度自愈等），所以合并时刷新成了合并前的版本。
还原后这 8 个文件与合并前的 main 逐字节一致（合并时用脚本核对过）。
