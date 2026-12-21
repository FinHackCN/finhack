# cleanroom-walkthrough-20261222 · 文档走查第二轮：全新环境按快速开始走一遍暴露的四个真问题 · 2026-12-22

- B1 锁文件缺 `cryptography`：PyMySQL 连 MySQL 8 的默认认证（caching_sha2_password）需要它，此前靠别的包顺带装上。
  全新 venv 里 `trainer run` 刷 78 段 traceback，训练 / 回测 / 因子分析的记录全部入不了库。→ `requirements.in` 声明、
  `requirements.txt` 钉 46.0.3（与生产一致）。`finhack/library/monitor.py`：认出这类「环境缺东西」的错误，一句
  「缺什么、怎么办」（`pip install cryptography`），每个方法只提示一次、不打整段 traceback，`last_db_error()` 带中文原因。
- B2 框架表「自动补建」在连不上库时谎报成功：`finhack/library/schema.py` 的探测与建表原来靠 `try/except` 判失败，
  但 `@dbMonitor` 把异常咽成空结果 → 照样逐表打印「已自动建好」。→ `SELECT 1` 要真的拿到一行；每条建表语句后要真的
  查到表，查不到就说「自动建表失败」并带上原因；失败不记「已做过」，下次再试。
- B3 训练入库失败没有任何提示、仍算成功：两个训练器的 `except` 同样永远不触发。→ 入库后回查 `auto_train` 确有该行，
  否则 run 标 degraded、输出一句中文说明（模型与预测已生成、dashboard 看不到、怎么补）；`score()` 在库里没有记录时
  按本次训练的 shift / end_date 照样评分（评分只需要预测值与行情）。
- B5 日线月缓存的新鲜度按「整月最大时间」判定：只要有一只标的的行到了最新可见日，整月就算新鲜，其余标的的行可以停在
  很多天以前（谁触发重载谁的行才更新）。实测 ma_cross 回测：涨跌停校验取「前收盘」，601727.SH 在 09-30 拿到 09-05 的、
  600895.SH 在 09-23 拿到 09-10 的——涨停价算错，真实可成交的订单被拒；策略按窗口取数读到的一样是旧行。
  → `finhack/trader/backtest/core/data_center.py` 的 `_get_from_cache` 日线分支：请求窗口最后一个月里，请求标的的最后一行
  早于缓存里可见的最新日期 → 直连补齐、并入月缓存与本次返回；按 (缓存键, 标的, 参照日, 口径) 去抖（停牌标的每天最多一次）。
- B6 训练用的特征因子不存在（或训练段整行没有值）时照样「训练成功」、产出常数模型并入库（IC=0.0000、0 个交易日），
  只有一条预测段的 WARNING。→ `finhack/trainer/trainer.py` 的 `getTrainData` 在装配数据前校验：因子库里没有这些列、
  或训练区间内整行缺失超过一半 → `UserFacingError`（退出码 4），消息写清缺哪些、先跑哪条 `finhack factor run`。
- B7 数据接口的缓存清理线程在 `time.sleep` 被替换时变成忙等：`finhack/library/data.py` 的 `cleanup_task` 原来 `while True: time.sleep(60)`，
  `tests/test_v19_data_safety.py` 的采集器用例把 time.sleep 整体换成空函数，进程里二十几个存活的清理线程随即忙等，
  全量测试在那里卡了十分钟以上（未修的 main 上同样卡，卡在 r1 / r3 用例）。→ 等待改用 `threading.Event.wait`（不走 time.sleep），
  `shutdown()` 时 set 事件让线程停下（原来守护线程永不退出，每个项目实例留一个）。
- 对赌：`tests/test_cleanroom_walkthrough_20261222.py` 19 例——修后全绿；同一文件放到未修的 main（d5a208b）上 15 红 4 绿
  （绿的两例一个是「环境里 import 得到 cryptography」、一个是回归守卫）。
- 回滚：把本目录各 `.before` 按文件名还原回原位（`requirements.txt.before` → `requirements.txt`，下划线还原成斜杠），
  然后 `pip install -e .`（依赖回到旧锁文件）并重启 dashboard；测试文件删除。
