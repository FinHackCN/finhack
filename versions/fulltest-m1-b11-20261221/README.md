# fulltest-m1-b11-20261221 · 全面测试 M1 第二轮 B11（kline cache 拼错参数假成功）· 2026-12-21

- 改动：`finhack/kline/default/default_kline.py`——显式给出的 market / freq / year 不合法 → `UserFacingError`
  （CLI 退出码 4、不出 traceback；经 `/api/run/kline_cache` 触发时任务显示失败）；该年份目录不存在 → WARNING 跳过
  （原来只接 PermissionError，直接 FileNotFoundError traceback）。
- 对赌：`tests/test_kline_cache_invalid_args.py`（9 例，含 env -i 独立进程实跑：修前 rc=0 假成功 → 修后 rc=4）。
- 回滚：`cp versions/fulltest-m1-b11-20261221/finhack_kline_default_default_kline.py.before finhack/kline/default/default_kline.py`（kline cache 是子进程，下一次调用即生效；
  dashboard 进程若已 import 该模块需 `systemctl restart finhack-dashboard`）。
- 合并提交：ff114687（分支 fix/20261221-kline-cache-invalid-args，基于 bbd173e2）。
