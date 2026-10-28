# 回测引擎 bug 回归套件（2026-10-26 实测验证版）

用法：把 strategies/ 拷到 demo_project/strategies/（BASE_DIR 被 runtime 接管，策略必须在该目录），
runner 里 FINHACK/PROJ 指向本机路径后 ./run_verify.sh [v1|v2|v2c|v3|v3b|v4|v5|v5b|v6|v7|all]。

各探针验证点（详见任务报告 backtest-engine-bugs-verified.md）：
- v1  1d 未来函数（修复后：09:35 只见 T-1 bar）
- v2/v2b/v2c/v2d 涨跌停（修复后：跌停日卖出被拒；含根因探针）
- v3/v3b 期货费率（修复后：1bp 零税）
- v4/v4b 做空准入（修复后：A股明确拒绝）
- v5/v5b 平空方向（修复后：限价平空不成交、市价平空正确清仓）
- v6  港股除净（已知限制：无公司行为数据，跳空入损益）
- v7  期货盯市（修复后：保证金定格开仓价，差额恒=手续费；2026-10-29 A1 修复）
- v9  退市摘牌强制清仓
- v11a-d/v12  接口契约域（空账户/买入域/T+1 卖出域/订单域/期货双向）
- v13a 1m 可见性四形态（无未来泄露）｜v13b 分红账务端到端｜v14 1d 当日可见性
- v16 午休边界（异常捕获探针，不入 verify 断言——历史缺陷已定案翻案/修复）

## 探针姿势备忘（多轮实证教训，写新探针前必读）

1. **API 签名差异**：`get_current_price(context, code)` 收 context；`get_quotes(codes)`
   不收（native/bt/rq/nautilus 四家一致）——探针传错参数是空返回最常见根因，
   不是引擎缺陷（2026-10-29 续二 px_diag2 实证）。
2. **期望值不能直接抄 csv 标签**：1m 加载层对时间戳统一 -1min 归一（csv 结束
   标记→bar 开始时刻）——先确认引擎归一语义再写断言（A1 翻案教训）。
3. **探针 print 一律 flush=True**：策略 stdout 全缓冲，进程退出才 flush——
   「零输出」假象两次误导归因（v13a「卡住」定案为三因叠加错觉）。
4. **1d 撮合时序下当日单须次日复核**：当日买入持仓当日不可见（非 bug），
   断言写 t1-settled 形态（v11c/v12 模式）。
5. **期货取价用 position.last_price**：get_current_price 期货后缀兼容已修
   （541de72），但持仓对象取价仍是最稳路径（v7 模式）。
6. **判「卡死」前先看 CPU 时间**：孤儿进程在跑=没死（v13a 教训）。
