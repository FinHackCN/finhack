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
- v7  期货盯市（已知限制：权益曲线抖动）
