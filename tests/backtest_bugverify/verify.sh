#!/bin/bash
# 一键回归：pytest + bugverify v1-v9 + ma_cross 确定性基线断言
# 用法: ./verify.sh [quick|full]  （quick=pytest+v1+v9；full=全部，默认）
# 退出码非 0 = 有回归，CI/开发均可直接用。
set -u
FINHACK_PY=${FINHACK_PY:-/root/anaconda3/envs/finhack-dev/bin/python}
FINHACK=${FINHACK:-/root/anaconda3/envs/finhack-dev/bin/finhack}
REPO=/mnt/ssd2/finhack-dev/finhack
PROJ=/mnt/ssd2/finhack-dev/demo_project
RUNNER=$REPO/tests/backtest_bugverify/run_verify.sh
MODE=${1:-full}
LOGDIR=$(mktemp -d /tmp/verify.XXXXXX)
FAIL=0

step() { echo; echo "===== $1 ====="; }

step "pytest"
( cd $REPO && $FINHACK_PY -m pytest tests/ -q ) || FAIL=1

norm() { grep -E "\[VERIFY-" "$1" | sed -E 's/order_[A-Z0-9.]+_[0-9]+_[a-f0-9]+/order_ID/g'; }

if [ "$MODE" = "quick" ]; then
  step "bugverify quick (v1 v9)"
  bash $RUNNER v1 > "$LOGDIR/v1.out" 2>&1 || FAIL=1
  bash $RUNNER v9 > "$LOGDIR/v9.out" 2>&1 || FAIL=1
  grep -q "final cash=99985.56" "$LOGDIR/v1.out" || { echo "v1 final cash 基线漂移"; FAIL=1; }
  grep -q "day14 cash=99990.91.*positions=\[\]" "$LOGDIR/v9.out" || { echo "v9 退市清仓缺失"; FAIL=1; }
else
  step "bugverify all (v1-v9)"
  bash $RUNNER all > "$LOGDIR/all.out" 2>&1 || FAIL=1
  # 关键基线断言（确定性探针的锚点值）
  grep -q "final cash=99985.56" "$LOGDIR/all.out" || { echo "v1 final cash 基线漂移"; FAIL=1; }
  grep -q "跌停拒卖生效" "$LOGDIR/all.out" || { echo "v2 跌停拒卖失效"; FAIL=1; }
  grep -q "tax=0.0000" "$LOGDIR/all.out" || { echo "v3 期货零税失效"; FAIL=1; }
  grep -q "order_short 返回=None" "$LOGDIR/all.out" || { echo "v4 做空准入失效"; FAIL=1; }
  grep -q "day14 cash=99990.91.*positions=\[\]" "$LOGDIR/all.out" || { echo "v9 退市清仓失效"; FAIL=1; }
  grep -q "A)order_value short_open -> None" "$LOGDIR/all.out" || { echo "v8 order_value 做空准入失效"; FAIL=1; }
fi

step "ma_cross 确定性基线"
( cd $PROJ && $FINHACK trader run --vendor=backtest --project_path=$PROJ \
    market=cn_stock start_time=2024-03-01 end_time=2024-06-30 freq=1d \
    strategy=ma_cross cash=1000000 benchmark=000300.SH > "$LOGDIR/ma_cross.log" 2>&1 ) || FAIL=1
MA=$(grep -oE "总收益: -[0-9.]+%, 年化收益: -[0-9.]+%, 夏普比率: -[0-9.]+, 最大回撤: -[0-9.]+%, 胜率: [0-9.]+%, 交易次数: [0-9]+" "$LOGDIR/ma_cross.log" | tail -1)
echo "ma_cross: $MA"
[ "$MA" = "总收益: -1.68%, 年化收益: -5.20%, 夏普比率: -0.81, 最大回撤: -4.36%, 胜率: 30.00%, 交易次数: 18" ] \
  || { echo "ma_cross 基线漂移（期望 -1.68%/18笔）"; FAIL=1; }

echo
if [ $FAIL -eq 0 ]; then
  echo "✅ ALL GREEN （日志: $LOGDIR）"
else
  echo "❌ REGRESSION DETECTED（日志: $LOGDIR）"
fi
exit $FAIL
