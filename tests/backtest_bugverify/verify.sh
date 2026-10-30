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
  # 接口矩阵探针断言（v11a-d/v12）
  grep -q "\[VERIFY-v11a-account-init\] OK" "$LOGDIR/all.out" || { echo "v11a 空账户查询失效"; FAIL=1; }
  grep -q "\[VERIFY-v11b-buy-unknown-code\] OK ret=None" "$LOGDIR/all.out" || { echo "v11b 未知代码拒单失效（B3）"; FAIL=1; }
  grep -q "\[VERIFY-v11b-buy-odd-150\] OK ret=None" "$LOGDIR/all.out" || { echo "v11b 非整手拒单失效"; FAIL=1; }
  grep -q "\[VERIFY-v11c-t1-settled\] OK" "$LOGDIR/all.out" || { echo "v11c T+1 撮合复核失效"; FAIL=1; }
  grep -q "\[VERIFY-v11c-account-consistency\] OK" "$LOGDIR/all.out" || { echo "v11c 账户守恒失效"; FAIL=1; }
  grep -q "\[VERIFY-v11d-cancel-pending\] OK ret=True" "$LOGDIR/all.out" || { echo "v11d 撤单接口失效（B1）"; FAIL=1; }
  grep -q "\[VERIFY-v12-cleared-final\] OK" "$LOGDIR/all.out" || { echo "v12 期货双向清零失效（B1）"; FAIL=1; }
  grep -q "\[VERIFY-v12-trades-final\].*n=4" "$LOGDIR/all.out" || { echo "v12 双向成交链失效"; FAIL=1; }
  # 覆盖审计 P0 补齐（2026-10-28）：1m 可见性 + 分红端到端 + 1d 当日可见性
  grep -q "\[VERIFY-v13a-visibility\] OK" "$LOGDIR/all.out" || { echo "v13a 1m 可见性语义失效"; FAIL=1; }
  grep -q "\[VERIFY-v13b-dividend-cash\] OK delta=17.748" "$LOGDIR/all.out" || { echo "v13b 分红现金入账失效"; FAIL=1; }
  grep -q "\[VERIFY-v13b-cost-adjust\] OK" "$LOGDIR/all.out" || { echo "v13b 分红成本调减失效"; FAIL=1; }
  grep -q "\[VERIFY-v14-suspended-kline\] n=14 last=2024-01-19" "$LOGDIR/all.out" || { echo "v14 1d 当日可见性(T-1)失效"; FAIL=1; }
  grep -q "\[VERIFY-V7-mtm\] OK" "$LOGDIR/all.out" || { echo "v7 期货逐日盯市失效（A1）"; FAIL=1; }
  grep -q "\[VERIFY-v16-noon\] OK" "$LOGDIR/all.out" || { echo "v16 午休边界失效（A2 freq 默认）"; FAIL=1; }
  grep -q "\[VERIFY-v16-close\] OK" "$LOGDIR/all.out" || { echo "v16 收盘边界失效"; FAIL=1; }
fi

step "ma_cross 确定性基线"
( cd $PROJ && $FINHACK trader run --vendor=backtest --project_path=$PROJ \
    market=cn_stock start_time=2024-03-01 end_time=2024-06-30 freq=1d \
    strategy=ma_cross cash=1000000 benchmark=000300.SH > "$LOGDIR/ma_cross.log" 2>&1 ) || FAIL=1
# 提取格式与 L67 期望串同步（2026-10-30 修半更新 bug：续三十二绩效显示层
# 修复改了输出格式[净盈亏/期末权益段+胜率→盈利日占比]，期望串已重锚而提取
# grep 仍是旧格式 → 提取恒空、verify quick 自那以后恒报漂移[实值零漂移]）
MA=$(grep -oE "总收益: -?[0-9.]+% \(净盈亏 -?[0-9,.]+ 元, 期末权益 [0-9,.]+\), 年化收益: -?[0-9.]+%, 夏普比率: -?[0-9.]+, 最大回撤: -?[0-9.]+%, 盈利日占比: [0-9.]+%, 交易次数: [0-9]+" "$LOGDIR/ma_cross.log" | tail -1)
echo "ma_cross: $MA"
# 基线重锚（2026-10-27，DataCenter 标的覆盖校验修复）：旧基线 -1.68%/18笔 中
# 600036 回买延迟至 04-16——月缓存 tmax 滞后（自愈去抖）导致信号拖后两周的错误
# 行为。修复后数据视角新鲜（04-01 可见 03-31，探针实证），600036 回买 04-02，
# 与 backtrader 桥（04-01，当根可见性语义）仅差一天（白名单级联）。
[ "$MA" = "总收益: -4.1541% (净盈亏 -41,540.77 元, 期末权益 958,459.23), 年化收益: -12.51%, 夏普比率: -1.52, 最大回撤: -5.75%, 盈利日占比: 31.25%, 交易次数: 20" ] \
  || { echo "ma_cross 基线漂移（期望 -4.1541%/20笔，重锚于绩效显示层修复(2026-10-30)）"; FAIL=1; }

echo
if [ $FAIL -eq 0 ]; then
  echo "✅ ALL GREEN （日志: $LOGDIR）"
else
  echo "❌ REGRESSION DETECTED（日志: $LOGDIR）"
fi
exit $FAIL
