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
  grep -q "\[VERIFY-v13b-dividend-cash\] OK delta=177.480" "$LOGDIR/all.out" || { echo "v13b 分红现金入账失效"; FAIL=1; }
  grep -q "\[VERIFY-v13b-cost-adjust\] OK" "$LOGDIR/all.out" || { echo "v13b 分红成本调减失效"; FAIL=1; }
  grep -q "\[VERIFY-v14-suspended-kline\] n=14 last=2024-01-19" "$LOGDIR/all.out" || { echo "v14 1d 当日可见性(T-1)失效"; FAIL=1; }
  grep -q "\[VERIFY-V7-mtm\] OK" "$LOGDIR/all.out" || { echo "v7 期货逐日盯市失效（A1）"; FAIL=1; }
  grep -q "\[VERIFY-v16-noon\] OK" "$LOGDIR/all.out" || { echo "v16 午休边界失效（A2 freq 默认）"; FAIL=1; }
  grep -q "\[VERIFY-v16-close\] OK" "$LOGDIR/all.out" || { echo "v16 收盘边界失效"; FAIL=1; }
  # v18 高频强度（G2）：单日 9 笔交替全成交 + 期末费率扣量持仓 + 现金守恒带
  # 注：[HFT] 逐笔行在 runner LOGDIR 的 v18.log（run() 只把 [VERIFY- 行打进
  # all.out——第二条断言曾错引 all.out 恒空，2026-11-01 full 首跑暴露后改锚
  # final 行的 trades 计数）
  grep -q "VERIFY-v18-final] pos_vol=0.009" "$LOGDIR/all.out" || { echo "v18 高频探针失效（G2）"; FAIL=1; }
  grep -qE "VERIFY-v18-final] pos_vol=0\.009[0-9]* trades=(9|1[0-9]|2[0-4]) " "$LOGDIR/all.out" || { echo "v18 高频成交笔数不足"; FAIL=1; }
  # v2b 涨停对称（缺口#4）：涨停日买入被拒（对照日成交+持仓保持 100）
  grep -q "\[VERIFY-V2b-protect\] OK pos_vol=100" "$LOGDIR/all.out" || { echo "v2b 涨停拒买失效（对称性）"; FAIL=1; }
  # v19 强平链路（缺口#1）：3-24 强平清零+残值未穿仓+强平成交入 trades（两 bug 修复锚）
  grep -q "\[VERIFY-v19-liquidated\] OK" "$LOGDIR/all.out" || { echo "v19 强平未清零"; FAIL=1; }
  grep -q "\[VERIFY-v19-residual\] OK total=39504.80" "$LOGDIR/all.out" || { echo "v19 强平残值漂移（权益口径）"; FAIL=1; }
  grep -q "\[VERIFY-v19-trades\] OK entry=35手@5577 → 强平 2026-03-24@5119" "$LOGDIR/all.out" || { echo "v19 强平成交不可见/价格漂移"; FAIL=1; }
  # v19b crypto 空头强平（缺口#1 另一半）：02-28 强平@62487.9。
  # 【2026-12-20 重锚，用户裁决】加密行情数据更新后建仓价 52846→54484、残值 53710.13→55927.52、强平收盘价 61000.0→62487.9；
  # 在 e96d59b（本批改动之前）的临时 worktree 上同一探针逐字相同——是数据变了，不是代码引入。
  grep -q "\[VERIFY-v19b-liquidated\] OK" "$LOGDIR/all.out" || { echo "v19b 空头强平未清零"; FAIL=1; }
  grep -q "\[VERIFY-v19b-residual\] OK total=55927.52" "$LOGDIR/all.out" || { echo "v19b 空头强平残值漂移"; FAIL=1; }
  grep -q "\[VERIFY-v19b-trades\] OK entry=5.5034@54484 → 强平 2024-02-28@62487.9" "$LOGDIR/all.out" || { echo "v19b 强平成交不可见/价格漂移"; FAIL=1; }
  # v20 科创板 200 股起买（comprehensive 语义定案实现）：100 拒/200/250 成/450 无截整
  grep -q "\[VERIFY-v20-final\] OK pos_vol=450.0" "$LOGDIR/all.out" || { echo "v20 科创板起买/递增失效"; FAIL=1; }
  grep -q "\[VERIFY-v20-reject100\] OK" "$LOGDIR/all.out" || { echo "v20 科创板 100 股未拒"; FAIL=1; }
fi

step "ma_cross 确定性基线"
( cd $PROJ && $FINHACK trader run --vendor=backtest --project_path=$PROJ \
    market=cn_stock start_time=2024-03-01 end_time=2024-06-30 freq=1d \
    strategy=ma_cross cash=1000000 benchmark=000300.SH > "$LOGDIR/ma_cross.log" 2>&1 ) || FAIL=1
# 断言容差化（2026-10-30，移动目标实证后定案）：百分比位/笔数严格匹配
# （对 data 层微差不敏感——两形态下 -4.1541%/20 同值实证）；净盈亏/期末权益
# 元级容差 ±1 元（data.py 并行开发未提交改动[CSV 优先/时区归一]的每次编辑
# 经价格微差传导为分位级尾差——16:01 编辑实测 3 分钱翻转 quick/full 两轮；
# 连跑两次逐字一致实证引擎确定性完好，非引擎非确定性）。
MA_RET=$(grep -a "回测绩效 - 总收益" "$LOGDIR/ma_cross.log" | tail -1 | grep -oE "\-?[0-9.]+%" | head -1)
MA_KEY=$(grep -oE "夏普比率: -?[0-9.]+, 最大回撤: -?[0-9.]+%, 盈利日占比: [0-9.]+%, 交易次数: [0-9]+" "$LOGDIR/ma_cross.log" | tail -1)
MA_PNL=$(grep -oE "净盈亏 -?[0-9,.]+ 元" "$LOGDIR/ma_cross.log" | tail -1 | grep -oE "\-?[0-9,.]+" | tr -d ',')
echo "ma_cross: 总收益 $MA_RET | ${MA_KEY}（净盈亏 $MA_PNL 元）"
# 基线重锚（2026-10-27，DataCenter 标的覆盖校验修复）：旧基线 -1.68%/18笔 中
# 600036 回买延迟至 04-16——月缓存 tmax 滞后（自愈去抖）导致信号拖后两周的错误
# 行为。修复后数据视角新鲜（04-01 可见 03-31，探针实证），600036 回买 04-02，
# 与 backtrader 桥（04-01，当根可见性语义）仅差一天（白名单级联）。
# 基线重锚（2026-12-19，审计 v2 遗留项）：上一版锚 -4.1541% / -41540.74 自 d1f2334（B01b）起
# 过期。实值 -4.1320% / -41320.32（夏普 -1.51 / 回撤 -5.73% / 盈利日占比 31.25% / 20 笔），
# 12-12 与 12-19 在 HEAD 两次实测同值、跨 30+ 提交稳定 7 天，且缩减分支修复（5a347d6）前后
# 去 [性能] 行后 446 行日志逐行相同。默认配置零漂移另由 pytest 与探针锚点守。
[ "$MA_RET" = "-4.1320%" ] && [ "$MA_KEY" = "夏普比率: -1.51, 最大回撤: -5.73%, 盈利日占比: 31.25%, 交易次数: 20" ] \
  || { echo "ma_cross 基线漂移（百分比位/笔数，期望 -4.1320%/20笔）：got $MA_RET | $MA_KEY"; FAIL=1; }
awk -v p="$MA_PNL" 'BEGIN { d=p-(-41320.32); if (d<0) d=-d; if (d>1.0) exit 1 }' \
  || { echo "ma_cross 净盈亏超元级容差（±1 元，data 层微差传导量级）：$MA_PNL vs -41320.32"; FAIL=1; }

echo
if [ $FAIL -eq 0 ]; then
  echo "✅ ALL GREEN （日志: ${LOGDIR}）"
else
  echo "❌ REGRESSION DETECTED（日志: ${LOGDIR}）"
fi
exit $FAIL
