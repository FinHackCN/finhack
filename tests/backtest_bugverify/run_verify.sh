#!/bin/bash
# 回测 bug 验证套件 runner
# 用法: ./run_verify.sh [v1|v2|v3|v3b|v4|v5|v6|v7|v8|v9|all]
set -u
FINHACK=/root/anaconda3/envs/finhack-dev/bin/finhack
PROJ=/mnt/ssd2/finhack-dev/demo_project
# BASE_DIR overridden by demo_project runtime
LOGDIR=/data/ssd2/finhack-dev/test/bugverify/logs
mkdir -p "$LOGDIR"

run() {
  local name=$1; shift
  echo "===== RUN $name ====="
  cd "$PROJ" && "$FINHACK" trader run --vendor=backtest --project_path="$PROJ" "$@" \
    > "$LOGDIR/$name.log" 2>&1
  local rc=$?
  echo "exit=$rc log=$LOGDIR/$name.log"
  grep -E "\[VERIFY-" "$LOGDIR/$name.log" | head -40
}

case "${1:-all}" in
  v18) run v18 market=global_cryptospot start_time=2024-04-01 end_time=2024-04-03 freq=1m strategy=v18_hft_probe cash=100000 ;;
  v1) run v1 market=cn_stock start_time=2024-06-11 end_time=2024-06-14 freq=1d strategy=v1_lookahead cash=100000 ;;
  v2) run v2 market=cn_stock start_time=2024-02-01 end_time=2024-02-07 freq=1d strategy=v2_limitdown cash=100000 ;;
  v2b) run v2b market=cn_stock start_time=2024-02-19 end_time=2024-02-23 freq=1d strategy=v2b_limitup cash=100000 ;;
  v3) run v3 market=cn_future start_time=2026-02-02 end_time=2026-02-06 freq=1d strategy=v3_fee cash=200000 ;;
  v3b) run v3b market=cn_future start_time=2026-02-02 end_time=2026-02-05 freq=1d strategy=v3b_fee_today cash=200000 ;;
  v4) run v4 market=cn_stock start_time=2024-06-11 end_time=2024-06-14 freq=1d strategy=v4_short cash=100000 ;;
  v5) run v5 market=cn_future start_time=2026-02-02 end_time=2026-02-06 freq=1d strategy=v5_shortclose_limit cash=200000 ;;
  v6) run v6 market=hk_stock start_time=2024-05-06 end_time=2024-05-14 freq=1d strategy=v6_hk_div cash=100000 ;;
  v7) run v7 market=cn_future start_time=2026-02-02 end_time=2026-02-10 freq=1d strategy=v7_mtm cash=200000 ;;
  v8) run v8 market=cn_stock start_time=2024-06-11 end_time=2024-06-14 freq=1d strategy=v8_order_value cash=100000 ;;
  v9) run v9 market=cn_stock start_time=2024-04-08 end_time=2024-04-26 freq=1d strategy=v9_delist cash=100000 ;;
  v13a) run v13a market=cn_stock start_time=2024-06-03 end_time=2024-06-05 freq=1m strategy=v13a_1m_visibility cash=100000 ;;
  v13b) run v13b market=cn_stock start_time=2024-07-01 end_time=2024-07-20 freq=1d strategy=v13b_dividend cash=100000 ;;
  v14) run v14 market=cn_stock start_time=2024-01-10 end_time=2024-02-05 freq=1d strategy=v14_suspend cash=100000 ;;
  v16) run v16 market=cn_fund start_time=2025-09-11 end_time=2025-09-11 freq=1m strategy=v16_lunch_break cash=100000 ;;
  v17) run v17 market=cn_stock start_time=2024-04-01 end_time=2024-04-28 freq=1d strategy=v17_bonus cash=100000 ;;
  v11a) run v11a market=cn_stock start_time=2024-06-11 end_time=2024-06-12 freq=1d strategy=v11a_query cash=100000 ;;
  v11b) run v11b market=cn_stock start_time=2024-06-11 end_time=2024-06-13 freq=1d strategy=v11b_buy cash=100000 ;;
  v11c) run v11c market=cn_stock start_time=2024-06-11 end_time=2024-06-17 freq=1d strategy=v11c_sell cash=100000 ;;
  v11d) run v11d market=cn_stock start_time=2024-06-11 end_time=2024-06-17 freq=1d strategy=v11d_order cash=100000 ;;
  v12) run v12 market=cn_future start_time=2026-02-02 end_time=2026-02-09 freq=1d strategy=v12_future_api cash=200000 account_type=futures ;;
  v19) run v19 market=cn_future start_time=2026-03-23 end_time=2026-03-31 freq=1d strategy=v19_liquidation cash=200000 account_type=futures ;;
  v20) run v20 market=cn_stock start_time=2024-06-03 end_time=2024-06-06 freq=1d strategy=v20_star_lot cash=100000 ;;
  v19b) run v19b market=global_cryptoswap start_time=2024-02-27 end_time=2024-03-05 freq=1d strategy=v19b_short_liquidation cash=100000 account_type=futures ;;
  all)
    run v1 market=cn_stock start_time=2024-06-11 end_time=2024-06-14 freq=1d strategy=v1_lookahead cash=100000
    run v2 market=cn_stock start_time=2024-02-01 end_time=2024-02-07 freq=1d strategy=v2_limitdown cash=100000
    run v4 market=cn_stock start_time=2024-06-11 end_time=2024-06-14 freq=1d strategy=v4_short cash=100000
    run v6 market=hk_stock start_time=2024-05-06 end_time=2024-05-14 freq=1d strategy=v6_hk_div cash=100000
    run v3 market=cn_future start_time=2026-02-02 end_time=2026-02-06 freq=1d strategy=v3_fee cash=200000
    run v3b market=cn_future start_time=2026-02-02 end_time=2026-02-05 freq=1d strategy=v3b_fee_today cash=200000
    run v5 market=cn_future start_time=2026-02-02 end_time=2026-02-06 freq=1d strategy=v5_shortclose_limit cash=200000
    run v7 market=cn_future start_time=2026-02-02 end_time=2026-02-10 freq=1d strategy=v7_mtm cash=200000
    run v8 market=cn_stock start_time=2024-06-11 end_time=2024-06-14 freq=1d strategy=v8_order_value cash=100000
    run v9 market=cn_stock start_time=2024-04-08 end_time=2024-04-26 freq=1d strategy=v9_delist cash=100000
    run v11a market=cn_stock start_time=2024-06-11 end_time=2024-06-12 freq=1d strategy=v11a_query cash=100000
    run v11b market=cn_stock start_time=2024-06-11 end_time=2024-06-13 freq=1d strategy=v11b_buy cash=100000
    run v11c market=cn_stock start_time=2024-06-11 end_time=2024-06-17 freq=1d strategy=v11c_sell cash=100000
    run v11d market=cn_stock start_time=2024-06-11 end_time=2024-06-17 freq=1d strategy=v11d_order cash=100000
    run v12 market=cn_future start_time=2026-02-02 end_time=2026-02-09 freq=1d strategy=v12_future_api cash=200000 account_type=futures
    run v2b market=cn_stock start_time=2024-02-19 end_time=2024-02-23 freq=1d strategy=v2b_limitup cash=100000
    run v19 market=cn_future start_time=2026-03-23 end_time=2026-03-31 freq=1d strategy=v19_liquidation cash=200000 account_type=futures
    run v18 market=global_cryptospot start_time=2024-04-01 end_time=2024-04-03 freq=1m strategy=v18_hft_probe cash=100000
    run v20 market=cn_stock start_time=2024-06-03 end_time=2024-06-06 freq=1d strategy=v20_star_lot cash=100000
    run v19b market=global_cryptoswap start_time=2024-02-27 end_time=2024-03-05 freq=1d strategy=v19b_short_liquidation cash=100000 account_type=futures
    run v13a market=cn_stock start_time=2024-06-03 end_time=2024-06-05 freq=1m strategy=v13a_1m_visibility cash=100000
    run v13b market=cn_stock start_time=2024-07-01 end_time=2024-07-20 freq=1d strategy=v13b_dividend cash=100000
    run v14 market=cn_stock start_time=2024-01-10 end_time=2024-02-05 freq=1d strategy=v14_suspend cash=100000
    run v16 market=cn_fund start_time=2025-09-11 end_time=2025-09-11 freq=1m strategy=v16_lunch_break cash=100000
    ;;
  *) echo "unknown $1"; exit 1;;
esac
