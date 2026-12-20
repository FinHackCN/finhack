#!/bin/bash
# M8 模拟盘升级验收 harness（M8-1d / M8-2d / M8-3d + 判据产出）
#
# 【fulltest-r2 2026-12-20 D-T2】只在「临时项目 + 被测仓库副本」里跑，禁止生产目录：
#   原脚本硬编码 PROJ=/mnt/ssd2/finhack-dev/demo_project（线上 finhack server 的 --project_path）
#   并 cd 进去写 data/paper/m8test_* 再 rm -rf，且走线上 editable 安装（测的是线上代码而非副本）。
# 用法：
#   FINHACK_TEST_PROJECT=<临时项目>  FINHACK_TEST_SRC=<被测仓库副本>  bash test/paper/run_m8_acceptance.sh
#   可选：FINHACK_TEST_PY / FINHACK_TEST_FINHACK / FINHACK_TEST_LOG
set -u
PROJ="${FINHACK_TEST_PROJECT:-}"
SRC="${FINHACK_TEST_SRC:-}"
if [ -z "$PROJ" ] || [ -z "$SRC" ]; then
  echo "[M8-ACCEPTANCE] 拒绝：须显式设置 FINHACK_TEST_PROJECT（临时项目）与 FINHACK_TEST_SRC（被测仓库副本）" >&2
  exit 2
fi
REALPROJ=`readlink -f "$PROJ"`
case "$REALPROJ" in
  /mnt/ssd2/finhack-dev*) echo "[M8-ACCEPTANCE] 拒绝：测试项目指向生产目录 $REALPROJ" >&2; exit 2;;
esac
PY="${FINHACK_TEST_PY:-/root/anaconda3/envs/finhack-dev/bin/python}"
FINHACK="${FINHACK_TEST_FINHACK:-/root/anaconda3/envs/finhack-dev/bin/finhack}"
LOG="${FINHACK_TEST_LOG:-/tmp/m8_acceptance.log}"
export PYTHONPATH="$SRC" PYTHONDONTWRITEBYTECODE=1 FINHACK_TEST_MYSQL=0
export FINHACK_TEST_PROJECT="$PROJ" FINHACK_TEST_RUNTIME_CACHE="$PROJ/data/cache"
pass=0; fail=0

step() { echo "===== $1 =====" | tee -a "$LOG"; }
check() { # check <名称> <退出码>
  if [ "$2" -eq 0 ]; then echo "[ACCEPT-PASS] $1" | tee -a "$LOG"; let pass+=1
  else echo "[ACCEPT-FAIL] $1" | tee -a "$LOG"; let fail+=1; fi
}

echo "M8 验收 `date '+%F %T'` 日志: $LOG"
echo "  项目(临时): $REALPROJ"
echo "  被测副本:   `readlink -f "$SRC"`"

# ---- M8-1d：三张表 + 回放（≥5 交易日；实测 80 日双模式）----
step "M8-1d 三张表持久化+回放"
cd "$SRC" && timeout 600 "$PY" test/paper/test_paper_ledger.py >>"$LOG" 2>&1
check "M8-1d ledger+replay" $?

# ---- M8-3a/3b：撮合语义 + 滑点等价性（12 项）----
step "M8-3a/3b 撮合语义单测"
cd "$SRC" && timeout 300 "$PY" test/paper/test_paper_matching.py >>"$LOG" 2>&1
check "M8-3 matching semantics" $?

# ---- M8-2d：对账 e2e（≥20 交易日 + 归因闭环）----
step "M8-2d paper vs 回测对账"
cd "$SRC" && timeout 900 "$PY" test/paper/test_paper_reconcile.py >>"$LOG" 2>&1
check "M8-2d reconcile e2e" $?

# ---- M8-3c：校准管线 ----
step "M8-3c 校准对拍管线"
cd "$SRC" && timeout 300 "$PY" test/paper/test_paper_calibration.py >>"$LOG" 2>&1
check "M8-3c calibration pipeline" $?

# ---- CLI 链路（Core 预热→unitrader vendor→paper bar_replay→三张表；临时项目 + 被测副本）----
step "CLI 全链路：finhack trader run --vendor=unitrader paper_match=bar_replay"
cd "$PROJ" && timeout 600 "$FINHACK" trader run --vendor=unitrader \
  --project_path="$PROJ" \
  market=cn_stock start_time=2024-03-01 end_time=2024-06-30 freq=1d \
  strategy=ma_cross cash=1000000 channel=paper paper_match=bar_replay \
  run_id=m8test_cli_bar >>"$LOG" 2>&1
rc=$?
if [ $rc -eq 0 ] && [ -f "$PROJ/data/paper/m8test_cli_bar/fills.parquet" ]; then
  check "CLI bar_replay 全链路" 0
else
  check "CLI bar_replay 全链路" 1
fi

# CLI 产物回放校验（M8-1c 工具的 CLI 形态）
step "CLI 回放工具 validate"
cd "$SRC" && timeout 120 "$PY" -m finhack.trader.unitrader.paper_replay \
  --project "$PROJ" --run_id m8test_cli_bar --validate >>"$LOG" 2>&1
check "CLI replay validate" $?

# ---- 判据文档在库（被测副本内）----
step "判据文档检查"
for f in docs/模拟盘三张表schema.md docs/模拟盘上线检查单.md; do
  if [ -s "$SRC/$f" ]; then check "文档 $f" 0; else check "文档 $f" 1; fi
done

# ---- 清理测试 run（只删本脚本创建的精确目录；REALPROJ 已保证不在生产树下）----
rm -rf "$REALPROJ/data/paper/m8test_cli_bar" /tmp/m8test_bt 2>/dev/null || true

echo "===== 验收汇总: PASS=$pass FAIL=$fail =====" | tee -a "$LOG"
if [ $fail -eq 0 ]; then echo "[M8-ACCEPTANCE] ALL PASS"; else echo "[M8-ACCEPTANCE] FAILED"; fi
exit $fail
