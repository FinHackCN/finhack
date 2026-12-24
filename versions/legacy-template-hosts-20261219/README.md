# legacy-template-hosts-20261219 — 项目模板旧宿主下线快照（2026-12-19，用户裁决）

裁决：推翻 v20 B173「旧宿主目录按决定保留」——模板 `finhack/widgets/templates/empty_project/trader/{qmt,sim,miniqmt}`
（40 个文件）从模板移除。依据：用模板真实新建项目实测，`finhack trader run --vendor=qmt|miniqmt` 宿主模块能加载，但类没有
`__init__(args)`（只有 `run(self, args=None)`），与 BaseLoader 契约不符 → `TypeError: … takes no arguments`，而且进程退出码是 0；
`--vendor=sim` 因宿主文件名 `qmt_trader.py` 不合约定不可达。跑不起来的代码留在模板里只会让每个新项目带上它。
代码可从本目录找回。

## 本目录内容

| 内容 | 说明 |
|---|---|
| `empty_project/trader/{qmt,sim,miniqmt}/` | 被移除的 40 个文件原样（mv 进来，mtime / 权限未动） |
| `MANIFEST.md5` | 40 个文件移除前 md5（路径相对 `empty_project/trader/`） |
| `*.before` | 本次改动前的原文件副本（文件名 = 原路径把 `/` 换成 `_`） |

`.before` 覆盖的原文件：
- `finhack/core/loader/base_loader.py`（两处裸 `exit()` → `sys.exit(1)` + 一行说明）
- `finhack/widgets/templates/empty_project/strategy/README.md`（旧宿主一节改为历史说明）
- `finhack/widgets/templates/empty_project/data/config/args.conf`（去掉 `[trader-qmt]` 段）
- `tests/test_v20_strategy_dirs.py`、`tests/test_v24_code_gaps.py`（「旧宿主目录必须存在」改为「必须不存在」）
- `tests/test_r14_backtest_fixes.py`（读模板 `miniqmt/context.py` 的用例下线）
- `README.md`、`docs/回测与策略.md`、`docs/架构与扩展.md`（说明同步）

新增文件（无 .before）：`tests/test_legacy_hosts_closeout.py`（模板无 `[trader-qmt]`、新项目 `--vendor=qmt` → 退出码 2、
宿主加载失败 → 退出码 1）。

## 还原（整条回滚）

```bash
cd /mnt/ssd2/finhack-dev/finhack
S=versions/legacy-template-hosts-20261219
T=finhack/widgets/templates/empty_project
# 1) 40 个文件放回模板（目录原样 mv 回去）
mv $S/empty_project/trader/qmt $S/empty_project/trader/sim $S/empty_project/trader/miniqmt $T/trader/
( cd $T/trader && md5sum -c $OLDPWD/$S/MANIFEST.md5 --quiet && echo RESTORE OK )   # 应无输出并打印 RESTORE OK
# 2) 改过的 9 个文件放回原位
cp -p $S/finhack_core_loader_base_loader.py.before                       finhack/core/loader/base_loader.py
cp -p $S/finhack_widgets_templates_empty_project_strategy_README.md.before   $T/strategy/README.md
cp -p $S/finhack_widgets_templates_empty_project_data_config_args.conf.before $T/data/config/args.conf
cp -p $S/tests_test_v20_strategy_dirs.py.before  tests/test_v20_strategy_dirs.py
cp -p $S/tests_test_v24_code_gaps.py.before       tests/test_v24_code_gaps.py
cp -p $S/tests_test_r14_backtest_fixes.py.before  tests/test_r14_backtest_fixes.py
cp -p $S/README.md.before          README.md
cp -p $S/docs_回测与策略.md.before  docs/回测与策略.md
cp -p $S/docs_架构与扩展.md.before  docs/架构与扩展.md
# 3) 删掉新增的测试
rm -f tests/test_legacy_hosts_closeout.py
```

只回滚 BaseLoader 的退出码修复（保留模板下线）：仅做第 2 步的第一行 `cp`。
