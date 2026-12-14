# examples/demo-project：历史示例（2023 年的项目布局，只用来认目录，不能直接跑）

这个目录是 2023 年一个真实项目的快照，留着是为了让人一眼看到「一个 finhack 项目里有哪些目录」：
`indicators/`（指标）、`loader/`（数据加载）、`strategy/`（策略）、`trader/`（回测 / 实盘执行）、`testmodule/`（测试模块）、
`script/`（启动脚本）、`backtest/`（回测结果）、`auto/`（每日预测）、`prompt/`。

两点要知道：

1. **它与当前版本的项目布局不兼容，不能直接拿来跑**（配置段、指标清单的位置、数据目录都变了）。
2. `script/qmt.sh`、`script/backtest.sh` 和 `testmodule/` 里的示例路径是作者机器上的（`/data/code/...`、`/root/anaconda3/...`），
   只当作写法参考。

想要一个与当前版本匹配、能跑通的项目，用模板现生成一个（模板在 `finhack/widgets/templates/empty_project/`）：

```bash
pip install -e .
finhack project create -p ~/my_project && cd ~/my_project
```

然后按仓库根目录 `README.md` 的「十分钟跑通全流程」往下走：入库 → `factor init` → `factor run` → `trainer run` → `backtest run`。
