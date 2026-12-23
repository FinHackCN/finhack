# seed-collect-followup-20261224 · seed-collect 首跑失败跟进：海外 IP 取不到股票列表 / 工作流假成功 / 空目录校验通过 / 包内布局错 · 2026-12-24

- **seed-collect 工作流**（`.github/workflows/seed-collect.yml`）：采集退出码紧跟命令取（`|| rc=${PIPESTATUS[0]}`、显式 `set -o pipefail`、每轮重置 rc）；
  「一只都采不了」立刻停并写 `::error` 注释，不再重试三次各等 5 分钟；打包布局改成 `<包名>/data/market/…`；去掉 12-24 早上加的 push 触发与每周定时，
  **只留手动触发**（GitHub 托管 runner 在美国机房，东方财富的接口对它返回空，2026-12-24 实测三次）。
- **`script/validate_market_data.py`**：一个 K 线文件都没有算错误、退出码 1（原来「0 个文件 0 行，错误 0」）。
  行为变化：只有参考表、没有行情的目录现在校验失败。
- **`finhack demo init`**（`finhack/demo/default/default_demo.py`）：空壳包（没有任何 K 线文件）拒绝，退出码 4、一个文件都不放。
- 文档：`docs/数据采集.md` 第 2 节、`docs/常见问题.md` 写明 akshare 要在能访问东方财富 / 新浪的网络下跑。
- 对赌 +7：`tests/test_seed_collect_dryrun.py`（新文件，5 例）、`tests/test_demo_init.py` +1、`tests/test_seed_collect_workflow.py` 的触发断言改为只认手动触发。

回滚 = 把本目录各 `.before` 文件按文件名还原（`_` 换回 `/`；**`dot-github_…` 是原本以点开头的 `.github/…`**）+ 删除 NEW_FILES.txt 里的
1 个新文件，然后 `pip install -e .`、**预检后**重启 dashboard（`finhack/demo/default/default_demo.py` 是它进程内加载的）。
注意：回滚后 `finhack demo init` 会重新接受空壳包、`validate_market_data.py` 对空目录重新报「错误 0」——只在工作流确实需要旧行为时才回滚这两处。
