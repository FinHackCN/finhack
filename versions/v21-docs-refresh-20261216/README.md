# v21-docs-refresh-20261216 回滚快照

每个 `.before` 是改动前（提交 9979f4d）的文件，文件名是原路径把 `/` 换成 `_`。回滚 = 把对应 `.before` 拷回原路径。
图片（20 个 png / gif）不在这里：旧版在 git 的提交 9979f4d 里，`git checkout 9979f4d -- docs/assets/` 即可。
代码回滚后按流程预检、重启 dashboard。

- `CHANGELOG.md`
- `README.md`
- `docs/README.md`
- `docs/Web界面.md`
- `docs/命令行参考.md`
- `docs/回测与策略.md`
- `docs/因子.md`
- `docs/安装.md`
- `docs/常见问题.md`
- `docs/快速开始.md`
- `docs/数据库与存储.md`
- `docs/数据格式.md`
- `docs/数据源接入规范.md`
- `docs/数据采集.md`
- `docs/架构与扩展.md`
- `docs/模型训练.md`
- `docs/模拟盘三张表schema.md`
- `docs/模拟盘上线检查单.md`
- `docs/模拟盘与实盘.md`
- `finhack/check/default/default_check.py`
- `finhack/widgets/dashboard/dashboard.html`
- `tests/test_v18_dashboard_hub_units.py`
- `tests/test_v18b_open_items.py`
