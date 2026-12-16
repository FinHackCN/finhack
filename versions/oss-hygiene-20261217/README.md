# oss-hygiene-20261217 回滚快照

开源项目自检第一轮的可安全修复项（见 CHANGELOG「oss-hygiene — 2026-12-17」）。不改运行逻辑。

回滚（按需挑着做）：
- 文档 / CI / setup.py：`cp versions/oss-hygiene-20261217/<名字>.before <原路径>`（对应关系见文件名；中文名的 docs 用下划线连）。
- 许可证：`git mv LICENSE.zh-CN.txt LICENSE.txt`（把中英对照版换回去），再删掉当前的 `LICENSE.txt`。
- 新增文件：删 `SECURITY.md`、`CONTRIBUTING.md`、`.gitleaksignore`。
全部回滚后不需要重启任何服务（没有改运行逻辑）。
