# 安全策略（Security Policy）

## 支持的版本

本项目目前没有正式发布版本（没有 GitHub Release，版本号是 `finhack/__init__.py` 里的开发版本号），安全修复只落在 `main` 分支的最新提交。请始终从 `main` 安装；用旧的 commit 或 tag 不在支持范围内。

## 报告漏洞

**请不要在公开的 Issue / Discussion / PR 里披露可利用的细节。**

- 私密渠道：**TODO（待维护者补充专用邮箱）**——在建立之前，请先通过 README 里的联系方式（微信 `woldywei`）私下联系维护者，注明「安全问题」。
- 报告里请写：受影响的 commit、复现步骤（最小化）、影响评估（能做什么、影响谁）。不要附真实的凭据、token 或用户数据。
- 收到后我们会尽快确认；修复后在 `CHANGELOG.md` 里说明。

## 已知的安全边界（使用前请知悉）

- **Web 界面（dashboard）没有登录鉴权**，`finhack server run` 默认监听所有网卡（`host=0.0.0.0`）：同一网络里的任何人都能打开它、触发回测、删除因子 / 模型。只在本机用请加 `host=127.0.0.1`；要对外提供，请自行加反向代理与访问控制。
- `script/docker.sh` 起的 MySQL / Redis 用的是公开的默认口令 `finhack`，且只绑定 `127.0.0.1`；要让别的机器访问，先改口令并配好防火墙。
- `data/config/db.conf`、`data/config/ts.conf` 里的数据库口令与 tushare token 是明文；项目目录不要提交到公开仓库。
- 回测 / 模拟盘不接任何交易网关；实盘接入（QMT 等）由用户自己的凭据与环境负责。
