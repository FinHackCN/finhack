# 安全策略（Security Policy）

## 支持的版本

支持的版本：最新的正式 Release（当前 [`v0.1.0`](https://github.com/FinHackCN/finhack/releases/latest)）与 `main` 分支的最新提交。安全修复只落在 `main`，随后进入下一个 Release；旧版本不单独打补丁。请从最新 Release 或 `main` 安装，用更早的 commit / tag 不在支持范围内。版本号只有一处：`finhack/__init__.py` 的 `__version__`（`finhack --version` 打印的就是它）。

## 报告漏洞

**请不要在公开的 Issue / Discussion / PR 里披露可利用的细节。**

- 私密渠道：仓库的 **Security → Report a vulnerability**（<https://github.com/FinHackCN/finhack/security/advisories/new>，GitHub 的私密漏洞报告，已开启）。提交后只有维护者能看到，可以在同一条线索里讨论、申请 CVE 编号、协调修复与披露时间。
- 打不开上面的入口（没登录 GitHub 等）时，再通过 README 里的联系方式（微信 `woldywei`）私下联系维护者，注明「安全问题」。
- 报告里请写：受影响的 commit、复现步骤（最小化）、影响评估（能做什么、影响谁）。不要附真实的凭据、token 或用户数据。
- 收到后我们会尽快确认；修复后在 `CHANGELOG.md` 里说明，需要披露的（已修复的漏洞）会在修复发布后写进 Release 说明。

## 已知的安全边界（使用前请知悉）

- **Web 界面（dashboard）没有登录鉴权**，`finhack server run` 默认监听所有网卡（`host=0.0.0.0`）：同一网络里的任何人都能打开它、触发回测、删除因子 / 模型。只在本机用请加 `host=127.0.0.1`；要对外提供，请自行加反向代理与访问控制。
- `script/docker.sh` 起的 MySQL / Redis 用的是公开的默认口令 `finhack`，且只绑定 `127.0.0.1`；要让别的机器访问，先改口令并配好防火墙。
- `data/config/db.conf`、`data/config/ts.conf` 里的数据库口令与 tushare token 是明文；项目目录不要提交到公开仓库。
- 回测 / 模拟盘不接任何交易网关；实盘接入（QMT 等）由用户自己的凭据与环境负责。
