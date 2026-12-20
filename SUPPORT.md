# 求助与支持（Support）

遇到问题时按下面的顺序找答案，越靠前越快。

| 顺序 | 去哪 | 适合什么问题 |
|---|---|---|
| 1 | [文档站](https://finhackcn.github.io/finhack/) 的 [常见问题](https://finhackcn.github.io/finhack/常见问题/) 与 （开头的「先看这里：怎么定位问题」讲日志在哪、怎么调试） | 安装报错、命令跑不通、结果和预期不一样——先按「现象 → 原因 → 怎么办」对一遍 |
| 2 | [命令行参考](https://finhackcn.github.io/finhack/命令行参考/)：`finhack <模块> <动作> -h` | 参数怎么写、必填项、退出码是什么意思 |
| 3 | [GitHub Issues](https://github.com/FinHackCN/finhack/issues)（先搜有没有人提过） | 确认是 bug、缺功能，或文档有错——按模板提 |
| 4 | [GitHub Discussions](https://github.com/FinHackCN/finhack/discussions) | 用法讨论、经验交流、拿不准算不算 bug 的问题 |
| 5 | 微信 `woldywei`（见 README「项目许可」） | 商业许可与合作 |

**安全漏洞不要走公开渠道**：见 [SECURITY.md](SECURITY.md)。

## 提 Issue 时请附上这些

一条能被复现的问题，维护者不需要来回追问：

1. `finhack --version` 的输出；
2. 操作系统与 Python 版本（`python --version`）；
3. 在哪个项目目录下执行、是新建的项目还是已有项目、改过哪些配置；
4. 完整的命令和它的输出（从命令行到退出），以及退出码（Linux / macOS：`echo $?`）；
5. 你期望看到什么。

不要贴真实的 token、数据库口令、账号信息；日志里有的话先抹掉。

## 响应时间

这是业余维护的开源项目，不承诺响应时限；描述完整的问题会更快被处理。
