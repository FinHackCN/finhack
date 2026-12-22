# finhack-demo-cn_stock-2019-2025

finhack 演示数据包：100 只 A 股 + 8 个指数的日线，2019-01-01 ～ 2025-12-31，
外加这 100 只的股票列表 / 复权因子 / 分红送股与整份交易日历。**只有行情与参考数据**（没有库、因子、模型、缓存），
放进一个新项目后从 `finhack factor init` 开始按文档跑，数字与文档「快速开始」一致。

## 怎么用

```bash
finhack project create -p ~/fh_demo
finhack demo init --source=finhack-demo-cn_stock-2019-2025.tar.gz -p ~/fh_demo     # 校验 sha256 后解压到 data/market/；不带 --source 时从 GitHub Release 下载
cd ~/fh_demo && finhack factor init                          # 下一步就是文档第 3 步
```

## 内容

| 目录 | 内容 | 来源 |
|---|---|---|
| `data/market/kline/codebased/cn_stock/1d/<年>/<代码>.csv` | 100 只 A 股日线（无表头 8 列：time,code,open,high,low,close,volume(手),amount(千元)） | tushare 日线口径 |
| `data/market/kline/codebased/cn_index/1d/<年>/<代码>.csv` | 8 个指数日线（000300.SH / 000001.SH / 399001.SZ / 000905.SH / 000852.SH / 000016.SH / 399006.SZ / 000688.SH），2025-09-16 止 | tushare 指数日线（astock_index_daily） |
| `data/market/reference/cn_stock/cn_stock_list.csv` 等 | 列表 / 复权因子 / 分红送股（裁到这 100 只）、交易日历（整份） | tushare 基础数据 |

选股规则：cn_stock 1d：2019～2025 每年都有文件、2024 年成交额（amount 列求和）最大的 100 只。每个文件的行数、起止日、sha256 见 `MANIFEST.json`。

## 许可与说明

- 行情数据来自公开渠道（tushare 接口采集），**仅供 finhack 框架演示与测试**，不构成任何投资建议，不要再分发或用于商业用途；
  需要更新 / 更全的数据请按 docs/数据采集.md 自己采集（akshare 免费源无需 token）。
- 复权因子与分红送股是 tushare 的口径；换别的数据源时数字会变，见 docs/数据源接入规范.md。
- 包的 sha256 在同目录的 `finhack-demo-cn_stock-2019-2025.tar.gz.sha256`；`finhack demo init` 解压前会核对。
