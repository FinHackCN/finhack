#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成 docs/配置参考.md：把项目模板 data/config/ 下的配置文件逐键列成表（名称 / 类型 / 模板默认值 / 说明）。

【文档规范 2026-12-21】「配置参考：每个配置项必须给出名称、类型、默认值、可选范围、是否必填、说明、示例」——
这份参考直接从模板文件生成，说明取模板里该键上方的注释，命令行能覆盖的键再补上 finhack/core/cli_spec.py 里的一句话用途；
所以「模板改了、文档没改」会被 tests/test_docs_standard.py 抓到（重新生成后与仓库里的文件逐字比较）。

用法：python script/gen_config_reference.py            # 打印到 stdout
      python script/gen_config_reference.py --write    # 覆盖 docs/配置参考.md
"""
import argparse
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CFG_DIR = os.path.join(ROOT, "finhack", "widgets", "templates", "empty_project", "data", "config")
OUT = os.path.join(ROOT, "docs", "配置参考.md")

# 配置文件：用途（一句话）；顺序即文档顺序。不在表里的文件（清单 / 生成的常量模块）在文末单独列出。
FILES = [
    ("args.conf", "命令行参数的默认值。读取顺序 `[global]` → `[<module>]` → `[<module>-<vendor>]` → `[<module>-<vendor>-<action>]`，后取的覆盖先取的；命令行最高（`key=value` / `--key=value` / `--key value`）。"),
    ("trader.conf", "回测 / 模拟盘的规则档与基准：按 `[<档名>]` 分节，`rule_list` 是撮合与风控规则、`benchmark` 是基准代码；用哪一节由全局参数 `--section` 指定（见 [命令行参考](命令行参考.md)）。"),
    ("backtest.conf", "策略参数：按 `[<策略名>]` 分节（模板自带策略的选股数 `stocknum`、调仓频率 `refresh_rate`、`power`、`change_threshold` 等），策略代码从自己的参数里读到；`[args]` 段是注释掉的通用写法示例。"),
    ("core.conf", "框架级行为：缓存后端（`[cache] type`）、行情文件读不出来时怎么办（`[kline] corrupt_policy`）。"),
    ("db.conf", "采集库与因子库的连接：`[<连接名>]` 里 `type` = sqlite / duckdb / mysql 之一及对应参数（`ts.conf` 的 `db=` 指向这里的连接名）。"),
    ("ts.conf", "走 tushare 采集时的接入参数：`db=`（与 `db.conf` 里的连接名对应）和 `token=`（明文，不要提交到公开仓库）。"),
    ("train.conf", "训练器的默认参数：按 `[<训练器名>]` 分节（模板里是 lightgbm 的 `device`）。"),
    ("task.conf", "整条流程编排（`finhack run`）用的清单：`[<清单名>]` 下的 `list=` 是按顺序执行的任务；详见 [命令行参考](命令行参考.md) 的「run 与 helper」。"),
    ("ai.conf", "大模型接入：按 `[<提供方>]` 分节（`base_url` / `api_key` / `model` / `max_retries`），`finhack/library/ai.py` 的 `AI` 类读取。`api_key` 明文，不要提交到公开仓库。"),
    ("alert.conf", "告警通知：`[default]` 下 `enable` 开关、通知关键字 `key`、飞书 / 钉钉机器人的 webhook 地址（二选一填写）。"),
]
OTHERS = [
    ("help.conf", "`finhack -h` 打印的全局帮助文案（纯文本，不是 `key=value`）；各动作自己的帮助以 `finhack <模块> <动作> -h` 的输出为准。"),
    ("constant.conf / global_var.conf", "项目常量与全局变量的模板：`finhack project create` 时把 `{BASE_DIR}`、`{FRAMEWORK_DIR}` 等占位符替换后生成到 `data/cache/runtime/`，一般不需要手改。"),
    ("factorlist / sqllist", "因子清单与 SQL 清单：`factor run` / `factor init` 的 `task_list` 指向的文件，一行一个任务。"),
]


# 模板里没有注释的键补一句说明（模板加了注释则以模板为准）。只写核实过的。
EXTRA_DESC = {
    "type": "连接 / 后端类型（取值见所在文件的说明）",
    "db": "库名或连接名",
    "charset": "字符集（MySQL 连接用）",
    "path": "文件库的路径（相对项目目录）",
    "host": "MySQL 地址",
    "port": "MySQL 端口",
    "user": "MySQL 用户名",
    "password": "口令（明文，不要提交到公开仓库）",
    "base_url": "大模型接口地址（OpenAI 兼容格式）",
    "api_key": "接口密钥（明文，不要提交到公开仓库）",
    "model": "模型名",
    "max_retries": "请求失败时的重试次数",
    "rule_list": "撮合与风控规则，逗号分隔、按顺序执行；有哪些规则、各自参数见 [回测与策略](回测与策略.md) 第 6 节",
    "benchmark": "基准代码：绩效里的「基准收益」按它算",
    "stocknum": "策略参数：每次选股数（策略自定义）",
    "refresh_rate": "策略参数：调仓频率，单位交易日（策略自定义）",
    "power": "策略参数（IndexPlus2 策略自定义，见策略源码）",
    "change_threshold": "策略参数（IndexPlus2 策略自定义，见策略源码）",
    "device": "训练器参数：lightgbm 的运行设备（cpu / gpu）",
    "list": "清单内容：逗号分隔的名字列表（这里是任务名 / 因子集名）",
    "with_adj": "是否连同复权因子一起采（true / false）",
    "request_interval": "两次请求之间的间隔秒数（对数据源限速）",
    "code": "因子挖掘 / 展示用的参数（模板未启用；含义见 [因子](因子.md)）",
    "formula": "因子挖掘 / 展示用的参数（模板未启用；含义见 [因子](因子.md)）",
    "max_n": "因子挖掘 / 展示用的参数（模板未启用；含义见 [因子](因子.md)）",
    "min_n": "因子挖掘 / 展示用的参数（模板未启用；含义见 [因子](因子.md)）",
    "label": "训练标签（预测目标）的写法，见 [模型训练](模型训练.md)",
    "shift": "标签向前多少个交易日（预测几天之后）",
    "param": "训练器的附加参数（留空=不用）",
    "filter_name": "模板留空的可选参数；用到时看该命令的 `-h` 与 [模型训练](模型训练.md)",
    "min_f": "模板留空的可选参数；用到时看该命令的 `-h` 与 [模型训练](模型训练.md)",
    "max_f": "模板留空的可选参数；用到时看该命令的 `-h` 与 [模型训练](模型训练.md)",
    "process": "模板留空的可选参数；用到时看该命令的 `-h` 与 [模型训练](模型训练.md)",
    "open_tax": "买入印花税率（A 股为 0）",
    "close_tax": "卖出印花税率（A 股 0.001）",
    "open_commission": "买入佣金率（万 3 = 0.0003）",
    "close_commission": "卖出佣金率（万 3 = 0.0003）",
    "close_today_commission": "当日平仓的佣金率（期货类市场用；A 股为 0）",
    "min_commission": "每笔最低佣金（元）",
    "slip": "滑点：`sliptype=pricerelated` 时是成交额比例，`fixed` 时是每笔固定金额",
    "order_volume_ratio": "单笔最多成交当根 bar 成交量的比例（截量上限）",
    "data_source": "行情来源：`file` = 项目里的 K 线文件",
    "params": "传给策略的附加参数（策略自定义）",
    "top": "策略参数（IndexPlus2：选股数，见策略源码）",
    "stop_loss_threshold": "模板示例策略的参数（见 strategies/ 下该策略源码）",
    "stop_gain_threshold": "模板示例策略的参数（见 strategies/ 下该策略源码）",
    "preds_cache": "模板示例策略的参数（见 strategies/ 下该策略源码）",
}


# 同名键在不同文件里含义不同时，按（文件, 键）给说明。
EXTRA_DESC_FILE = {
    ("core.conf", "type"): "缓存后端：`redis`（默认）/ `file`（本机没有 Redis 时用）；环境变量 `FINHACK_CACHE_TYPE` 可临时覆盖",
    ("db.conf", "type"): "连接类型：`sqlite` / `duckdb` / `mysql`",
}


def cli_spec_descriptions():
    """从 finhack/core/cli_spec.py 取「模块 动作 → 参数 → 一句话说明」。"""
    sys.path.insert(0, ROOT)
    try:
        from finhack.core.cli_spec import MODULES
    except Exception:  # noqa: BLE001
        return {}
    out = {}
    for mod, spec in MODULES.items():
        for act, a in (spec.get("actions") or {}).items():
            for key, desc in (a.get("params") or {}).items():
                out.setdefault(key, []).append("%s %s" % (mod, act))
    return out


def infer_type(value):
    v = value.strip()
    if re.fullmatch(r"-?\d+", v):
        return "int"
    if re.fullmatch(r"-?\d+\.\d*([eE][-+]?\d+)?", v):
        return "float"
    if v in ("true", "false", "True", "False"):
        return "bool"
    if "," in v and " " not in v:
        return "list（逗号分隔）"
    if "/" in v or v.endswith("/"):
        return "路径"
    return "str"


def parse_ini(path):
    """返回 [(section, [(key, enabled, value, [comment lines])])]，保留文件顺序；注释行归到它下面的第一个键。"""
    rows, section, comments = [], None, []
    for raw in open(path, encoding="utf-8").read().split("\n"):
        line = raw.rstrip()
        s = line.strip()
        if not s:
            comments.append("")          # 空行保留为段落间隔
            continue
        if s.startswith(("#", ";")) and not (re.match(r"^#\s*[A-Za-z_]\w*\s*=", s)
                                           and not re.search(r"[\u4e00-\u9fff；（，]", s)):
            comments.append(s.lstrip("#; ").rstrip())
            continue
        m = re.match(r"^\[([^\]]+)\]$", s)
        if m:
            section = m.group(1)
            comments = []
            continue
        m = re.match(r"^(#?)\s*([A-Za-z_]\w*)\s*=\s*(.*)$", s)
        if m:
            enabled = m.group(1) == ""
            while comments and comments[-1] == "":
                comments.pop()
            rows.append((section, m.group(2), enabled, m.group(3).strip(), list(comments)))
            comments = []
            continue
        comments = []
    return rows


def table_for(fname, purpose, spec, cli_hints=False):
    L = ["## %s" % fname, "", purpose, ""]
    path = os.path.join(CFG_DIR, fname)
    rows = parse_ini(path)
    if not rows:
        L += ["（这个文件没有 `key=value` 形式的配置项，直接看模板里的注释。）", "", "```text", open(path, encoding="utf-8").read().rstrip(), "```", ""]
        return L
    L += ["| 节 | 键 | 类型 | 模板默认值 | 说明 |", "|---|---|---|---|---|"]
    for section, key, enabled, value, comments in rows:
        desc = " ".join(c for c in comments if c).strip()
        where = spec.get(key) if cli_hints else None
        if where:
            extra = "命令行可覆盖（%s）" % "、".join(sorted(set(where))[:3])
            desc = (desc + "；" if desc else "") + extra
        if not desc:
            desc = EXTRA_DESC_FILE.get((fname, key)) or EXTRA_DESC.get(key) or "（模板里没有注释；说明见 [命令行参考](命令行参考.md) 或所在模块的文档）"
        default = "`%s`" % value if enabled else "未启用；示例 `%s`" % value
        L.append("| `%s` | `%s` | %s | %s | %s |" % (section or "—", key, infer_type(value), default, desc.replace("|", "\\|")))
    L.append("")
    return L


def render():
    """返回 docs/配置参考.md 的全文（测试用它比对仓库里的文件是否最新）。"""
    spec = cli_spec_descriptions()
    L = ["# 配置参考", "",
         "> **适用读者**：要在项目里改配置的用户、把 finhack 接进自己流程的开发者 ｜ **前置**：已按 [安装](安装.md) 装好、已用 `finhack project create` 建过项目",
         "",
         "这一页由 `script/gen_config_reference.py` 从项目模板 `finhack/widgets/templates/empty_project/data/config/` **自动生成**，不要手改："
         "模板里的键、默认值、注释改了，这里跟着变（`tests/test_docs_standard.py` 会比对）。",
         "",
         "读这张表要知道的三件事：",
         "",
         "1. **是否必填**不在这里标：`finhack <模块> <动作> -h` 列出的才是必填项，缺了命令会直接说缺什么、怎么给（退出码 2）。表里的键都有默认值或本来就可以不写。",
         "2. **可选范围**写在「说明」里（模板注释给的取值）；没写范围的按「类型」列理解。",
         "3. 新建项目拿到的是模板的副本：`data/config/<文件>`；改的是项目里的副本，不是模板。",
         ""]
    for fname, purpose in FILES:
        L += table_for(fname, purpose, spec, cli_hints=(fname == "args.conf"))
    L += ["## 清单与生成的常量模块", "", "| 文件 | 作用 |", "|---|---|"]
    for name, desc in OTHERS:
        L.append("| %s | %s |" % (name, desc))
    L += ["", "---", "", "改了模板配置以后：`python script/gen_config_reference.py --write` 重新生成本页，并把它和模板改动放进同一个提交。", ""]
    return "\n".join(L)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true")
    a = ap.parse_args()
    text = render()
    if a.write:
        open(OUT, "w", encoding="utf-8").write(text)
        print("written", OUT, text.count("\n"), "lines")
    else:
        sys.stdout.write(text)


if __name__ == "__main__":
    main()
