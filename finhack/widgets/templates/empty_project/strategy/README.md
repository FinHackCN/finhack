# 两个策略目录：`strategy/` 与 `strategies/`

新建的项目里有两个放策略的目录，读它们的「宿主」不同，策略的写法也不同：

| 目录 | 谁在读 | 策略怎么写 |
|---|---|---|
| `strategies/{市场}/{策略名}.py` | 回测 `finhack trader run --vendor=backtest`、模拟盘 / 实盘 `--vendor=unitrader`，以及 rqalpha / backtrader 等外部引擎宿主 | 一个由 `__strategy__` 导出的类：`initialize(context)` 里注册 `self.run_daily(...)`，下单用 `self.order_buy(...)` / `self.order_sell(...)`。模板自带 `strategies/cn_stock/buyhold.py`、`ma_cross.py`、`ml_topn.py` |
| `strategy/{策略名}.py` | **旧版实盘宿主**：不带 `--vendor` 的 `finhack trader run` / `finhack trader auto`（模板曾自带的 qmt / miniqmt / sim 项目级宿主已于 2026-12-19 移除，见下文） | 模块级函数：`initialize(context)`、`run_daily(...)`、`order_value(...)`，即本目录下 `DemoStrategy.py` 这类 |

**新项目只需要 `strategies/`。** `strategy/` 是为还在用旧版宿主的项目保留的；在新项目里不带 `--vendor`
直接 `finhack trader run`，命令会提示你改用 `--vendor=backtest` / `unitrader`。

两套接口不是一回事，策略文件不能互相搬：要在新宿主里复用旧策略的逻辑，按 `strategies/cn_stock/buyhold.py`
的写法重写一遍。

## 模板 `trader/` 下的旧宿主副本（历史说明）

模板曾带着 trader/qmt、trader/miniqmt、trader/sim 三个 2023 年旧版实盘宿主的项目级副本，**2026-12-19 已从模板移除**：
它们与当前的宿主加载契约不符（类没有 `__init__(args)`），`finhack trader run --vendor=qmt` 这类命令在新建项目里
只会报 `TypeError: … takes no arguments`，实际上跑不起来；模拟盘 / 实盘请用 `--vendor=unitrader`。
**在这之前建的项目**如果项目里还留着这几个目录，同样跑不起来，删掉那几个目录即可（不影响别的）。框架自带的宿主在
finhack/trader/ 下；模板的 trader/ 目录现只作为「项目级覆盖 / 自定义 vendor」的占位。

框架加载宿主时**项目里的副本优先于框架自带的同名实现**（这是给项目覆盖框架行为的口子）。
rqalpha：框架自带了新版宿主（读 `strategies/{市场}/`），`finhack trader run --vendor=rqalpha` 直接用它。
2023 年的老版 rqalpha 转接头（读 `strategy/` 的那份）早已从模板里去掉；**在之前建的项目**如果项目里还留着
trader/rqalpha 目录，它仍会按「项目里的副本优先」挡住框架的新版（表现为找不到 `strategies/` 里的策略）——
删掉那个目录即可（不影响别的）。
