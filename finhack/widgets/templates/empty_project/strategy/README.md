# 两个策略目录：`strategy/` 与 `strategies/`

新建的项目里有两个放策略的目录，读它们的「宿主」不同，策略的写法也不同：

| 目录 | 谁在读 | 策略怎么写 |
|---|---|---|
| `strategies/{市场}/{策略名}.py` | 回测 `finhack trader run --vendor=backtest`、模拟盘 / 实盘 `--vendor=unitrader`，以及 rqalpha / backtrader 等外部引擎宿主 | 一个由 `__strategy__` 导出的类：`initialize(context)` 里注册 `self.run_daily(...)`，下单用 `self.order_buy(...)` / `self.order_sell(...)`。模板自带 `strategies/cn_stock/buyhold.py`、`ma_cross.py`、`ml_topn.py` |
| `strategy/{策略名}.py` | **旧版实盘宿主**：不带 `--vendor` 的 `finhack trader run` / `finhack trader auto`，以及模板 `trader/qmt`、`trader/miniqmt`、`trader/sim` 下那几份 2023 年的项目级宿主 | 模块级函数：`initialize(context)`、`run_daily(...)`、`order_value(...)`，即本目录下 `DemoStrategy.py` 这类 |

**新项目只需要 `strategies/`。** `strategy/` 是为还在用旧版宿主的项目保留的；在新项目里不带 `--vendor`
直接 `finhack trader run`，命令会提示你改用 `--vendor=backtest` / `unitrader`。

两套接口不是一回事，策略文件不能互相搬：要在新宿主里复用旧策略的逻辑，按 `strategies/cn_stock/buyhold.py`
的写法重写一遍。

## 模板 `trader/` 下的旧宿主副本

模板还带着 `trader/qmt`、`trader/miniqmt`、`trader/rqalpha`、`trader/sim` 四个旧版宿主的项目级副本。框架加载
宿主时**项目里的副本优先于框架自带的同名实现**（这是给项目覆盖框架行为的口子）。其中 `qmt` / `miniqmt` / `sim`
框架里没有，只能用项目副本；而 `rqalpha` 框架自带了新版（读 `strategies/{市场}/`），会被项目里的旧副本挡在后面——
所以在新项目里 `finhack trader run --vendor=rqalpha` 实际跑的是读 `strategy/` 的旧版。想用框架的新版，
删掉项目里的 `trader/rqalpha/` 目录即可（不影响别的）。
