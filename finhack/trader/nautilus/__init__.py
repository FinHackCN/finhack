# -*- coding: utf-8 -*-
"""NautilusTrader vendor：把 finhack 策略跑在 nautilus_trader 回测引擎上。

- nautilus_trader.py：CLI 入口（NautilusTrader，--vendor=nautilus 自动路由）
- host.py：ITraderHost 实现（23 方法策略 API → nautilus 语义映射）
- bridge.py：nautilus Strategy 桥（bar 事件 → finhack 调度回调）

许可证注记：nautilus_trader 为 LGPL-3.0——仅以依赖引入（pip wheel），
不修改其源码，符合许可证边界。
"""
