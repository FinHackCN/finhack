# -*- coding: utf-8 -*-
"""买入持有（crypto 市场的冒烟示例，与 cn_stock/buyhold.py 同构）。

首个交易时刻以市价单买入 BTCUSDT 0.001 并持有到回测结束——用来确认「数据 → 策略 → 撮合 → 绩效」
整条链路是通的。帮助里模拟盘的示例用的就是这一组参数：

    finhack trader run --vendor=unitrader market=global_cryptospot strategy=buyhold \\
        start_time=2024-01-01 end_time=2024-01-15 channel=paper

策略按市场分目录存放：strategies/{market}/{strategy}.py。
"""


class BuyHoldStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        config = config or {}
        self.symbol = config.get('symbol', 'BTCUSDT')
        self.volume = float(config.get('volume', 0.001))
        self.universe = [self.symbol]   # 供 vendor 宿主预注册行情
        self.bought = False

    def initialize(self, context):
        # crypto 7x24：按回测引擎的时间推进，首个 bar 开仓
        self.run_daily(self.buy_once, time="00:05")

    def buy_once(self, context):
        if self.bought:
            return
        order_id = self.order_buy(context, self.symbol, self.volume)
        self.bought = order_id is not None
        print(f"[buyhold] {context.get('current_dt')} 买入 {self.symbol} {self.volume} -> 订单 {order_id}")


__strategy__ = BuyHoldStrategy
