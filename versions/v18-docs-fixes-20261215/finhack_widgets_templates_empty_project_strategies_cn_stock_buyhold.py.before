# -*- coding: utf-8 -*-
"""买入持有（模板自带的冒烟示例）。

首个交易日 09:35 以市价单买入 600036.SH 100 股并持有到回测结束——用来确认
「数据 → 策略 → 撮合 → 绩效」整条链路是通的。新建项目后不改配置即可运行
（日期按自己的数据范围调整）：

    finhack trader run --vendor=backtest start_time=2024-01-02 end_time=2024-01-10

策略按市场分目录存放：strategies/{market}/{strategy}.py。本文件对应
args.conf [trader] 的 market=cn_stock、strategy=buyhold。
"""


class BuyHoldStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        config = config or {}
        self.symbol = config.get('symbol', '600036.SH')
        self.volume = int(config.get('volume', 100))
        self.universe = [self.symbol]   # 供 vendor 宿主预注册行情
        self.bought = False

    def initialize(self, context):
        self.run_daily(self.buy_once, time="09:35")

    def buy_once(self, context):
        if self.bought:
            return
        # 市价单：日线回测在收盘撮合，成交价 = 当日收盘价 ± 滑点
        order_id = self.order_buy(context, self.symbol, self.volume)
        self.bought = order_id is not None
        print(f"[buyhold] {context.get('current_dt')} 买入 {self.symbol} {self.volume} 股 -> 订单 {order_id}")


__strategy__ = BuyHoldStrategy
