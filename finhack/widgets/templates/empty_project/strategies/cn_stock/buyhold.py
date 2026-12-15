# -*- coding: utf-8 -*-
"""买入持有（模板自带的冒烟示例）。

首个交易日 09:35 以市价单买入 600036.SH 并持有到回测结束——用来确认
「数据 → 策略 → 撮合 → 绩效」整条链路是通的。新建项目后不改配置即可运行
（日期按自己的数据范围调整）：

    finhack trader run --vendor=backtest start_time=2024-01-02 end_time=2024-12-31

默认用全部可用资金买入（整手），所以净值曲线就是这只股票的走势；只想确认链路通不通、
不在乎曲线，可以指定股数：finhack trader run --vendor=backtest volume=100。
参数（命令行 key=value 直接覆盖）：symbol=600036.SH（买哪只）、volume=（股数，不填 = 按资金买满）、
value_ratio=0.98（用多少比例的可用资金，默认留 2% 给手续费）。

策略按市场分目录存放：strategies/{market}/{strategy}.py。本文件对应
args.conf [trader] 的 market=cn_stock、strategy=buyhold。
"""


class BuyHoldStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        config = config or {}
        self.symbol = config.get('symbol', '600036.SH')
        vol = config.get('volume', None)
        self.volume = int(vol) if vol not in (None, '', 0, '0') else None     # None = 按可用资金买满
        # 留 2% 余量：买满会因手续费让订单「资金不足」被拒（模拟盘实测）
        self.value_ratio = float(config.get('value_ratio', 0.98))
        self.universe = [self.symbol]   # 供 vendor 宿主预注册行情
        self.bought = False

    def initialize(self, context):
        self.run_daily(self.buy_once, time="09:35")

    def buy_once(self, context):
        if self.bought:
            return
        volume = self.volume
        if volume is None:
            quotes = self.get_quotes([self.symbol], freq=context['settings'].get('freq', '1d'),
                                     time=context['current_dt'], fields=['close'])       # index=code，列 close
            if self.symbol not in quotes.index:
                return                                                     # 当天没报价（停牌 / 行情缺失）明天再试
            price = float(quotes.loc[self.symbol, 'close'])
            cash = context['account']['cash_available'] * self.value_ratio
            volume = int(cash / price / 100) * 100 if price > 0 else 0    # A 股 100 股一手
            if volume == 0:
                return
        # 市价单：日线回测在收盘撮合，成交价 = 当日收盘价 ± 滑点
        order_id = self.order_buy(context, self.symbol, volume)
        self.bought = order_id is not None
        print(f"[buyhold] {context.get('current_dt')} 买入 {self.symbol} {volume} 股 -> 订单 {order_id}")


__strategy__ = BuyHoldStrategy
