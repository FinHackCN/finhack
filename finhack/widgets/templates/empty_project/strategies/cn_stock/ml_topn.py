# -*- coding: utf-8 -*-
"""按模型预测值选股（模板自带的机器学习示例）。

每个交易日 09:35 取当天的预测值截面，买预测值最高的 top_n 只、不在目标里的卖掉，每 hold_days 个交易日
换仓一次。模型来自 finhack trainer run——它把每天的预测值存成因子 pred_{model_id}，回测时把 model_id
传进来，策略按因子取：

    finhack trader run --vendor=backtest strategy=ml_topn model_id=<trainer run 打出的 model_id> \
        start_time=2024-01-02 end_time=2025-12-31

参数（命令行 key=value 直接覆盖）：top_n=5（买几只）、hold_days=5（几天换一次仓）、
universe=600036.SH,000001.SZ（只对这些标的取预测 / 下单；留空 = 不限制，全市场都会预加载行情，数据多时很慢）。
"""
from finhack.factor.default.factorManager import factorManager


class MlTopNStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        config = config or {}
        self.top_n = int(config.get('top_n', 5))
        self.hold_days = int(config.get('hold_days', 5))
        universe = config.get('universe', [])          # 命令行给的是逗号分隔字符串：universe=600036.SH,000001.SZ
        if isinstance(universe, str):
            universe = [c.strip() for c in universe.split(',') if c.strip()]
        self.universe = list(universe)
        self.bars_held = 0

    def initialize(self, context):
        self.model_id = context['settings'].get('model_id', '')
        if not self.model_id:
            raise ValueError('ml_topn 需要 model_id：finhack trader run ... model_id=<trainer run 打出的 model_id>')
        self.market = context['settings'].get('market', 'cn_stock')
        self.freq = context['settings'].get('freq', '1d')
        self.run_daily(self.rebalance, time="09:35")

    def rebalance(self, context):
        self.bars_held += 1
        if self.bars_held % self.hold_days and self.bars_held > 1:
            return
        today = context['current_dt'].strftime('%Y%m%d')
        col = f'pred_{self.model_id}'
        preds = factorManager.loadFactors(market=self.market, freq=self.freq, matrix_list=[col],
                                          start_date=today, end_date=today)      # 当天截面：index=(time, code)
        if preds is None or preds.empty or col not in preds.columns:
            return
        latest = preds.groupby(level='code')[col].last().dropna().sort_values(ascending=False)
        if self.universe:
            latest = latest[latest.index.isin(self.universe)]
        targets = list(latest.index[:self.top_n])
        held = {c: p for c, p in context.get('positions', {}).items() if p['volume'] > 0}
        for code in list(set(held) - set(targets)):            # 不在目标里的卖掉
            self.order_sell(context, code, held[code]['volume'])
        to_buy = [t for t in targets if t not in held]
        if not to_buy:
            return
        cash_each = context['account']['cash_available'] / len(to_buy)
        quotes = self.get_quotes(to_buy, freq=self.freq, time=context['current_dt'], fields=['close'])   # index=code，列 close
        for code in to_buy:
            if code not in quotes.index:
                continue                                       # 当天没报价（停牌 / 行情缺失）就跳过
            price = float(quotes.loc[code, 'close'])
            lots = int(cash_each / price / 100) if price > 0 else 0            # A 股 100 股一手
            if lots > 0:
                self.order_buy(context, code, lots * 100)


__strategy__ = MlTopNStrategy
