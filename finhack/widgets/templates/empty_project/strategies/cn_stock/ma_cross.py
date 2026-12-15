# -*- coding: utf-8 -*-
"""均线交叉（模板自带的技术指标示例）。

规则：每个交易日 14:50 看一遍——
  - 持仓里 5 日均线跌破 20 日均线的卖出；
  - 没持仓的标的里，5 日均线上穿 20 日均线的买入，等权，最多持有 max_positions 只。
用途：演示「取历史 K 线 → 自己算信号 → 下单」这条最常见的写法，以及一个有进有出的
净值曲线。新建项目后不改配置即可运行（日期按自己的数据范围调整）：

    finhack trader run --vendor=backtest strategy=ma_cross start_time=2024-01-02 end_time=2025-12-31

参数（命令行 key=value 直接覆盖）：universe=600036.SH,000001.SZ（标的池，不填 = 项目股票列表的前
max_universe 只）、max_positions=10（最多持有几只）、fast=5 / slow=20（两条均线天数）。
"""
import pandas as pd


class MaCrossStrategy:
    def __init__(self, config=None):
        self.event_handlers = {}
        config = config or {}
        self.fast = int(config.get('fast', 5))
        self.slow = int(config.get('slow', 20))
        self.max_positions = int(config.get('max_positions', 10))
        self.max_universe = int(config.get('max_universe', 30))
        universe = config.get('universe', [])
        if isinstance(universe, str):
            universe = [c.strip() for c in universe.split(',') if c.strip()]
        self.universe = list(universe)   # 供 vendor 宿主预注册行情；为空时在 initialize 里按股票列表补

    def initialize(self, context):
        if not self.universe:
            self.universe = list(self.get_stock_list())[:self.max_universe]
        self.run_daily(self.rebalance, time="14:50")

    def _ma(self, today):
        """两条均线：返回 DataFrame（index=code，列 ma_fast / ma_slow），只用到今天为止的 K 线。"""
        start = (today - pd.Timedelta(days=self.slow * 3)).strftime('%Y-%m-%d')
        k = self.get_klines(self.universe, freq='1d', start_time=start, end_time=today, fields=['close'])
        close = k['close'].unstack('code')                      # index=time，columns=code
        return pd.DataFrame({'ma_fast': close.tail(self.fast).mean(),
                             'ma_slow': close.tail(self.slow).mean()})

    def rebalance(self, context):
        today = context['current_dt']
        ma = self._ma(today)
        if ma.empty:
            return
        held = {c: p for c, p in context.get('positions', {}).items() if p['volume'] > 0}
        # 1) 死叉的卖掉
        sold = 0
        for code in list(held):
            if code in ma.index and ma.loc[code, 'ma_fast'] < ma.loc[code, 'ma_slow']:
                if self.order_sell(context, code, held[code]['volume']) is not None:
                    sold += 1
        # 2) 金叉的买入：按 5 日均线 / 20 日均线的比值排序，越强势越先买
        candidates = ma[(ma['ma_fast'] > ma['ma_slow']) & (~ma.index.isin(held))]
        slots = self.max_positions - (len(held) - sold)
        candidates = candidates.assign(ratio=candidates['ma_fast'] / candidates['ma_slow']).sort_values('ratio', ascending=False).head(max(slots, 0))
        if candidates.empty:
            return
        quotes = self.get_quotes(list(candidates.index), freq=context['settings'].get('freq', '1d'),
                                 time=today, fields=['close'])
        # 当天取不到报价的（停牌 / 行情缺失）跳过——不能假设有历史 K 线就一定有当天报价
        tradable = [c for c in candidates.index if c in quotes.index and quotes.loc[c, 'close'] > 0]
        if not tradable:
            return
        cash_each = context['account']['cash_available'] / len(tradable)
        for code in tradable:
            price = float(quotes.loc[code, 'close'])
            lots = int(cash_each / price / 100) if price > 0 else 0        # A 股 100 股一手
            if lots > 0:
                self.order_buy(context, code, lots * 100)


__strategy__ = MaCrossStrategy
