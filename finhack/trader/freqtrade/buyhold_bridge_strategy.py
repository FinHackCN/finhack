from freqtrade.strategy import IStrategy
import pandas as pd
from datetime import datetime, timedelta, timezone


class BuyholdBridgeStrategy(IStrategy):
    """finhack buyhold 探针的信号式等价：第 1 个交易日入场，第 3 个出场。"""
    INTERFACE_VERSION = 3
    timeframe = '1d'
    can_short = False
    minimal_roi = {"0": 100}          # 不按 ROI 退出
    stoploss = -1.0                    # 不按止损退出
    startup_candle_count = 0
    process_only_new_candles = False

    def populate_indicators(self, df, metadata):
        df['day_seq'] = range(len(df))
        return df

    def populate_entry_trend(self, df, metadata):
        df.loc[df['day_seq'] == 0, 'enter_long'] = 1
        return df

    def populate_exit_trend(self, df, metadata):
        df.loc[df['day_seq'] == 1, 'exit_long'] = 1
        return df

    def custom_stake_amount(self, pair, current_time, current_rate,
                            proposed_stake, min_stake, max_stake,
                            leverage, entry_tag, side, **kwargs):
        # 精确 1 单位标的（与 native/lean 桥 qty=1 对齐成交流）
        return current_rate * 1.0
