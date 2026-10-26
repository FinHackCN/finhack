# -*- coding: utf-8 -*-
"""unitrader vendor（Mode C：实盘/模拟通道层）。

paper 通道可用（接口层兼容验证）；qmt/ctp/binance/ibkr 接口已定型待实装。
"""
from .channels import CHANNELS, ChannelNotAvailable, PaperChannel, get_channel
from .host import UnitraderHost
from .unitrader_trader import UnitraderTrader

__all__ = ['UnitraderTrader', 'UnitraderHost', 'PaperChannel',
           'ChannelNotAvailable', 'CHANNELS', 'get_channel']
