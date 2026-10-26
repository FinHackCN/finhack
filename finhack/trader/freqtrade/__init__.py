# -*- coding: utf-8 -*-
"""freqtrade vendor（GPLv3——CLI 子进程隔离，源码零修改）。

离线回测通路已验证（2026.9）：
1. offline_launcher.py：运行时 patch（validate=False + reload_markets
   本地 markets 注入——ccxt set_markets 须带 symbol='BTC/USDT' 键），
   彻底切断联网；GPL 合规（依赖引用、不改源码）。
2. 数据导出：klines parquet → freqtrade json（values 数组格式，
   datadir/{PAIR}-1d.json，spot 无 candle 后缀）。
3. 信号式策略桥：buyhold_bridge_strategy.py（buyhold 探针的
   IStrategy 等价——事件式→信号式转换的参照实现）。
4. config 关键键名（2026.9）：dataformat_ohlcv（非驼峰）、
   pairlists 必填、timerange 顶层。

待完善（下一迭代）：LeanTrader 同款结果回收（JSON→VendorResult）、
buyhold 信号未触发的桥细节、多 pair 导出器。
"""
