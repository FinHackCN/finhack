# -*- coding: utf-8 -*-
"""UnitraderTrader：finhack trader 的 unitrader vendor 入口（Mode C）。

CLI（BaseLoader 自动路由）：
  finhack trader run --vendor=unitrader --project_path=<demo_project> \\
    market=cn_stock start_time=2024-03-01 end_time=2024-06-30 freq=1d \\
    strategy=ma_cross cash=1000000 account_type=stock channel=paper

通道（channel 参数）：
  paper    本地模拟（接口层兼容验证载体，与回测引擎同数据可对账）
  qmt/ctp/binance/ibkr  实盘通道（接口已定型，SDK 未装时抛
           ChannelNotAvailable——不真实盘，等账户授权后实装）
"""
from __future__ import annotations

import importlib.util
import os
import traceback


class UnitraderTrader:
    """与 BacktestTrader/BacktraderTrader 等同构入口。"""

    def __init__(self, args):
        self.args = args
        self.result = None

    def run(self):
        from finhack.trader.vendor_common.base import VendorContext
        from finhack.trader.unitrader.channels import get_channel
        from finhack.trader.unitrader.host import UnitraderHost

        ctx = VendorContext.from_args(self.args, vendor='unitrader')
        channel_name = getattr(self.args, 'channel', None) or 'paper'
        base_dir = ctx.project_path
        print(f"[ut-trader] ctx: {ctx.market} {ctx.start_time}~{ctx.end_time} "
              f"freq={ctx.freq} strategy={ctx.strategy_name} cash={ctx.cash} "
              f"channel={channel_name}", flush=True)

        channel = get_channel(channel_name)
        channel.connect({'cash': ctx.cash})  # paper 生效；实盘通道此处校验凭证

        host = UnitraderHost()
        host.setup(ctx, channel)

        strategy_path = os.path.join(base_dir, 'strategies', ctx.market,
                                     f"{ctx.strategy_name}.py")
        if not os.path.exists(strategy_path):
            raise FileNotFoundError(
                f"策略文件不存在: {strategy_path}。策略按市场分目录存放，路径约定为 "
                f"strategies/{{market}}/{{strategy}}.py（当前 market={ctx.market!r}、"
                f"strategy={ctx.strategy_name!r}）")
        spec = importlib.util.spec_from_file_location('strategy', strategy_path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        strat_cls = getattr(mod, '__strategy__', None)
        if strat_cls is None:
            for n in dir(mod):
                if n.endswith('Strategy') and n != 'Strategy':
                    strat_cls = getattr(mod, n)
                    break
        if strat_cls is None:
            raise RuntimeError(f"策略模块无 __strategy__ 导出: {strategy_path}")

        probe = strat_cls(config={})
        universe = getattr(probe, 'universe', None)
        if universe:
            host._ensure_klines(universe)
        host.load_strategy(strat_cls, strategy_config=getattr(probe, 'config', {}) or {})

        res = host.run()
        self.result = res

        out_dir = os.path.join(base_dir, 'backtest', 'unitrader_results')
        prefix = res.save(out_dir, name=f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")
        print(f"[ut-trader] 结果落盘: {prefix}__*", flush=True)
        s = res.summary or {}
        print(f"[VERIFY-unitrader] channel={channel_name} "
              f"total_return={s.get('total_return')}% "
              f"final_equity={s.get('final_equity')} "
              f"orders_submitted={s.get('orders_submitted')} "
              f"fills={0 if res.trades_df is None else len(res.trades_df)} "
              f"equity_points={0 if res.equity_df is None else len(res.equity_df)}",
              flush=True)
        return res
