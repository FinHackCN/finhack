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
        from finhack.trader.vendor_common.base import VendorContext, strategy_config_from_args as _strategy_config_from_args
        from finhack.trader.unitrader.channels import get_channel
        from finhack.trader.unitrader.host import UnitraderHost

        ctx = VendorContext.from_args(self.args, vendor='unitrader')
        channel_name = getattr(self.args, 'channel', None) or 'paper'
        # M8 撮合模式：legacy（默认，接口同构验证语义）| bar_replay（摩擦暴露）
        match_mode = str(getattr(self.args, 'paper_match', None)
                         or getattr(self.args, 'match_mode', None)
                         or 'legacy').lower()
        base_dir = ctx.project_path
        print(f"[ut-trader] ctx: {ctx.market} {ctx.start_time}~{ctx.end_time} "
              f"freq={ctx.freq} strategy={ctx.strategy_name} cash={ctx.cash} "
              f"channel={channel_name} match={match_mode}", flush=True)

        channel = get_channel(channel_name)

        # ---- M8-1b：paper 通道装配三张表账本（策略侧接口零改动）----
        ledger = None
        if channel_name == 'paper':
            from finhack.trader.unitrader.paper_ledger import (
                PaperLedger, make_run_id, paper_root)
            run_id = getattr(self.args, 'run_id', None) or make_run_id(
                ctx.market, ctx.strategy_name, ctx.freq, match_mode)
            g = lambda k, d=None: getattr(self.args, k, d)
            fees_switch = g('paper_fees', None)
            chan_cfg = {
                'cash': ctx.cash, 'match_mode': match_mode,
                'slip_type': g('slip_type', 'pricerelated'),
                'slip_value': float(g('slip_value', 0.001) or 0),
                'vol_ratio': float(g('vol_ratio', 0.15) or 0.15),
                'fees': {
                    'enabled': (str(fees_switch).lower() == 'on'
                                if fees_switch is not None
                                else match_mode == 'bar_replay'),
                    'commission': float(g('open_commission', 0.0003) or 0.0003),
                    'min_commission': float(g('min_commission', 5.0) or 5.0),
                    'stamp_tax': float(g('close_tax', 0.001) or 0.001),
                },
            }
            channel.connect(chan_cfg)
            ledger = PaperLedger(paper_root(base_dir), run_id, meta={
                'channel': 'paper', 'match_mode': match_mode,
                'ctx': {'market': ctx.market, 'freq': ctx.freq,
                        'start_time': ctx.start_time, 'end_time': ctx.end_time,
                        'strategy': ctx.strategy_name, 'cash': ctx.cash,
                        'account_type': ctx.account_type,
                        'project_path': base_dir},
                'matching': {
                    'slip_type': channel.slip_type, 'slip_value': channel.slip_value,
                    'vol_ratio': channel.vol_ratio, 'fees': dict(channel.fees),
                    'entry_price': ('next_day_bar_replay' if match_mode == 'bar_replay'
                                    else 'same_day_close'),
                },
            })
            channel.attach_ledger(ledger)
        else:
            if channel_name == 'http':
                # M10-T4：HTTP 通道装配（服务地址/适配器从 CLI k=v 注入）
                g = lambda k, d=None: getattr(self.args, k, d)
                channel.connect({
                    'base_url': g('ut_base_url', 'http://localhost:8000'),
                    'adapter_id': g('ut_adapter_id', 'demo_test'),
                    'cash': ctx.cash})
            else:
                channel.connect({'cash': ctx.cash})  # 实盘通道此处校验凭证

        host = UnitraderHost()
        host.setup(ctx, channel, ledger=ledger)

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

        # 【B150/B151 2026-12-15】策略 config 与回测引擎同源：params='{json}' + 命令行 key=value（后者覆盖前者）。
        # 原来固定传 config={}（probe.config 多半不存在），命令行给的 top_n / universe / hold_days 到不了策略。
        strategy_config = _strategy_config_from_args(self.args)
        ctx.strategy_config = dict(strategy_config)
        ctx.extra = dict(getattr(ctx, 'extra', None) or {})
        for k in ('model_id', 'universe', 'benchmark'):
            v = getattr(self.args, k, None)
            if v not in (None, ''):
                ctx.extra[k] = v
        probe = strat_cls(config=strategy_config)
        universe = getattr(probe, 'universe', None)
        if universe:
            host._ensure_klines(universe)
        host.load_strategy(strat_cls, strategy_config=strategy_config)

        res = host.run()
        self.result = res

        out_dir = os.path.join(base_dir, 'backtest', 'unitrader_results')
        prefix = res.save(out_dir, name=f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")
        print(f"[ut-trader] 结果落盘: {prefix}__*", flush=True)
        if ledger is not None:
            ledger.finalize()
            print(f"[PAPER] run_id={ledger.run_id}", flush=True)
            print(f"[PAPER] 三张表目录: {ledger.dir}", flush=True)
        s = res.summary or {}
        print(f"[VERIFY-unitrader] channel={channel_name} "
              f"total_return={s.get('total_return')}% "
              f"final_equity={s.get('final_equity')} "
              f"orders_submitted={s.get('orders_submitted')} "
              f"fills={0 if res.trades_df is None else len(res.trades_df)} "
              f"equity_points={0 if res.equity_df is None else len(res.equity_df)}",
              flush=True)
        return res
