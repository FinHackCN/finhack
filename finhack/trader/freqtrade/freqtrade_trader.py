# -*- coding: utf-8 -*-
"""FreqtradeTrader：finhack trader 的 freqtrade vendor 入口（GPLv3 CLI 子进程隔离）。

链路：klines parquet → freqtrade json 数据 → config → offline_launcher
子进程（markets 本地注入，零联网）→ backtest-result zip → VendorResult。

语义注记（对账白名单）：
- 信号式引擎：策略语义须编译为 populate_* 信号（buyhold 桥为参照实现）；
  finhack 23-API 策略的全量自动翻译不在 v1 范围。
- 成交价：入场=信号次日 open（freqtrade 默认），出场=exit 信号次日 open。
- 无 T+1/涨跌停/部分成交；费用走 config fee（默认 0）。
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import zipfile
from pathlib import Path
from typing import Any, Dict

import pandas as pd


class FreqtradeTrader:
    """与 BacktraderTrader 同构入口（结果回收版 v1）。"""

    def __init__(self, args):
        self.args = args
        self.result = None

    # ------------------------------------------------------------------
    def run(self):
        from finhack.trader.vendor_common.base import VendorContext, VendorResult, compute_summary

        ctx = VendorContext.from_args(self.args, vendor='freqtrade')
        ws = Path(self._workdir(ctx))
        if ws.exists():
            shutil.rmtree(ws)
        ws.mkdir(parents=True)

        self._export_data(ctx, ws)
        self._write_config(ctx, ws)
        rc = self._run_backtest(ws)
        res = self._collect(ctx, ws)
        res.meta['cli'] = {'workdir': str(ws), 'exit_code': rc}
        self.result = res
        s = res.summary or {}
        print(f"[VERIFY-freqtrade] total_return={s.get('total_return')}% "
              f"final_equity={s.get('final_equity')} "
              f"trades={0 if res.trades_df is None else len(res.trades_df)}", flush=True)
        return res

    # ------------------------------------------------------------------
    def _workdir(self, ctx) -> str:
        return os.path.join(ctx.project_path, 'backtest', 'freqtrade_ws',
                            f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")

    def _export_data(self, ctx, ws: Path):
        """klines parquet → freqtrade json（values 数组，UTC ms）。"""
        pair = 'BTC/USDT'
        base = os.path.join(ctx.project_path, 'data', 'market', 'kline',
                            'codebased', ctx.market, ctx.freq)
        y0, y1 = int(ctx.start_time[:4]), int(ctx.end_time[:4])
        frames = []
        for y in range(y0, y1 + 1):
            p = os.path.join(base, f'{y}.parquet')
            if os.path.exists(p):
                frames.append(pd.read_parquet(p))
        if not frames:
            raise RuntimeError(f'[ft-trader] 无数据: {ctx.market} {ctx.start_time}~{ctx.end_time}')
        df = pd.concat(frames, ignore_index=True)
        code = self._pair_to_code(pair)
        df = df[df['code'] == code].copy()
        df['time'] = pd.to_datetime(df['time'], utc=True)
        df = df[(df['time'] >= ctx.start_time) & (df['time'] <= ctx.end_time)]
        df = df.sort_values('time')
        rows = [[int(t.timestamp() * 1000), float(r['open']), float(r['high']),
                 float(r['low']), float(r['close']), float(r['volume'])]
                for t, r in df.set_index('time').iterrows()]
        d = ws / 'data' / 'binance'
        d.mkdir(parents=True)
        (d / 'BTC_USDT-1d.json').write_text(json.dumps(rows))
        self._pair = pair
        print(f"[ft-trader] 导出 {len(rows)} 根 → {d}", flush=True)

    @staticmethod
    def _pair_to_code(pair: str) -> str:
        return pair.replace('/', '').replace('/USDT', 'USDT').replace('-', '')

    def _write_config(self, ctx, ws: Path):
        cfg = {
            'strategy': 'BuyholdBridgeStrategy',
            'max_open_trades': 1,
            'stake_currency': 'USDT',
            'stake_amount': 'unlimited',
            'tradable_balance_ratio': 1.0,
            'dry_run': True,
            'dry_run_wallet': float(ctx.cash),
            'exchange': {
                'name': 'binance',
                'pair_whitelist': [self._pair],
                'pair_blacklist': [],
                'skip_pair_validation': True,
                'skip_opening_update': True,
            },
            'pairlists': [{'method': 'StaticPairList'}],
            'entry_pricing': {'use_order_book': False, 'price_side': 'other'},
            'exit_pricing': {'use_order_book': False, 'price_side': 'other'},
            'order_types': {'entry': 'market', 'exit': 'market',
                            'stoploss': 'market', 'stoploss_on_exchange': False},
            'dataformat_ohlcv': 'json',
            'timerange': f"{ctx.start_time.replace('-', '')[:8]}-{ctx.end_time.replace('-', '')[:8]}",
            'fee': 0.0,
            'timeframe': '1d',
            'strategy_path': str(Path(__file__).parent),
            'datadir': str(ws / 'data' / 'binance'),
            'user_data_dir': str(ws),
            'export': 'trades',
            'backtest_cache': 'none',
            'logfile': str(ws / 'ft.log'),
        }
        (ws / 'config.json').write_text(json.dumps(cfg, indent=1))
        self._config_path = ws / 'config.json'

    def _run_backtest(self, ws: Path) -> int:
        launcher = Path(__file__).parent / 'offline_launcher.py'
        # 【2026-12-12 走查 H3】解释器原来写死 /root/anaconda3/envs/finhack/bin/python（别的机器上不存在 →
        # FileNotFoundError）。现在按 runtime_paths.vendor_python 的规则：环境变量 FINHACK_VENDOR_PY_FREQTRADE /
        # FINHACK_VENDOR_PY → 这个路径存在才沿用 → 当前解释器。
        from finhack.library.runtime_paths import vendor_python
        py = vendor_python('finhack', 'freqtrade')
        if not os.path.isfile(py):
            raise RuntimeError(f'[ft-trader] 找不到解释器 {py}（环境变量 FINHACK_VENDOR_PY_FREQTRADE / '
                               f'FINHACK_VENDOR_PY 指的路径不存在）')
        r = subprocess.run(
            [py, str(launcher),
             'backtesting', '-c', str(self._config_path)],
            capture_output=True, text=True, timeout=900)
        (ws / 'backtest.out').write_text(r.stdout + r.stderr)
        if r.returncode != 0:
            raise RuntimeError(f'[ft-trader] backtesting 失败 exit={r.returncode}: '
                               f'{r.stderr[-600:]}')
        return r.returncode

    def _collect(self, ctx, ws: Path) -> 'VendorResult':
        from finhack.trader.vendor_common.base import VendorResult, compute_summary

        rb = ws / 'backtest_results'
        zips = sorted(rb.glob('backtest-result-*.zip')) if rb.exists() else []
        if not zips:
            raise RuntimeError('[ft-trader] 无 backtest-result 产物')
        z = zipfile.ZipFile(zips[-1])
        main = next(n for n in z.namelist() if n.endswith('.json') and 'config' not in n)
        d = json.loads(z.read(main))
        s = d['strategy'][json.loads(
            z.read(main))['strategy'].keys().__iter__().__next__() if False else
            list(d['strategy'].keys())[0]]

        trades = s.get('trades', [])
        rows, orows = [], []
        for i, t in enumerate(trades, 1):
            code = t['pair'].replace('/', '')
            orows.append({'order_id': f'ft-{i*2-1:04d}', 'symbol': code, 'side': 'BUY',
                          'type': 'MARKET', 'price': t['open_rate'], 'volume': t['amount'],
                          'status': 'FILLED', 'ts': t['open_date']})
            orows.append({'order_id': f'ft-{i*2:04d}', 'symbol': code, 'side': 'SELL',
                          'type': 'MARKET', 'price': t['close_rate'], 'volume': t['amount'],
                          'status': 'FILLED', 'ts': t['close_date']})
            rows.append({'order_id': f'ft-{i*2-1:04d}', 'symbol': code, 'side': 'BUY',
                         'price': t['open_rate'], 'volume': t['amount'],
                         'commission': 0.0, 'tax': 0.0, 'ts': t['open_date']})
            rows.append({'order_id': f'ft-{i*2:04d}', 'symbol': code, 'side': 'SELL',
                         'price': t['close_rate'], 'volume': t['amount'],
                         'commission': 0.0, 'tax': 0.0, 'ts': t['close_date']})

        res = VendorResult()
        res.orders_df = pd.DataFrame(orows)
        res.trades_df = pd.DataFrame(rows)

        # equity：daily_profit 或 wallet feather 按日 total_quote
        eq = self._equity_from_wallet(z, s, ctx)
        res.equity_df = eq
        res.summary = compute_summary(eq, res.trades_df) if not eq.empty else {}
        res.meta = {
            'vendor': 'freqtrade',
            'fills_semantics': {
                'entry_price': 'next_bar_open（freqtrade 信号式）',
                'partial_fill': False, 'liquidity': False,
                't_plus_1': False, 'fees': False,
            },
        }
        return res

    def _equity_from_wallet(self, z: zipfile.ZipFile, s: dict, ctx) -> pd.DataFrame:
        import io
        try:
            fname = next(n for n in z.namelist() if n.endswith('_wallet.feather'))
            open('/tmp/_ft_wallet.feather', 'wb').write(z.read(fname))
            w = pd.read_feather('/tmp/_ft_wallet.feather')
            daily = w.groupby('date')['total_quote'].sum().reset_index()
            daily = daily.rename(columns={'total_quote': 'total'})
            first_day = pd.Timestamp(ctx.start_time, tz='UTC')
            base = pd.DataFrame([{'date': first_day - pd.Timedelta(days=1),
                                  'total': float(ctx.cash)}])
            eq = pd.concat([base, daily], ignore_index=True)
            eq['cash'] = eq['total']  # 近似（wallet 明细见 ft.log）
            eq['market_value'] = 0.0
            return eq
        except StopIteration:
            # 回退：daily_profit 累乘
            dp = s.get('daily_profit') or []
            if not dp:
                return pd.DataFrame()
            cash = float(ctx.cash)
            rows = [{'date': pd.Timestamp(ctx.start_time) - pd.Timedelta(days=1),
                     'total': cash, 'cash': cash, 'market_value': 0.0}]
            for d, profit in dp:
                cash += float(profit)
                rows.append({'date': pd.Timestamp(d), 'total': cash,
                             'cash': cash, 'market_value': 0.0})
            return pd.DataFrame(rows)
