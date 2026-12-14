# -*- coding: utf-8 -*-
"""LeanTrader：finhack trader 的 Lean vendor 入口（本地引擎子进程，Apache-2.0）。

链路：klines parquet → LEAN equity csv/zip（价格×10000）→ C# 桥策略编译
（BuyholdBridgeAlgorithm 参照）→ QuantConnect.Lean.Launcher 子进程 →
summary/order-events JSON → VendorResult。

语义注记（对账白名单）：
- v1 桥为 C# 策略（finhack 23-API 全量翻译不在范围）；buyhold 探针对账用。
- 成交价：市价单按当根收盘（LEAN daily fill 默认）。
- equity/fee 由 LEAN 结算（End Equity 101721 类口径）。
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

# Lean 是外部引擎（QuantConnect LEAN，Apache-2.0，需自行用 dotnet 编译）：源码位置优先取环境变量 FINHACK_LEAN_SRC，
# 否则按惯例找 ~/Lean。（2026-12-14 走查：原来默认值写死的是作者机器上的目录，别的机器上直接指向不存在的路径。）
LEAN_SRC = Path(os.environ.get('FINHACK_LEAN_SRC') or (Path.home() / 'Lean'))


def lean_bin_dir():
    """LEAN 引擎目录（源码目录下的 Launcher/bin/Debug）；找不到就明确报错，并说明该怎么指定。"""
    bin_dir = LEAN_SRC / 'Launcher' / 'bin' / 'Debug'
    if not bin_dir.is_dir():
        raise FileNotFoundError(
            f"未找到 LEAN 引擎目录 {bin_dir}：Lean 是外部引擎（Apache-2.0，需自行编译），"
            f"请把环境变量 FINHACK_LEAN_SRC 指向它的源码目录（目录下要有 Launcher/bin/Debug）")
    return bin_dir


CS_BRIDGE = '''using QuantConnect;
using QuantConnect.Algorithm;
using QuantConnect.Data;
using QuantConnect.Securities;

namespace FinhackBridge
{
    public class BuyholdBridgeAlgorithm : QCAlgorithm
    {
        private int _day = 0;
        private Symbol _sym;

        public override void Initialize()
        {
            SetStartDate(STARTY, STARTM, STARTD);
            SetEndDate(ENDY, ENDM, ENDD);
            SetCash(CASHAMT);
            _sym = AddEquity("TICKER", Resolution.Daily).Symbol;
            SetBenchmark(_sym);
        }

        public override void OnData(Slice data)
        {
            _day++;
            if (_day == 1) Buy(_sym, QTYm);
            if (_day == 3) Sell(_sym, QTYm);
        }
    }
}
'''


class LeanTrader:
    """与 BacktraderTrader/FreqtradeTrader 同构入口（结果回收版 v1）。"""

    def __init__(self, args):
        self.args = args
        self.result = None

    def run(self):
        from finhack.trader.vendor_common.base import VendorContext, VendorResult, compute_summary

        ctx = VendorContext.from_args(self.args, vendor='lean')
        run = Path(self._workdir(ctx))
        if run.exists():
            shutil.rmtree(run)
        run.mkdir(parents=True)
        bin_dir = lean_bin_dir()

        self._export_data(ctx, run)
        self._write_project(ctx, run, bin_dir)
        self._build(run)
        rc = self._run_engine(run, bin_dir)
        res = self._collect(ctx, run)
        res.meta['cli'] = {'workdir': str(run), 'exit_code': rc}
        self.result = res
        s = res.summary or {}
        print(f"[VERIFY-lean] total_return={s.get('total_return')}% "
              f"final_equity={s.get('final_equity')} "
              f"trades={0 if res.trades_df is None else len(res.trades_df)}", flush=True)
        return res

    # ------------------------------------------------------------------
    def _workdir(self, ctx) -> str:
        return os.path.join(ctx.project_path, 'backtest', 'lean_ws',
                            f"{ctx.market}_{ctx.strategy_name}_{ctx.freq}")

    def _export_data(self, ctx, run: Path):
        import pandas as pd
        # 各市场 buyhold 探针对齐的 sym → LEAN ticker（去后缀）
        sym_by_market = {
            'global_cryptospot': 'BTCUSDT', 'global_cryptoswap': 'BTCUSDT',
            'cn_stock': '600036.SH', 'hk_stock': '00005.HK', 'us_stock': 'AAPL',
        }
        finhack_sym = sym_by_market.get(ctx.market, 'BTCUSDT')
        self._ticker = finhack_sym.split('.')[0]
        base = os.path.join(ctx.project_path, 'data', 'market', 'kline',
                            'codebased', ctx.market, ctx.freq)
        y0, y1 = int(ctx.start_time[:4]), int(ctx.end_time[:4])
        frames = []
        for y in range(y0, y1 + 1):
            p = os.path.join(base, f'{y}.parquet')
            if os.path.exists(p):
                frames.append(pd.read_parquet(p))
        if not frames:
            raise RuntimeError(f'[lean-trader] 无数据: {ctx.market}')
        df = pd.concat(frames, ignore_index=True)
        df = df[df['code'] == finhack_sym].copy()
        df['time'] = pd.to_datetime(df['time']).dt.tz_localize(None)
        df = df[(df['time'] >= ctx.start_time) & (df['time'] <= ctx.end_time)]
        df = df.sort_values('time')
        out = run / 'data' / 'equity' / 'usa' / 'daily'
        out.mkdir(parents=True)
        lines = [f"{t.strftime('%Y%m%d')} 00:00,"
                 f"{r['open']*10000:.0f},{r['high']*10000:.0f},"
                 f"{r['low']*10000:.0f},{r['close']*10000:.0f},{r['volume']:.0f}"
                 for t, r in df.set_index('time').iterrows()]
        csv = out / f'{self._ticker.lower()}.csv'
        csv.write_text('\n'.join(lines))
        import zipfile
        with zipfile.ZipFile(out / f'{self._ticker.lower()}.zip', 'w') as z:
            z.write(csv, f'{self._ticker.lower()}.csv')
        # LEAN 支撑文件（symbol-properties/market-hours，从 lean-cli init 数据目录）
        src = Path.home() / 'lean_ws' / 'data'
        for name in ('symbol-properties', 'market-hours'):
            if (src / name).exists():
                shutil.copytree(src / name, run / 'data' / name, dirs_exist_ok=True)
        print(f'[lean-trader] 导出 {len(lines)} 根 → {out}', flush=True)

    def _write_project(self, ctx, run: Path, bin_dir: Path):
        proj = run / 'project'
        proj.mkdir()
        y0, m0, d0 = (int(x) for x in ctx.start_time.split('-')[:3])
        y1, m1, d1 = (int(x) for x in ctx.end_time.split('-')[:3])
        cs = (CS_BRIDGE
              .replace('STARTY, STARTM, STARTD', f'{y0}, {m0}, {d0}')
              .replace('ENDY, ENDM, ENDD', f'{y1}, {m1}, {d1}')
              .replace('CASHAMT', str(int(float(ctx.cash)))))
        cs = cs.replace('"TICKER"', f'"{self._ticker}"')
        qty_by_market = {'cn_stock': 100, 'hk_stock': 100, 'us_stock': 1,
                         'global_cryptospot': 1, 'global_cryptoswap': 1}
        cs = cs.replace('QTYm', f"{int(qty_by_market.get(ctx.market, 1))}m")
        (proj / 'BuyholdBridgeAlgorithm.cs').write_text(cs)
        refs = ['QuantConnect.Algorithm', 'QuantConnect.Common', 'Python.Runtime']
        ref_xml = ''.join(
            f'    <Reference Include="{n}">\n'
            f'      <HintPath>{bin_dir}/{n}.dll</HintPath>\n    </Reference>\n'
            for n in refs)
        (proj / 'bridge.csproj').write_text(
            '<Project Sdk="Microsoft.NET.Sdk">\n  <PropertyGroup>\n'
            '    <TargetFramework>net10.0</TargetFramework>\n  </PropertyGroup>\n'
            f'  <ItemGroup>\n{ref_xml}  </ItemGroup>\n</Project>\n')
        config = {
            'environment': 'backtesting',
            'algorithm-type-name': 'FinhackBridge.BuyholdBridgeAlgorithm',
            'algorithm-language': 'CSharp',
            'algorithm-location': str(proj / 'bin' / 'bridge.dll'),
            'data-folder': str(run / 'data'),
            'messaging-handler': 'QuantConnect.Messaging.Messaging',
            'api-handler': 'QuantConnect.Api.Api',
            'setup-handler': 'QuantConnect.Lean.Engine.Setup.BacktestingSetupHandler',
            'data-feed-handler': 'QuantConnect.Lean.Engine.DataFeeds.FileSystemDataFeed',
            'history-provider': ['QuantConnect.Lean.Engine.HistoricalData.'
                                 'SubscriptionDataReaderHistoryProvider'],
            'transaction-handler': 'QuantConnect.Lean.Engine.TransactionHandlers.'
                                   'BacktestingTransactionHandler',
            'cash_amount': float(ctx.cash),
            'parameters': {},
        }
        (run / 'config.json').write_text(json.dumps(config, indent=1))

    def _build(self, run: Path):
        env = dict(os.environ, PATH=f"{Path.home() / '.dotnet'}:{os.environ['PATH']}",
                   DOTNET_ROOT=str(Path.home() / '.dotnet'))
        r = subprocess.run(
            ['dotnet', 'build', str(run / 'project' / 'bridge.csproj'),
             '-o', str(run / 'project' / 'bin')],
            capture_output=True, text=True, env=env, timeout=600)
        if r.returncode:
            raise RuntimeError(f'[lean-trader] 策略编译失败: {r.stdout[-500:]}')

    def _run_engine(self, run: Path, bin_dir: Path) -> int:
        env = dict(os.environ, PATH=f"{Path.home() / '.dotnet'}:{os.environ['PATH']}",
                   DOTNET_ROOT=str(Path.home() / '.dotnet'))
        r = subprocess.run(
            [str(bin_dir / 'QuantConnect.Lean.Launcher'), '--config',
             str(run / 'config.json')],
            capture_output=True, text=True, env=env, cwd=str(run), timeout=900)
        (run / 'engine.out').write_text(r.stdout + r.stderr)
        if r.returncode != 0:
            raise RuntimeError(f'[lean-trader] 引擎失败 exit={r.returncode}: '
                               f'{r.stderr[-500:]}')
        return r.returncode

    def _collect(self, ctx, run: Path):
        from finhack.trader.vendor_common.base import VendorResult, compute_summary
        import pandas as pd

        algos = [p for p in run.glob('*-summary.json')]
        if not algos:
            raise RuntimeError('[lean-trader] 无 summary JSON')
        d = json.loads(algos[0].read_text())

        events_f = run / algos[0].name.replace('-summary.json', '-order-events.json')
        orows, trows = [], []
        if events_f.exists():
            for e in json.loads(events_f.read_text()):
                if e.get('status') != 'filled':
                    continue
                side = 'BUY' if e.get('direction') == 'buy' else 'SELL'
                ts = pd.Timestamp(e.get('time'), unit='s', tz='UTC')
                oid = f"lean-{e.get('orderId'):04d}"
                orows.append({'order_id': oid, 'symbol': e.get('symbolValue'),
                              'side': side, 'type': 'MARKET',
                              'price': e.get('fillPrice'),
                              'volume': abs(e.get('fillQuantity') or 0),
                              'status': 'FILLED', 'ts': ts})
                trows.append({'order_id': oid, 'symbol': e.get('symbolValue'),
                              'side': side, 'price': e.get('fillPrice'),
                              'volume': abs(e.get('fillQuantity') or 0),
                              'commission': 0.0, 'tax': 0.0, 'ts': ts})

        res = VendorResult()
        res.orders_df = pd.DataFrame(orows)
        res.trades_df = pd.DataFrame(trows)

        eq_rows = []
        try:
            ch = d['charts']
            name = list(ch.keys())[0]
            series = ch[name].get('Series') or ch[name].get('series')
            pts = series['Equity'].get('Values') or series['Equity'].get('values')
            for p in pts:
                eq_rows.append({'date': pd.Timestamp(p[0], unit='s', tz='UTC'),
                                'total': float(p[1])})
        except (KeyError, IndexError, TypeError):
            pass
        if eq_rows:
            eq = pd.DataFrame(eq_rows)
            first = eq.iloc[0]
            base = pd.DataFrame([{'date': first['date'] - pd.Timedelta(days=1),
                                  'total': float(ctx.cash)}])
            eq = pd.concat([base, eq], ignore_index=True)
            eq['cash'] = eq['total']
            eq['market_value'] = 0.0
            res.equity_df = eq
            res.summary = compute_summary(eq, res.trades_df)
        res.meta = {
            'vendor': 'lean',
            'fills_semantics': {
                'entry_price': 'current_bar_close（LEAN daily 市价）',
                'partial_fill': False, 'liquidity': False,
                't_plus_1': False, 'fees': True,
            },
        }
        return res
