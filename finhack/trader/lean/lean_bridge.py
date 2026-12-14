#!/usr/bin/env python3
"""Lean 本地引擎回测闭环：数据导出 + C# buyhold 桥 + config + dotnet 运行。

数据：finhack global_cryptospot BTCUSDT 1d → LEAN equity csv
（价格 ×10000 定点格式，YYYYMMDD HH:mm 时间戳）。
"""
import json
import os
import subprocess
from pathlib import Path

import pandas as pd

# 与 lean_trader 同一约定：LEAN 源码位置取环境变量 FINHACK_LEAN_SRC，否则按惯例找 ~/Lean
# （2026-12-14 走查：原来写死的是作者机器上的目录）
LEAN = Path(os.environ.get('FINHACK_LEAN_SRC') or (Path.home() / 'Lean'))
RUN = Path('/tmp/lean_run')
BIN = LEAN / 'Launcher' / 'bin' / 'Debug'


def _project_data_dir():
    """行情所在项目的 data/ 目录：当前项目（runtime）→ 环境变量 FINHACK_PROJECT_PATH → 当前目录。"""
    try:
        from finhack.library.runtime_paths import data_dir
        d = data_dir()
        if d:
            return Path(d)
    except Exception:
        pass
    return Path(os.environ.get('FINHACK_PROJECT_PATH') or '.') / 'data'


def export_data():
    df = pd.read_parquet(_project_data_dir() / 'market' / 'kline' / 'codebased'
                         / 'global_cryptospot' / '1d' / '2024.parquet')
    df = df[df['code'] == 'BTCUSDT'].copy()
    df['time'] = pd.to_datetime(df['time']).dt.tz_localize(None)
    df = df[(df['time'] >= '2024-05-01') & (df['time'] <= '2024-05-31')]
    df = df.sort_values('time')
    out_dir = RUN / 'data' / 'equity' / 'usa' / 'daily'
    out_dir.mkdir(parents=True, exist_ok=True)
    lines = []
    for _, r in df.iterrows():
        t = r['time']
        lines.append(f"{t.strftime('%Y%m%d')} 00:00,"
                     f"{r['open']*10000:.0f},{r['high']*10000:.0f},"
                     f"{r['low']*10000:.0f},{r['close']*10000:.0f},"
                     f"{r['volume']:.0f}")
    (out_dir / 'btcusdt.csv').write_text('\n'.join(lines))
    print(f'[lean] 导出 {len(lines)} 根 → {out_dir}/btcusdt.csv')


CS = '''using QuantConnect;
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
            SetStartDate(2024, 5, 10);
            SetEndDate(2024, 5, 30);
            SetCash(100000);
            _sym = AddEquity("BTCUSDT", Resolution.Daily).Symbol;
            SetBenchmark(_sym);
        }

        public override void OnData(Slice data)
        {
            _day++;
            if (_day == 2) Buy(_sym, 1m);
            if (_day == 4) Sell(_sym, 1m);
        }
    }
}
'''


def write_project():
    proj = RUN / 'project'
    proj.mkdir(parents=True, exist_ok=True)
    (proj / 'BuyholdBridgeAlgorithm.cs').write_text(CS)
    (proj / 'bridge.csproj').write_text(
        '<Project Sdk="Microsoft.NET.Sdk">\n'
        '  <PropertyGroup>\n'
        '    <TargetFramework>net10.0</TargetFramework>\n'
        '  </PropertyGroup>\n'
        '  <ItemGroup>\n'
        f'    <Reference Include="QuantConnect.Algorithm">\n'
        f'      <HintPath>{BIN}/QuantConnect.Algorithm.dll</HintPath>\n'
        '    </Reference>\n'
        f'    <Reference Include="QuantConnect.Common">\n'
        f'      <HintPath>{BIN}/QuantConnect.Common.dll</HintPath>\n'
        '    </Reference>\n'
        f'    <Reference Include="Python.Runtime">\n'
        f'      <HintPath>{BIN}/Python.Runtime.dll</HintPath>\n'
        '    </Reference>\n'
        '  </ItemGroup>\n'
        '</Project>\n')
    config = {
        'environment': 'backtesting',
        'algorithm-type-name': 'FinhackBridge.BuyholdBridgeAlgorithm',
        'algorithm-language': 'CSharp',
        'algorithm-location': str(RUN / 'project' / 'bin' / 'bridge.dll'),
        'data-folder': str(RUN / 'data'),
        'messaging-handler': 'QuantConnect.Messaging.Messaging',
        'api-handler': 'QuantConnect.Api.Api',
        'setup-handler': 'QuantConnect.Lean.Engine.Setup.BacktestingSetupHandler',
        'data-feed-handler': 'QuantConnect.Lean.Engine.DataFeeds.FileSystemDataFeed',
        'history-provider': ['QuantConnect.Lean.Engine.HistoricalData.SubscriptionDataReaderHistoryProvider'],
        'transaction-handler': 'QuantConnect.Lean.Engine.TransactionHandlers.BacktestingTransactionHandler',
        'period_start': '2024-05-10',
        'period_finish': '2024-05-30',
        'cash_amount': 100000,
        'parameters': {},
    }
    (RUN / 'config.json').write_text(json.dumps(config, indent=1))
    print('[lean] 工程与 config 就绪')


def build_and_run():
    # dotnet 默认装在用户目录（~/.dotnet）：DOTNET_ROOT 已设就用它，否则找 ~/.dotnet
    dotnet_home = os.environ.get('DOTNET_ROOT') or str(Path.home() / '.dotnet')
    env = dict(os.environ, PATH=dotnet_home + os.pathsep + os.environ['PATH'],
               DOTNET_ROOT=dotnet_home)
    r = subprocess.run(['dotnet', 'build', str(RUN / 'project' / 'bridge.csproj'),
                        '-o', str(RUN / 'project' / 'bin')],
                       capture_output=True, text=True, env=env, timeout=600)
    if r.returncode:
        print('[策略编译失败]', r.stdout[-800:], r.stderr[-500:])
        return 1
    import shutil
    for f in Path(RUN / 'project' / 'bin').glob('bridge.dll'):
        shutil.copy(f, BIN)
    print('[lean] 策略 dll 部署到引擎目录')
    r = subprocess.run(
        [str(BIN / 'QuantConnect.Lean.Launcher'),
         '--config', str(RUN / 'config.json')],
        capture_output=True, text=True, env=env, cwd=str(RUN), timeout=900)
    out = r.stdout + r.stderr
    (RUN / 'engine.out').write_text(out)
    tail = '\n'.join(out.splitlines()[-20:])
    print(tail)
    return r.returncode


if __name__ == '__main__':
    export_data()
    write_project()
    raise SystemExit(build_and_run())
