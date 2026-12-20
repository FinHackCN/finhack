# -*- coding: utf-8 -*-
"""PaperLedger：模拟盘三张表（orders/fills/snapshots）持久化账本（M8-1b）。

落盘契约见 finhack/docs/模拟盘三张表schema.md（schema v1 定稿）：
  {root}/{run_id}/orders.parquet + orders.csv
  {root}/{run_id}/fills.parquet  + fills.csv
  {root}/{run_id}/snapshots.parquet + snapshots.csv
  {root}/{run_id}/run_meta.json

设计要点：
  - 埋点在 PaperChannel 撮合处（订单状态迁移 / 成交 / 日终快照），
    策略侧接口零改动（宿主与通道内部调用，策略无感知）；
  - 双写 parquet + csv，全部走原子写（tmp → os.replace），中断不留半写文件；
  - flush 幂等可重入（逐次全量重写当前 run 的三张表——模拟盘单 run 表量小，
    简单可靠优先，不做增量 append 的并发复杂度）。
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime
from typing import Any, Dict, List, Optional

import pandas as pd

SCHEMA_VERSION = '1'

# 三张表的列序（schema 定稿；写盘按此顺序，读盘校验缺失列）
ORDER_COLUMNS = [
    'order_id', 'run_id', 'client_order_id', 'symbol', 'side', 'side_raw',
    'position_effect', 'order_type', 'price', 'volume', 'filled_volume',
    'avg_fill_price', 'status', 'reason', 'ts_submit', 'ts_first_fill',
    'ts_update', 'eligible_date', 'n_fills',
]
FILL_COLUMNS = [
    'fill_id', 'run_id', 'order_id', 'symbol', 'side', 'price', 'volume',
    'commission', 'tax', 'ts', 'bar_time', 'px_raw', 'slip_bps',
    'assumption', 'liquidity_capped', 'unfilled_remaining',
]
SNAPSHOT_COLUMNS = [
    'date', 'kind', 'symbol', 'volume', 'available', 'avg_price', 'last_price',
    'market_value', 'cash', 'nav', 'n_positions',
]


def sanitize_run_id(raw: str) -> str:
    """run_id 只留安全文件名字符（中文/空格/冒号→下划线）。

    【fulltest 2026-12-20 M-4】纯点名（'.' / '..'）落回 'run'：此前 os.path.join(root, '..')
    使账本目录逃出 data/paper/（三张表写进上级 data/），'.' 则直接写进 paper 根。
    """
    out = re.sub(r'[^A-Za-z0-9._-]+', '_', raw).strip('_') or 'run'
    if set(out) <= {'.'}:
        return 'run'
    return out[:120]  # 【fulltest-r2 N-3】限长：300 字符 run_id 此前在 makedirs 深处抛 OSError(ENAMETOOLONG)


def make_run_id(market: str, strategy: str, freq: str, mode: str,
                ts: Optional[datetime] = None) -> str:
    explicit = ts is not None  # 【fulltest M-5】先记再赋默认：原写法在赋值后判 is None 永假，随机后缀成死代码
    ts = ts or datetime.now()
    # 【2026-12-10 修复】秒级时间戳在同秒同策略并发时撞 run 目录（flush 全量重写互相
    # 覆盖）——追加微秒+短随机后缀保证唯一；ts 显式传入（重放/测试定 timestamp）时
    # 保持确定性输出以便既有引用不受影响。
    if not explicit:
        import random as _random
        suffix = f"{ts.microsecond:06d}{_random.randrange(100):02d}"
    else:
        suffix = f"{ts.microsecond:06d}"
    return sanitize_run_id(
        f"paper_{ts.strftime('%Y%m%d_%H%M%S')}{suffix}_{market}_{strategy}_{freq}_{mode}")


def _atomic_write(df: pd.DataFrame, path_noext: str) -> None:
    """parquet + csv 双写，tmp→os.replace 原子落盘。"""
    pq_tmp, csv_tmp = f"{path_noext}.parquet.tmp", f"{path_noext}.csv.tmp"
    df.to_parquet(pq_tmp)
    df.to_csv(csv_tmp, index=False)
    os.replace(pq_tmp, f"{path_noext}.parquet")
    os.replace(csv_tmp, f"{path_noext}.csv")


class PaperLedger:
    """单次 paper run 的三张表账本。

    用法（由 UnitraderTrader 装配，PaperChannel/UnitraderHost 埋点调用）：
        ledger = PaperLedger(root, run_id, meta)
        channel.attach_ledger(ledger)
        host.attach_ledger(ledger)
        ... 回放运行 ...
        ledger.finalize()
    """

    def __init__(self, root: str, run_id: str, meta: Optional[Dict[str, Any]] = None):
        self.root = str(root)
        self.run_id = sanitize_run_id(run_id)
        self.dir = os.path.join(self.root, self.run_id)
        os.makedirs(self.dir, exist_ok=True)
        self.meta: Dict[str, Any] = dict(meta or {})
        self.meta.update({'run_id': self.run_id, 'schema_version': SCHEMA_VERSION,
                          'created_at': datetime.now().isoformat(timespec='seconds')})
        # 内存态
        self._orders: Dict[str, Dict[str, Any]] = {}   # order_id → 最新状态行
        self._fills: List[Dict[str, Any]] = []
        self._snapshots: List[Dict[str, Any]] = []
        self._trading_days: List[str] = []
        self.flushed = False

    # ---------------- 埋点接口（通道/宿主调用） ----------------

    def record_order(self, order: Dict[str, Any]) -> None:
        """订单状态迁移埋点（upsert：一单一行，保留最新状态）。

        传入字段缺失时按 schema 列补默认值；ts_submit 首次记录后不再覆盖。
        """
        row = dict(order)
        row.setdefault('run_id', self.run_id)
        oid = row.get('order_id')
        if oid is None:
            return
        prev = self._orders.get(oid)
        if prev is not None:
            # ts_submit / 首笔成交时间以先到者为准（状态迁移不改提交时刻）
            for k in ('ts_submit', 'ts_first_fill'):
                if prev.get(k) and not row.get(k):
                    row[k] = prev[k]
        for k in ORDER_COLUMNS:
            row.setdefault(k, prev.get(k) if prev else None)
        if row.get('status') in ('FILLED', 'PARTIALLY_FILLED') \
                and not row.get('ts_first_fill'):
            row['ts_first_fill'] = row.get('ts_update')
        self._orders[oid] = {k: row.get(k) for k in ORDER_COLUMNS}

    def record_fill(self, fill: Dict[str, Any]) -> None:
        """成交埋点（一笔一行，含撮合假设标记字段）。"""
        row = dict(fill)
        row.setdefault('run_id', self.run_id)
        for k in FILL_COLUMNS:
            row.setdefault(k, None)
        self._fills.append({k: row.get(k) for k in FILL_COLUMNS})

    def record_day(self, date: str, account: Dict[str, Any],
                   positions: List[Dict[str, Any]]) -> None:
        """日终快照埋点：账户行 + 每持仓一行（收盘后视角）。"""
        if date not in self._trading_days:
            self._trading_days.append(date)
        acct = {
            'date': date, 'kind': 'account', 'symbol': '', 'volume': None,
            'available': None, 'avg_price': None, 'last_price': None,
            'market_value': account.get('market_value'),
            'cash': account.get('cash'), 'nav': account.get('total'),
            'n_positions': len(positions),
        }
        self._snapshots.append({k: acct.get(k) for k in SNAPSHOT_COLUMNS})
        for p in positions:
            pos = {
                'date': date, 'kind': 'position', 'symbol': p.get('symbol'),
                'volume': p.get('volume'), 'available': p.get('available'),
                'avg_price': p.get('cost_price'), 'last_price': p.get('last_price'),
                'market_value': (p.get('volume') or 0) * (p.get('last_price')
                                                          or p.get('cost_price') or 0),
                'cash': None, 'nav': None, 'n_positions': None,
            }
            self._snapshots.append({k: pos.get(k) for k in SNAPSHOT_COLUMNS})

    # ---------------- 落盘 ----------------

    def flush(self) -> str:
        """三张表 + run_meta.json 原子落盘（幂等，可反复调用）。"""
        orders_df = pd.DataFrame(list(self._orders.values()),
                                 columns=ORDER_COLUMNS)
        fills_df = pd.DataFrame(self._fills, columns=FILL_COLUMNS)
        snaps_df = pd.DataFrame(self._snapshots, columns=SNAPSHOT_COLUMNS)
        _atomic_write(orders_df, os.path.join(self.dir, 'orders'))
        _atomic_write(fills_df, os.path.join(self.dir, 'fills'))
        _atomic_write(snaps_df, os.path.join(self.dir, 'snapshots'))
        self.meta['trading_days'] = list(self._trading_days)
        self.meta['counts'] = {'orders': len(orders_df), 'fills': len(fills_df),
                               'snapshots': len(snaps_df)}
        meta_tmp = os.path.join(self.dir, 'run_meta.json.tmp')
        with open(meta_tmp, 'w', encoding='utf-8') as f:
            json.dump(self.meta, f, ensure_ascii=False, indent=2, default=str)
        os.replace(meta_tmp, os.path.join(self.dir, 'run_meta.json'))
        self.flushed = True
        return self.dir

    def finalize(self) -> str:
        """run 结束（宿主收尾调用）：flush + 终态时间戳。"""
        self.meta['finished_at'] = datetime.now().isoformat(timespec='seconds')
        return self.flush()

    # ---------------- 读回（对账/回放消费） ----------------

    @property
    def orders(self) -> List[Dict[str, Any]]:
        return list(self._orders.values())

    @property
    def fills(self) -> List[Dict[str, Any]]:
        return list(self._fills)

    @property
    def snapshots(self) -> List[Dict[str, Any]]:
        return list(self._snapshots)


# ---------------- 目录级工具（回放/对账/列 run 用） ----------------

def paper_root(project_path: str) -> str:
    return os.path.join(str(project_path), 'data', 'paper')


def resolve_run_dir(project_path: str, run_id: str) -> str:
    """读侧 run 目录解析：必须落在 <project>/data/paper/ 之内（写侧由 sanitize_run_id 守护，
    读侧 replay/reconcile 此前直接 os.path.join，--run_id ../x 可读 paper 根之外的表）。"""
    root = os.path.realpath(paper_root(project_path))
    rd = os.path.realpath(os.path.join(root, run_id))
    if not rd.startswith(root + os.sep):
        raise ValueError(f'run_id 非法：{run_id!r} 解析到 paper 根之外')
    return rd


def list_runs(project_path: str) -> List[Dict[str, Any]]:
    """枚举 data/paper/ 下全部 run（读 run_meta.json 摘要，按创建时间倒序）。"""
    root = paper_root(project_path)
    if not os.path.isdir(root):
        return []
    out = []
    for name in sorted(os.listdir(root), reverse=True):
        mp = os.path.join(root, name, 'run_meta.json')
        if not os.path.isfile(mp):
            continue
        try:
            with open(mp, encoding='utf-8') as f:
                m = json.load(f)
            out.append({'run_id': name, 'created_at': m.get('created_at'),
                        'match_mode': m.get('match_mode'),
                        'ctx': m.get('ctx'), 'counts': m.get('counts')})
        except (OSError, json.JSONDecodeError):
            continue
    return out


def load_tables(run_dir: str) -> Dict[str, pd.DataFrame]:
    """读回三张表（parquet 优先，损坏降级读 csv）。"""
    tables = {}
    for name in ('orders', 'fills', 'snapshots'):
        pq = os.path.join(run_dir, f'{name}.parquet')
        cs = os.path.join(run_dir, f'{name}.csv')
        if os.path.exists(pq):
            try:
                tables[name] = pd.read_parquet(pq)
                continue
            except Exception:
                pass
        if os.path.exists(cs):
            tables[name] = pd.read_csv(cs)
        else:
            tables[name] = pd.DataFrame()
    return tables


def load_meta(run_dir: str) -> Dict[str, Any]:
    mp = os.path.join(run_dir, 'run_meta.json')
    if not os.path.isfile(mp):
        return {}
    with open(mp, encoding='utf-8') as f:
        return json.load(f)
