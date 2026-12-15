#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
akshare 免费数据源采集器 —— A 股日线 + 复权因子 + 交易日历 + 股票列表，无需任何 token。

数据来自东方财富 / 各交易所官网 / 新浪的公开行情接口（经 akshare），覆盖 cn_stock：
    finhack collector run --vendor=akshare                          # 全量：列表 → 日历 → 逐票日线+复权 → 重建 parquet
    finhack collector run --vendor=akshare limit=20                 # 只抓前 20 只（试跑）
    finhack collector run --vendor=akshare start_date=20240101 end_date=20241231
    finhack collector run --vendor=akshare backfill=true            # 回补 start_date 到本地最早数据之间的历史
    finhack collector run --vendor=akshare dry_run=true             # 只校验、打印将写入的文件，不落盘
    finhack collector run --vendor=akshare overwrite=true           # 目标项目已有大量行情时显式放行覆盖

参数（命令行 key=value 覆盖 args.conf 的 [collector-akshare] 段）：
    start_date / end_date   YYYYMMDD，默认 20100101 ~ 今天
    backfill                默认 false：只增量抓「本地最大日之后」的新交易日（日常重跑零浪费）；
                            true：连「start_date 到本地最早日之前」的历史一起补。
                            默认不改成自动——否则每次日常重跑都会为节假日的头部空档白白发请求。
    limit                   只抓前 N 只（0=全部）
    with_adj                默认 true 取复权因子（每票多一次请求）；false 请求数减半
    request_interval        相邻请求最小间隔秒（默认 0.3）
    retry_waits             单次请求失败后的重试退避秒数，逗号分隔（默认 2,5,10；设 0 则不重试）
    dry_run / strict / overwrite      见 BaseCollector 与下文
    output                  files（默认，日线写 CSV 并重建 parquet）| db（日线写进项目库的 tushare 口径表，
                            再用 `finhack collector save --vendor=tushare` 导出；db=<db.conf 连接名>，默认 tushare）

落盘口径（由 BaseCollector 兜底，这里只需给 canonical：volume=股、amount=元）：
    → data/market/kline/codebased/cn_stock/1d/{year}/{code}.csv   日线（存量口径 手/千元）
    → data/market/reference/cn_stock/cn_stock_{list,adj,calendar}.csv

已知限制（如实告知，不粉饰）：
    * 免费公开接口无 SLA：偶发限流/字段变动。连续多票失败会自动中止并保留断点，重跑即续。
    * 行情接口在 akshare 1.20.46 由 stock_zh_a_hist 改名为 stock_zh_a_hist_em，交易日历接口在 1.20.45 由
      tool_trade_date_hist_sina 改名为 calendar_trade_date_hist_sina；两套名字都认（新名优先，见 _API_HIST / _API_CAL）。
    * 行情接口以「代码是否 6 开头」判定市场，北交所（8/4/9 开头）能否取到数据取决于
      东方财富的市场编码，实测结果见 docs/数据源接入规范.md；取不到的会记 DEBUG 并跳过，不会写空文件。
    * 复权因子取「后复权收盘 / 不复权收盘」。注意：它只保证**自身是自洽的比例**（下游前后复权只用因子比值）。
      2026-12-10 实测与 tushare 的 adj_factor 相比，基准差一个常数（正常），但一个月内的比值序列还有
      ~1.8% 的相对漂移（不正常——区间内无除权时本应恒定）；来源见 docs/数据源接入规范.md 的实测记录。
      在此之前不要把两家的复权因子混用。
    * 列表接口不含上市日期，list_date 留空；退市股票不在列表里。
    * 不补中间的空洞：两只本地日期之间的缺口多半是停牌（本就没有行情），不属于"缺数据"。
"""
from __future__ import annotations

import datetime as dt
import glob
import logging
import os
import re
import sys
import time
from typing import List, Optional, Sequence, Tuple

import pandas as pd

# 顶层 import：让框架在没装 akshare 时于「模块装配阶段」就给出明确的中文提示
# （见 finhack/core/loader/class_loader.py：模块在、但它依赖的包没装 → 点名缺哪个包）。
import akshare as ak  # noqa: E402

from finhack.collector.baseCollector import BaseCollector, _as_bool
from finhack.library import datasource_schema as ds

logger = logging.getLogger('finhack.collector.akshare')

MARKET = 'cn_stock'
DEFAULT_START = '20100101'
DB_TABLE = 'astock_price_daily'   # 写库模式的落表：沿用 tushare 表名与列名，导出器才认得
# 用到的两个接口的新旧名字（新名在前）。akshare 1.20.45 / 1.20.46 把它们改了名，新版里取旧名直接抛
# AttributeError（2026-12-13 净室实测：按 README `pip install -e ".[akshare]"` 装到 1.20.78，README 的
# 「没有 token，五分钟跑通」第一只股票就失败、连续 10 只后熔断；日历 likewise 取不到，只是被降级成告警）。
# 参数与这里用到的列改名前后一致（新行情接口多一列「股票代码」，按列名取值不受影响）。
_API_HIST = ('stock_zh_a_hist_em', 'stock_zh_a_hist')
_API_CAL = ('calendar_trade_date_hist_sina', 'tool_trade_date_hist_sina')
_HEAD_GAP_HINT_DAYS = 10          # 头部缺口超过这么多天，才提示用户「可以 backfill」；节假日的细微空档不打扰
# 单次请求的重试退避（秒）。公开接口与出口链路都会偶发断连——2026-12-10 实测同一分钟内 7 次请求里 6 次
# ProxyError，隔几秒重试即恢复。重试仍失败才算该票失败（计入连续失败熔断）。
DEFAULT_RETRY_WAITS = (2, 5, 10)


def _to_d8(v, default: str) -> str:
    """'2024-01-02' / 20240102 / Timestamp → '20240102'；空/非法 → default。"""
    if v is None or v == '':
        return default
    if hasattr(v, 'strftime'):
        return v.strftime('%Y%m%d')
    s = str(v).replace('-', '').replace('/', '').strip()
    return s if (len(s) == 8 and s.isdigit()) else default


def _shift(d8: str, days: int) -> str:
    return (dt.date(int(d8[:4]), int(d8[4:6]), int(d8[6:])) + dt.timedelta(days=days)).strftime('%Y%m%d')


def _parse_waits(v, default: Sequence[float]) -> Tuple[float, ...]:
    """None → 默认；'' / '0' / 0 → 不重试；'2,5,10' / [2, 5] → 对应元组；负值忽略。

    注意 '0,0' ≠ '0'：前者是「两次零等待重试」（测试与低延迟场景用），后者才是「不重试」。
    """
    if v is None:
        return tuple(default)
    if isinstance(v, str):
        s = v.replace('，', ',').strip()
        if s == '':
            return ()
        v = [x for x in s.split(',') if x.strip() != '']
    items = [float(x) for x in (v if isinstance(v, (list, tuple)) else [v])]
    if items == [0.0]:
        return ()
    return tuple(max(0.0, x) for x in items if x >= 0)


def _exchange_of(code: str) -> str:
    return {'.SH': 'SSE', '.SZ': 'SZSE', '.BJ': 'BSE'}.get(code[-3:], '')


def _board_of(code: str) -> str:
    """板块（市场属性，非盈亏口径）：按代码段惯例判断。"""
    num, suf = code[:6], code[-3:]
    if suf == '.BJ' or num[:1] in ('4', '8') or num[:2] == '92':
        return '北交所'
    if num[:3] == '688' or num[:2] == '68':
        return '科创板'
    if num[:2] == '30':
        return '创业板'
    return '主板'


def _guess_shares_per_unit(df: pd.DataFrame) -> Optional[float]:
    """自校验「成交量单位」而不是假设：看 amount / (volume × close) 的中位数。

    成交量以「股」计时 成交额 = 股数 × 价 → 比值 ≈ 1；
    以「手」计时 成交额 = 手数 × 100 × 价 → 比值 ≈ 100（成交额比"手数×价"大一百倍）。
    有效样本不足 3 行、或比值两者都不接近时返回 None（不下结论，交给调用方决定）。
    东财接口历史上是「手」，但公开接口变口径不通知——所以每次运行探测一次，而不是写死。
    """
    x = df[(df['volume'] > 0) & (df['amount'] > 0) & (df['close'] > 0)]
    if len(x) < 3:
        return None
    r = float((x['amount'] / (x['volume'] * x['close'])).median())
    if 0.8 < r < 1.25:
        return 1.0
    if 80 < r < 125:
        return 100.0
    return None


def _suffix_of(codes: pd.Series) -> pd.Series:
    """6 位代码 → 带交易所后缀（.SH/.SZ/.BJ）。

    akshare 的 stock_info_a_code_name 只给 6 位码不带后缀。沪市主板 60、科创板 68 → .SH；
    深市主板 00、创业板 30 → .SZ；其余（4/8 开头及 92x 的北交所代码）→ .BJ。
    """
    def one(c):
        c = str(c).zfill(6)
        if c[:2] in ('60', '68'):
            return '.SH'
        if c[:2] in ('00', '30'):
            return '.SZ'
        return '.BJ'
    return codes.map(one)


class AkshareCollector(BaseCollector):
    """东方财富（经 akshare）A 股免费数据源。模块文档有完整说明。"""

    board = MARKET

    def __init__(self, args=None, project_path: Optional[str] = None, client=None):
        super().__init__(args, project_path, source='akshare')
        self._client = client if client is not None else ak      # 可注入：单测 mock，不碰网络
        self._api_names = {}                                     # {接口: 本次实际调用的名字}，日志只打一次
        today = dt.date.today().strftime('%Y%m%d')
        self.start_date = _to_d8(getattr(args, 'start_date', None), DEFAULT_START)
        self.end_date = _to_d8(getattr(args, 'end_date', None), today)
        self.backfill = _as_bool(getattr(args, 'backfill', False))
        self.limit = int(getattr(args, 'limit', 0) or 0)
        self.with_adj = _as_bool(getattr(args, 'with_adj', True))
        self.request_interval = max(0.0, float(getattr(args, 'request_interval', 0.3) or 0))
        # 逗号分隔的退避秒数，如 retry_waits=1,3；设为空串/0 则不重试
        self.retry_waits: Sequence[float] = _parse_waits(getattr(args, 'retry_waits', None), DEFAULT_RETRY_WAITS)
        self.overwrite = _as_bool(getattr(args, 'overwrite', False))
        self.max_consecutive_failures = int(getattr(args, 'max_consecutive_failures', 10) or 10)
        # 落点：files=日线写成 CSV（默认，收尾自动重建 parquet）；db=日线写进项目库（tushare 口径表），
        # 之后用 `finhack collector save --vendor=tushare` 导出成同样的 CSV。列表/日历/复权因子两种模式都写文件。
        self.output = str(getattr(args, 'output', None) or 'files').strip().lower()
        if self.output not in ('files', 'db'):
            raise ValueError(f"output 只能是 files 或 db，收到 {self.output!r}")
        self.db = str(getattr(args, 'db', None) or 'tushare')      # 项目 db.conf 里的连接名
        self._shares_per_unit: Optional[float] = None            # 成交量单位，探测成功后缓存
        self._adj_parts: List[pd.DataFrame] = []                  # 复权因子先攒着，收尾一次性写（避免并发读改写同一文件）
        self._warned_head_gap = False
        self.aborted = False                                       # 连续失败熔断中止时置 True（B89：退出码 3）
        self.abort_reason = ''                                     # 中止原因（CollectorLoader.exit_code 原样打印；B143）
        self.stats = {'done': 0, 'empty': 0, 'skipped': 0, 'failed': 0, 'adj_rows': 0, 'db_rows': 0}

    # ------------------------------------------------------------------ 入口
    def run(self) -> bool:
        self._guard_existing_data()
        try:
            codes = self.collect_list()
        except Exception as e:
            # 【B143 2026-12-15】取不到股票列表 = 一只都采不了。原来异常一路冒到命令行变成整条 traceback + 退出码 1，
            # 与 README「缺东西时命令会直说」不符（单只行情失败反而是 warning + 计数 + 熔断）。现在：说明原因与怎么办，
            # aborted=True → 退出码 3；本次没有写入任何行情（列表文件是 write_list 原子写，失败不会留下半截）。
            self.aborted = True
            self.abort_reason = (
                f'股票列表获取失败（{type(e).__name__}: {str(e)[:160]}）——一只都采不了，本次没有写入任何行情。'
                f'常见原因：网络 / 代理不通（出口代理可能只放行了部分域名）、东财 / 深交所接口限流或改版。'
                f'稍后重跑即可（断点续采）；也可以手工把股票列表放到 {self.list_path(MARKET)}'
                f'（列：code,name,region,exchange,market,type,category,list_date,delist_date，格式见 docs/数据源接入规范.md）')
            logger.error(self.abort_reason)
            print(f'【finhack】{self.abort_reason}', file=sys.stderr)
            return False
        self.collect_calendar()
        if self.limit:
            codes = codes[:self.limit]
        logger.info('akshare: %d 只，区间 %s~%s，复权因子=%s，回补历史=%s，请求间隔 %.2fs',
                    len(codes), self.start_date, self.end_date, '取' if self.with_adj else '不取',
                    '是' if self.backfill else '否', self.request_interval)
        streak = 0
        for i, code in enumerate(codes, 1):
            try:
                outcome = self.collect_one(code)                 # 'done' | 'empty' | 'skipped'
                streak = 0
            except Exception as e:                               # 单票异常不拖垮整批；连续多票才中止
                outcome = 'failed'
                streak += 1
                logger.warning('[%d/%d] %s 失败: %s: %s', i, len(codes), code, type(e).__name__, str(e)[:160])
            self.stats[outcome] += 1                             # 先计数再判熔断：中止那一票也算失败
            if streak >= self.max_consecutive_failures:
                logger.error('连续 %d 只失败，中止（已完成的保留，重跑会从断点续抓）', streak)
                self.aborted = True                             # 【B89】命令退出码 3 的依据（CollectorLoader.exit_code）
                self.abort_reason = '连续失败触发熔断，后面的标的没有采（重跑会从断点续抓）'
                break
            if i % 100 == 0 or i == len(codes):
                logger.info('进度 %d/%d  %s', i, len(codes), dict(self.stats))
        if self.with_adj and self._adj_parts:
            self.write_adj(MARKET, pd.concat(self._adj_parts, ignore_index=True))
        if not self.dry_run and self.output == 'files':          # 写库模式没有 parquet 可重建；导出由 collector save 负责
            self.build_cache()
        ok = self.collect()
        logger.info('akshare 完成: %s%s', dict(self.stats), '' if ok else '  ⚠ 有校验未通过项，见上')
        return ok

    # ------------------------------------------------------------------ 列表 / 日历
    def collect_list(self) -> List[str]:
        raw = self._client.stock_info_a_code_name()              # 沪深京 A 股，列: code / name
        six = raw['code'].astype(str).str.zfill(6)
        df = pd.DataFrame({
            'code': six + _suffix_of(six),
            'name': raw['name'].astype(str),                           # 原样保留（含全角/空格），与 tushare 列表口径一致
            'region': 'cn', 'type': 'stock',
        })
        df['exchange'] = df['code'].map(_exchange_of)
        df['market'] = df['code'].map(_board_of)
        df['category'] = df['market']
        res = self.write_list(MARKET, df)
        if not res.ok:
            raise RuntimeError(f'股票列表校验未通过: {res.errors[:2]}')
        logger.info('股票列表 %d 只', len(df))
        return df['code'].tolist()

    def collect_calendar(self) -> None:
        """交易日历（新浪）。取不到不阻断——DataInterface 无日历时回退为「排周末」，
        但 A 股节假日会不准，所以明确告警让用户知道。"""
        try:
            raw = self._api(_API_CAL)()                        # 列: trade_date (date 对象)，均为开市日
        except Exception as e:
            logger.warning('交易日历获取失败(%s: %s)——回测日历将按「排周末」近似，节假日可能不准；'
                            '可稍后单独重跑或手工提供 %s', type(e).__name__, str(e)[:120], self.calendar_path(MARKET))
            return
        days = pd.to_datetime(raw['trade_date']).dt.strftime('%Y%m%d')
        res = self.write_calendar(MARKET, pd.DataFrame({'exchange': 'SSE', 'cal_date': days, 'is_open': 1,
                                                        'pretrade_date': ''}))
        if res.ok:
            logger.info('交易日历 %s 行（%s ~ %s）', len(days), days.iloc[0], days.iloc[-1])

    # ------------------------------------------------------------------ 单只：日线 + 复权因子
    def collect_one(self, code: str) -> str:
        ranges = self._resume_ranges(code)
        if not ranges:
            logger.debug('%s 本地数据已覆盖 %s~%s，无需请求', code, self.start_date, self.end_date)
            return 'skipped'
        got = 0
        for start, end in ranges:                                # 最多两段：头部回补 + 尾部增量
            raw = self._fetch_hist(code, start, end, adjust='')
            if raw is None or len(raw) == 0:
                logger.debug('%s 在 %s~%s 无行情（未上市/已退市/接口未覆盖）', code, start, end)
                continue
            k = self._to_canonical(raw, code)
            if self.output == 'db':
                if self.dry_run:
                    logger.info('[dry-run] %s 将写库 %s 行 → %s', code, len(k), self.db)
                else:
                    self.stats['db_rows'] += self.write_db(k, DB_TABLE, self.db)
            else:
                res = self.write_kline(MARKET, '1d', k)
                if not res.ok:
                    raise RuntimeError(f'{code} 日线校验未通过: {res.errors[:2]}')
            if self.with_adj and not self.dry_run:
                self._collect_adj(code, start, end, k)
            got += 1
        return 'done' if got else 'empty'

    def _to_canonical(self, raw: pd.DataFrame, code: str) -> pd.DataFrame:
        shares = self._resolve_shares_per_unit(raw, code)
        return pd.DataFrame({
            'time': pd.to_datetime(raw['日期']).dt.strftime('%Y-%m-%d'),
            'code': code,
            'open': pd.to_numeric(raw['开盘'], errors='coerce'),
            'high': pd.to_numeric(raw['最高'], errors='coerce'),
            'low': pd.to_numeric(raw['最低'], errors='coerce'),
            'close': pd.to_numeric(raw['收盘'], errors='coerce'),
            'volume': pd.to_numeric(raw['成交量'], errors='coerce') * shares,     # 手 → 股（canonical）
            'amount': pd.to_numeric(raw['成交额'], errors='coerce'),              # 元
        })

    def _collect_adj(self, code: str, start: str, end: str, raw_k: pd.DataFrame) -> None:
        """复权因子 = 后复权收盘 / 不复权收盘（按交易日对齐）。比值对停牌/零成交日同样成立。"""
        try:
            hfq = self._fetch_hist(code, start, end, adjust='hfq')
        except Exception as e:
            logger.warning('%s 复权因子获取失败，跳过(%s: %s)', code, type(e).__name__, str(e)[:100])
            return
        if hfq is None or len(hfq) == 0:
            return
        h = pd.DataFrame({'time': pd.to_datetime(hfq['日期']).dt.strftime('%Y-%m-%d'),
                          'hfq_close': pd.to_numeric(hfq['收盘'], errors='coerce')})
        m = raw_k[['time', 'close']].merge(h, on='time', how='inner')
        m = m[(m['close'] > 0) & (m['hfq_close'] > 0)]
        if m.empty:
            return
        self._adj_parts.append(pd.DataFrame({'code': code,
                                             'date': m['time'].str.replace('-', '', regex=False),
                                             'adj_factor': (m['hfq_close'] / m['close']).round(6)}))
        self.stats['adj_rows'] += int(len(m))

    # ------------------------------------------------------------------ 内部
    def _fetch_hist(self, code: str, start: str, end: str, adjust: str) -> pd.DataFrame:
        """带退避重试的单次行情请求。重试耗尽才向上抛（由 run() 计入失败与熔断）。"""
        waits = (0.0, *self.retry_waits)
        for attempt, wait in enumerate(waits):
            if wait:
                time.sleep(wait)
            if self.request_interval:
                time.sleep(self.request_interval)
            try:
                return self._api(_API_HIST)(symbol=code[:6], period='daily',
                                            start_date=start, end_date=end, adjust=adjust)
            except Exception as e:
                last = e
                if attempt + 1 < len(waits):
                    logger.info('%s %s 行情请求失败(%s: %s)，%.0fs 后重试(%d/%d)', code, adjust or '不复权',
                                type(e).__name__, str(e)[:80], waits[attempt + 1], attempt + 1, len(waits) - 1)
        raise last

    def _api(self, names: Sequence[str]):
        """在客户端上按先后顺序找一个存在的接口并返回（不发请求）。

        新名优先；新版 akshare 里没有旧名、旧版 akshare 里没有新名，两种安装都要能用。
        真实用法见 _API_HIST / _API_CAL；这里同时是单测核对「替身与真实模块接口面一致」的入口。
        """
        missing = []
        for name in names:
            fn = getattr(self._client, name, None)       # 模块级 __getattr__ 对已改名的接口抛 AttributeError，同样落到 None
            if fn is not None:
                if self._api_names.get(names[0]) != name:
                    self._api_names[names[0]] = name
                    logger.info('akshare 接口 %s：本次调用 %s（%s）', names[0], name,
                                '新名' if name == names[0] else '旧名')
                return fn
            missing.append(name)
        ver = getattr(self._client, '__version__', '') or ''
        raise AttributeError(
            f'当前 akshare{(" " + ver) if ver else ""} 里找不到接口 {names[0]}（旧名 {names[1]} 也没有）：'
            '上游可能又改了名，请到 https://akshare.akfamily.xyz/changelog.html#changelog-rename 核对后更新 _API_HIST / _API_CAL')

    def _resolve_shares_per_unit(self, raw: pd.DataFrame, code: str) -> float:
        """返回「1 个源成交量单位 = 多少股」。探测成功才缓存——样本不足时不固化，留给后面的票再判。"""
        if self._shares_per_unit is not None:
            return self._shares_per_unit
        num = pd.DataFrame({c: pd.to_numeric(raw[j], errors='coerce')
                            for c, j in (('volume', '成交量'), ('amount', '成交额'), ('close', '收盘'))})
        enough = int(((num['volume'] > 0) & (num['amount'] > 0) & (num['close'] > 0)).sum()) >= 3
        guessed = _guess_shares_per_unit(num)
        if guessed is not None:
            self._shares_per_unit = guessed
            logger.info('成交量单位自校验: 源给的是「%s」，1 单位 = %d 股', '手' if guessed == 100 else '股', int(guessed))
        elif enough:
            logger.warning('%s: 成交量单位无法自校验（amount/(volume×close) 既不≈1 也不≈100），'
                           '暂按东财惯例「手」处理(×100)——请用 %s 的日线与公开行情核对成交量', code, code)
        else:
            logger.debug('%s 有效样本不足 3 行，暂按东财惯例「手」处理，稍后再判', code)
        return self._shares_per_unit if self._shares_per_unit is not None else 100.0

    def _resume_ranges(self, code: str) -> List[Tuple[str, str]]:
        """断点（区间语义）。本地没有该票 → [start, end]；已有 → 头部缺口 + 尾部缺口。

        - 尾部缺口 [本地最大日+1, end]：新交易日，默认就抓（日常增量）。
        - 头部缺口 [start, 本地最早日-1]：把 start_date 调得更早时才出现。默认**不**抓，只提示——
          否则每次日常重跑都会为节假日的头部空档白白发请求；要回补历史传 backfill=true。
        - 中间的空洞不补：多半是停牌，本就没有行情。
        """
        if self.overwrite:
            return [(self.start_date, self.end_date)]
        span = self._local_span(code)                             # (最早, 最晚) 或 None
        if span is None:
            return [(self.start_date, self.end_date)]
        first, last = span
        ranges: List[Tuple[str, str]] = []
        if self.start_date < first:
            head = (self.start_date, _shift(first, -1))
            if self.backfill:
                ranges.append(head)
            elif not self._warned_head_gap and int(first) - int(self.start_date) > _HEAD_GAP_HINT_DAYS:
                self._warned_head_gap = True                     # 一次运行只提醒一次
                logger.warning('start_date(%s) 早于本地最早数据(%s)：默认只增量抓新交易日，不自动回补历史；'
                               '如需回补更早数据请加 backfill=true 重跑', self.start_date, first)
        if self.end_date > last:
            ranges.append((_shift(last, 1), self.end_date))
        return ranges

    def _local_span(self, code: str):
        """该票已落在「本模式落点」的日期范围 (YYYYMMDD, YYYYMMDD)；没有则 None。
        files 模式扫 codebased 各年份目录；db 模式查库表（同一票写库与写文件互不当作断点，避免半截状态）。"""
        dates: List[str] = []
        if self.output == 'db':
            from finhack.library.db import DB
            if not DB.table_exists(DB_TABLE, self.db):
                return None
            try:
                rows = DB.select_to_df(f'SELECT MIN(trade_date) AS a, MAX(trade_date) AS b FROM {DB_TABLE} '
                                       f'WHERE ts_code = {repr(code)}', self.db)
            except Exception as e:
                logger.warning('读取 %s 在库中的日期范围失败(%s)，按无数据从头抓', code, str(e)[:100])
                return None
            if rows is None or rows.empty or rows['a'].iloc[0] is None:
                return None
            return str(rows['a'].iloc[0]), str(rows['b'].iloc[0])
        for path in glob.glob(os.path.join(self.codebased_dir(MARKET, '1d'), '*', f'{code}.csv')):
            try:
                col = pd.read_csv(path, header=None, names=ds.KLINE_COLUMNS, usecols=[0],
                                  dtype={'time': str})['time'].astype(str)
                dates += [s[:10] for s in col if len(s) >= 10]
            except Exception:
                continue
        if not dates:
            return None
        return min(dates).replace('-', ''), max(dates).replace('-', '')

    def _guard_existing_data(self) -> None:
        """防呆：目标项目该市场已有大量行情（多半是 tushare 等其它来源的存量）时，默认不覆盖。

        BaseCollector 的合并是「新数据优先」——误在生产项目上跑 akshare，会用免费源的数据盖掉同日的
        tushare 数据（两边口径偶有细微差异）。全新项目没有列表文件，不受影响；确要覆盖传 overwrite=true。
        """
        if self.overwrite or self.dry_run:
            return
        path = self.list_path(MARKET)
        if not os.path.exists(path):
            return
        try:
            with open(path, encoding='utf-8') as f:
                n = sum(1 for _ in f) - 1
        except OSError:
            return
        if n < 1000:
            return
        # 【12-14 B94】列表 ≠ 行情：第一次采集写完全市场列表后失败/被中断，重跑时列表已有几千只、日线一个都没有——
        # 原来只看列表行数就把这个项目永远拦在外面。护栏改看「有没有行情存量」：timebased 的日文件（每个 = 全市场一天）
        # + codebased 的每标的文件，不足 1000 就按首次采集放行（提示一句），达到才拦。
        quotes = self._existing_quote_stock_count(MARKET)
        if quotes < 1000:
            logger.warning('目标项目已有 %d 只 %s 的列表、但行情文件只有 %d 个（列表：%s）——多半是上次采集在写列表后中断，'
                           '按首次采集处理，不触发防覆盖护栏', n, MARKET, quotes, path)
            return
        raise SystemExit(
            f'目标项目已有 {n} 只 {MARKET} 的数据（{quotes} 个行情文件；列表 {path}）。\n'
            f'akshare 采集器会用免费源数据覆盖同交易日的存量行情，默认拒绝。\n'
            f'  - 想用免费源补齐/覆盖：加 overwrite=true 重跑\n'
            f'  - 想干净体验：finhack project create -p <新目录> 后在新项目里运行')

    def _existing_quote_stock_count(self, market: str) -> int:
        """该市场 1d 已有的行情存量：timebased 的日文件（不含 .meta，每个 = 全市场一天）+ codebased 的每标的文件
        （csv / parquet 各算 1）+ codebased 顶层的年分片 {年}.parquet（一个文件 = 全市场一年，按 parquet 元数据的行数计）。
        【v15 复核修正 2026-12-15】只数文件数时，「kline cache / build_codebased_parquet 产物只有十几个年分片、
        per-code csv 已清」的项目会被当成没有行情而放行——护栏对这种布局失效；年分片按行数计后同样会拦。"""
        n = 0
        cb = self.codebased_dir(market, '1d')
        for d in (self.timebased_dir(market, '1d'), cb):
            if not os.path.isdir(d):
                continue
            for root, _dirs, files in os.walk(d):
                for f in files:
                    if f.endswith('.meta'):
                        continue
                    p = os.path.join(root, f)
                    if root == cb and f.endswith('.parquet') and re.fullmatch(r'\d{4}\.parquet', f):
                        n += self._parquet_rows(p)
                    else:
                        n += 1
        return n

    @staticmethod
    def _parquet_rows(path: str) -> int:
        """年分片的行数（≈ 标的×交易日）；读不了元数据按 1000 计（宁可多拦，不让免费源覆盖存量）。"""
        try:
            import pyarrow.parquet as pq
            return int(pq.ParquetFile(path).metadata.num_rows)
        except Exception:
            return 1000
