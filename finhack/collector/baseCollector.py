#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源采集器基类 BaseCollector —— 「数据源接入规范」的代码形态。

子类只需负责**取数**，然后把 DataFrame 交给基类的四个 write_*；落盘细节全部由基类兜底：
    契约校验（列/类型/OHLC/重复）→ 单位换算 → 时区/刻法归一 → 原子写（tmp+fsync+replace）
    → 与存量合并去重（幂等，重跑不产生重复行）→ 失效旧的 parquet 缓存

子类按框架约定放置即可被发现（无需注册）：
    {项目根}/collector/{vendor}/{vendor}_collector.py   class {Vendor}Collector(BaseCollector)
    finhack collector run --vendor={vendor}

四类产出与下游的对应关系（契约常量见 library/datasource_schema.py）：
    write_list(market, df)            → reference/{market}/{market}_list.csv        DataInterface.get_stock_list
    write_adj(market, df)             → reference/{market}/{market}_adj.csv         DataInterface.get_adj_factors
    write_calendar(market, df)        → reference/{market}/{market}_calendar.csv    DataInterface.get_trading_calendar
    write_kline(market, freq, df)     → kline/codebased/{market}/{freq}/{year}/{code}.csv   get_klines / kline cache
                                        kline/timebased/{market}/{freq}/{Y}/{M}/{D}/{market}_kline_{source}.csv (1m)

口径约定（务必阅读，错位会静默产出错误数字）：
    * K 线请给「中间口径 canonical」：volume=最小交易单位数量（股/张/币/手），amount=计价货币金额。
      若源本身是 手/千元 等，用 source_unit=UnitSpec(...) 声明，基类会先还原成 canonical 再换算到目标口径。
    * 1d：time 只需能取出日期，基类统一重刻成该市场约定刻法（cn 09:30:00+08:00 / hk 10:00:00+08:00 / 美东 09:30）。
    * 1m：time 为 tz-aware 或市场本地 naive；**bar 标签约定为起始时刻**（与 DataCenter merged 一致）。
      源若给的是结束标签（如 QMT），传 bar_label='end'。
"""
from __future__ import annotations

import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

import numpy as np
import pandas as pd

from finhack.library import datasource_schema as ds
from finhack.library.datasource_schema import (ADJ_COLUMNS, CALENDAR_COLUMNS, KLINE_COLUMNS, LIST_COLUMNS,
                                               UnitSpec, ValidationResult)

logger = logging.getLogger('finhack.collector')

_NUM_COLS = ['open', 'high', 'low', 'close', 'volume', 'amount']


def _atomic_write_csv(df: pd.DataFrame, path: str, **to_csv_kwargs) -> None:
    """原子写 CSV：临时文件(同目录) → fsync → os.replace。防下游读到半写文件；权限 0644 便于其它用户读。"""
    dirname = os.path.dirname(os.path.abspath(path)) or '.'
    os.makedirs(dirname, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=dirname, prefix='.awcsv_', suffix='.tmp')
    try:
        with os.fdopen(fd, 'w', newline='') as f:
            df.to_csv(f, **to_csv_kwargs)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except Exception:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def _market_tz(market: str) -> str:
    from finhack.library.market_context import MARKET_CONFIG
    return MARKET_CONFIG.get(market, {}).get('tz', 'UTC')


def _fmt_aware(t: pd.Series) -> pd.Series:
    """tz-aware 时刻 → 存量字符串格式 `YYYY-MM-DD HH:MM:SS+08:00`（偏移带冒号；美股随冬夏令时变化）。"""
    s = t.dt.strftime('%Y-%m-%d %H:%M:%S%z')
    return s.str.replace(r'([+-]\d{2})(\d{2})$', r'\1:\2', regex=True)


def _to_int_date(s: pd.Series) -> pd.Series:
    """'20240102' / '20240102.0' / 20240102 / '2024-01-02' → int 20240102（空值 → NaN）。"""
    txt = s.map(lambda v: '' if (v is None or (isinstance(v, float) and np.isnan(v))) else str(v))
    txt = txt.str.replace(r'\.0$', '', regex=True).str.replace('-', '', regex=False).str.strip()
    out = pd.to_numeric(txt.where(txt != ''), errors='coerce')   # 空串 → NaN
    return out.mask((out % 1) != 0)                                # 【2026-12-20 全面测试】非整数不是日期 → NaN


#: 会拼进落盘路径的名字（market）：只放行字母/数字/._-。覆盖 A 股 cn_stock、US us_stock 等；
#: 单独的 '.' / '..' 虽能过字符集，却会把目录抬到上一层，单独拒绝。
_PATH_NAME_RE = re.compile(r'^[\w.\-]+$')


def _check_path_name(value: object, what: str) -> str:
    """market 这类要拼进路径的名字：带 ../ 或 / 时原来直接 FileNotFoundError 整批炸掉，
    目录存在时还能写到目标目录之外（2026-12-20 全面测试）。四个写入入口统一走这里。"""
    s = str(value)
    if not _PATH_NAME_RE.match(s) or set(s) <= {'.'}:
        raise ValueError(f'{what} 含非法字符: {value!r}')
    return s


class BaseCollector:
    """数据源采集器基类。见模块文档。"""

    #: 校验有 errors 时：True 抛 ValueError；False 记录日志并放弃该批写入（返回 ok=False 的结果）
    strict: bool = False
    #: 只校验与打印将写入的文件清单，不落盘（`finhack collector run --vendor=x dry_run=true`）
    dry_run: bool = False
    #: write_kline 落盘后删除对应年份的 parquet 缓存（DataInterface 优先读 parquet，不删会读到旧数据）
    invalidate_parquet: bool = True
    #: 1d 是否同时写 timebased 日文件（下游 1d 不走 timebased，默认不写）
    write_timebased_for_1d: bool = False

    def __init__(self, args=None, project_path: Optional[str] = None, source: Optional[str] = None):
        if isinstance(args, dict):
            args = SimpleNamespace(**args)
        self.args = args
        self.project_path = os.path.abspath(project_path or self._resolve_project_path(args))
        self.data_dir = os.path.join(self.project_path, 'data')
        self.market_dir = os.path.join(self.data_dir, 'market')
        self.reference_dir = os.path.join(self.market_dir, 'reference')
        self.kline_dir = os.path.join(self.market_dir, 'kline')
        # 源名：子类未指定时由类名推断（AkshareCollector → akshare），决定 timebased 文件名 {market}_kline_{source}.csv
        self.source = source or self._default_source_name()
        if args is not None:
            for attr in ('strict', 'dry_run', 'invalidate_parquet'):
                val = getattr(args, attr, None)
                if val is not None:
                    setattr(self, attr, _as_bool(val))
        # 本次运行写过的 (market, freq, year)，供 build_cache() 定向重建 parquet
        self._touched: Set[Tuple[str, str, str]] = set()
        self.results: List[ValidationResult] = []

    # ------------------------------------------------------------------ 路径
    @staticmethod
    def _resolve_project_path(args) -> str:
        cand = getattr(args, 'project_path', None) if args is not None else None
        if cand:
            return cand
        try:
            from runtime.constant import BASE_DIR  # 框架启动时按项目生成的常量
            if BASE_DIR and os.path.isdir(BASE_DIR):
                return BASE_DIR
        except Exception:
            pass
        return os.getcwd()

    def _default_source_name(self) -> str:
        name = type(self).__name__
        m = re.match(r'^(.*?)(?:Collector|Source|Adapter)$', name)
        stem = m.group(1) if m else name
        return re.sub(r'(?<!^)(?=[A-Z])', '_', stem).lower() or 'custom'

    def list_path(self, market: str) -> str:
        return os.path.join(self.reference_dir, market, ds.list_filename(market))

    def adj_path(self, market: str) -> str:
        return os.path.join(self.reference_dir, market, ds.adj_filename(market))

    def calendar_path(self, market: str) -> str:
        return os.path.join(self.reference_dir, market, ds.calendar_filename(market))

    def codebased_dir(self, market: str, freq: str) -> str:
        return os.path.join(self.kline_dir, 'codebased', market, freq)

    def timebased_dir(self, market: str, freq: str) -> str:
        return os.path.join(self.kline_dir, 'timebased', market, freq)

    # ------------------------------------------------------------------ 写入：reference 三件套
    def write_list(self, market: str, df: pd.DataFrame) -> ValidationResult:
        """品种列表（整文件覆盖）。缺的契约列先补 None、重复 code 先去重（保留首行），再校验；必填只有 code。"""
        out = df.copy() if df is not None and len(df.columns) else pd.DataFrame(columns=LIST_COLUMNS)
        for c in LIST_COLUMNS:
            if c not in out.columns:
                out[c] = None
        out = out[LIST_COLUMNS].drop_duplicates(subset=['code'], keep='first')
        market = _check_path_name(market, 'market')      # 【r2 复核】market 拼进 reference 路径，同 write_kline
        res = ds.validate_list(out)
        res.kind = 'list_write'
        if not self._gate(res, f'write_list({market})'):
            return res
        out = out[LIST_COLUMNS].drop_duplicates(subset=['code'], keep='first')
        for c in ('list_date', 'delist_date'):
            out[c] = _to_int_date(out[c]).map(lambda v: '' if pd.isna(v) else str(int(v)))
        path = self.list_path(market)
        res.stats['path'] = path
        res.stats['rows'] = int(len(out))
        if self.dry_run:
            return self._dry(res, path)
        _atomic_write_csv(out, path, index=False)
        return self._done(res, path)

    def write_adj(self, market: str, df: pd.DataFrame, mode: str = 'merge') -> ValidationResult:
        """复权因子（code,date,adj_factor）。date 接受 YYYYMMDD / 带横线 / 读回的浮点尾，先规范化再校验。
        mode='merge' 与存量按 (code,date) 合并、新数据优先；'overwrite' 整文件覆盖。"""
        market = _check_path_name(market, 'market')          # 【r2 复核】market 拼进 reference 路径，同 write_kline
        res = ValidationResult('adj_write')
        missing = [c for c in ADJ_COLUMNS if c not in (df.columns if df is not None else [])]
        if missing:
            res.err(f'缺列: {missing}（契约 {ADJ_COLUMNS}；注意日期列名是 date 不是 trade_date）')
            self._gate(res, f'write_adj({market})')
            return res
        new = df[ADJ_COLUMNS].copy()
        new['code'] = new['code'].astype(str).str.strip()
        new['date'] = _to_int_date(new['date'])
        check = ds.validate_adj(new.assign(date=new['date']))
        res.errors.extend(check.errors)
        res.warnings.extend(check.warnings)
        if not self._gate(res, f'write_adj({market})'):
            return res
        new['date'] = new['date'].astype('Int64')
        new['adj_factor'] = pd.to_numeric(new['adj_factor'], errors='coerce')
        n_new = int(len(new.drop_duplicates(subset=['code', 'date'])))
        new = new.drop_duplicates(subset=['code', 'date'], keep='first')
        path = self.adj_path(market)
        if mode == 'merge' and os.path.exists(path):
            old = pd.read_csv(path, dtype={'code': str})[ADJ_COLUMNS]
            old['date'] = _to_int_date(old['date']).astype('Int64')
            old['adj_factor'] = pd.to_numeric(old['adj_factor'], errors='coerce')
            new = pd.concat([new, old], ignore_index=True).drop_duplicates(subset=['code', 'date'], keep='first')
        new = new.sort_values(['code', 'date'], kind='stable').reset_index(drop=True)
        res.stats.update(path=path, rows=int(len(new)), new_rows=n_new)
        if self.dry_run:
            return self._dry(res, path)
        _atomic_write_csv(new.assign(date=new['date'].astype('int64')), path, index=False)
        return self._done(res, path)

    def write_calendar(self, market: str, df: pd.DataFrame, mode: str = 'merge') -> ValidationResult:
        """交易日历（exchange,cal_date,is_open,pretrade_date）。日期接受 YYYYMMDD / 带横线，先规范化再校验；
        多交易所各占一行；exchange 升序、cal_date 倒序（同存量）。"""
        market = _check_path_name(market, 'market')          # 【r2 复核】market 拼进 reference 路径，同 write_kline
        res = ValidationResult('calendar_write')
        missing = [c for c in CALENDAR_COLUMNS if c not in (df.columns if df is not None else [])]
        if missing:
            res.err(f'缺列: {missing}（契约 {CALENDAR_COLUMNS}）')
            self._gate(res, f'write_calendar({market})')
            return res
        new = self._norm_calendar(df)
        check = ds.validate_calendar(new[CALENDAR_COLUMNS].assign(pretrade_date=new['_pre']))
        res.errors.extend(check.errors)
        res.warnings.extend(check.warnings)
        if not self._gate(res, f'write_calendar({market})'):
            return res
        new['is_open'] = new['is_open'].fillna(0).astype(int)      # 校验已保证只剩 0/1/空
        path = self.calendar_path(market)
        parts = [new]
        if mode == 'merge' and os.path.exists(path):
            parts.append(self._norm_calendar(pd.read_csv(path, dtype={'exchange': str})))
        out = (pd.concat(parts, ignore_index=True)
               .drop_duplicates(subset=['exchange', 'cal_date'], keep='first')
               .sort_values(['exchange', 'cal_date'], ascending=[True, False], kind='stable')
               .reset_index(drop=True))
        out[CALENDAR_COLUMNS[-1]] = out['_pre'].map(lambda v: '' if pd.isna(v) else str(int(v)))
        out = out[CALENDAR_COLUMNS]
        res.stats.update(path=path, rows=int(len(out)))
        if self.dry_run:
            return self._dry(res, path)
        _atomic_write_csv(out, path, index=False)
        return self._done(res, path)

    @staticmethod
    def _norm_calendar(df: pd.DataFrame) -> pd.DataFrame:
        """规范化但不下结论：is_open 的非法值留给校验器拒绝（不在这里 fillna 吞掉）。"""
        x = df[CALENDAR_COLUMNS].copy()
        x['exchange'] = x['exchange'].astype(str).str.strip()
        x['cal_date'] = _to_int_date(x['cal_date'])
        x['is_open'] = pd.to_numeric(x['is_open'], errors='coerce')
        x['_pre'] = _to_int_date(x[CALENDAR_COLUMNS[-1]])
        return x

    # ------------------------------------------------------------------ 写入：K 线
    def write_kline(self, market: str, freq: str, df: pd.DataFrame,
                    source_unit: Optional[UnitSpec] = None, bar_label: str = 'start',
                    write_timebased: Optional[bool] = None) -> ValidationResult:
        """K 线落盘（canonical 口径输入；见模块文档）。

        - codebased：按 code、按年份拆到 {year}/{code}.csv，与存量文件按时刻合并去重（新优先）后升序写回；
        - timebased：1m 默认写（按交易日一个文件 {market}_kline_{source}.csv，同日重跑整文件替换）；
        - 落盘后删除被写入年份的 {year}.parquet（invalidate_parquet），随后用 build_cache() 重建。
        """
        if freq not in ('1d', '1m'):
            raise ValueError(f'write_kline 仅支持 1d / 1m，收到 {freq!r}')
        if bar_label not in ('start', 'end'):
            raise ValueError("bar_label 只能是 'start' 或 'end'")
        # 【2026-12-20 全面测试】market/code 会拼进落盘路径：带 ../ 或 / 时原来直接 FileNotFoundError 整批炸掉，
        # 目录存在时还能写到市场目录之外。只放行字母/数字/._-（覆盖 A 股 .SH/.SZ、US .BRK.B、crypto USDT 后缀）。
        market = _check_path_name(market, 'market')      # r2：连 '..' 一并拒绝（字符集能过、目录会抬一层）
        res = ValidationResult('kline_write')
        if df is None or len(df) == 0:
            res.err('K线为空')
            self._gate(res, f'write_kline({market},{freq})')
            return res
        missing = [c for c in KLINE_COLUMNS if c not in df.columns]
        if missing:
            res.err(f'缺列: {missing}（契约列序 {KLINE_COLUMNS}）')
            self._gate(res, f'write_kline({market},{freq})')
            return res

        work = df[KLINE_COLUMNS].copy()
        work['code'] = work['code'].astype(str).str.strip()
        bad_code = ~work['code'].str.match(r'^[\w.\-]+$', na=False)
        if bad_code.any():
            res.err(f'code 含非法字符 {int(bad_code.sum())} 行（示例 {work.loc[bad_code, "code"].iloc[0]!r}）：'
                    f'只能是字母/数字/._-，整批不写')
            self._gate(res, f'write_kline({market},{freq})')
            return res

        # 1) 单位：canonical(或 source_unit) → 目标文件口径
        work, notes = ds.normalize_kline_units(work, market, freq, source=source_unit)
        for n in notes:
            res.warn(n)

        # 2) 时间：1d 一律重刻；1m 归一到市场时区的起始标签
        tz = _market_tz(market)
        t = pd.to_datetime(work['time'], errors='coerce', format='mixed')
        if t.isna().any():
            res.err(f'time 无法解析 {int(t.isna().sum())} 行（示例 {work.loc[t.isna(), "time"].iloc[0]!r}）')
            self._gate(res, f'write_kline({market},{freq})')
            return res
        if t.dt.tz is None:
            t_aware = t.dt.tz_localize(tz)
        else:
            t_aware = t.dt.tz_convert(tz)
        if freq == '1d':
            local = t_aware.dt.tz_localize(None)
            work['time'] = ds.make_daily_time(local.dt.strftime('%Y%m%d'), market).values
            year, day = local.dt.strftime('%Y'), local.dt.strftime('%Y%m%d')
        else:
            if bar_label == 'end':
                t_aware = t_aware - pd.Timedelta(minutes=1)
            local = t_aware.dt.tz_localize(None)
            work['time'] = _fmt_aware(t_aware).values
            year, day = local.dt.strftime('%Y'), local.dt.strftime('%Y%m%d')

        # 3) 数值清理 + 校验（已是目标口径）
        for c in _NUM_COLS:
            work[c] = pd.to_numeric(work[c], errors='coerce')
        work[_NUM_COLS] = work[_NUM_COLS].round(6)
        work = work.dropna(subset=['open', 'high', 'low', 'close'])
        work['volume'] = work['volume'].fillna(0.0)
        work['amount'] = work['amount'].fillna(0.0)
        check = ds.validate_kline(work, market, freq)
        res.errors.extend(check.errors)
        res.warnings.extend(check.warnings)
        res.stats.update(check.stats)
        if not self._gate(res, f'write_kline({market},{freq})'):
            return res

        # 4) 去重键：从「最终落盘的 time 字符串」解析（UTC）——与 _merge_with_existing 解析存量文件的方式
        #    完全一致。不能用重刻/归一之前的原时刻：日线原始输入常是午夜，落盘后是 09:30，两者永不相等，
        #    会让同一交易日每次重跑都被当成新行追加（且 .values 会丢 tz）。
        work['_t'] = pd.to_datetime(work['time'], format='mixed', utc=True).values
        work = work.drop_duplicates(subset=['code', '_t'], keep='first')
        do_tb = write_timebased if write_timebased is not None else (freq == '1m' or self.write_timebased_for_1d)
        n_files = 0
        for code, g in work.groupby('code', sort=True):
            for yr, gy in g.groupby(year.loc[g.index], sort=True):
                path = os.path.join(self.codebased_dir(market, freq), str(yr), f'{code}.csv')
                n_files += 1
                if self.dry_run:
                    logger.info('[dry-run] 将写入 %s（%d 行，含存量合并）', path, len(gy))
                    continue
                merged = self._merge_with_existing(path, gy)
                _atomic_write_csv(merged[KLINE_COLUMNS], path, index=False, header=False)
                self._invalidate(market, freq, str(yr))
        n_tb = n_merged = 0
        if do_tb:
            for d8, gy in work.groupby(day.loc[work.index], sort=True):
                path = os.path.join(self.timebased_dir(market, freq), d8[:4], d8[4:6], d8[6:8],
                                    ds.kline_source_filename(market, self.source))
                n_tb += 1
                if self.dry_run:
                    logger.info('[dry-run] 将写入 %s（%d 行，整文件替换）', path, len(gy))
                    continue
                _atomic_write_csv(gy.sort_values('_t', kind='stable')[KLINE_COLUMNS], path, index=False, header=False)
                n_merged += self._maybe_write_merged(path, market, gy)
        res.stats.update(codebased_files=n_files, timebased_files=n_tb, merged_files=n_merged, source=self.source,
                         rows=int(len(work)), codes=int(work['code'].nunique()))
        msg = (f"write_kline({market},{freq}): {len(work)} 行 / {work['code'].nunique()} 码 → codebased {n_files} 文件"
               + (f" + timebased {n_tb} 文件" if n_tb else '')
               + (f"（其中 {n_merged} 个同步生成单源 merged）" if n_merged else ''))
        (logger.warning if res.warnings else logger.info)(('[dry-run] ' if self.dry_run else '') + msg)
        for w in res.warnings:
            logger.warning('  ⚠ %s', w)
        return res

    def _maybe_write_merged(self, src_path: str, market: str, day_df: pd.DataFrame) -> int:
        """该交易日目录内只有本源时，同步生成单源 merged.csv + meta（返回 1/0）。

        为什么需要：DataInterface 的 timebased 读取策略（1m 且 >50 码）只认 `{market}_kline_merged.csv`。
        没有自建 DataCenter 服务的用户，源文件若不落成 merged 就永远读不到。
        与 finhack-dc/merge_kline 的「单源降级」同格式（数值 %.3f、meta 记 sources/tag），且 merged 的 mtime
        晚于源文件——日后接了 DataCenter，merge 会按 mtime 判定无需重生成；目录里已有其它源时则不碰 merged，
        交给 merge_kline 按源优先级合并。
        """
        d = os.path.dirname(src_path)
        mine = os.path.basename(src_path)
        merged_name = ds.KLINE_MERGED_FILENAME.format(market=market)
        others = [f for f in os.listdir(d)
                  if f.endswith('.csv') and f not in (mine, merged_name)]
        if others:
            logger.info('%s 当日已有其它源 %s，merged 交给 merge_kline 生成', d, others)
            return 0
        body = day_df.sort_values(['code', '_t'], kind='stable')[KLINE_COLUMNS].copy()
        for c in _NUM_COLS:
            body[c] = np.char.mod('%.3f', body[c].astype(float).values)
        _atomic_write_csv(body, os.path.join(d, merged_name), index=False, header=False)
        with open(os.path.join(d, merged_name[:-4] + '.meta'), 'w') as f:
            f.write(f'sources={self.source}\ntag=single({self.source})\n')
        return 1

    @staticmethod
    def _merge_with_existing(path: str, new: pd.DataFrame) -> pd.DataFrame:
        """新数据与磁盘存量按时刻合并：新优先去重、升序。存量 time 用解析后的时刻比较（防字符串表示差异）。"""
        if not os.path.exists(path):
            return new.sort_values('_t', kind='stable').reset_index(drop=True)
        try:
            old = pd.read_csv(path, header=None, names=KLINE_COLUMNS, dtype={'code': str, 'time': str})
            old_t = pd.to_datetime(old['time'], format='mixed', utc=True)   # 与新数据 _t 同口径（UTC）
            old = old.assign(_t=old_t.values)
        except Exception as e:  # 存量读不动（截断/格式异常）：以新数据覆盖——宁可少不可重
            logger.warning('存量 %s 读取失败(%s)，以新数据覆盖', path, e)
            return new.sort_values('_t', kind='stable').reset_index(drop=True)
        combined = pd.concat([new[KLINE_COLUMNS + ['_t']], old[KLINE_COLUMNS + ['_t']]], ignore_index=True)
        return (combined.drop_duplicates(subset=['_t'], keep='first')
                .sort_values('_t', kind='stable').reset_index(drop=True))

    def _invalidate(self, market: str, freq: str, year: str) -> None:
        self._touched.add((market, freq, year))
        if not self.invalidate_parquet:
            return
        pq = os.path.join(self.codebased_dir(market, freq), f'{year}.parquet')
        for stale in (pq, pq + '.recovery'):
            if os.path.exists(stale):
                try:
                    os.remove(stale)
                    logger.info('已失效旧缓存 %s（调用 build_cache() 重建）', stale)
                except OSError as e:
                    logger.warning('删除旧缓存失败 %s: %s', stale, e)

    # ------------------------------------------------------------------ 缓存重建
    def build_cache(self, extra_args: Sequence[str] = (), runner=None) -> List[dict]:
        """对本次写过的 (market, freq, year) 逐个执行 `finhack kline cache ...` 重建 parquet。

        走 CLI 子进程而非直接 import DefaultKline：后者读 runtime 常量里的 DATA_DIR（框架启动时按项目生成），
        子进程由 Core 按本次 --project_path 重新生成 runtime，才能对任意项目工作。
        runner 可注入（测试用），签名 runner(cmd: list) -> CompletedProcess。
        """
        exe = self._finhack_executable()
        report = []
        for market, freq, year in sorted(self._touched):
            cmd = [exe, 'kline', 'cache', f'market={market}', f'freq={freq}', f'year={year}',
                   f'project_path={self.project_path}', *extra_args]
            cp = runner(cmd) if runner else subprocess.run(cmd, capture_output=True, text=True)
            rc = getattr(cp, 'returncode', 1)
            ok = rc == 0
            report.append({'market': market, 'freq': freq, 'year': year, 'rc': rc, 'ok': ok, 'cmd': cmd})
            (logger.info if ok else logger.error)('kline cache %s/%s/%s: rc=%s', market, freq, year, rc)
            if not ok:
                logger.error((getattr(cp, 'stderr', '') or getattr(cp, 'stdout', '') or '')[-800:])
        return report

    @staticmethod
    def _finhack_executable() -> str:
        found = shutil.which('finhack')
        if found:
            return found
        sibling = os.path.join(os.path.dirname(sys.executable), 'finhack')
        if os.path.exists(sibling):
            return sibling
        raise FileNotFoundError('找不到 finhack 可执行文件：请先 pip install -e .（或把 conda 环境的 bin 加入 PATH）')

    # ------------------------------------------------------------------ 钩子与工具
    def run(self):
        raise NotImplementedError('子类必须实现 run()：取数后调用 write_list / write_calendar / write_adj / write_kline')

    def save(self, *args, **kwargs):
        """`finhack collector save --vendor=x`：数据已直接落 CSV，这里的 save 即重建 parquet 缓存（参数透传 build_cache）。"""
        return self.build_cache(*args, **kwargs)

    @staticmethod
    def _trade_date_is_text(table: str, db: str) -> bool:
        """表里 trade_date 现有值是不是字符串（'YYYYMMDD'）。是 → 比较 / 删除直接写 trade_date IN (…)（能走 trade_date 索引）；
        不是（如 DuckDB 把日期存成 DATE）→ 退回 CAST(trade_date AS VARCHAR) IN (…)（口径正确但全表扫描）。
        【v15 复核修正 2026-12-15】CAST 写法在 SQLite 上让索引失效：生产 astock_price_daily 1,773 万行上一次删除 / 核对各全表扫描约 1 秒。
        空表 / 查不了按文本处理（采集器写入的 trade_date 都是 'YYYYMMDD' 字符串）。"""
        from finhack.library.db import DB
        try:
            row = DB.select_one(f"SELECT trade_date AS d FROM {table} LIMIT 1", db)
        except Exception:
            return True
        v = None
        if isinstance(row, dict):
            v = row.get('d')
        elif isinstance(row, (list, tuple)) and row:
            v = row[0]
        return v is None or isinstance(v, str)

    def write_db(self, df: pd.DataFrame, table: str = 'astock_price_daily', db: str = 'tushare',
                 unit: Optional[UnitSpec] = None) -> int:
        """「直接写库」路径：把日线写进项目 db.conf 里 `[db]` 配置的库（新项目默认是 SQLite 单文件 data/db/tushare.sqlite）。

        之后用框架自带的导出器把它变成文件、走后续流程：`finhack collector save --vendor=tushare`。
        两种输入都接受：
          - canonical（time/code/open/high/low/close/volume/amount，量=最小交易单位、额=计价货币）——
            基类负责换算成库口径，适配器不必关心；
          - 已是库口径（ts_code/trade_date/open/high/low/close/vol/amount）——原样写入。
        库口径 = tushare 的口径（vol=手、amount=千元，trade_date 为 'YYYYMMDD' 字符串），因为导出器按它读。
        幂等：先删同日旧行再追加（与 TushareCollector 的写入模式一致）。返回写入行数。
        """
        from finhack.library.db import DB
        if df is None or len(df) == 0:
            return 0
        cols = set(df.columns)
        if {'ts_code', 'trade_date'}.issubset(cols) and {'open', 'close'}.issubset(cols):
            rows = df.copy()                                             # 已是库口径
        elif {'time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount'}.issubset(cols):
            spec = unit or ds.get_unit_spec('cn_stock', '1d')            # 库表口径即 tushare 日线口径
            if not spec.shares_per_volume or not spec.yuan_per_amount:
                raise ValueError(f'库口径无法换算（unit={spec}）')
            rows = pd.DataFrame({
                'ts_code': df['code'].astype(str).str.strip(),
                'trade_date': pd.to_datetime(df['time'], format='mixed').dt.strftime('%Y%m%d'),
                'open': pd.to_numeric(df['open'], errors='coerce'),
                'high': pd.to_numeric(df['high'], errors='coerce'),
                'low': pd.to_numeric(df['low'], errors='coerce'),
                'close': pd.to_numeric(df['close'], errors='coerce'),
                'vol': (pd.to_numeric(df['volume'], errors='coerce') / spec.shares_per_volume).round(6),
                'amount': (pd.to_numeric(df['amount'], errors='coerce') / spec.yuan_per_amount).round(6),
            })
        else:
            raise ValueError('write_db 需要库口径列（ts_code/trade_date/vol/amount）或 canonical 8 列'
                             f'（time/code/open/high/low/close/volume/amount），收到 {sorted(cols)}')
        rows = rows.drop_duplicates(subset=['ts_code', 'trade_date'], keep='last')
        # 【v15 复核修正 2026-12-15】trade_date 在表里是文本（'YYYYMMDD'）时直接写 trade_date IN (…)——能走 trade_date 索引；
        # 原来 CAST(trade_date AS VARCHAR) IN (…) 让索引失效，生产 1,773 万行的 astock_price_daily 上每次删除与核对
        # 各全表扫描约 1 秒（逐票写入时每票多 2 秒）。列不是文本（DuckDB 存成 DATE 等）才退回 CAST 写法。
        _as_text = BaseCollector._trade_date_is_text(table, db)

        def _day_pred(days):
            vals = ','.join(repr(d) for d in days)
            return f"trade_date IN ({vals})" if _as_text else f"CAST(trade_date AS VARCHAR) IN ({vals})"

        if DB.table_exists(table, db):                                    # 首次写入时表还不存在
            # 幂等：按「票 × 交易日」精确删旧行。只按日期删会在逐票写入时把前面票的同日数据一并删掉
            #（采集器是一只票一次调用）——只按日期删过，库里就只剩最后一只票。
            # 【走查 B85 2026-12-14】删除必须真的执行（原来 DB.delete 拿不到锁只记 ERROR，这里照样追加 → 同日两份）；
            # 删不掉就不写这一票，抛异常交给调用方（采集循环按「这一票失败」处理）。
            for ts_code, grp in rows.groupby('ts_code', sort=False):
                days = sorted(set(grp['trade_date'].astype(str)))
                if days:
                    ok = DB.delete_strictly(f"DELETE FROM {table} WHERE ts_code = {ts_code!r} AND {_day_pred(days)}",
                                            db, what=f"write_db {table} {ts_code}", retries=2, wait_seconds=10)
                    if not ok:
                        raise RuntimeError(f'write_db: {ts_code} 在 {days[0]}~{days[-1]} 的旧行没删掉，这一票不写入（避免同日两份）')
        n = int(DB.safe_to_sql(rows, table, db, if_exists='append', index=False) or 0)   # 不把 DataFrame 序号写成 index 列
        # 【B85】写后核对：这些「票 × 日」在表里的行数必须正好等于写入行数（不多 = 没有重复，不少 = 写全了）
        if n and len(rows):
            checks = []
            for ts_code, grp in rows.groupby('ts_code', sort=False):
                days = sorted(set(grp['trade_date'].astype(str)))
                got = DB.count_rows(f"SELECT COUNT(*) AS n FROM {table} WHERE ts_code = {ts_code!r} AND "
                                    f"{_day_pred(days)}", db)
                checks.append((ts_code, len(grp), got))
            bad = [(c, want, got) for c, want, got in checks if got is not None and got != want]
            if bad:
                raise RuntimeError(f'write_db: 写后核对不一致（票, 写入行数, 表内行数）{bad[:3]}——'
                                   f'这一票的数据可能没写全或有重复，请重跑')
        return n

    def collect(self, more: Iterable[ValidationResult] = ()) -> bool:
        """汇总本次所有写入结果：任一 errors 即失败。"""
        self.results.extend(r for r in more if r not in self.results)
        bad = [r for r in self.results if not r.ok]
        if bad:
            logger.error('本次采集有 %d 项未通过校验: %s', len(bad),
                         '; '.join(f"{r.kind}: {r.errors[0]}" for r in bad))
        return not bad

    # ------------------------------------------------------------------ 内部
    def _gate(self, res: ValidationResult, what: str) -> bool:
        """统一出口：登记结果；有 errors 即判失败（ok=False）。返回是否可继续写入。"""
        self.results.append(res)
        if res.errors:
            res.ok = False
            msg = f'{what} 校验失败: ' + '; '.join(res.errors[:3])
            if self.strict:
                raise ValueError(msg)
            logger.error(msg)
            return False
        return True

    def _dry(self, res: ValidationResult, path: str) -> ValidationResult:
        logger.info('[dry-run] 将写入 %s（%s 行）', path, res.stats.get('rows'))
        return res

    def _done(self, res: ValidationResult, path: str) -> ValidationResult:
        logger.info('已写入 %s（%s 行）', path, res.stats.get('rows'))
        return res


def _as_bool(v) -> bool:
    if isinstance(v, str):
        return v.strip().lower() in ('1', 'true', 'yes', 'on')
    return bool(v)


__all__ = ['BaseCollector', 'UnitSpec', 'ValidationResult']
