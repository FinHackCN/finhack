#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
finhack 数据源文件契约（单一来源 / single source of truth）。

任何数据源——自写适配器、DataCenter(finhack-dc) 落盘、直接写库后导出——最终都要汇到
这里定义的几类文件，下游 DataInterface / kline cache / 因子 / 回测只认这些文件。
本模块只依赖 pandas，不依赖 runtime，可在任何项目内外直接 import 做校验。

契约四件套（均 CSV）：
  K线     codebased/{market}/{freq}/{year}/{code}.csv   无表头 8 列 KLINE_COLUMNS
          timebased/{market}/{freq}/{Y}/{M}/{D}/{market}_kline_{source}.csv  同 8 列（1m 多票读取用）
  列表    reference/{market}/{market}_list.csv          11 列 LIST_COLUMNS（带表头）
  复权    reference/{market}/{market}_adj.csv           3 列 ADJ_COLUMNS（code,date,adj_factor）
  日历    reference/{market}/{market}_calendar.csv      4 列 CALENDAR_COLUMNS

单位口径（2026-12-10 对存量逐市场实测，不是推断；详见 docs/数据源接入规范.md）：
  同一市场不同频率口径可能不同——cn_stock 日线是「手/千元」、分钟线是「股/元」。
  为了让适配器作者只需理解一种口径，本模块约定「中间口径 canonical」：
      volume = 最小交易单位的数量（股 / 张 / 币 / 手）
      amount = 计价货币金额（元 / USD / USDT）
  write_kline 收 canonical 口径，再按 UNIT_CONVENTION 换算成目标文件的存量口径。
"""
from __future__ import annotations

import re as _re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# 列契约
# ---------------------------------------------------------------------------
KLINE_COLUMNS: List[str] = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']
LIST_COLUMNS: List[str] = ['code', 'name', 'region', 'exchange', 'market', 'type', 'category',
                           'list_date', 'delist_date', 'ext_1', 'ext_2']
ADJ_COLUMNS: List[str] = ['code', 'date', 'adj_factor']
CALENDAR_COLUMNS: List[str] = ['exchange', 'cal_date', 'is_open', 'pretrade_date']

# 文件名（下游 DataInterface 硬编码的标准名；列表缺标准名时会回退找 *_list.csv / *_lst.csv）
def list_filename(market: str) -> str:
    return f'{market}_list.csv'


def adj_filename(market: str) -> str:
    return f'{market}_adj.csv'


def calendar_filename(market: str) -> str:
    return f'{market}_calendar.csv'


def kline_source_filename(market: str, source: str) -> str:
    """timebased 单源文件名；DataCenter 的 /upload 按前两段下划线名解析市场，市场名必须含下划线分段。"""
    return f'{market}_kline_{source}.csv'


KLINE_MERGED_FILENAME = '{market}_kline_merged.csv'

# ---------------------------------------------------------------------------
# 单位口径（存量实测）
# ---------------------------------------------------------------------------
# shares_per_volume: 1 个 volume 单位 = 多少最小交易单位（手→股：100；可转债手→张：10）
# yuan_per_amount : 1 个 amount 单位 = 多少计价货币（千元：1000；万元：10000）
# vwap_check      : amount/volume 能否与 close 做量级核对（指数=全市场成交额、期货含合约乘数、外汇无成交额 → False）
@dataclass(frozen=True)
class UnitSpec:
    volume_unit: str
    amount_unit: str
    shares_per_volume: Optional[float]   # None = 无法换算（指数/期货），原样写入
    yuan_per_amount: Optional[float]
    vwap_check: bool
    note: str = ''


_WAN = 10000.0
_QIAN = 1000.0
UNIT_CONVENTION: Dict[Tuple[str, str], UnitSpec] = {
    # —— 中国：日线 tushare 口径，分钟线 DataCenter merged 口径 ——
    ('cn_stock', '1d'):  UnitSpec('手', '千元', 100.0, _QIAN, True),
    ('cn_fund', '1d'):   UnitSpec('手', '千元', 100.0, _QIAN, True),
    ('cn_cb', '1d'):     UnitSpec('手', '万元', 10.0, _WAN, True, '可转债 1 手=10 张'),
    ('cn_future', '1d'): UnitSpec('手', '万元', None, _WAN, False, '各合约乘数不同，amount=成交额/万元'),
    ('cn_index', '1d'):  UnitSpec('手', '千元', None, _QIAN, False, 'volume/amount 为全市场汇总，与点位无可比性'),
    ('global_fx', '1d'): UnitSpec('-', '-', None, None, False, '无成交量，amount 恒 0'),
    # —— 中国：分钟线（DataCenter merged：QMT 手→股、掘金原生股；amount 元） ——
    ('cn_stock', '1m'):  UnitSpec('股', '元', 1.0, 1.0, True),
    ('cn_fund', '1m'):   UnitSpec('股', '元', 1.0, 1.0, True),
    ('cn_index', '1m'):  UnitSpec('股', '元', 1.0, 1.0, True),
    ('cn_cb', '1m'):     UnitSpec('股', '元', 1.0, 1.0, True),
    ('cn_future', '1m'): UnitSpec('手', '元', 1.0, 1.0, False, '分钟线沿用 merged 口径，乘数未核'),
    # —— 港美：日线/分钟线同为 股/元 ——
    ('hk_stock', '1d'):  UnitSpec('股', '元', 1.0, 1.0, True),
    ('hk_stock', '1m'):  UnitSpec('股', '元', 1.0, 1.0, True),
    ('us_stock', '1d'):  UnitSpec('股', 'USD', 1.0, 1.0, True),
    ('us_stock', '1m'):  UnitSpec('股', 'USD', 1.0, 1.0, True),
    # —— 加密货币 ——
    ('global_cryptospot', '1d'): UnitSpec('币', 'USDT', 1.0, 1.0, True),
    ('global_cryptospot', '1m'): UnitSpec('币', 'USDT', 1.0, 1.0, True),
    ('global_cryptoswap', '1d'): UnitSpec('币', 'USDT', 1.0, 1.0, True),
    ('global_cryptoswap', '1m'): UnitSpec('币', 'USDT', 1.0, 1.0, True),
}

_DEFAULT_UNIT = UnitSpec('股', '元', 1.0, 1.0, True, '未登记口径，按 股/元 处理')


def get_unit_spec(market: str, freq: str) -> UnitSpec:
    return UNIT_CONVENTION.get((market, freq), _DEFAULT_UNIT)


def is_registered_unit(market: str, freq: str) -> bool:
    return (market, freq) in UNIT_CONVENTION


# ---------------------------------------------------------------------------
# 日线时间戳约定（存量刻法：与 collector/tushare/save.py time_format_map 逐字一致）
# ---------------------------------------------------------------------------
# 日线一根 bar 的 time 刻在「当日 + 固定时刻 + 固定偏移」。各市场不同，不是统一 +08:00：
#   cn 系 09:30:00+08:00 / 港股 10:00:00+08:00 / 外汇 00:00:00+08:00 / 美股 09:30 美东(随冬夏令时变偏移)
DAILY_STAMP: Dict[str, Tuple[str, Optional[str]]] = {
    'cn_stock': ('09:30:00', '+08:00'),
    'cn_index': ('09:30:00', '+08:00'),
    'cn_cb': ('09:30:00', '+08:00'),
    'cn_fund': ('09:30:00', '+08:00'),
    'cn_future': ('09:30:00', '+08:00'),
    'hk_stock': ('10:00:00', '+08:00'),
    'global_fx': ('00:00:00', '+08:00'),
    'global_cryptospot': ('09:30:00', '+08:00'),
    'global_cryptoswap': ('09:30:00', '+08:00'),
    'us_stock': ('09:30:00', None),   # None = 用市场时区生成带 DST 的偏移
}
_DEFAULT_STAMP: Tuple[str, Optional[str]] = ('00:00:00', '+08:00')


def make_daily_time(dates, market: str) -> pd.Series:
    """把交易日（YYYYMMDD / YYYY-MM-DD / date）变成该市场约定刻法的日线 time 字符串。

    us_stock 走市场时区（America/New_York）本地化，输出随冬夏令时变化的偏移，与存量 parquet 一致。
    """
    spec = DAILY_STAMP.get(market, _DEFAULT_STAMP)
    _raw = pd.Series(dates).astype(str).str.replace('-', '').str.slice(0, 8)
    # 【全面测试第二轮 D6】'nan' / 'NaN' 这类值被 pandas 当空值，不报错直接出 NaT；'20230230' / None 则是 pandas 原始
    # ValueError。现在统一：认不出的日期一律 UserFacingError，并给出前几个原值。
    from finhack.library.user_error import UserFacingError
    try:
        d = pd.to_datetime(_raw, format='%Y%m%d')
    except (ValueError, TypeError) as _e:
        raise UserFacingError(f"交易日里有认不出的日期（前几个：{[str(x) for x in _raw.head(3)]}）：{_e}") from None
    if d.isna().any():
        raise UserFacingError(f"交易日里有空值（{int(d.isna().sum())} 个，如 {[str(x) for x in _raw[d.isna()].head(5)]}）：请先清洗交易日后重试")
    if spec[1] is None:
        from finhack.library.market_context import MARKET_CONFIG
        tz = MARKET_CONFIG.get(market, {}).get('tz', 'UTC')
        t = pd.to_datetime(d.dt.strftime('%Y-%m-%d ') + spec[0]).dt.tz_localize(tz)
        return t.dt.strftime('%Y-%m-%d %H:%M:%S%z').str.replace(r'([+-]\d{2})(\d{2})$', r'\1:\2', regex=True)
    return d.dt.strftime('%Y-%m-%d ') + spec[0] + spec[1]


# ---------------------------------------------------------------------------
# 校验结果
# ---------------------------------------------------------------------------
@dataclass
class ValidationResult:
    kind: str
    ok: bool = True
    errors: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)
    stats: Dict[str, object] = field(default_factory=dict)

    def err(self, msg: str) -> None:
        self.ok = False
        self.errors.append(msg)

    def warn(self, msg: str) -> None:
        self.warnings.append(msg)


_DATE8 = _re.compile(r'^\d{8}$')   # YYYYMMDD


def _to_num(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors='coerce')


# ---------------------------------------------------------------------------
# K线校验
# ---------------------------------------------------------------------------
def validate_kline(df: pd.DataFrame, market: str = 'cn_stock', freq: str = '1d',
                   unit: Optional[UnitSpec] = None, sample_rows: int = 200000) -> ValidationResult:
    """校验一份 K 线 DataFrame 是否符合契约。输入需已是「目标文件口径」（即落盘前的样子）。

    硬性（errors）：8 列齐、time 可解析、数值列可转、OHLC 关系成立、close>0、量额非负、(time,code) 无重复。
    软性（warnings）：NaN、量级 sanity——按口径把 amount/volume 归一到「元/最小单位」后与 close 比，
    偏离 [0.5, 2] 视为口径错位（手/千元 vs 股/元 混用的强信号；历史上 cn vwap 错 10 倍即此因）。
    """
    res = ValidationResult('kline')
    if df is None or len(df) == 0:
        res.err('K线为空')
        return res
    missing = [c for c in KLINE_COLUMNS if c not in df.columns]
    if missing:
        res.err(f'缺列: {missing}（契约列序 {KLINE_COLUMNS}）')
        return res
    extra = [c for c in df.columns if c not in KLINE_COLUMNS]
    if extra:
        res.warn(f'多余列将被丢弃: {extra}')
    if list(df.columns[:len(KLINE_COLUMNS)]) != KLINE_COLUMNS:
        res.warn(f'列序与契约不同，写入时将重排为 {KLINE_COLUMNS}')

    d = df[KLINE_COLUMNS].copy()
    # format='mixed'：同一文件可能混有不同偏移的时区戳（美股冬夏令时），显式声明避免逐元素推断告警
    t = pd.to_datetime(d['time'], errors='coerce', utc=True, format='mixed')
    n_bad_t = int(t.isna().sum())
    if n_bad_t:
        res.err(f'time 无法解析 {n_bad_t} 行（示例 {df.loc[t.isna(), "time"].iloc[0]!r}）')
    if d['code'].isna().any() or (d['code'].astype(str).str.strip() == '').any():
        res.err('存在空 code')

    for c in ('open', 'high', 'low', 'close', 'volume', 'amount'):
        d[c] = _to_num(d[c])
    num_na = int(d[['open', 'high', 'low', 'close']].isna().sum().sum())
    if num_na:
        res.warn(f'OHLC 存在非数值/NaN {num_na} 处（落盘前应剔除）')
    vna = int(d['volume'].isna().sum())
    if vna:
        res.warn(f'volume NaN {vna} 处（将按 0 处理）')
    ana = int(d['amount'].isna().sum())
    if ana:
        res.warn(f'amount NaN {ana} 处（将按 0 处理）')

    v = d.dropna(subset=['open', 'high', 'low', 'close'])
    if len(v):
        bad_ohlc = int(((v['high'] < v[['open', 'close', 'low']].max(axis=1)) |
                        (v['low'] > v[['open', 'close', 'high']].min(axis=1))).sum())
        if bad_ohlc:
            res.err(f'OHLC 关系不成立 {bad_ohlc} 行（应 low≤min(open,close) 且 high≥max(open,close)）')
        n_neg = int((v['close'] <= 0).sum())
        if n_neg:
            res.err(f'close≤0 {n_neg} 行')
    if (d['volume'] < 0).any():
        res.err('volume<0')
    if (d['amount'] < 0).any():
        res.err('amount<0')

    dup = int(d.duplicated(subset=['time', 'code'], keep='first').sum())
    if dup:
        res.err(f'(time,code) 重复 {dup} 行')
    res.stats.update(rows=int(len(d)), codes=int(d['code'].nunique()),
                     tmin=str(t.min()), tmax=str(t.max()))

    spec = unit or get_unit_spec(market, freq)
    if not is_registered_unit(market, freq):
        res.warn(f'({market},{freq}) 未登记单位口径，按 {spec.volume_unit}/{spec.amount_unit} 处理——请在 datasource_schema 登记后再依赖该检查')
    if spec.vwap_check and spec.shares_per_volume and spec.yuan_per_amount:
        x = d[(d['volume'] > 0) & (d['amount'] > 0) & (d['close'] > 0)]
        if len(x) > 20:
            x = x.tail(sample_rows)
            vwap = (x['amount'] * spec.yuan_per_amount) / (x['volume'] * spec.shares_per_volume)
            ratio = vwap / x['close']
            n_off = int(((ratio < 0.5) | (ratio > 2.0)).sum())
            res.stats['vwap_ratio_median'] = float(ratio.median())
            if n_off:
                share = n_off / len(x)
                res.warn(f'量级异常：{n_off}/{len(x)} ({share:.1%}) 行 amount/volume 与 close 相差 2 倍以上'
                         f'（中位比 {ratio.median():.4g}）——疑似单位口径错位'
                         f'（目标口径 volume={spec.volume_unit}, amount={spec.amount_unit}）')
    return res


def normalize_kline_units(df: pd.DataFrame, market: str, freq: str,
                          source: Optional[UnitSpec] = None) -> Tuple[pd.DataFrame, List[str]]:
    """canonical（volume=最小交易单位数量, amount=计价货币）→ 目标文件口径。

    source 传入源数据的口径时，会先换算到 canonical 再换算到目标（例如 akshare 给 股/元，cn_stock 1d 要 手/千元）。
    返回 (新 DataFrame, 提示列表)。
    """
    notes: List[str] = []
    reported = set()

    def _num(col):
        """转数值；非数值（如 '1,200' / '--'）被置空时在 notes 里报出来——【全面测试第二轮 D7】以前静默变 NaN。"""
        raw = out[col]
        num = _to_num(raw)
        lost = raw.notna() & num.isna()
        if lost.any() and col not in reported:
            reported.add(col)
            notes.append(f"{col} 有 {int(lost.sum())} 个非数值被置空（如 {raw[lost].iloc[0]!r}）")
        return num

    out = df.copy()
    if source is not None and source.shares_per_volume and source.yuan_per_amount:
        out['volume'] = _num('volume') * source.shares_per_volume
        out['amount'] = _num('amount') * source.yuan_per_amount
    spec = get_unit_spec(market, freq)
    if spec.shares_per_volume:
        out['volume'] = _num('volume') / spec.shares_per_volume
    if spec.yuan_per_amount:
        out['amount'] = _num('amount') / spec.yuan_per_amount
    if not is_registered_unit(market, freq):
        notes.append(f'({market},{freq}) 未登记单位口径，volume/amount 原样写入')
    return out, notes


# ---------------------------------------------------------------------------
# 列表 / 复权 / 日历校验
# ---------------------------------------------------------------------------
def validate_list(df: pd.DataFrame) -> ValidationResult:
    res = ValidationResult('list')
    if df is None or len(df) == 0:
        res.err('列表为空')
        return res
    missing = [c for c in LIST_COLUMNS if c not in df.columns]
    if missing:
        res.err(f'缺列: {missing}（契约 {LIST_COLUMNS}）')
        return res
    code = df['code'].astype(str).str.strip()
    if (code == '').any() or code.str.lower().isin(('nan', 'none')).any():
        res.err('存在空 code')
    dup = int(code.duplicated().sum())
    if dup:
        res.err(f'code 重复 {dup} 个')
    ld = df['list_date']
    bad = ld.notna() & ~ld.astype(str).str.replace(r'\.0$', '', regex=True).str.match(_DATE8)
    if bad.any():
        res.err(f'list_date 非 YYYYMMDD {int(bad.sum())} 行（示例 {ld[bad].iloc[0]!r}）')
    res.stats.update(rows=int(len(df)))
    return res


def validate_adj(df: pd.DataFrame) -> ValidationResult:
    """复权因子：code, date(YYYYMMDD), adj_factor(>0)。注意列名是 date（docs/数据格式.md 旧版写 trade_date，已过时）。"""
    res = ValidationResult('adj')
    if df is None or len(df) == 0:
        res.err('复权因子为空')
        return res
    missing = [c for c in ADJ_COLUMNS if c not in df.columns]
    if missing:
        res.err(f'缺列: {missing}（契约 {ADJ_COLUMNS}；注意日期列名是 date 不是 trade_date）')
        return res
    d8 = df['date'].astype(str).str.replace(r'\.0$', '', regex=True)
    if not d8.str.match(_DATE8).all():
        res.err(f'date 非 YYYYMMDD {int((~d8.str.match(_DATE8)).sum())} 行')
    f = _to_num(df['adj_factor'])
    if (f <= 0).any() or f.isna().any():
        res.err(f'adj_factor 存在 ≤0 或 NaN {int(((f <= 0) | f.isna()).sum())} 行')
    if df.duplicated(subset=['code', 'date']).any():
        res.err('(code,date) 重复')
    res.stats.update(rows=int(len(df)), codes=int(df['code'].nunique()))
    return res


def validate_calendar(df: pd.DataFrame) -> ValidationResult:
    res = ValidationResult('calendar')
    if df is None or len(df) == 0:
        res.err('日历为空')
        return res
    missing = [c for c in CALENDAR_COLUMNS if c not in df.columns]
    if missing:
        res.err(f'缺列: {missing}（契约 {CALENDAR_COLUMNS}）')
        return res
    d8 = df['cal_date'].astype(str).str.replace(r'\.0$', '', regex=True)
    if not d8.str.match(_DATE8).all():
        res.err('cal_date 非 YYYYMMDD')
    io = _to_num(df['is_open'])
    if not io.isin([0, 1]).all():
        res.err(f'is_open 只能是 0/1（非法 {int((~io.isin([0, 1])).sum())} 行）')
    if df.duplicated(subset=['exchange', 'cal_date']).any():
        res.err('(exchange,cal_date) 重复——同一交易所同一天只能一行；多交易所请各占一行')
    res.stats.update(rows=int(len(df)), exchanges=int(df['exchange'].nunique()),
                     open_days=int((io == 1).sum()))
    return res


def read_kline_csv(path: str, nrows: Optional[int] = None) -> pd.DataFrame:
    """按契约读无表头 K 线 CSV（下游同款列名）。"""
    return pd.read_csv(path, header=None, names=KLINE_COLUMNS, nrows=nrows,
                       dtype={'code': str, 'time': str})


__all__ = [
    'KLINE_COLUMNS', 'LIST_COLUMNS', 'ADJ_COLUMNS', 'CALENDAR_COLUMNS',
    'list_filename', 'adj_filename', 'calendar_filename', 'kline_source_filename',
    'KLINE_MERGED_FILENAME', 'UnitSpec', 'UNIT_CONVENTION', 'get_unit_spec', 'is_registered_unit',
    'DAILY_STAMP', 'make_daily_time', 'ValidationResult',
    'validate_kline', 'normalize_kline_units', 'validate_list', 'validate_adj', 'validate_calendar',
    'read_kline_csv',
]
