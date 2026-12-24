"""
数据中心

负责管理回测中的所有数据，包括行情数据、因子数据、参考数据等
支持多市场多频次，从真实数据源加载
现已重构为使用统一的数据接口，并实现按月预加载策略
"""

import logging
import os
import pickle
import pandas as pd
from datetime import datetime, date, timedelta
from typing import Dict, List, Any, Optional, Union, Callable
import numpy as np
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
import psutil
import talib

from finhack.library.data import get_data_interface, drop_bad_price_rows
from finhack.library.parquet_filter import KlinePushdownError, build_kline_filter
from finhack.library.user_error import UserFacingError

logger = logging.getLogger(__name__)


# ----------------------------------------------------------------------------------------------
# 1m 预加载的配置开关
# 【2026-12-20】preload_data / preload_extra_months（根目录 PRELOAD_CONFIG_GUIDE.md、core/context.py 的 DataConfig）
# 在命令行回测里一直是死配置：引擎与本类都写成 `hasattr(context, 'data_config')` 再取属性，而命令行路径的
# context 是普通 dict——属性恒不存在，配了 false 照样预加载；引擎日志写「额外预加载前 3 个月」，
# 实际 ensure_monthly_data_loaded 内部按 1 个月加载（引擎的 3 从未传下去）。
# 默认值（开启、1 个月）= 此前的实际行为，没有配置时行为不变。
_PRELOAD_FALSE = {'false', '0', 'no', 'off', ''}
_PRELOAD_TRUE = {'true', '1', 'yes', 'on'}
# 【全面测试第三轮 2026-12-21】「当前月之外再加载前几个月」的上限：每多一个月就多一整月的 1m 行情常驻内存
# （全市场一个月约上千万行），原实现写多大都照收。
_PRELOAD_MAX_EXTRA_MONTHS = 36


def _preload_flag(value, default: bool) -> bool:
    """布尔配置：认 False/True、0/1、'false'/'true'/'no'/'yes'/'off'/'on'（不分大小写）；认不出的值用默认，不猜。"""
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    text = str(value).strip().lower()
    if text in _PRELOAD_FALSE:
        return False
    if text in _PRELOAD_TRUE:
        return True
    logger.warning(f"[预加载] 配置值认不出，按默认 {default} 处理: {value!r}")
    return default


def _preload_months(value, default: int) -> int:
    """月数配置：非负整数（字符串也行；3.0 / '3.0' 这种整数值的浮点写法也认）；负数 / 认不出的值用默认；
    超过 _PRELOAD_MAX_EXTRA_MONTHS 按上限处理并告警。"""
    if value is None:
        return default
    months = -1
    text = str(value).strip()
    try:
        months = int(text)
    except (TypeError, ValueError):
        try:
            number = float(text)                      # 配置文件 / 命令行里写成 3.0 的：是整数就认，2.9 这种不猜
            months = int(number) if number.is_integer() else -1
        except (TypeError, ValueError, OverflowError):
            months = -1
    if months < 0:
        logger.warning(f"[预加载] preload_extra_months 认不出或为负，按默认 {default} 处理: {value!r}")
        return default
    if months > _PRELOAD_MAX_EXTRA_MONTHS:
        logger.warning(f"[预加载] preload_extra_months={months} 超过上限 {_PRELOAD_MAX_EXTRA_MONTHS}，按上限处理")
        return _PRELOAD_MAX_EXTRA_MONTHS
    return months


def _preload_setting(context, key):
    """从 context 里取一个预加载配置项：dict 语境先看 settings 再看 data_config（对象或 dict），
    对象语境看 context.data_config；都没有返回 None。"""
    if context is None:
        return None
    try:
        if isinstance(context, dict):
            settings = context.get('settings')
            if isinstance(settings, dict) and key in settings and settings[key] is not None:
                return settings[key]                  # 值是 None = 这里没配：接着看 data_config
            data_config = context.get('data_config')
            if isinstance(data_config, dict):
                return data_config.get(key)
            if data_config is not None and hasattr(data_config, key):
                return getattr(data_config, key)
            return None
        data_config = getattr(context, 'data_config', None)
        if isinstance(data_config, dict):
            return data_config.get(key)
        if data_config is not None:
            return getattr(data_config, key, None)
    except Exception as e:                      # 配置读不出来不该挡住回测：按没配处理
        logger.warning(f"[预加载] 读取配置 {key} 失败，按默认处理: {e!r}")
    return None


def resolve_preload_options(context) -> tuple:
    """1m 预加载的开关与「当前月之外再加载前几个月」：(enable_preload, extra_months)，默认 (True, 1)。

    读取来源见 _preload_setting：命令行 / 配置文件里的两个键由 trader 写进 context['settings']
    （collect_preload_settings），库调用方仍可用对象式的 context.data_config。
    """
    enable = _preload_flag(_preload_setting(context, 'preload_data'), True)
    extra = _preload_months(_preload_setting(context, 'preload_extra_months'), 1)
    return enable, extra


def collect_preload_settings(cmdline_args, merged_config) -> dict:
    """把命令行 / 配置文件里确实给了的 preload_data、preload_extra_months 收进一个 dict（命令行 > 配置文件）。

    值原样透传（命令行与 args.conf 里都是字符串），由 resolve_preload_options 解释。
    「没给」的口径（【全面测试第三轮 2026-12-21】）：命令行的值是 None，或 preload_extra_months 给的是空串——
    不覆盖配置文件里的有效值。preload_data 的空串仍按「关」理解（见 _PRELOAD_FALSE），这是原有语义。
    trader 把结果 update 进 context['settings']。
    """
    out = {}
    for key in ('preload_data', 'preload_extra_months'):
        cmdline_value = cmdline_args.get(key) if isinstance(cmdline_args, dict) else None
        if cmdline_value is None or (key == 'preload_extra_months'
                                     and isinstance(cmdline_value, str) and not cmdline_value.strip()):
            cmdline_value = None
        if cmdline_value is not None:
            out[key] = cmdline_value
        elif isinstance(merged_config, dict) and key in merged_config:
            out[key] = merged_config[key]
    return out

# 期货代码标准化映射表（小写交易所代码到大写）
_FUTURE_EXCHANGE_SUFFIX_MAP = {
    'cffex': 'CFFEX',
    'shfe': 'SHFE',
    'dce': 'DCE',
    'czce': 'XZCE',
    'gfex': 'GFEX',
}

# 期货品种代码到交易所映射
_FUTURE_CODE_EXCHANGE_MAP = {
    # 中金所
    'IF': 'CFFEX', 'IH': 'CFFEX', 'IC': 'CFFEX', 'IM': 'CFFEX',
    'TS': 'CFFEX', 'TF': 'CFFEX', 'T': 'CFFEX', 'TL': 'CFFEX',
    # 上期所
    'CU': 'SHFE', 'AL': 'SHFE', 'ZN': 'SHFE', 'PB': 'SHFE',
    'NI': 'SHFE', 'SN': 'SHFE', 'AU': 'SHFE', 'AG': 'SHFE',
    'RB': 'SHFE', 'WR': 'SHFE', 'HC': 'SHFE', 'SS': 'SHFE',
    'FU': 'SHFE', 'BU': 'SHFE', 'RU': 'SHFE', 'SP': 'SHFE',
    'AO': 'SHFE',
    # 大商所
    'A': 'DCE', 'B': 'DCE', 'M': 'DCE', 'Y': 'DCE',
    'P': 'DCE', 'C': 'DCE', 'CS': 'DCE', 'JD': 'DCE',
    'L': 'DCE', 'V': 'DCE', 'PP': 'DCE', 'FB': 'DCE',
    'BB': 'DCE', 'J': 'DCE', 'JM': 'DCE', 'I': 'DCE',
    'PG': 'DCE', 'EB': 'DCE', 'EG': 'DCE', 'LH': 'DCE',
    # 郑商所
    'SR': 'XZCE', 'CF': 'XZCE', 'TA': 'XZCE', 'OI': 'XZCE',
    'MA': 'XZCE', 'FG': 'XZCE', 'RM': 'XZCE', 'ZC': 'XZCE',
    'SF': 'XZCE', 'SM': 'XZCE', 'UR': 'XZCE', 'SA': 'XZCE',
    'PK': 'XZCE', 'AP': 'XZCE', 'CJ': 'XZCE', 'RS': 'XZCE',
    'RI': 'XZCE', 'JR': 'XZCE', 'LR': 'XZCE', 'WH': 'XZCE',
    'WT': 'XZCE', 'PM': 'XZCE',
    # 广期所
    'SI': 'GFEX', 'LC': 'GFEX',
}


def _normalize_future_code(code: str) -> str:
    """标准化期货代码，添加交易所后缀

    Args:
        code: 期货代码，可能带有或不带有交易所后缀

    Returns:
        带有交易所后缀的标准化代码，如 'IF2401.CFFEX'
    """
    # 如果已经有后缀，需要统一格式（reference文件中可能用.CFX，数据文件用.CFFEX）
    if '.' in code:
        # 从带后缀的代码中提取品种前缀，重新匹配标准后缀
        base = code.split('.')[0]
        for prefix in sorted(_FUTURE_CODE_EXCHANGE_MAP.keys(), key=len, reverse=True):
            if base.startswith(prefix):
                exchange_suffix = _FUTURE_CODE_EXCHANGE_MAP[prefix]
                return f"{base}.{exchange_suffix}"
        # 如果无法识别前缀，保留原样
        return code

    # 提取品种代码前缀
    for prefix in sorted(_FUTURE_CODE_EXCHANGE_MAP.keys(), key=len, reverse=True):
        if code.startswith(prefix):
            exchange_suffix = _FUTURE_CODE_EXCHANGE_MAP[prefix]
            return f"{code}.{exchange_suffix}"

    # 如果无法识别，默认添加中金所后缀
    return f"{code}.CFFEX"


class DataCenter:
    """数据中心
    
    管理回测中的所有数据，支持多市场多频次，实现按月预加载策略
    """
    
    def __init__(self, project_path: str, market: str = 'cn_stock', freq: str = '1d'):
        """初始化数据中心
        
        Args:
            project_path: 项目路径
            market: 市场名称
            freq: 数据频率
        """
        self.project_path = project_path
        self.market = market
        self.freq = freq
        self.context = None
        
        # 获取统一数据接口实例
        self.data_interface = get_data_interface(project_path)
        
        # 保持向后兼容性的属性
        self.base_data_dir = os.path.join(project_path, 'data')
        self.market_data_dir = os.path.join(self.base_data_dir, 'market')
        self.factors_data_dir = os.path.join(self.base_data_dir, 'factors')
        self.reference_data_dir = os.path.join(self.base_data_dir, 'market', 'reference')

        # 多频率数据缓存
        # 月度K线缓存，键形（见 _kline_cache_key）：
        #   不复权 {market}_{freq}_{年-月}；复权 {market}_{freq}@{front|back}_{年-月}
        self.kline_cache = {}  # 格式: {cache_key: DataFrame(MultiIndex(time, code))}
        self.factor_cache = {}  # 格式: {market: {freq: {factor_name: DataFrame}}}

        # 【新增】缓存线程锁（确保线程安全）
        self._kline_cache_lock = threading.RLock()  # 使用RLock支持同线程重入
        self._factor_cache_lock = threading.RLock()

        # 支持的频率列表
        self.supported_frequencies = ['1m', '30m', '120m', '1d']

        # 按月预加载策略相关属性
        self.preloaded_months = {}  # 格式: {market: {year_month: datetime}}
        self.preload_lock = threading.Lock()  # 线程锁，确保预加载过程线程安全
        # 增加线程池大小以提高并行加载性能
        import os as _os
        cpu_count = _os.cpu_count() or 4
        max_workers = min(cpu_count, 8)  # 最多8个worker，避免过多线程
        self.preload_thread_pool = ThreadPoolExecutor(max_workers=max_workers)
        logger.info(f"数据预加载线程池初始化: {max_workers} workers")

        # 【优化】Parquet元数据缓存，带过期机制
        self._parquet_meta_cache = {}  # 格式: {file_path: (metadata, cache_time)}
        self._parquet_meta_cache_ttl = 300  # 缓存过期时间：5分钟
        self._parquet_meta_cache_lock = threading.Lock()

        # 【优化】读取配置选项
        self._use_memory_map = False  # 默认不启用内存映射（对大文件可能更快）
        self._min_rows_for_dtype_opt = 500000  # 数据类型优化的最小行数

        # 【新增】股票交易状态管理（停牌/退市）
        self._trading_status = {}  # 格式: {symbol: {'status': 'active'/'suspended'/'delisted', 'reason': str, 'since': datetime}}
        self._trading_status_lock = threading.Lock()

        # 【性能优化】分钟级价格快速查找缓存
        # 格式: {cache_key_minute: {symbol: {'close': float, 'volume': float}}}
        # 避免每次TRY_MATCH都做DataFrame copy + filter + time slice
        self._minute_price_cache = {}
        self._minute_price_cache_key = None  # 当前缓存的月份key
        self._minute_price_cache_lock = threading.Lock()

        # 【性能优化】日级别K线缓存 - 用于1m频率的快速价格查询
        # 避免月度缓存未命中时（如crypto>100标的跳过预加载）每次查询都触发磁盘加载
        # 格式: {(code, freq, date_str): DataFrame}
        self._daily_klines_cache = {}
        self._daily_cache_date = None  # 当前缓存对应的日期
        self._daily_cache_lock = threading.RLock()

        # 【标的覆盖校验配套】负缓存：{cache_key: set(codes)}——data_interface
        # 加载后确认该月确无数据的标的（退市/停牌/未上市）。_get_from_cache 的
        # 覆盖校验排除负缓存成员，避免"永远缺标的→永远 miss→每次走磁盘"退化。
        self._cache_missing_codes = {}

        # 【S2 修复 2026-12-12】#13 timebased 回退的「日文件码集备忘」：
        # {(文件路径, mtime, size): frozenset(文件内 code)}，有界 LRU。
        # 回退前先查码集——目标码不在任何日文件里（未上市新股/换码前的新代码段）
        # 就不解析大文件。此前这类代码每次查询都整表 read_csv（cn_stock 1m 单个
        # 日文件 95MB/0.51s，月窗口 21 个 ≈ 11s/码）且不留任何痕迹。
        self._tb_day_codes_cache = {}
        self._tb_day_codes_lock = threading.Lock()
        self._tb_day_codes_max = 128

        # 【S1 机制 2026-12-12】策略级信号复权口径：get_klines 不带 adj_type 时取此值
        # （默认 'none'，零行为变化）；策略经 set_signal_adj_type('front') 开启。
        self.signal_adj_type = 'none'

        # 【快照自愈配套·B01b】日线快照逐标的去抖：{日期: {(code, 复权口径)}}。
        # 同一标的同一天最多直连重载一次当日 bar（停牌股不会每笔查询都走磁盘）。
        self._stale_reload_done = {}

        # 【性能优化】每代码首根分钟K线索引 - 解决crypto 00:00(UTC+8)查询时首根K线在08:01的时差问题
        self._daily_price_first_minute = {}  # {code: minute_key_str}

        # 【性能诊断】数据API计时统计
        self._perf_api_timings = {}  # {api_name: [total_sec, count]}

        # 【性能优化】分钟级价格字典 - O(1)查找替代DataFrame切片
        # 格式: {(code, '2023-06-01 10:30'): {'open': float, 'close': float, ...}}
        self._daily_price_dict = {}
        self._daily_price_dict_date = None

        logger.info(f"数据中心初始化完成: {market} {freq} (使用统一数据接口，支持按月预加载)")

    def _get_parquet_metadata(self, parquet_file: str):
        """获取Parquet文件元数据，带缓存和过期机制

        Args:
            parquet_file: Parquet文件路径

        Returns:
            Parquet文件元数据
        """
        with self._parquet_meta_cache_lock:
            now = datetime.now()
            # 检查缓存是否存在且未过期
            if parquet_file in self._parquet_meta_cache:
                metadata, cache_time = self._parquet_meta_cache[parquet_file]
                if (now - cache_time).total_seconds() < self._parquet_meta_cache_ttl:
                    logger.debug(f"[Parquet缓存] 命中: {parquet_file}")
                    return metadata
                else:
                    logger.debug(f"[Parquet缓存] 过期: {parquet_file}")
                    del self._parquet_meta_cache[parquet_file]

            # 缓存未命中或已过期，读取元数据
            try:
                import pyarrow.parquet as pq
                metadata = pq.ParquetFile(parquet_file).metadata
                self._parquet_meta_cache[parquet_file] = (metadata, now)
                logger.debug(f"[Parquet缓存] 加载: {parquet_file}")
                return metadata
            except Exception as e:
                logger.warning(f"[Parquet缓存] 读取元数据失败: {parquet_file}, {e}")
                return None

    def clear_parquet_metadata_cache(self):
        """主动清除Parquet元数据缓存"""
        with self._parquet_meta_cache_lock:
            count = len(self._parquet_meta_cache)
            self._parquet_meta_cache.clear()
            logger.info(f"[Parquet缓存] 已清除 {count} 个元数据缓存")

    def set_performance_options(self, use_memory_map: bool = None,
                                min_rows_for_dtype_opt: int = None,
                                parquet_meta_cache_ttl: int = None):
        """设置性能优化选项

        Args:
            use_memory_map: 是否使用内存映射读取Parquet文件
            min_rows_for_dtype_opt: 数据类型优化的最小行数阈值
            parquet_meta_cache_ttl: Parquet元数据缓存过期时间（秒）
        """
        if use_memory_map is not None:
            self._use_memory_map = use_memory_map
            logger.debug(f"[性能配置] 内存映射: {use_memory_map}")

        if min_rows_for_dtype_opt is not None:
            self._min_rows_for_dtype_opt = min_rows_for_dtype_opt
            logger.debug(f"[性能配置] 数据类型优化阈值: {min_rows_for_dtype_opt:,}行")

        if parquet_meta_cache_ttl is not None:
            self._parquet_meta_cache_ttl = parquet_meta_cache_ttl
            logger.debug(f"[性能配置] 元数据缓存TTL: {parquet_meta_cache_ttl}秒")

    def update_trading_status(self, symbol: str, status: str, reason: str = ""):
        """更新股票交易状态（停牌/复牌/退市）

        Args:
            symbol: 股票代码
            status: 交易状态 ('active':正常交易, 'suspended':停牌, 'delisted':退市)
            reason: 状态变更原因
        """
        with self._trading_status_lock:
            from datetime import datetime
            self._trading_status[symbol] = {
                'status': status,
                'reason': reason,
                'since': datetime.now()
            }
            logger.info(f"[交易状态] {symbol} 状态更新为: {status}, 原因: {reason}")

    def get_trading_status(self, symbol: str) -> dict:
        """获取股票交易状态

        Args:
            symbol: 股票代码

        Returns:
            交易状态字典，如果未记录则返回正常交易状态
        """
        with self._trading_status_lock:
            return self._trading_status.get(symbol, {
                'status': 'active',
                'reason': '',
                'since': None
            })

    def is_tradable(self, symbol: str) -> bool:
        """检查股票是否可交易

        Args:
            symbol: 股票代码

        Returns:
            True: 可交易, False: 停牌或退市
        """
        status_info = self.get_trading_status(symbol)
        return status_info['status'] == 'active'

    def get_suspended_stocks(self) -> list:
        """获取当前停牌的股票列表

        Returns:
            停牌股票代码列表
        """
        with self._trading_status_lock:
            return [symbol for symbol, info in self._trading_status.items()
                    if info['status'] == 'suspended']

    def get_delisted_stocks(self) -> list:
        """获取已退市的股票列表

        Returns:
            退市股票代码列表
        """
        with self._trading_status_lock:
            return [symbol for symbol, info in self._trading_status.items()
                    if info['status'] == 'delisted']

    def clear_trading_status(self):
        """清除所有交易状态记录"""
        with self._trading_status_lock:
            count = len(self._trading_status)
            self._trading_status.clear()
            logger.info(f"[交易状态] 已清除 {count} 条状态记录")

    def set_context(self, context: Dict[str, Any]):
        """设置上下文
        
        Args:
            context: 回测上下文
        """
        self.context = context
        logger.debug("数据中心已设置上下文")
    
    def preload_monthly_data(self, market: str, year: int, month: int,
                            universe: List[str] = None, frequency: str = '1m'):
        """预加载指定月份的1分钟数据 - 优化版（直接使用Parquet批量加载）

        Args:
            market: 市场名称
            year: 年份
            month: 月份
            universe: 股票池，如果为空则只加载当前策略需要的股票
            frequency: 数据频率
        """
        month_key = f"{year}-{month:02d}"

        # 检查是否已经预加载
        with self.preload_lock:
            if market in self.preloaded_months and month_key in self.preloaded_months[market]:
                logger.debug(f"{market} {month_key} 数据已预加载，跳过")
                return

        # 如果没有提供universe，尝试从context中获取
        if universe is None and self.context:
            universe = []
            context_universe = self.context.get('universe', None)
            if context_universe:
                if isinstance(context_universe, dict):
                    if market in context_universe:
                        universe = context_universe[market]
                else:
                    universe = context_universe

        # 如果仍然没有universe，则加载全市场数据
        if not universe:
            logger.debug(f"没有提供股票池，将加载 {market} 全市场数据进行预加载")
            try:
                stock_list_df = self.data_interface.get_stock_list(market, use_cache=True)
                if 'code' in stock_list_df.columns:
                    universe = stock_list_df['code'].tolist()
                else:
                    universe = stock_list_df.index.tolist()
                logger.debug(f"成功获取 {market} 全市场股票列表，共 {len(universe)} 只")
            except Exception as e:
                logger.error(f"获取 {market} 股票列表失败: {e}")
                return

            # 对于1m数据，如果标的数量过多（如crypto全市场），跳过预加载以避免内存爆炸
            if frequency == '1m' and len(universe) > 100:
                logger.debug(f"[预加载] {market} 1m数据标的数 {len(universe)} 超过100，"
                           f"跳过预加载（改用按需加载）")
                with self.preload_lock:
                    self.preloaded_months.setdefault(market, {})[month_key] = datetime.now()
                return

        # 对期货市场代码进行标准化（reference文件中可能用.CFX，数据文件用交易所全称后缀）
        if market == 'cn_future':
            universe = [_normalize_future_code(code) for code in universe]
            # 去重
            universe = list(dict.fromkeys(universe))
            logger.debug(f"[预加载] 期货代码标准化后: {len(universe)} 只")

        import time
        start_time = time.time()
        logger.debug(f"[预加载] 开始预加载 {market} {month_key} 的{frequency}数据，股票数量: {len(universe)}")
        print(f"[预加载] 开始加载 {market} {month_key}，共{len(universe)}只股票", flush=True)

        try:
            # 计算月份的开始和结束日期
            # 对于1m频率，start_date前移1天以捕获前一天文件中的早盘数据
            if frequency == '1m':
                start_date = datetime(year, month, 1, 0, 0, 0) - timedelta(days=1)
            else:
                start_date = datetime(year, month, 1, 0, 0, 0)
            if month == 12:
                end_date = datetime(year + 1, 1, 1) - timedelta(days=1)
                end_date = end_date.replace(hour=23, minute=59, second=59)
            else:
                end_date = datetime(year, month + 1, 1) - timedelta(days=1)
                end_date = end_date.replace(hour=23, minute=59, second=59)

            # 【优化】优先使用Parquet批量加载，而不是分批加载CSV
            # Parquet支持列裁剪和行过滤，内存效率高，速度快
            parquet_file = os.path.join(
                self.data_interface.market_data_dir, 'kline', 'codebased',
                market, frequency, f'{year}.parquet'
            )

            total_records = 0

            if os.path.exists(parquet_file):
                # 使用Parquet批量加载（推荐方式）
                logger.debug(f"[预加载] 使用Parquet批量加载: {parquet_file}")
                print(f"[预加载] 使用Parquet批量加载...", flush=True)

                # 定义需要的字段
                required_columns = ['time', 'code'] + ['open', 'high', 'low', 'close', 'volume', 'amount']

                try:
                    # 【2026-12-20】与 _load_year_months 同款：时间范围 + 代码集合下推（见 _read_year_parquet）；
                    # 下方 pandas 侧的代码 / 时间过滤原样保留兜底。
                    table, _pushed = self._read_year_parquet(
                        parquet_file, required_columns, start_date, end_date,
                        None if market == 'cn_future' else universe, inclusive_end=True)
                    df = drop_bad_price_rows(table.to_pandas())     # 【M3-15】预加载也不把坏行（价 ≤ 0 / 空）装进内存

                    logger.debug(f"[预加载] Parquet文件大小: {len(df):,}行")

                    # 移除时区信息
                    if hasattr(df['time'].dt, 'tz') and df['time'].dt.tz is not None:
                        df['time'] = df['time'].dt.tz_localize(None)

                    # 先按code过滤（快速过滤）
                    if market == 'cn_future':
                        # 期货：按base code（去掉交易所后缀）匹配，因为不同年份后缀不同
                        base_codes = set(c.split('.')[0] if '.' in c else c for c in universe)
                        df['_base'] = df['code'].str.split('.').str[0]
                        df = df[df['_base'].isin(base_codes)]
                        # 将code统一为查询时的格式
                        code_map = {}
                        for c in universe:
                            base = c.split('.')[0] if '.' in c else c
                            code_map[base] = c
                        df['code'] = df['code'].apply(
                            lambda x: code_map.get(x.split('.')[0] if '.' in x else x, x)
                        )
                        df = df.drop(columns=['_base'])
                    else:
                        df = df[df['code'].isin(universe)]
                    logger.debug(f"[预加载] 代码过滤后: {len(df):,}行")

                    # 再按时间过滤
                    df = df[(df['time'] >= start_date) & (df['time'] <= end_date)]
                    logger.debug(f"[预加载] 时间过滤后: {len(df):,}行")

                    if not df.empty:
                        # 设置MultiIndex
                        df = df.set_index(['time', 'code'])
                        df = df.sort_index()

                        # 按月份分组缓存
                        df['month'] = df.index.get_level_values('time').strftime('%Y-%m')
                        for month_group, month_df in df.groupby('month'):
                            cache_key = f"{market}_{frequency}_{month_group}"
                            month_df = month_df.drop(columns=['month'])
                            # 【线程安全】使用锁保护缓存写入
                            with self._kline_cache_lock:
                                self.kline_cache[cache_key] = month_df
                            logger.debug(f"[预加载] 缓存月份 {month_group}: {len(month_df):,}行")

                        total_records = len(df)

                except Exception as e:
                    logger.warning(f"[预加载] Parquet加载失败，回退到分批加载: {e}")
                    # 回退到原有的分批加载方式
                    total_records = self._fallback_batch_load(market, universe, frequency, start_date, end_date)

            else:
                # Parquet文件不存在，使用分批加载CSV的方式
                logger.debug(f"[预加载] Parquet文件不存在: {parquet_file}")
                logger.debug(f"[预加载] 使用CSV分批加载方式")
                total_records = self._fallback_batch_load(market, universe, frequency, start_date, end_date)

            # 标记该月数据已预加载
            with self.preload_lock:
                if market not in self.preloaded_months:
                    self.preloaded_months[market] = {}
                self.preloaded_months[market][month_key] = datetime.now()

            elapsed = time.time() - start_time
            logger.info(f"[预加载] 完成预加载 {market} {month_key}，共 {len(universe)} 只股票，{total_records} 条记录，耗时 {elapsed:.2f}秒")
            print(f"[预加载] ✓ 完成！共{total_records}条记录，耗时{elapsed:.2f}秒", flush=True)

        except Exception as e:
            logger.error(f"预加载 {market} {month_key} 数据失败: {e}")
            raise

    def _fallback_batch_load(self, market: str, universe: List[str], frequency: str,
                             start_date: datetime, end_date: datetime) -> int:
        """回退方式：分批加载CSV数据（兼容性保留）

        Args:
            market: 市场名称
            universe: 股票池
            frequency: 数据频率
            start_date: 开始时间
            end_date: 结束时间

        Returns:
            int: 加载的记录总数
        """
        total_records = 0

        # 计算批次大小
        calculated_batch = self._calculate_adaptive_batch_size(len(universe), frequency)
        if len(universe) > 1000:
            batch_size = max(1000, calculated_batch)
        else:
            batch_size = calculated_batch

        batches = [universe[i:i + batch_size] for i in range(0, len(universe), batch_size)]
        logger.debug(f"[预加载] CSV分批加载: {len(batches)}个批次，每批{batch_size}只")
        print(f"[预加载] 分为{len(batches)}个批次进行并行加载", flush=True)

        # 使用线程池并行加载
        futures = {}
        for idx, batch in enumerate(batches):
            future = self.preload_thread_pool.submit(
                self._preload_batch, market, batch, frequency, start_date, end_date
            )
            futures[future] = (idx, batch)

        # 等待所有批次加载完成
        completed = 0
        for future in as_completed(futures):
            try:
                batch_idx, batch = futures[future]
                result = future.result(timeout=120)
                total_records += sum(result.values())
                completed += 1
                logger.debug(f"[预加载] 批次 {completed}/{len(batches)} 完成")
                print(f"[预加载] 进度: {completed}/{len(batches)} ({completed*100//len(batches)}%)", flush=True)
            except Exception as e:
                logger.error(f"[预加载] 批次预加载失败: {e}")

        return total_records

    def _calculate_adaptive_batch_size(self, total_stocks: int, frequency: str = '1m') -> int:
        """
        根据系统资源动态计算最优批次大小

        Args:
            total_stocks: 总股票数量
            frequency: 数据频率 ('1m' 或 '1d')

        Returns:
            int: 最优批次大小
        """
        # 配置参数
        memory_per_stock_1m = 200  # MB，每只股票分钟数据预估内存使用
        memory_per_stock_1d = 50   # MB，每只股票日线数据预估内存使用
        cpu_utilization_target = 0.75  # 目标CPU使用率
        min_batch_size = 2       # 最小批次大小
        max_batch_size = 500     # 最大批次大小（支持大批量Parquet加载）

        try:
            # 获取系统资源
            available_memory_gb = psutil.virtual_memory().available / (1024**3)
            cpu_cores = psutil.cpu_count(logical=True)
            current_cpu_usage = psutil.cpu_percent(interval=0.1) / 100.0

            # 根据数据频率调整内存预估
            if frequency == '1m':
                memory_per_stock = memory_per_stock_1m
            else:
                memory_per_stock = memory_per_stock_1d

            # 基于内存限制计算批次大小
            # 保守估计：使用60%的可用内存，留出安全边际
            memory_based_batch = int(
                (available_memory_gb * 0.6 * 1024) / memory_per_stock
            )

            # 基于CPU核心数和当前负载计算批次大小
            if current_cpu_usage < cpu_utilization_target:
                cpu_multiplier = 2.0  # CPU空闲，可以增加批次
            elif current_cpu_usage < 0.9:
                cpu_multiplier = 1.5  # CPU适中
            else:
                cpu_multiplier = 1.0  # CPU繁忙，保持保守

            cpu_based_batch = int(cpu_cores * cpu_multiplier)

            # 基于总股票数调整，避免过多小批次
            if total_stocks <= 10:
                total_stock_adjusted = max(2, total_stocks // 2)
            elif total_stocks <= 50:
                total_stock_adjusted = 8
            elif total_stocks <= 200:
                total_stock_adjusted = 15
            elif total_stocks <= 1000:
                total_stock_adjusted = 25
            else:
                total_stock_adjusted = 40

            # 取三个因素的加权平均，并确保在合理范围内
            candidates = [
                max(memory_based_batch, min_batch_size),
                max(cpu_based_batch, min_batch_size),
                max(total_stock_adjusted, min_batch_size)
            ]

            # 使用加权平均，但加强总股票数的权重，避免过度优化
            optimal_batch = int(
                candidates[0] * 0.3 +  # 内存权重30%
                candidates[1] * 0.3 +  # CPU权重30%
                candidates[2] * 0.4    # 总股票数权重40%（提高权重，避免无限制增大批次）
            )

            # 确保在合理范围内
            optimal_batch = max(min(optimal_batch, max_batch_size), min_batch_size)

            # 记录详细信息
            logger.debug(f"[批次计算] 可用内存: {available_memory_gb:.2f}GB, "
                       f"CPU核心: {cpu_cores}, 当前CPU使用率: {current_cpu_usage:.1%}")
            logger.debug(f"[批次计算] 内存建议: {candidates[0]}, CPU建议: {candidates[1]}, "
                       f"规模建议: {candidates[2]}, 最终采用: {optimal_batch}")

            return optimal_batch

        except Exception as e:
            logger.warning(f"[批次计算] 动态计算失败，使用默认值: {e}")
            # 降级到基于经验的默认值
            if total_stocks <= 20:
                return 3
            elif total_stocks <= 100:
                return 5
            elif total_stocks <= 500:
                return 10
            else:
                return 20

    def _preload_batch(self, market: str, batch: List[str], frequency: str,
                      start_date: datetime, end_date: datetime) -> Dict[str, int]:
        """预加载一批股票的数据并缓存到kline_cache

        Args:
            market: 市场名称
            batch: 股票代码批次
            frequency: 数据频率
            start_date: 开始日期
            end_date: 结束日期

        Returns:
            Dict[str, int]: 每只股票加载的记录数
        """
        import time
        batch_start = time.time()
        results = {}

        try:
            logger.debug(f"[预加载批次] 开始加载 {batch}")

            # 使用数据接口批量获取K线数据（保留完整时间信息）
            klines_df = self.data_interface.get_klines(
                codes=batch,
                market=market,
                freq=frequency,
                start_date=start_date.strftime('%Y-%m-%d %H:%M:%S'),
                end_date=end_date.strftime('%Y-%m-%d %H:%M:%S'),
                use_cache=True
            )

            # 统计每只股票的记录数
            if not klines_df.empty:
                for symbol in batch:
                    symbol_data = klines_df.xs(symbol, level=1) if symbol in klines_df.index.get_level_values(1) else pd.DataFrame()
                    results[symbol] = len(symbol_data)

                # 缓存到kline_cache（按月份分组）
                if hasattr(klines_df.index, 'get_level_values') and 'time' in klines_df.index.names:
                    time_level = klines_df.index.get_level_values('time')
                    months = time_level.strftime('%Y-%m').unique()
                    for month_str in months:
                        cache_key = f"{market}_{frequency}_{month_str}"
                        month_mask = time_level.strftime('%Y-%m') == month_str
                        month_df = klines_df[month_mask]
                        with self._kline_cache_lock:
                            if cache_key in self.kline_cache:
                                existing = self.kline_cache[cache_key]
                                month_df = pd.concat([existing, month_df])
                                month_df = month_df[~month_df.index.duplicated(keep='last')]
                                month_df = month_df.sort_index()
                            self.kline_cache[cache_key] = month_df
                        logger.debug(f"[预加载] 缓存月份 {month_str}: {len(month_df):,}行")
            else:
                results = {symbol: 0 for symbol in batch}

            elapsed = time.time() - batch_start
            total_records = sum(results.values())
            logger.debug(f"[预加载批次] 完成 {batch}，{total_records}条记录，耗时{elapsed:.2f}秒")

            return results

        except UserFacingError:
            raise                # 【v20 B174】行情文件读不出来（error 策略）：不能吞成「每只 0 行」继续回测
        except Exception as e:
            elapsed = time.time() - batch_start
            logger.error(f"[预加载批次] 失败 {batch}，耗时{elapsed:.2f}秒: {e}")
            import traceback
            traceback.print_exc()
            return {symbol: 0 for symbol in batch}
    
    def ensure_monthly_data_loaded(self, market: str, current_date: datetime,
                                 universe: List[str] = None, frequency: str = '1m',
                                 extra_months: Optional[int] = None):
        """确保当前月份的数据已预加载 - 优化版（支持配置额外预加载历史月数）

        优化策略：按年份组织加载，避免重复读取同一Parquet文件

        Args:
            market: 市场名称
            current_date: 当前日期
            universe: 股票池
            frequency: 数据频率
            extra_months: 当前月之外再加载前几个月；None = 按配置（resolve_preload_options），默认 1。
                显式传入优先于配置。内存不足时会自动再减（见下方内存保护）。
        """
        # 当前月份
        current_year = current_date.year
        current_month = current_date.month

        # 额外预加载月数：显式入参 > 配置（见 resolve_preload_options）> 默认 1 个月（减少内存占用）。
        # 【2026-12-20】引擎现在把解析好的月数传进来；没传时自己按同一个规则读配置
        # （原来 `hasattr(self.context, 'data_config')` 对 dict 型 context 恒为 False，配置读不到）。
        if extra_months is None:
            extra_months = resolve_preload_options(self.context)[1]

        # 【内存保护】检查当前内存使用情况，如果内存不足则减少预加载月数
        import psutil
        mem = psutil.virtual_memory()
        available_gb = mem.available / (1024**3)
        if available_gb < 20:  # 如果可用内存小于20GB
            logger.warning(f"[内存警告] 可用内存仅 {available_gb:.1f}GB，减少预加载月数")
            extra_months = max(0, extra_months - 1)
        if available_gb < 10:  # 如果可用内存小于10GB
            logger.warning(f"[内存警告] 可用内存仅 {available_gb:.1f}GB，只加载当前月")
            extra_months = 0

        # 构建要预加载的月份列表（当前月 + 前N个月）
        months_to_load = [
            (current_year, current_month),
        ]

        for i in range(1, extra_months + 1):
            prev_month = current_month - i
            prev_year = current_year
            if prev_month <= 0:
                prev_month += 12
                prev_year -= 1
            months_to_load.append((prev_year, prev_month))

        logger.debug(f"[预加载] 当前: {current_year}-{current_month:02d}, "
                    f"额外预加载前{extra_months}个月: {[(f'{y}-{m:02d}') for y, m in months_to_load]}")

        # 如果没有提供universe，尝试从context中获取
        if universe is None and self.context:
            universe = []
            context_universe = self.context.get('universe', None)
            if context_universe:
                if isinstance(context_universe, dict):
                    if market in context_universe:
                        universe = context_universe[market]
                else:
                    universe = context_universe

        # 【优化】按年份组织月份，避免重复加载同一Parquet
        from collections import defaultdict
        years_months = defaultdict(list)
        for year, month in months_to_load:
            month_key = f"{year}-{month:02d}"
            # 检查该月是否已加载
            with self.preload_lock:
                if market in self.preloaded_months and month_key in self.preloaded_months[market]:
                    logger.debug(f"{market} {month_key} 数据已预加载，跳过")
                    continue
            years_months[year].append((year, month))

        if not years_months:
            logger.debug("[预加载] 所有月份都已加载，跳过")
            return

        logger.debug(f"[预加载] 按年份组织: {dict(years_months)}")
        print(f"[预加载] 按年份批量加载（避免重复加载Parquet）...", flush=True)

        # 串行加载各年份（避免内存爆炸）
        for year in sorted(years_months.keys()):
            months_in_year = years_months[year]
            logger.debug(f"[预加载] 加载 {year} 年，包含 {len(months_in_year)} 个月份")
            try:
                self._load_year_months(market, year, months_in_year, universe, frequency)

                # 【新增】同时预加载日线数据，用于技术指标计算
                # 对于预加载的年份，都加载日线数据（确保有足够的历史数据）
                daily_preloaded_key = f"{market}_1d_{year}"
                with self.preload_lock:
                    if daily_preloaded_key not in self.preloaded_months.get(market, {}):
                        logger.debug(f"[预加载] 同时预加载 {year} 年的日线数据（用于技术指标）")
                        try:
                            self._load_year_daily_data(market, year, universe)
                            if market not in self.preloaded_months:
                                self.preloaded_months[market] = {}
                            self.preloaded_months[market][daily_preloaded_key] = datetime.now()
                        except Exception as e:
                            logger.warning(f"预加载 {year} 年日线数据失败: {e}")

            except UserFacingError:
                raise   # 【v20 B174】行情文件读不出来：不能再往下算
            except Exception as e:
                logger.error(f"加载 {year} 年数据失败: {e}")
                import traceback
                traceback.print_exc()

        # 【内存优化】清理不再需要的旧月份数据
        self._cleanup_old_months(market, months_to_load, frequency)

        # 打印加载完成后的内存状态
        self._log_memory_status()

    def _cleanup_old_months(self, market: str, keep_months: list, frequency: str = '1m'):
        """清理不再需要的旧月份数据，释放内存

        注意：不清除preloaded_months记录，只清kline_cache，
        避免重复触发Parquet加载。
        """
        import gc

        # 构建需要保留的月份key集合
        keep_keys = set()
        for year, month in keep_months:
            month_key = f"{market}_{frequency}_{year}-{month:02d}"
            keep_keys.add(month_key)
            # 同时保留日线数据
            daily_key = f"{market}_1d_{year}-{month:02d}"
            keep_keys.add(daily_key)
            # 同月的复权口径缓存（{market}_{freq}@{front|back}_{年-月}）一并保留，
            # 否则下面按前缀清理会把保留月份的复权缓存也删掉（每次都重载）
            for _adj in ('front', 'back'):
                keep_keys.add(self._kline_cache_key(market, frequency, _adj, f"{year}-{month:02d}"))
                keep_keys.add(self._kline_cache_key(market, '1d', _adj, f"{year}-{month:02d}"))
            # 保留preloaded_months标记（防止重复加载）
            preloaded_1m_key = f"{year}-{month:02d}"
            preloaded_1d_key = f"{market}_1d_{year}"
            keep_keys.add(preloaded_1m_key)
            keep_keys.add(preloaded_1d_key)

        # 找出需要删除的缓存key
        keys_to_delete = []
        for cache_key in list(self.kline_cache.keys()):
            # 检查是否属于当前市场且不在保留列表中（含复权口径键 …@front_/…@back_）
            if cache_key.startswith((f"{market}_{frequency}_", f"{market}_{frequency}@",
                                     f"{market}_1d_", f"{market}_1d@")):
                if cache_key not in keep_keys:
                    keys_to_delete.append(cache_key)

        # 删除旧数据
        freed_count = 0
        freed_memory_mb = 0
        for key in keys_to_delete:
            try:
                df = self.kline_cache.pop(key, None)
                if df is not None:
                    freed_count += 1
                    # 估算释放的内存 (MB)
                    freed_memory_mb += df.memory_usage(deep=True).sum() / (1024 * 1024)
                    del df
            except Exception as e:
                logger.debug(f"清理缓存 {key} 失败: {e}")

        # 强制垃圾回收
        if freed_count > 0:
            gc.collect()
            logger.debug(f"[内存清理] 释放 {freed_count} 个月份缓存，估算内存 {freed_memory_mb:.2f}MB")
            print(f"[内存清理] ✓ 释放 {freed_count} 个月份缓存，估算内存 {freed_memory_mb:.2f}MB", flush=True)

        # 【性能优化】清理过期的日级K线缓存（非当天的）
        with self._daily_cache_lock:
            if self._daily_cache_date:
                keep_date_str = str(self._daily_cache_date)
                expired_keys = [k for k in self._daily_klines_cache
                                if k[2] != keep_date_str]
                for k in expired_keys:
                    del self._daily_klines_cache[k]
                if expired_keys:
                    logger.debug(f"[内存清理] 释放 {len(expired_keys)} 个过期日级缓存条目")

        # 打印当前内存状态
        self._log_memory_status()

    def _log_memory_status(self):
        """打印当前内存使用状态"""
        try:
            import psutil
            mem = psutil.virtual_memory()
            # 计算缓存占用
            cache_mb = 0
            for key, df in self.kline_cache.items():
                cache_mb += df.memory_usage(deep=True).sum() / (1024 * 1024)
            logger.debug(f"[内存状态] 已用: {mem.used/1024**3:.1f}GB / {mem.total/1024**3:.0f}GB "
                       f"({mem.percent}%), 缓存: {cache_mb:.0f}MB, 可用: {mem.available/1024**3:.1f}GB")
        except Exception as e:
            logger.debug(f"获取内存状态失败: {e}")

    def _optimize_dtypes(self, df: pd.DataFrame) -> pd.DataFrame:
        """优化DataFrame的数据类型以减少内存占用

        Args:
            df: 原始DataFrame

        Returns:
            优化后的DataFrame
        """
        try:
            original_memory = df.memory_usage(deep=True).sum()

            # 价格列保持 float64（2026-10-30 定性修复）：float32 价格经撮合/账务
            # 运算污染现金账户（np.float32 标量与 Python float 运算结果保持
            # float32——百万级现金 ulp≈0.06 元，equity 守恒伪差 17 日实证
            # [invariant I1 float32 精度带]；值落 0.0625 网格铁证）。
            # 代价：价格 4 列 float64（总宽 +~25%）——正确性优先于内存。
            # （原实现 float64→float32 为内存优化，us 1m 13.5GB 背景下的取舍；
            # 量额列仍压缩，volume 仅整数 dtype 收敛 int32——crypto 等小数量
            # 列保持 float，防截断。）
            if 'volume' in df.columns and pd.api.types.is_integer_dtype(df['volume']):
                df['volume'] = df['volume'].astype('int32')

            # 优化成交额 (float64 -> float32)
            if 'amount' in df.columns:
                df['amount'] = df['amount'].astype('float32')

            new_memory = df.memory_usage(deep=True).sum()
            saved_pct = (original_memory - new_memory) / original_memory * 100
            logger.debug(f"[内存优化] 数据类型优化节省 {saved_pct:.1f}% 内存 ({original_memory/1024**2:.1f}MB -> {new_memory/1024**2:.1f}MB)")

        except Exception as e:
            logger.warning(f"[内存优化] 数据类型优化失败: {e}")

        return df

    def _load_year_daily_data(self, market: str, year: int, universe: List[str]):
        """加载指定年份的日线数据（用于技术指标计算）

        Args:
            market: 市场名称
            year: 年份
            universe: 股票池
        """
        import time
        start_time = time.time()

        # 如果未提供universe，尝试获取全市场股票列表
        if not universe:
            logger.debug(f"[预加载] 未提供股票池，尝试加载 {market} 全市场日线数据")
            try:
                stock_list_df = self.data_interface.get_stock_list(market, use_cache=True)
                if stock_list_df is not None and not stock_list_df.empty:
                    if 'code' in stock_list_df.columns:
                        universe = stock_list_df['code'].tolist()
                    else:
                        universe = stock_list_df.index.tolist()
                    logger.debug(f"[预加载] 成功获取 {market} 全市场股票列表: {len(universe)} 只")
                else:
                    logger.warning(f"[预加载] 无法获取 {market} 股票列表，将加载所有可用数据")
                    universe = None
            except Exception as e:
                logger.error(f"[预加载] 获取 {market} 股票列表失败: {e}")
                universe = None

        logger.debug(f"[预加载] 开始加载 {year} 年日线数据，共{len(universe) if universe else '全市场'}只股票")
        print(f"[预加载] 加载 {year} 年日线数据（技术指标用）...", flush=True)

        # Parquet文件路径
        parquet_file = os.path.join(
            self.data_interface.market_data_dir, 'kline', 'codebased',
            market, '1d', f'{year}.parquet'
        )

        if not os.path.exists(parquet_file):
            logger.warning(f"[预加载] 日线Parquet不存在: {parquet_file}，跳过")
            return

        import pyarrow.parquet as pq

        try:
            # 读取Parquet文件（单线程）
            table = pq.read_table(
                parquet_file,
                columns=['time', 'code'] + ['open', 'high', 'low', 'close', 'volume', 'amount'],
                use_threads=False
            )
            df = drop_bad_price_rows(table.to_pandas())             # 【M3-15】预加载也不把坏行（价 ≤ 0 / 空）装进内存

            logger.debug(f"[预加载] {year}年日线原始数据: {len(df):,}行")

            # 移除时区信息
            if hasattr(df['time'].dt, 'tz') and df['time'].dt.tz is not None:
                df['time'] = df['time'].dt.tz_localize(None)

            # 如果指定了universe，检查parquet包含的股票数量
            if universe:
                parquet_codes = set(df['code'].unique())

                if market == 'cn_future':
                    # 期货：按base code比较
                    base_universe = set(c.split('.')[0] if '.' in c else c for c in universe)
                    base_parquet = set(c.split('.')[0] if '.' in c else c for c in parquet_codes)
                    missing_ratio = len(base_universe - base_parquet) / max(len(base_universe), 1)

                    if missing_ratio > 0.5:
                        logger.warning(f"[预加载] {year}年日线Parquet数据不完整（{len(base_parquet & base_universe)}/{len(base_universe)}），回退到CSV加载")
                        self._load_year_daily_from_csv(market, year, universe, start_time)
                        return

                    # 按base code过滤并统一code格式
                    df['_base'] = df['code'].str.split('.').str[0]
                    df = df[df['_base'].isin(base_universe)]
                    code_map = {}
                    for c in universe:
                        base = c.split('.')[0] if '.' in c else c
                        code_map[base] = c
                    df['code'] = df['code'].apply(
                        lambda x: code_map.get(x.split('.')[0] if '.' in x else x, x)
                    )
                    df = df.drop(columns=['_base'])
                else:
                    universe_set = set(universe)
                    missing_codes = universe_set - parquet_codes
                    if len(missing_codes) > len(universe) * 0.5:
                        logger.warning(f"[预加载] {year}年日线Parquet数据不完整（{len(parquet_codes)}/{len(universe)}），回退到CSV加载")
                        self._load_year_daily_from_csv(market, year, universe, start_time)
                        return
                    df = df[df['code'].isin(universe)]
                logger.debug(f"[预加载] 日线代码过滤后: {len(df):,}行")
            else:
                logger.debug(f"[预加载] 未指定universe，加载全市场日线数据: {len(df):,}行")

            # 设置索引
            df = df.set_index(['time', 'code'])
            df = df.sort_index()

            # 按月分组缓存（全部缓存，不限制月份）
            df['month'] = df.index.get_level_values('time').strftime('%Y-%m')

            total_cached = 0
            for month_key, month_df in df.groupby('month'):
                month_df = month_df.drop(columns=['month'])
                cache_key = f"{market}_1d_{month_key}"
                # 【线程安全】使用锁保护缓存写入
                with self._kline_cache_lock:
                    self.kline_cache[cache_key] = month_df
                total_cached += len(month_df)

            # 主动释放内存
            del df, table
            import gc
            gc.collect()

            elapsed = time.time() - start_time
            logger.debug(f"[预加载] {year}年日线完成，{total_cached}条记录，耗时{elapsed:.2f}秒")
            print(f"[预加载] ✓ {year}年日线完成！{total_cached}条记录", flush=True)

        except Exception as e:
            logger.error(f"加载 {year} 年日线数据失败: {e}")
            import traceback
            traceback.print_exc()

    def _load_year_daily_from_csv(self, market: str, year: int, universe: List[str], start_time: float):
        """从CSV加载指定年份的日线数据（回退方式）

        Args:
            market: 市场名称
            year: 年份
            universe: 股票池
            start_time: 开始时间戳
        """
        import time

        # 如果未提供universe，尝试获取全市场股票列表
        if not universe:
            logger.debug(f"[预加载] CSV日线方式未提供股票池，尝试获取 {market} 全市场数据")
            try:
                stock_list_df = self.data_interface.get_stock_list(market, use_cache=True)
                if stock_list_df is not None and not stock_list_df.empty:
                    if 'code' in stock_list_df.columns:
                        universe = stock_list_df['code'].tolist()
                    else:
                        universe = stock_list_df.index.tolist()
                    logger.debug(f"[预加载] CSV日线方式成功获取 {market} 全市场股票列表: {len(universe)} 只")
                else:
                    logger.warning(f"[预加载] CSV日线方式无法获取 {market} 股票列表")
                    return
            except Exception as e:
                logger.error(f"[预加载] CSV日线方式获取 {market} 股票列表失败: {e}")
                return

        logger.debug(f"[预加载] 从CSV加载 {year} 年日线数据，共{len(universe)}只股票")

        # CSV目录路径（按年组织）
        year_dir = os.path.join(
            self.data_interface.market_data_dir, 'kline', 'codebased',
            market, '1d', f'{year}'
        )

        if not os.path.exists(year_dir):
            logger.warning(f"[预加载] 日线CSV目录不存在: {year_dir}")
            return

        # CSV列名（无表头文件）
        csv_columns = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']

        all_data = []
        loaded_count = 0

        # 遍历股票的CSV文件
        for code in universe:
            csv_file = os.path.join(year_dir, f'{code}.csv')
            if not os.path.exists(csv_file):
                continue

            try:
                # 读取CSV（无表头）
                stock_df = drop_bad_price_rows(pd.read_csv(csv_file, header=None, names=csv_columns))   # 【M3-15】

                # 转换时间列
                stock_df['time'] = pd.to_datetime(stock_df['time'])
                # 移除时区
                if hasattr(stock_df['time'].dt, 'tz') and stock_df['time'].dt.tz is not None:
                    stock_df['time'] = stock_df['time'].dt.tz_localize(None)

                all_data.append(stock_df)
                loaded_count += 1

                # 每100只股票输出一次进度
                if loaded_count % 100 == 0:
                    logger.debug(f"[预加载] 已加载 {loaded_count}/{len(universe)} 只股票的日线数据")

            except Exception as e:
                logger.debug(f"读取 {csv_file} 失败: {e}")
                continue

        if not all_data:
            logger.warning(f"[预加载] {year}年日线CSV数据为空")
            return

        # 合并所有数据
        df = pd.concat(all_data, ignore_index=True)
        logger.debug(f"[预加载] {year}年日线CSV合并后: {len(df):,}行，来自{loaded_count}只股票")

        # 移除时区信息
        if hasattr(df['time'].dt, 'tz') and df['time'].dt.tz is not None:
            df['time'] = df['time'].dt.tz_localize(None)

        # 设置索引
        df = df.set_index(['time', 'code'])
        df = df.sort_index()

        # 按月分组缓存
        df['month'] = df.index.get_level_values('time').strftime('%Y-%m')

        total_cached = 0
        for month_key, month_df in df.groupby('month'):
            month_df = month_df.drop(columns=['month'])
            cache_key = f"{market}_1d_{month_key}"
            # 【线程安全】使用锁保护缓存写入
            with self._kline_cache_lock:
                self.kline_cache[cache_key] = month_df
            total_cached += len(month_df)

        # 释放内存
        del df, all_data
        import gc
        gc.collect()

        elapsed = time.time() - start_time
        logger.debug(f"[预加载] {year}年日线CSV完成，{total_cached}条记录，耗时{elapsed:.2f}秒")
        print(f"[预加载] ✓ {year}年日线CSV完成！{total_cached}条记录", flush=True)

    @staticmethod
    def _read_year_parquet(parquet_file: str, columns: List[str], start_date=None, end_date=None,
                           codes: List[str] = None, inclusive_end: bool = False):
        """预加载读整年 parquet：把「时间范围 + 代码集合」下推给读取器，只物化窗口内的行。

        codebased parquet 的 row group 横跨全年，code 的 min/max 统计覆盖几乎整个代码空间（cn_stock 1m 2024：
        4.5 GB / 332 组 / 3.1 亿行），按统计裁不掉行组——Arrow 的过滤下推在扫描时只保留命中行。

        - 【F11 2026-12-19】先做了代码下推：单标的 3 日窗口由整读（RSS 30 GB+ 仍在涨）降到 0.2s / 0.36 GB。
        - 【2026-12-20】加上时间范围：只带代码条件时，几百只票的股票池仍要物化「这些票的整年数据」
          （500 只 ≈ 2,800 万行，4 日 1m 探针里单个年文件实测 17~117 秒）再在 pandas 里按月过滤。

        过滤条件造不出来（时区认不出、边界落在夏令时缺口等）、或带过滤的读取被文件拒掉 → 退回整读，
        宁慢勿漏；pandas 侧的时间 / 代码过滤由调用方照常做兜底。期货的代码条件不下推（按 base code 匹配，
        精确串会误裁），由调用方传 codes=None。

        Args:
            start_date / end_date: 时间窗口（市场本地墙上时间的 naive 值）
            codes: 需要的代码；None / 空 = 不按代码过滤
            inclusive_end: 上界是否包含

        Returns:
            (table, pushed)：pushed=True 表示本次读取带了过滤条件（False = 整读）
        """
        import pyarrow.parquet as pq
        filters = None
        try:
            filters = build_kline_filter(parquet_file, start_date, end_date, codes, inclusive_end=inclusive_end)
        except KlinePushdownError as fe:
            logger.warning(f"[预加载] 过滤条件构造失败，整文件读取: {parquet_file}, {fe}")
        try:
            return pq.read_table(parquet_file, columns=columns, use_threads=True, filters=filters), filters is not None
        except Exception as read_err:
            if filters is None:
                raise
            # 过滤下推不被该文件支持（旧文件 / 类型问题）→ 退回整读，宁慢勿漏
            logger.warning(f"[预加载] 过滤下推失败，退回整文件读取: {parquet_file}, {read_err}")
            return pq.read_table(parquet_file, columns=columns, use_threads=True), False

    def _load_year_months(self, market: str, year: int, months_to_load: List[tuple],
                          universe: List[str], frequency: str):
        """加载指定年份的多个月份数据（只读取一次Parquet）- 优化版

        优化点：
        1. 启用多线程读取Parquet
        2. 使用PyArrow过滤条件下推，减少内存占用
        3. 延迟数据类型优化

        Args:
            market: 市场名称
            year: 年份
            months_to_load: 该年需要加载的月份列表 [(year, month), ...]
            universe: 股票池
            frequency: 数据频率
        """
        import time
        start_time = time.time()

        # 如果未提供universe，先从context获取策略universe，再回退到全市场
        if not universe:
            # 优先从context获取策略设置的universe（通常只有少量标的）
            if self.context:
                context_universe = self.context.get('universe', None)
                if context_universe:
                    if isinstance(context_universe, dict):
                        if market in context_universe:
                            universe = context_universe[market]
                    else:
                        universe = context_universe
                    if universe:
                        logger.debug(f"[预加载] 使用策略universe: {len(universe)} 只标的")

        if not universe:
            logger.debug(f"[预加载] 未提供股票池，尝试加载 {market} 全市场数据")
            try:
                stock_list_df = self.data_interface.get_stock_list(market, use_cache=True)
                if stock_list_df is not None and not stock_list_df.empty:
                    if 'code' in stock_list_df.columns:
                        universe = stock_list_df['code'].tolist()
                    else:
                        universe = stock_list_df.index.tolist()
                    logger.debug(f"[预加载] 成功获取 {market} 全市场股票列表: {len(universe)} 只")
                    # 对于1m数据，如果标的数量过多则跳过预加载
                    if frequency == '1m' and len(universe) > 100:
                        logger.debug(f"[预加载] {market} 1m数据标的数 {len(universe)} 超过100，"
                                   f"跳过预加载（改用按需加载）")
                        return
                else:
                    logger.warning(f"[预加载] 无法获取 {market} 股票列表，将加载所有可用数据")
                    universe = None
            except Exception as e:
                logger.error(f"[预加载] 获取 {market} 股票列表失败: {e}")
                universe = None

        month_strs = [f"{m:02d}" for _, m in months_to_load]
        logger.debug(f"[预加载] 开始加载 {year} 年份: {month_strs}，共{len(universe) if universe else '全市场'}只股票")
        print(f"[预加载] 开始加载 {year} ({','.join(month_strs)})，共{len(universe) if universe else '全市场'}只股票", flush=True)

        # Parquet文件路径
        parquet_file = os.path.join(
            self.data_interface.market_data_dir, 'kline', 'codebased',
            market, frequency, f'{year}.parquet'
        )

        if not os.path.exists(parquet_file):
            logger.warning(f"[预加载] Parquet文件不存在: {parquet_file}，使用CSV方式")
            for year, month in months_to_load:
                self._load_single_month_from_csv(market, year, month, universe, frequency)
            return

        # 【优化1】使用Parquet元数据缓存
        metadata = self._get_parquet_metadata(parquet_file)
        if metadata:
            logger.debug(f"[预加载] Parquet文件: {metadata.num_rows:,}行, {metadata.num_columns}列, "
                       f"{metadata.num_row_groups}个row groups")

        # 【优化2】使用多线程和过滤条件下推加载
        import pyarrow.parquet as pq
        import pyarrow as pa
        import pyarrow.compute as pc

        required_columns = ['time', 'code'] + ['open', 'high', 'low', 'close', 'volume', 'amount']

        # 计算时间范围过滤条件
        month_nums = [m for _, m in months_to_load]
        if month_nums:
            min_month = min(month_nums)
            max_month = max(month_nums)
            start_date = datetime(year, min_month, 1)
            if max_month == 12:
                end_date = datetime(year + 1, 1, 1)
            else:
                end_date = datetime(year, max_month + 1, 1)
        else:
            start_date = datetime(year, 1, 1)
            end_date = datetime(year + 1, 1, 1)

        try:
            logger.debug(f"[预加载] 使用多线程读取Parquet（时间范围 + 代码集合下推，见 _read_year_parquet）")
            # 月份范围 [start_date, end_date)；期货的代码不下推（下方按 base code 匹配）。
            table, pushed = self._read_year_parquet(
                parquet_file, required_columns,
                start_date, end_date,
                None if market == 'cn_future' else universe,
                inclusive_end=False,
            )
            if pushed:
                print(f"[预加载] 过滤下推: {start_date:%Y-%m-%d}~{end_date:%Y-%m-%d} "
                      f"universe {len(universe) if universe else '全市场'} → {table.num_rows:,}行", flush=True)
            df = drop_bad_price_rows(table.to_pandas())                 # 【M3-15】预加载也不把坏行（价 ≤ 0 / 空）装进内存
            logger.debug(f"[预加载] {year}年Parquet原始数据: {len(df):,}行")

            # 在DataFrame层面进行时间和代码过滤（更可靠）
            # 移除时区信息
            if hasattr(df['time'].dt, 'tz') and df['time'].dt.tz is not None:
                df['time'] = df['time'].dt.tz_localize(None)

            # 时间范围过滤
            before_filter = len(df)
            df = df[(df['time'] >= start_date) & (df['time'] < end_date)]
            if len(df) < before_filter:
                logger.debug(f"[预加载] 时间过滤: {before_filter:,} -> {len(df):,}行")

            # 代码过滤
            if universe:
                before_filter = len(df)
                if market == 'cn_future':
                    # 期货：按base code匹配
                    base_codes = set(c.split('.')[0] if '.' in c else c for c in universe)
                    df['_base'] = df['code'].str.split('.').str[0]
                    df = df[df['_base'].isin(base_codes)]
                    # 统一code格式
                    code_map = {}
                    for c in universe:
                        base = c.split('.')[0] if '.' in c else c
                        code_map[base] = c
                    df['code'] = df['code'].apply(
                        lambda x: code_map.get(x.split('.')[0] if '.' in x else x, x)
                    )
                    df = df.drop(columns=['_base'])
                else:
                    df = df[df['code'].isin(universe)]
                if len(df) < before_filter:
                    logger.debug(f"[预加载] 代码过滤: {before_filter:,} -> {len(df):,}行")

        except Exception as e:
            # 读取失败
            logger.error(f"[预加载] Parquet读取失败: {e}")
            raise

        # 【优化4】延迟数据类型优化 - 只在数据量大时优化
        # 数据量小于配置阈值时不优化，节省时间
        if len(df) > self._min_rows_for_dtype_opt:
            df = self._optimize_dtypes(df)
        else:
            logger.debug(f"[预加载] 数据量较小({len(df):,}行)，跳过类型优化")

        # 移除时区信息
        if hasattr(df['time'].dt, 'tz') and df['time'].dt.tz is not None:
            df['time'] = df['time'].dt.tz_localize(None)

        # 如果使用了过滤，这里可能不需要再次过滤
        if not universe and universe is not None:
            df = df[df['code'].isin(universe)]
            logger.debug(f"[预加载] 代码过滤后: {len(df):,}行")

        # 设置索引方便后续操作
        df = df.set_index(['time', 'code'])
        df = df.sort_index()

        # 提取需要的月份并分别缓存
        total_cached = 0
        for target_year, target_month in months_to_load:
            month_key = f"{target_year}-{target_month:02d}"

            # 计算该月的开始和结束时间
            if target_month == 12:
                month_end = datetime(target_year + 1, 1, 1) - timedelta(days=1)
                month_end = month_end.replace(hour=23, minute=59, second=59)
            else:
                month_end = datetime(target_year, target_month + 1, 1) - timedelta(days=1)
                month_end = month_end.replace(hour=23, minute=59, second=59)

            month_start = datetime(target_year, target_month, 1, 0, 0, 0)

            # 过滤该月的数据
            month_df = df.loc[month_start:month_end]

            if not month_df.empty:
                cache_key = f"{market}_{frequency}_{month_key}"
                # 【线程安全】使用锁保护缓存写入
                with self._kline_cache_lock:
                    self.kline_cache[cache_key] = month_df
                total_cached += len(month_df)

                # 标记已加载
                with self.preload_lock:
                    if market not in self.preloaded_months:
                        self.preloaded_months[market] = {}
                    self.preloaded_months[market][month_key] = datetime.now()

                logger.debug(f"[预加载] 缓存 {month_key}: {len(month_df):,}行")
            else:
                # 数据为空也要标记为已加载，避免反复扫描Parquet
                with self.preload_lock:
                    if market not in self.preloaded_months:
                        self.preloaded_months[market] = {}
                    self.preloaded_months[market][month_key] = datetime.now()
                logger.debug(f"[预加载] {month_key} 数据为空，已标记为已加载")

        # 主动释放内存
        del df, table
        import gc
        gc.collect()

        # 计算耗时
        elapsed = time.time() - start_time

        # 【优化】打印内存使用状态
        try:
            import psutil
            mem = psutil.virtual_memory()
            logger.debug(f"[预加载] {year}年完成，共{total_cached}条记录，"
                       f"耗时{elapsed:.2f}秒，内存使用: {mem.percent}%")
        except:
            logger.debug(f"[预加载] {year}年完成，共{total_cached}条记录，耗时{elapsed:.2f}秒")
        print(f"[预加载] ✓ {year}年完成！{total_cached}条记录，耗时{elapsed:.2f}秒", flush=True)

    def _load_single_month_from_csv(self, market: str, year: int, month: int,
                                   universe: List[str], frequency: str):
        """从CSV加载单个月份数据（回退方式）

        Args:
            market: 市场名称
            year: 年份
            month: 月份
            universe: 股票池
            frequency: 数据频率
        """
        month_key = f"{year}-{month:02d}"
        import time
        start_time = time.time()

        logger.debug(f"[预加载] CSV加载 {market} {month_key}")
        print(f"[预加载] CSV加载 {market} {month_key}...", flush=True)

        # 计算月份的开始和结束日期
        # 对于1m频率，start_date前移1天以捕获前一天文件中的早盘数据
        # （加密货币等24h市场：每日文件覆盖08:00~次日07:59，需要加载前一天文件获取00:00-07:59数据）
        if frequency == '1m':
            start_date = datetime(year, month, 1, 0, 0, 0) - timedelta(days=1)
        else:
            start_date = datetime(year, month, 1, 0, 0, 0)
        if month == 12:
            end_date = datetime(year + 1, 1, 1) - timedelta(days=1)
            end_date = end_date.replace(hour=23, minute=59, second=59)
        else:
            end_date = datetime(year, month + 1, 1) - timedelta(days=1)
            end_date = end_date.replace(hour=23, minute=59, second=59)

        # 如果未提供universe，尝试获取全市场股票列表
        if not universe:
            logger.debug(f"[预加载] CSV方式未提供股票池，尝试获取 {market} 全市场数据")
            try:
                stock_list_df = self.data_interface.get_stock_list(market, use_cache=True)
                if stock_list_df is not None and not stock_list_df.empty:
                    if 'code' in stock_list_df.columns:
                        universe = stock_list_df['code'].tolist()
                    else:
                        universe = stock_list_df.index.tolist()
                    logger.debug(f"[预加载] CSV方式成功获取 {market} 全市场股票列表: {len(universe)} 只")
                else:
                    logger.warning(f"[预加载] CSV方式无法获取 {market} 股票列表")
                    return
            except Exception as e:
                logger.error(f"[预加载] CSV方式获取 {market} 股票列表失败: {e}")
                return

        # 使用分批加载CSV
        batch_size = min(500, len(universe)) if universe else 500
        batches = [universe[i:i + batch_size] for i in range(0, len(universe), batch_size)] if universe else []

        total_records = 0
        for idx, batch in enumerate(batches):
            result = self._preload_batch(market, batch, frequency, start_date, end_date)
            total_records += sum(result.values())

        # 标记已加载
        with self.preload_lock:
            if market not in self.preloaded_months:
                self.preloaded_months[market] = {}
            self.preloaded_months[market][month_key] = datetime.now()

        elapsed = time.time() - start_time
        logger.debug(f"[预加载] {month_key} CSV加载完成，{total_records}条记录，耗时{elapsed:.2f}秒")
        print(f"[预加载] ✓ {month_key} 完成！{total_records}条记录", flush=True)
    
    def preload_data(self, market: str, start_date: str, end_date: str, 
                    universe: List[str] = None, frequency: str = '1d'):
        """预加载数据（兼容旧接口，内部调用按月预加载）
        
        Args:
            market: 市场名称
            start_date: 开始日期 (YYYY-MM-DD)
            end_date: 结束日期 (YYYY-MM-DD)
            universe: 股票池，如果为空则加载全部
            frequency: 数据频率
        """
        logger.debug(f"开始预加载数据: market={market}, freq={frequency}, "
                   f"date_range={start_date}~{end_date}, universe_size={len(universe) if universe else 'all'}")
        
        try:
            # 预加载交易日历（使用统一接口）
            start_date_obj = datetime.strptime(start_date, '%Y-%m-%d').date()
            end_date_obj = datetime.strptime(end_date, '%Y-%m-%d').date()
            trading_calendar = self.data_interface.get_trading_calendar(
                market, start_date_obj, end_date_obj, use_cache=True
            )
            logger.debug(f"加载交易日历: {market}, 交易日数量: {len(trading_calendar)}")
            
            # 预加载股票列表（使用统一接口）
            stock_list = self.data_interface.get_stock_list(market, use_cache=True)
            logger.debug(f"加载股票列表: {len(stock_list)} 只")
            
            # 预加载复权因子（使用统一接口）
            adj_factors = self.data_interface.get_adj_factors(
                market, codes=universe, start_date=start_date, end_date=end_date, use_cache=True
            )
            logger.debug(f"加载复权因子: {len(adj_factors)} 条记录")
            
            # 如果是1分钟频率，使用按月预加载策略
            if frequency == '1m':
                # 计算需要预加载的月份范围
                start_dt = datetime.strptime(start_date, '%Y-%m-%d')
                end_dt = datetime.strptime(end_date, '%Y-%m-%d')
                
                current_year = start_dt.year
                current_month = start_dt.month
                
                while (current_year < end_dt.year) or (current_year == end_dt.year and current_month <= end_dt.month):
                    self.preload_monthly_data(market, current_year, current_month, universe, frequency)
                    
                    # 移动到下个月
                    if current_month == 12:
                        current_year += 1
                        current_month = 1
                    else:
                        current_month += 1
            else:
                # 其他频率，使用原有预加载逻辑
                if universe:
                    logger.debug(f"预加载universe中的K线数据: {len(universe)} 只股票")
                    # 预加载universe中股票的K线数据到缓存
                    self.data_interface.get_klines(
                        codes=universe,
                        market=market,
                        freq=frequency,
                        start_date=start_date,
                        end_date=end_date,
                        use_cache=True
                    )
                else:
                    logger.debug("智能预加载模式：universe为空，将按需加载数据")
            
            logger.debug("数据预加载完成")
                
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            logger.error(f"数据预加载失败: {e}")
            raise
    


    def get_quotes(self, codes: Union[str, List[str]], freq: str = None,
                  time: datetime = None, fields: List[str] = None,
                  adj_type: str = 'none') -> pd.DataFrame:
        """获取指定时间点的行情数据
        【性能诊断】包裹计时

        freq 缺省（None）= 当前回测频率【A2 修复 2026-10-29】——原默认 '1d'
        导致 1m 回测中策略不传 freq 拿到日线 T-1 收盘价（v16 实锤：午休
        12:00 查 510300 返回 09-10 的 1d close 4.538 而非分钟价）；显式
        传入不受影响（撮合层/日终更新均显式传 freq，零漂移）。

        Args:
            codes: 股票代码或代码列表
            freq: 数据频率
            time: 查询时间点，如果为None则使用context.current_dt
            fields: 需要的字段列表
            adj_type: 复权类型 ('none': 不复权, 'front': 前复权, 'back': 后复权)

        Returns:
            pd.DataFrame: 行情数据，index为symbol，columns为fields

        Note:
            当指定时间点没有数据时，会自动使用最近的历史交易日数据
            会自动过滤超过回测当前时间的数据，防止未来函数
        """
        # 【性能诊断】计时
        import time as _time
        _t0 = _time.perf_counter()

        if time is None and self.context:
            time = self.context.get('current_dt')

        if time is None:
            raise ValueError("必须指定查询时间或设置context")
        # 【全面测试 D4 2026-12-20】time 传字符串原来 AttributeError；归一成 Timestamp
        from finhack.library.data import coerce_time
        time = coerce_time(time, 'time')

        if fields is None:
            fields = ['open', 'high', 'low', 'close', 'volume']

        # freq 缺省=回测频率（A2）
        if freq is None:
            freq = (self.context.get('settings', {}).get('freq')
                    if self.context else None) or '1d'

        market = self._get_market_from_context()

        # 限制查询时间不超过回测当前时间
        backtest_time = self._get_backtest_time()
        if backtest_time and time > backtest_time:
            logger.debug(f"[时间约束] 限制查询时间 {time} -> {backtest_time}")
            time = backtest_time

        # 【性能优化】对1m频率，优先使用O(1)价格字典查找
        # 【S3 修复 2026-12-11】复权请求跳过快速路径：_daily_price_dict 只存原始价、
        # 不按复权口径分键（月缓存已做 @front/@back 分键，字典没有）——原实现请求
        # 后复权返回未复权价（实测 11.45 vs 真值 71.14），静默无报错。
        if freq == '1m' and not self._adj_skips_fast_path(adj_type, market) and self._daily_price_dict:
            # 【S2 修复 2026-12-11】可见性基准 = 上一分钟（bar M 收盘于 M+1，分钟 M
            # 只能看到 ≤M-1 的 bar）：10:13 查询取 10:12 bar。原实现查当根键
            # （10:13 查询命中 10:13 bar 的 close，与慢路径 get_klines 差一根，实证）。
            base_time = time - pd.Timedelta(minutes=1)
            minute_key = base_time.strftime('%Y-%m-%d %H:%M')
            results = {}
            if isinstance(codes, str):
                codes_list = [codes]
            else:
                codes_list = codes
            for code in codes_list:
                price = self._daily_price_dict.get((code, minute_key))
                if price:
                    results[code] = {f: price[f] for f in fields if f in price}
                else:
                    # 精确分钟未命中，从 base_time 再回退查找最近的历史分钟。
                    # 【A2 修复 2026-10-29】窗口 136 分钟覆盖 A 股午休（90min）
                    # + 缓冲；dict.get O(1) 无性能顾虑。
                    # 【S2 修复 2026-12-11】删除「首根 K 线」fallback：向后搜不到说明
                    # 当日该标的还没有已收盘 bar（盘前/00:00），取首根 = 未来 bar
                    # （盘前 09:20 拿到 09:30 bar 的 close，实证）。未命中即留空，
                    # 交由后面的日级缓存/慢路径处理（同样严格 < 回测时间）。
                    for offset in range(1, 136):
                        prev_key = (base_time - pd.Timedelta(minutes=offset)).strftime('%Y-%m-%d %H:%M')
                        price = self._daily_price_dict.get((code, prev_key))
                        if price:
                            results[code] = {f: price[f] for f in fields if f in price}
                            break
            if results:
                import pandas as _pd
                result_df = _pd.DataFrame.from_dict(results, orient='index')
                result_df.index.name = 'code'
                result_df = self._normalize_return_index(result_df, codes)
                # 【性能诊断】
                _dt = _time.perf_counter() - _t0
                _key = 'get_quotes(price_dict)'
                if _key not in self._perf_api_timings:
                    self._perf_api_timings[_key] = [0.0, 0]
                self._perf_api_timings[_key][0] += _dt
                self._perf_api_timings[_key][1] += 1
                return result_df

        # 【性能优化】对1m频率，字典未命中时使用日级缓存（避免月度缓存未命中时的重复磁盘加载）
        # 【S3 修复 2026-12-11】复权请求同样跳过快速路径（原因同价格字典）。
        if freq == '1m' and not self._adj_skips_fast_path(adj_type, market):
            daily_result = self._get_or_load_daily_klines(
                codes, market, freq, time, fields
            )
            if daily_result is not None and not daily_result.empty:
                # 从日级缓存数据中提取目标时间点的价格
                try:
                    time_level = daily_result.index.get_level_values('time')
                    # 【S2 修复 2026-12-11】严格小于：bar M 收盘于 M+1，分钟 M 只能看到
                    # ≤M-1 的 bar。原实现 <= 命中当根 bar（10:13 查询返回 10:13 bar 的
                    # close 1.666，慢路径 get_klines 只给 10:12 的 1.671，实证）。
                    before_or_at = daily_result[time_level < time]
                    if not before_or_at.empty:
                        matching_data = before_or_at.groupby(level='code').tail(1)
                        result = matching_data.reset_index(level='time', drop=True).reset_index()
                        if 'code' in result.columns:
                            result = result.set_index('code')
                        if fields:
                            available = [f for f in fields if f in result.columns]
                            result = result[available]
                        # 【性能诊断】记录耗时
                        _dt = _time.perf_counter() - _t0
                        _key = 'get_quotes(daily_cache)'
                        if _key not in self._perf_api_timings:
                            self._perf_api_timings[_key] = [0.0, 0]
                        self._perf_api_timings[_key][0] += _dt
                        self._perf_api_timings[_key][1] += 1
                        return self._normalize_return_index(result, codes)
                    # 【S2 修复 2026-12-11】请求时间早于当日首根已收盘 bar（盘前/00:00）：
                    # 不再返回首根 K 线（=未来 bar），落空交慢路径处理。
                except Exception as e:
                    logger.debug(f"[get_quotes] 日级缓存提取失败，回退到原有逻辑: {e}")

        # 【性能诊断】记录fallback调用的freq和codes（仅前5次）
        _fallback_key = f'get_quotes(fallback,freq={freq})'

        # 【性能优化】优先从预加载缓存获取数据，避免绕过缓存直接调用DataInterface
        result = self._get_quotes_from_cache(codes, market, freq, time, fields, adj_type)

        if result is None:
            # 缓存未命中，使用DataInterface获取
            # 【v19 R5 2026-12-16】这条慢路径的返回值 index=code，下面的「双重保险」按 time 索引过滤对它
            # 不生效；DataInterface.get_quotes 原来在「目标日全部代码无行情」时会给出窗口里（含未来 7 天）
            # 最后一根 bar——长停牌 / 尚未上市的标的拿到复牌后的价格（实证：回测停在 12-10，返回 12-14
            # 的收盘价）。现在两处一起收口：DataInterface 只返回不晚于查询时刻的 bar；这里按与
            # _filter_future_data 相同的可见性口径把查询时刻再收一次（1d 收盘前当日 bar 不可见、1m 只见 ≤M-1）。
            query_time = self._visible_query_time(time, freq)
            if query_time != time:
                logger.debug(f"[时间约束] 慢路径查询时刻 {time} -> {query_time}")
            result = self.data_interface.get_quotes(
                codes=codes,
                market=market,
                freq=freq,
                time=query_time,
                fields=fields,
                adj_type=adj_type,
                use_cache=True
            )

            if result.empty:
                logger.debug(f"[get_quotes] 数据接口返回空数据: codes={codes}, market={market}, freq={freq}, time={time}")
            else:
                logger.debug(f"[get_quotes] 数据接口返回数据: shape={result.shape}")
        else:
            logger.debug(f"[get_quotes] 从缓存获取数据: shape={result.shape}")

        # 【engine-gaps #13 修复 2026-10-30】终级回退（两路径通用兑底）：缓存与
        # data_interface 任一返回空时，从预加载月缓存（策略 get_klines 的数据源）
        # 提取——两源对 timebased-only 标的（cn_option 10008793.SHO 不在 codebased
        # parquet）覆盖不一致，曾致 validate 误拒「无行情数据」（策略可见 5 根但
        # _get_last_price 空——下单链路断裂日志实证；且缓存路径返回空 df 非 None
        # 时原实现不走 data_interface 分支，回退必须在两分支之后统一做）。只在
        # 空结果时触发，正常标的不进此路径。
        if result is None or (hasattr(result, 'empty') and result.empty):
            fb = self._quotes_from_preloaded(codes, freq, time, fields)
            if fb is not None:
                result = fb

        # 双重保险：过滤可能超过回测时间的数据
        if hasattr(result, 'index') and hasattr(result.index, 'names') and 'time' in getattr(result.index, 'names', []):
            filtered = self._filter_future_data(result, backtest_time, freq=freq)
            if filtered.empty and not result.empty:
                logger.warning(f"[get_quotes] 过滤后数据为空！原始shape={result.shape}, backtest_time={backtest_time}")
            # 【性能诊断】记录耗时
            _dt = _time.perf_counter() - _t0
            _key = f'get_quotes(fallback,freq={freq})'
            if _key not in self._perf_api_timings:
                self._perf_api_timings[_key] = [0.0, 0]
            self._perf_api_timings[_key][0] += _dt
            self._perf_api_timings[_key][1] += 1
            return filtered
        # 【性能诊断】记录耗时
        _dt = _time.perf_counter() - _t0
        _key = f'get_quotes(fallback,freq={freq})'
        if _key not in self._perf_api_timings:
            self._perf_api_timings[_key] = [0.0, 0]
        self._perf_api_timings[_key][0] += _dt
        self._perf_api_timings[_key][1] += 1
        return self._normalize_return_index(result, codes)

    def _visible_query_time(self, time, freq):
        """【v19 R5】交给 DataInterface.get_quotes 的查询时刻——与 _filter_future_data 同一口径的可见性：

        - 日线（freq 以 d 结尾）：回测时刻早于市场收盘时刻（含 60 秒收盘窗口容差）时当日 bar 不可见，
          查询时刻落到前一自然日的最后一秒；
        - 1m：分钟 M 只能看到 ≤M-1 的 bar（与字典 / 日级缓存快速路径的 base_time 一致），查询时刻减 1 分钟；
        - 其余频率原样返回。
        DataInterface.get_quotes（v19 起）只返回不晚于查询时刻的数据，所以慢路径也不会给出未来 bar。
        """
        try:
            ts = pd.Timestamp(time)
            if str(freq).endswith('d'):
                close_t = self._get_daily_close_time()
                if close_t:
                    bt_t = ts.strftime('%H:%M:%S')
                    if bt_t < close_t:
                        delta = pd.Timestamp(f'2000-01-01 {close_t}') - pd.Timestamp(f'2000-01-01 {bt_t}')
                        if delta > pd.Timedelta(seconds=60):
                            return (ts.normalize() - pd.Timedelta(seconds=1)).to_pydatetime()
            elif freq == '1m':
                return (ts - pd.Timedelta(minutes=1)).to_pydatetime()
        except Exception as e:  # noqa: BLE001
            logger.debug(f"[时间约束] 计算慢路径查询时刻失败，按原时刻查询: {e}")
        return time

    def _quotes_from_preloaded(self, codes, freq, time, fields):
        """终级回退：从预加载月缓存（key={market}_{freq}_{YYYY-MM}）提取最近价。

        engine-gaps #13：get_quotes 与 get_klines 数据源不一致的兑底对齐——
        预加载缓存是策略 get_klines 的真实数据源（timebased），含 codebased
        parquet 之外的标的。逐月缓存取「回测时刻可见」的最后一根 bar。

        【F1 修复 2026-12-12】可见性与 S2 三路径 / get_klines 同口径：两处取数统一走
        _filter_future_data（1m 严格 <——分钟 M 只见 ≤M-1 的 bar；1d 日线收盘守卫——
        收盘前当日 bar 不可见）。月缓存是未过滤的原始快照，且本函数返回值 index=code、
        绕过了 get_quotes 尾部的「双重保险」过滤 → 原 `tlv <= time` 在此取到当根 bar
        （S2 漏网的第四路径：前三路径 miss 的边缘标的——timebased-only 如 cn_option——
        在当根 bar 是窗口内首根时拿到未收盘的 close，未来函数）。
        """
        market = self._get_market_from_context()
        cl = [codes] if isinstance(codes, str) else list(codes)
        rows = []
        for key, df in list(self.kline_cache.items()):
            if not key.startswith(f"{market}_{freq}_"):
                continue
            try:
                # _filter_future_data 按第 0 层取时间；偶见 (code, time) 次序先重排
                if 'time' in (df.index.names or []) and df.index.names[0] != 'time':
                    df = df.reorder_levels(['time'] + [n for n in df.index.names if n != 'time'])
                sub = self._filter_future_data(df, time, freq=freq)
                if sub is None or sub.empty:
                    continue
                for code in cl:
                    try:
                        tail = sub.xs(code, level='code').tail(1)
                        rec = tail.reset_index().to_dict('records')[0]
                        rec['code'] = code
                        rows.append(rec)
                    except KeyError:
                        continue
            except Exception:
                continue
        out = None
        if rows:
            out = pd.DataFrame(rows).set_index('code')
            avail = [f for f in (fields or ['open', 'high', 'low', 'close', 'volume'])
                     if f in out.columns]
            out = out[avail] if avail else out
        if out is not None and not out.empty:
            return out
        # 终级：self.get_klines（策略 get_klines 的同款公共 API——数据源 100%
        # 一致即 #13 的本质诉求）。月缓存无该 freq 键时策略 1d 即时查询不走
        # 月缓存（TMPDBG 插桩实证：仅 cn_option_1m 键存在），必须落到此级。
        try:
            from datetime import timedelta as _td
            kl = self.get_klines(codes=cl, freq=freq,
                                 start_time=(time - _td(days=30)).strftime('%Y-%m-%d'),
                                 end_time=time.strftime('%Y-%m-%d'))
            if kl is None or kl.empty:
                return None
            # 【F1 修复 2026-12-12】同上：kl 已过 get_klines 的 backtest_time 过滤，
            # 这里按请求时刻 time 再裁一次（调用方传更早 time 时原 `<=` 会带上
            # 标签恰等于 time 的未收盘 bar）。
            sub = self._filter_future_data(kl, time, freq=freq)
            if sub is None or sub.empty:
                return None
            tail = sub.groupby(level='code').tail(1).reset_index(level='time', drop=True)
            avail = [f for f in (fields or ['open', 'high', 'low', 'close', 'volume'])
                     if f in tail.columns]
            return tail[avail] if avail else tail
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            logger.debug(f"[get_quotes] #13 get_klines 终级失败: {e}")
            return None

    def _get_or_load_daily_klines(self, codes, market, freq, time_point, fields):
        """日级别K线缓存 - 对同一代码同一天的1m查询复用已加载数据

        解决crypto等标的数>100时预加载被跳过、月度缓存为空、
        每次get_quotes都触发Timebased磁盘加载的性能问题。

        缓存粒度: (code, freq, date) — 同一代码同一天仅首次查询触发磁盘加载。

        Args:
            codes: 股票代码列表
            market: 市场名称
            freq: 数据频率
            time_point: 查询时间点
            fields: 需要的字段列表

        Returns:
            pd.DataFrame: 合并后的K线数据(MultiIndex(time,code))，失败返回None
        """
        if freq != '1m':
            return None

        current_date = time_point.date()
        day_start = time_point.replace(hour=0, minute=0, second=0, microsecond=0)
        day_end = time_point.replace(hour=23, minute=59, second=59, microsecond=0)

        if isinstance(codes, str):
            codes = [codes]

        all_data = []
        missing_codes = []

        with self._daily_cache_lock:
            # 日期切换时清空缓存
            if self._daily_cache_date != current_date:
                self._daily_klines_cache.clear()
                self._daily_cache_date = current_date
                self._daily_price_dict.clear()
                self._daily_price_dict_date = current_date
                self._daily_price_first_minute.clear()

            # 检查哪些代码已缓存
            for code in codes:
                cache_key = (code, freq, str(current_date))
                if cache_key in self._daily_klines_cache:
                    cached = self._daily_klines_cache[cache_key]
                    if not cached.empty:
                        all_data.append(cached)
                else:
                    missing_codes.append(code)

        # 加载缺失的代码（锁外执行，避免阻塞其他查询）
        if missing_codes:
            try:
                # 强制全字段加载：日级缓存和 _daily_price_dict(撮合的O(1)价格源)由此构建，
                # 若按调用方的窄 fields（如取价的 ['close']）加载，价格字典无 volume
                # → 撮合 quote.get('volume',0)=0 → "市场成交量为0"永不成交（cn_stock 1m 全灭的根因）
                loaded = self.data_interface.get_klines(
                    codes=missing_codes, market=market, freq=freq,
                    start_date=day_start.strftime('%Y-%m-%d %H:%M:%S'),
                    end_date=day_end.strftime('%Y-%m-%d %H:%M:%S'),
                    fields=['open', 'high', 'low', 'close', 'volume'], use_cache=True
                )
                if not loaded.empty:
                    with self._daily_cache_lock:
                        # 按代码拆分并缓存
                        if hasattr(loaded.index, 'get_level_values') and 'code' in loaded.index.names:
                            code_level = loaded.index.get_level_values('code')
                            for code in missing_codes:
                                code_data = loaded[code_level == code]
                                cache_key = (code, freq, str(current_date))
                                self._daily_klines_cache[cache_key] = code_data
                                if not code_data.empty:
                                    all_data.append(code_data)
                                    # 【性能优化】构建分钟级价格字典
                                    self._build_price_dict(code, code_data)
                        else:
                            # 索引结构异常，整体缓存
                            all_data.append(loaded)

                    # 【性能优化】回填月度kline_cache，使get_minute_prices后续可直接命中
                    # 解决：preload的月度缓存可能不包含策略所需的codes，
                    # 导致日切后daily_cache清空、monthly_cache未命中、get_minute_prices回退慢路径
                    try:
                        month_key = current_date.strftime('%Y-%m')
                        kc_key = f"{market}_{freq}_{month_key}"
                        if hasattr(loaded.index, 'get_level_values') and 'code' in loaded.index.names:
                            with self._kline_cache_lock:
                                if kc_key in self.kline_cache:
                                    existing = self.kline_cache[kc_key]
                                    loaded_codes = set(loaded.index.get_level_values('code'))
                                    existing_codes = set(existing.index.get_level_values('code'))
                                    new_codes = loaded_codes - existing_codes
                                    if new_codes:
                                        new_data = loaded[loaded.index.get_level_values('code').isin(new_codes)]
                                        combined = pd.concat([existing, new_data])
                                        combined = combined.sort_index()
                                        self.kline_cache[kc_key] = combined
                                else:
                                    self.kline_cache[kc_key] = loaded
                    except Exception as e:
                        logger.debug(f"[日级缓存] 回填kline_cache失败: {e}")
            except UserFacingError:
                raise
            except Exception as e:
                logger.warning(f"[日级缓存] 加载失败: {e}")

        if not all_data:
            return None

        try:
            return pd.concat(all_data)
        except Exception as e:
            logger.warning(f"[日级缓存] 合并数据失败: {e}")
            return None

    def _build_price_dict(self, code, code_data):
        """从单个代码的日K线DataFrame构建分钟级价格字典

        格式: {(code, '2023-06-01 10:30'): {'open': float, 'close': float, ...}}
        用于get_quotes的O(1)快速查找路径。
        """
        try:
            if code_data.empty:
                return
            cols = set(code_data.columns)
            needed = {'close'}
            if not needed.issubset(cols):
                return

            time_idx = code_data.index.get_level_values('time')
            has_open = 'open' in cols
            has_high = 'high' in cols
            has_low = 'low' in cols
            has_volume = 'volume' in cols

            first_minute = None
            for t, row in zip(time_idx, code_data.itertuples()):
                minute_key = pd.Timestamp(t).strftime('%Y-%m-%d %H:%M')
                entry = {'close': float(row.close) if hasattr(row, 'close') else 0.0}
                if has_open:
                    entry['open'] = float(row.open) if hasattr(row, 'open') else 0.0
                if has_high:
                    entry['high'] = float(row.high) if hasattr(row, 'high') else 0.0
                if has_low:
                    entry['low'] = float(row.low) if hasattr(row, 'low') else 0.0
                if has_volume:
                    entry['volume'] = float(row.volume) if hasattr(row, 'volume') else 0.0
                self._daily_price_dict[(code, minute_key)] = entry
                # 记录首根K线（time_idx已排序，第一个就是最早的）
                if first_minute is None:
                    first_minute = minute_key

            # 记录该code的首根分钟K线时间
            if first_minute:
                existing = self._daily_price_first_minute.get(code)
                if existing is None or first_minute < existing:
                    self._daily_price_first_minute[code] = first_minute
        except Exception as e:
            logger.debug(f"[价格字典] 构建{code}价格字典失败: {e}")

    def _bar_of_date_may_be_visible(self, target_date: date, query_time: datetime) -> bool:
        """target_date 当日的日线 bar 在回测当前是否可能已可见。

        与 _filter_future_data 的日线收盘守卫同口径。只做「是否值得去重载」的预检，
        重载结果仍会过 _filter_future_data 这把尺子。
        """
        bt_ts = pd.Timestamp(self._get_backtest_time() or query_time)
        if bt_ts.date() > target_date:
            return True       # 历史日期：必然可见
        if bt_ts.date() < target_date:
            return False      # 未来日期：不可见
        close_t = self._get_daily_close_time()
        if not close_t:
            return False      # 无收盘守卫配置：无可见性依据（只能靠「已有标的拿到当日 bar」佐证）
        bt_t = bt_ts.strftime('%H:%M:%S')
        _delta = pd.Timestamp(f'2000-01-01 {close_t}') - pd.Timestamp(f'2000-01-01 {bt_t}')
        return bool(bt_t > close_t) or _delta <= pd.Timedelta(seconds=60)

    def _reload_today_bars(self, codes: List[str], market: str, freq: str, target_date: date,
                           adj_type: str, fields: List[str]) -> Optional[pd.DataFrame]:
        """按「当日」窗口直连数据接口重载指定标的的日线 bar（绕过可能陈旧的月缓存快照）。

        结果并入**已存在**的月缓存（不新建：单日窗口的几行数据建不成月缓存，否则
        后续宽查询覆盖校验放行却拿到被截断的历史）；不记负缓存（单日查不到 ≠ 该月
        无数据）。
        """
        query_codes = codes
        if market == 'cn_future':
            query_codes = [_normalize_future_code(c) if isinstance(c, str) else c for c in codes]
        day_start = pd.Timestamp(target_date)
        day_end = day_start + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
        try:
            result = self.data_interface.get_klines(
                codes=query_codes, market=market, freq=freq,
                start_date=day_start.strftime('%Y-%m-%d %H:%M:%S'),
                end_date=day_end.strftime('%Y-%m-%d %H:%M:%S'),
                fields=fields, adj_type=adj_type, use_cache=True)
        except UserFacingError:
            raise
        except Exception as e:
            logger.debug(f"[快照自愈] 重载当日bar失败（沿用缓存快照）: {e}")
            return None
        if result is None or not isinstance(result, pd.DataFrame) or result.empty:
            return None
        if not hasattr(result.index, 'names') or 'time' not in (getattr(result.index, 'names') or []):
            if {'time', 'code'} <= set(result.columns):
                result = result.set_index(['time', 'code'])
            else:
                return None
        result = result[~result.index.duplicated(keep='last')]
        self._write_back_to_cache(result, market, freq, adj_type=adj_type,
                                  create_if_missing=False)
        logger.info(f"[快照自愈] {target_date} 缺当日bar的{len(codes)}只标的直连重载得到{len(result)}行"
                   f"（如{sorted(codes)[:3]}），已并入月缓存")
        return result

    def _heal_stale_today_bars(self, klines_df: pd.DataFrame, codes: List[str], market: str,
                               freq: str, target_date: date, adj_type: str,
                               query_time: datetime):
        """日线快照的逐标的新鲜度自愈（B01b）。

        月缓存的新鲜度是按「整月最大时间」判断的（见 _get_from_cache 的快照滞后
        检查）：盘前重载只覆盖持仓/挂单标的，这些行一更新整月就被判为新鲜，其余
        标的的行仍停在旧日期。撮合取快照时这些标的拿不到当日 bar，回退成「最近的
        一根历史 bar」——以昨日收盘价成交（实测 01-16 15:00 对 002590/002277/000663
        返回 01-15 的 bar；287 笔市价单中 55 笔成交于前一日价）。

        做法：当日 bar 已可见、而请求标的中有人缺当日 bar 时，只对这些标的按
        「当日」窗口直连数据接口重载并并入月缓存；重载仍无 bar 的（停牌/未上市/
        数据缺口）保持原回退语义，停牌过滤（_filter_market_data_today）照常生效。
        按（标的, 日期, 复权口径）去抖，同一标的同一天最多重载一次。

        Args:
            klines_df: get_klines 返回的（已过滤未来数据的）窗口数据，MultiIndex(time, code)
            codes: 本次请求的标的
            target_date: 快照目标日（回测当日）
            query_time: get_quotes 的查询时刻（可见性预检用）

        Returns:
            (klines_df, time_index)：自愈后的数据与其 time 索引；无事发生/任何异常时原样返回。
        """
        try:
            time_index = klines_df.index.get_level_values('time')
            today_codes = {str(c) for c in klines_df[time_index.date == target_date]
                           .index.get_level_values('code').unique()}
            today_bases = {c.split('.')[0] for c in today_codes}
            stale = []
            for c in dict.fromkeys(codes):
                c = str(c)
                if c in today_codes or ('.' in c and c.split('.')[0] in today_bases):
                    continue
                stale.append(c)
            if not stale:
                return klines_df, time_index
            # 可见性预检：当日 bar 尚不可见（盘前/盘中）时缺当日 bar 是正常的，不重载。
            # 已有标的拿到当日 bar 即为可见证据；否则按收盘守卫判断。
            if not today_codes and not self._bar_of_date_may_be_visible(target_date, query_time):
                return klines_df, time_index

            adj = self._normalize_adj_type(adj_type)
            with self._kline_cache_lock:
                done = self._stale_reload_done.setdefault(str(target_date), set())
                if len(self._stale_reload_done) > 32:   # 只保留最近若干日期
                    for _k in sorted(self._stale_reload_done)[:-16]:
                        self._stale_reload_done.pop(_k, None)
                todo = [c for c in stale if (c, adj) not in done]
                done.update((c, adj) for c in todo)
            if not todo:
                return klines_df, time_index

            want_cols = list(klines_df.columns)
            fields = list(dict.fromkeys(want_cols + ['open', 'high', 'low', 'close', 'volume']))
            fresh = self._reload_today_bars(todo, market, freq, target_date, adj_type, fields)
            if fresh is None or fresh.empty:
                return klines_df, time_index
            # 可见性以引擎同一把尺子为准（与 get_klines 缓存路径一致）
            fresh = self._filter_future_data(fresh, self._get_backtest_time() or query_time, freq=freq)
            if fresh is None or fresh.empty:
                return klines_df, time_index
            # 只并入「确为当日、且缓存快照里尚无当日行」的标的，避免重复行
            f_time = fresh.index.get_level_values('time')
            keep = (f_time.date == target_date) & (~fresh.index.get_level_values('code')
                                                       .astype(str).isin(today_codes))
            fresh = fresh[keep]
            if fresh.empty:
                return klines_df, time_index
            merged = pd.concat([klines_df, fresh[[c for c in want_cols if c in fresh.columns]]])
            merged = merged[~merged.index.duplicated(keep='first')].sort_index()
            return merged, merged.index.get_level_values('time')
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            logger.debug(f"[快照自愈] 逐标的当日bar自愈跳过（不影响撮合）: {e}")
            return klines_df, klines_df.index.get_level_values('time')

    def _heal_stale_code_rows(self, month_df: pd.DataFrame, codes: List[str], market: str, freq: str,
                              adj_type: str, cache_key: str, cached_df: pd.DataFrame,
                              query_end, fields: List[str]) -> pd.DataFrame:
        """日线月缓存的逐标的新鲜度自愈（B5，2026-12-22 文档走查）。

        month_df 是本次请求在最后一个月命中的行。逐个标的比「它的最后一行日期」与整月缓存里
        不晚于 query_end 的最新日期：落后的（它的行停在旧日期）按整月窗口直连数据接口重载，
        并入月缓存与本次返回。按 (cache_key, 标的, 参照日, 口径) 去抖：停牌 / 已退市的标的重载后
        没有新行，同一参照日不再重载。参照日只保留最近 5 个（去抖表不无限增长）。

        任何异常都原样返回（不影响取数）；行情文件读不出来（UserFacingError）照常上抛。
        """
        try:
            t_all = cached_df.index.get_level_values('time')
            visible = cached_df[t_all <= pd.Timestamp(query_end)]
            if visible.empty:
                return month_df
            ref_ts = visible.index.get_level_values('time').max()
            # 参照日是回测当日、而当日 bar 按收盘守卫还不可见（盘前 / 盘中）：别的标的之所以有当日行，是别的路径
            # 按整日加载写回的；这时不把它当「可见的最新日期」去补别人——用当日之前的最新日期做参照，
            # 避免开盘前无谓重载（与撮合快照自愈的可见性预检同一把尺子）。
            _bt = self._get_backtest_time()
            if _bt is not None and ref_ts.date() == _bt.date() and not self._bar_of_date_may_be_visible(ref_ts.date(), _bt):
                _vt = visible.index.get_level_values('time')
                earlier = visible[_vt.date < ref_ts.date()] if hasattr(_vt, 'date') else visible[pd.Series(_vt).dt.date.values < ref_ts.date()]
                if earlier.empty:
                    return month_df
                ref_ts = earlier.index.get_level_values('time').max()
            ref_date, ref_s = ref_ts.date(), str(ref_ts.date())
            t_level = month_df.index.get_level_values('time')
            c_level = month_df.index.get_level_values('code').astype(str)
            last_by_code = pd.Series(t_level, index=c_level).groupby(level=0).max()
            stale = []
            for c in dict.fromkeys(str(x) for x in codes):
                if c in last_by_code.index and last_by_code[c].date() < ref_date:
                    stale.append(c)
            if not stale:
                return month_df

            adj = self._normalize_adj_type(adj_type)
            if not hasattr(self, '_stale_row_checked'):
                self._stale_row_checked = {}
            checked = self._stale_row_checked.setdefault(ref_s, set())
            if len(self._stale_row_checked) > 5:
                for k in sorted(self._stale_row_checked)[:-5]:
                    self._stale_row_checked.pop(k, None)
            with self._kline_cache_lock:
                todo = [c for c in stale if (cache_key, c, adj) not in checked]
                checked.update((cache_key, c, adj) for c in todo)
            if not todo:
                return month_df

            month_start = ref_ts.replace(day=1, hour=0, minute=0, second=0)
            load_end = (pd.Timestamp(query_end).normalize() + pd.Timedelta(days=1)
                        - pd.Timedelta(seconds=1)).strftime('%Y-%m-%d %H:%M:%S')
            want = list(dict.fromkeys(list(fields or []) + ['open', 'high', 'low', 'close', 'volume', 'amount']))
            qc = todo if market != 'cn_future' else [_normalize_future_code(c) for c in todo]
            try:
                fresh = self.data_interface.get_klines(
                    codes=qc, market=market, freq=freq,
                    start_date=month_start.strftime('%Y-%m-%d %H:%M:%S'), end_date=load_end,
                    fields=want, adj_type=adj_type, use_cache=True)
            except UserFacingError:
                raise
            except Exception as e:
                logger.debug(f"[逐标的自愈] 重载失败（沿用缓存快照）: {e}")
                return month_df
            if fresh is None or not isinstance(fresh, pd.DataFrame) or fresh.empty:
                return month_df
            if not hasattr(fresh.index, 'names') or 'time' not in (getattr(fresh.index, 'names') or []):
                if {'time', 'code'} <= set(fresh.columns):
                    fresh = fresh.set_index(['time', 'code'])
                else:
                    return month_df
            fresh = fresh[~fresh.index.duplicated(keep='last')]
            self._write_back_to_cache(fresh, market, freq, requested_codes=None, adj_type=adj_type,
                                      create_if_missing=False)
            cols = [c for c in month_df.columns if c in fresh.columns]
            stopped = {c: str(last_by_code[c].date()) for c in todo}
            logger.info(f"[逐标的自愈] {cache_key}：{len(todo)} 只标的的日线行停在旧日期"
                        f"（如 {todo[0]} 停在 {stopped[todo[0]]}，缓存里最新可见 {ref_s}），已直连补齐 {len(fresh)} 行")
            if not cols:
                return month_df
            merged = pd.concat([month_df, fresh[cols]])
            merged = merged[~merged.index.duplicated(keep='last')].sort_index()
            return merged
        except UserFacingError:
            raise
        except Exception as e:
            logger.debug(f"[逐标的自愈] 跳过（沿用缓存快照）: {e}")
            return month_df

    def _get_quotes_from_cache(self, codes: Union[str, List[str]], market: str,
                                freq: str, time: datetime, fields: List[str],
                                adj_type: str) -> Optional[pd.DataFrame]:
        """从预加载缓存获取行情数据

        通过DataCenter.get_klines()利用预加载的月度缓存，
        避免每次调用都绕过缓存直接访问DataInterface。

        Returns:
            pd.DataFrame or None: 如果缓存命中返回行情数据(index=code)，否则返回None
        """
        if isinstance(codes, str):
            codes = [codes]

        try:
            # 根据频率确定查询时间范围
            if freq == '1d':
                start_time = (time - timedelta(days=30)).strftime('%Y-%m-%d 00:00:00')
                end_time = (time + timedelta(days=7)).strftime('%Y-%m-%d 23:59:59')
            else:
                start_time = time.strftime('%Y-%m-%d 00:00:00')
                end_time = time.strftime('%Y-%m-%d 23:59:59')

            # 通过get_klines获取数据（会使用预加载缓存）
            klines_df = self.get_klines(
                codes=codes, freq=freq,
                start_time=start_time, end_time=end_time,
                fields=fields, adj_type=adj_type
            )

            if klines_df.empty:
                return None

            # 提取目标时间点的数据
            time_index = klines_df.index.get_level_values('time')

            if freq == '1d':
                target_date = time.date()
                if hasattr(time_index, 'date'):
                    # 【B01b 修复】请求标的里有人缺当日 bar 且当日 bar 已可见 → 直连重载。
                    # 月缓存的新鲜度按整月最大时间判断，非持仓/挂单标的的行可能仍是旧的，
                    # 否则下面的回退分支会让撮合拿到前一日收盘价。
                    klines_df, time_index = self._heal_stale_today_bars(
                        klines_df, codes, market, freq, target_date, adj_type, time)
                    exact_match = klines_df[time_index.date == target_date]
                else:
                    exact_match = klines_df[time_index == pd.Timestamp(time)]

                if not exact_match.empty:
                    matching_data = exact_match
                    matched_codes = set(matching_data.index.get_level_values('code'))
                    missing_codes = [c for c in codes if c not in matched_codes]
                    if missing_codes and hasattr(time_index, 'date'):
                        before_target = klines_df[time_index.date < target_date]
                        for code in missing_codes:
                            code_before = before_target[before_target.index.get_level_values('code') == code]
                            if not code_before.empty:
                                latest = code_before.groupby(level='code').tail(1)
                                matching_data = pd.concat([matching_data, latest])
                else:
                    matching_data = klines_df.groupby(level='code').tail(1)
            else:
                # 【S2 修复 2026-12-11】严格小于：与字典/日级缓存路径同口径（分钟 M
                # 只能看到 ≤M-1 的 bar），原 <= 会命中当根 bar（未来函数）。
                before_or_at = klines_df[time_index < time]
                if not before_or_at.empty:
                    matching_data = before_or_at.groupby(level='code').tail(1)
                else:
                    matching_data = pd.DataFrame()

            if matching_data.empty:
                return None

            # 转换为quotes格式 (index=code)
            quotes_df = matching_data.reset_index(level='time', drop=True).reset_index()
            if 'code' in quotes_df.columns:
                quotes_df = quotes_df.set_index('code')

            return quotes_df

        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            logger.debug(f"[get_quotes] 缓存查询失败，将回退到DataInterface: {e}")
            return None

    def get_minute_prices(self, codes: List[str], market: str, freq: str,
                          current_time: datetime, _loaded: bool = False) -> Dict[str, Dict[str, float]]:
        """快速获取当前分钟的价格数据（用于撮合引擎）

        相比get_klines，避免了DataFrame copy + filter + time slice的开销。
        直接从预加载缓存中按索引查找，时间复杂度O(1)。

        【S2 修复 2026-12-11】可见性口径：bar M 收盘于 M+1，撮合在 M 时刻只能取
        ≤M-1 的 bar（键与月缓存窗口都平移到上一分钟）；不再有「首根K线」fallback。
        _loaded 供内部防递归使用（加载后仅重试一次）。

        Returns:
            Dict[symbol, {'close': float, 'volume': float}]
        """
        if freq != '1m':
            return {}

        # 【全面测试 D4 2026-12-20】current_time 传字符串原来 AttributeError；归一并拒绝空值
        from finhack.library.data import coerce_time
        current_time = coerce_time(current_time, 'current_time')
        if current_time is None:
            raise ValueError("current_time 不能为空")
        result = {}
        minute_key = current_time.strftime('%Y-%m-%d %H:%M')
        month_key = current_time.strftime('%Y-%m')
        cache_key = f"{market}_{freq}_{month_key}"

        with self._kline_cache_lock:
            # 【S2 配套修复 2026-12-11】月缓存不存在/为空时不再 `return {}` 短路：
            # 原实现使「price_dict → 日级缓存加载」整条兜底链路不可达（月缓存只能由
            # get_quotes/get_klines 先行触发加载，get_minute_prices 首次调用永远空手
            # 而归）。改为跳过月缓存段继续走后续兜底。
            month_df = self.kline_cache.get(cache_key)
            if month_df is not None and not month_df.empty:
                try:
                    # 直接用loc精确查找上一分钟的数据，避免copy整个月份数据
                    # 【S2 修复 2026-12-11】撮合在 M 时刻只能用 ≤M-1 的 bar（bar M 收盘于
                    # M+1）：窗口平移到上一分钟。原实现取当根 bar 的 close（未来函数：
                    # 10:13 撮合拿到 10:13 bar 的 1.666 而非 10:12 的 1.671，实证）。
                    if hasattr(month_df.index, 'get_level_values') and 'time' in month_df.index.names:
                        time_level = month_df.index.get_level_values('time')
                        # 使用searchsorted快速定位时间范围
                        minute_start = pd.Timestamp(current_time.strftime('%Y-%m-%d %H:%M:00')) - pd.Timedelta(minutes=1)
                        minute_end = minute_start + pd.Timedelta(minutes=1) - pd.Timedelta(seconds=1)

                        left = time_level.searchsorted(minute_start, side='left')
                        right = time_level.searchsorted(minute_end, side='right')

                        if left < right and left < len(month_df):
                            minute_slice = month_df.iloc[left:right]
                            code_level = minute_slice.index.get_level_values('code')

                            for code in codes:
                                base_code = code.split('.')[0] if '.' in code else code
                                mask = code_level.str.split('.').str[0] == base_code
                                matched = minute_slice[mask]
                                if not matched.empty:
                                    last_row = matched.iloc[-1]
                                    result[code] = {
                                        'close': float(last_row.get('close', 0)),
                                        'volume': float(last_row.get('volume', 0)),
                                    }
                except Exception:
                    pass

        # 【性能优化】优先使用 price_dict O(1)查找，避免DataFrame操作
        if not result and self._daily_price_dict:
            # 【S2 修复 2026-12-11】取上一分钟的键（撮合在 M 只能看到 ≤M-1 的 bar）。
            base_time = current_time - pd.Timedelta(minutes=1)
            minute_key_str = base_time.strftime('%Y-%m-%d %H:%M')
            for code in codes:
                price = self._daily_price_dict.get((code, minute_key_str))
                if price:
                    result[code] = {
                        'close': price.get('close', 0.0),
                        'volume': price.get('volume', 0.0),
                    }
                else:
                    # 向前回溯10分钟
                    for offset in range(1, 11):
                        prev_key = (base_time - pd.Timedelta(minutes=offset)).strftime('%Y-%m-%d %H:%M')
                        price = self._daily_price_dict.get((code, prev_key))
                        if price:
                            result[code] = {
                                'close': price.get('close', 0.0),
                                'volume': price.get('volume', 0.0),
                            }
                            break
                    # 【S2 修复 2026-12-11】删除首根K线 fallback（=未来 bar）；未命中
                    # 留空，由下方日级加载触发后重查一次，仍无则返回空。

        # price_dict也未命中（当天首次调用），触发日级缓存加载
        # 加载后会级联构建price_dict和回填kline_cache，后续调用直接走price_dict路径
        # 【S2 修复 2026-12-11】仅重试一次（_loaded 标志）：原实现依赖「首根 fallback
        # 必有返回」保证递归终止，删除 fallback 后盘前无已收盘 bar 会无限递归。
        if not result and not _loaded:
            try:
                self._get_or_load_daily_klines(
                    codes, market, freq, current_time, ['close', 'volume']
                )
                # 加载后price_dict已构建，递归调用自身获取数据
                return self.get_minute_prices(codes, market, freq, current_time, _loaded=True)
            except UserFacingError:
                raise   # 【v20 B174】行情文件读不出来：不能再往下算
            except Exception:
                pass

        return result

    # 复权别名（与 DataInterface._normalize_adj_type 一致）
    _ADJ_ALIASES = {'qfq': 'front', 'hfq': 'back'}

    @classmethod
    def _normalize_adj_type(cls, adj_type) -> str:
        """复权类型标准化：None/'' → 'none'；qfq/hfq → front/back；其余原样返回。"""
        return cls._ADJ_ALIASES.get(adj_type or 'none', adj_type or 'none')

    @staticmethod
    def _adjustment_applies(market: str) -> bool:
        """DataInterface.get_klines 是否会对该市场做复权（取不到配置时保守返回 True）。"""
        if market not in ('cn_stock', 'cn_fund'):
            return False
        try:
            from finhack.library.market_context import supports_adj
            return bool(supports_adj(market))
        except Exception:
            return True

    @classmethod
    def _adj_skips_fast_path(cls, adj_type, market) -> bool:
        """【S3 修复 2026-12-11】复权请求不得走只存原始价的快速路径。

        _daily_price_dict / _daily_klines_cache 只存原始价、构造时不区分复权口径
        （月缓存已做 @front/@back 分键，字典没有）；复权请求跳过快速路径，落到
        已分键的月缓存 / DataInterface 复权链路。否则请求后复权拿到未复权价
        （实测 000001.SZ 11.45 vs 真值 71.14），且无任何报错。
        """
        adj = cls._normalize_adj_type(adj_type)
        return adj in ('front', 'back') and cls._adjustment_applies(market)

    @classmethod
    def _kline_cache_key(cls, market: str, freq: str, adj_type, month_key: str) -> str:
        """月度行情缓存键（复权口径隔离）。

        - 不复权：{market}_{freq}_{年-月}（预加载与引擎撮合用的原始价，沿用历史键形）
        - 复权：{market}_{freq}@{front|back}_{年-月}

        键原先不含复权类型：按 adj_type 处理过的查询结果会写回同一个键，「谁最后
        写缓存，撮合就用谁的口径」——策略按后复权取信号并触发重载后，撮合/估值按
        none 查询命中后复权价（B02 实证：002590.SZ 成交 52.98，真实价 11.27）。
        分键后两类数据互不覆盖；带 `@` 的键也不会被 `startswith("{market}_{freq}_")`
        的原始价兜底方（_quotes_from_preloaded / get_minute_prices）误读。

        仅对 DataInterface 真正做复权的市场分键；其余市场的复权请求返回的就是原始
        价，沿用原始键，避免同数据占两份内存。
        """
        adj = cls._normalize_adj_type(adj_type)
        if adj in ('front', 'back') and cls._adjustment_applies(market):
            return f"{market}_{freq}@{adj}_{month_key}"
        return f"{market}_{freq}_{month_key}"

    def _get_from_cache(self, codes: Union[str, List[str]], market: str, freq: str,
                       start_time: Union[str, datetime], end_time: Union[str, datetime],
                       fields: List[str], adj_type: str = 'none') -> pd.DataFrame:
        """从预加载缓存中获取K线数据

        Args:
            codes: 股票代码或代码列表
            market: 市场名称
            freq: 数据频率
            start_time: 开始时间
            end_time: 结束时间
            fields: 需要的字段列表
            adj_type: 复权类型（决定读哪个口径的月缓存键，见 _kline_cache_key）

        Returns:
            pd.DataFrame: 如果缓存命中返回数据，否则返回None
        """
        if not start_time or not end_time:
            return None

        # 标准化时间
        if isinstance(start_time, str):
            start_time = pd.to_datetime(start_time)
        if isinstance(end_time, str):
            end_time = pd.to_datetime(end_time)

        # 确保codes是列表
        if isinstance(codes, str):
            codes = [codes]

        # 计算需要查询的月份范围
        all_data = []
        current = start_time
        while current <= end_time:
            month_key = current.strftime('%Y-%m')
            cache_key = self._kline_cache_key(market, freq, adj_type, month_key)

            # 【线程安全】使用锁保护缓存读取和检查
            with self._kline_cache_lock:
                if cache_key not in self.kline_cache:
                    logger.debug(f"[缓存] 缓存未命中: {cache_key}")
                    return None

                cached_df = self.kline_cache[cache_key]

                # 【标的覆盖校验】撮合层为持仓股窄 codes 建立的月缓存（
                # _write_back_to_cache 新建分支无窄标的保护）曾使策略全池
                # 查询只见到持仓股（momentum_topn 实测：下单 5 只后 day40
                # 窗口 15 只非持仓股只剩 3 根 → 20 日动量全 skip → 调仓目标
                # 永远锁定初始持仓）。命中后校验：请求 codes 未被缓存覆盖
                # 且不在负缓存（已确认该月无数据的标的）→ 视为 miss 重载。
                try:
                    _cached_codes = set(cached_df.index.get_level_values('code').unique())
                    _neg = self._cache_missing_codes.get(cache_key, set())
                    _missing = set(codes) - _cached_codes - _neg
                    if _missing:
                        logger.info(f"[缓存] {cache_key} 标的覆盖不全"
                                    f"（缺{len(_missing)}只，如{sorted(_missing)[:3]}），视为 miss 重载")
                        return None
                except Exception:
                    pass

                logger.debug(f"[缓存] 命中: {cache_key}, {len(cached_df)}行, codes查询: {codes[:3]}")

                cached_df = self.kline_cache[cache_key]

            # 检查索引结构是否正确
            if not hasattr(cached_df.index, 'names') or 'code' not in cached_df.index.names:
                logger.warning(f"[缓存] {cache_key} 索引结构不正确，尝试修复")
                with self._kline_cache_lock:
                    if 'code' in cached_df.columns and 'time' in cached_df.columns:
                        cached_df = cached_df.set_index(['time', 'code'])
                    elif 'code' in cached_df.columns:
                        cached_df = cached_df.set_index('code')
                    self.kline_cache[cache_key] = cached_df

            # 【性能优化】先用searchsorted定位时间范围，再slice，避免copy整个月份数据
            month_start_dt = current.replace(day=1, hour=0, minute=0, second=0)
            if current.month == 12:
                month_end_dt = current.replace(year=current.year + 1, month=1, day=1) - pd.Timedelta(seconds=1)
            else:
                month_end_dt = current.replace(month=current.month + 1, day=1) - pd.Timedelta(seconds=1)

            query_start = max(month_start_dt, start_time)
            query_end = min(month_end_dt, end_time)

            # 【可见性自愈】月度缓存可能定格在建立时刻的快照（首查回写只含当时
            # 可见的数据），若请求窗口尾部日期超出缓存快照的最后日期，说明该月
            # 后续数据从未补入——视为 stale 整体 miss，走 data_interface 重载并
            # 合并回写。按"日期粒度"比较（不含时刻）。
            # 【去抖】每 cache_key 每回测日最多自愈一次：自愈后缓存已含"当前可见"
            # 的全部bar，同日后续查询（如撮合层规则查询 end=当日）即使 date 判定
            # 仍超 tmax 也不再重载——否则每笔订单都触发整月 concat+combine_first，
            # 回测慢一个数量级。
            # （曾致策略长期读到滞后数个交易日的数据 → 委托价基于陈旧参考价）
            try:
                _tmax = cached_df.index.get_level_values('time').max()
                if pd.Timestamp(query_end).date() > pd.Timestamp(_tmax).date():
                    _bt = self._get_backtest_time()
                    _today = _bt.date() if _bt is not None else None
                    if not hasattr(self, '_cache_heal_log'):
                        self._cache_heal_log = {}
                    # 【走查 B26 2026-12-14】月末非交易日（query_end=月末 23:59:59 > 最后一个交易日）会让每个回测日
                    # 都判一次「滞后」并重载——重载后 tmax 不变（那几天本来就没有数据），cn_stock 2024Q1 一次回测重载 37 次。
                    # 按 cache_key 记下触发时的 (tmax 日期, query_end 日期)：下次遇到同样一对 = 重载没带来新数据 → 已核实，不再重载；
                    # tmax 或 query_end 任一变化才允许再触发。
                    # 【v15 复核修正 2026-12-15】「已核实」不能在触发时就记：触发只是 return None，真正的重载在调用方做，
                    # 数据源瞬断抛异常时缓存对象没被替换——原来这次也算「已核实」，(tmax, query_end) 不变就永远不再自愈
                    # （月末窗口一直读不到新补的 bar）。现在触发时记下当时的缓存对象，下次查询看到同一对签名且缓存对象
                    # 已被替换（重载确实完成过）才标记已核实；对象没换 = 重载没完成 → 仍按「每回测日最多一次」重试。
                    _sig = (str(pd.Timestamp(_tmax).date()), str(pd.Timestamp(query_end).date()))
                    if not hasattr(self, '_cache_heal_verified'):
                        self._cache_heal_verified = {}
                        self._cache_heal_pending = {}
                    _pend = self._cache_heal_pending.get(cache_key)
                    if _pend is not None and _pend[0] == _sig and self.kline_cache.get(cache_key) is not _pend[1]:
                        self._cache_heal_verified[cache_key] = _sig          # 上次触发的重载已完成：这一对签名才算核实
                        self._cache_heal_pending.pop(cache_key, None)
                    if self._cache_heal_verified.get(cache_key) == _sig:
                        pass   # 已核实：这个窗口尾部确实没有更多数据（非交易日 / 停牌），直接命中
                    elif self._cache_heal_log.get(cache_key) == _today:
                        pass   # 今日已自愈，缓存已是当前可见最新，直接命中
                    else:
                        self._cache_heal_log[cache_key] = _today
                        self._cache_heal_pending[cache_key] = (_sig, cached_df)
                        self._cache_heal_verified.pop(cache_key, None)
                        logger.info(f"[缓存自愈] {cache_key} 快照滞后(tmax={_tmax} < "
                                    f"query_end~{query_end})，触发重载合并")
                        return None
            except Exception:
                pass

            try:
                if hasattr(cached_df.index, 'get_level_values') and 'time' in cached_df.index.names:
                    time_level = cached_df.index.get_level_values('time')
                    left = time_level.searchsorted(pd.Timestamp(query_start), side='left')
                    right = time_level.searchsorted(pd.Timestamp(query_end), side='right')
                    month_df = cached_df.iloc[left:right].copy()
                else:
                    month_df = cached_df.loc[query_start:query_end].copy()
            except Exception:
                month_df = cached_df.copy()

            if month_df.empty:
                current = month_end_dt + timedelta(seconds=1)
                continue

            # 过滤股票代码
            if market == 'cn_future':
                base_codes = set(c.split('.')[0] if '.' in c else c for c in codes)
                cache_base = month_df.index.get_level_values('code').str.split('.').str[0]
                month_df = month_df[cache_base.isin(base_codes)]
                code_map = {}
                for c in codes:
                    base = c.split('.')[0] if '.' in c else c
                    code_map[base] = c
                month_df = month_df.reset_index()
                month_df['code'] = month_df['code'].apply(
                    lambda c: code_map.get(c.split('.')[0] if '.' in c else c, c)
                )
                month_df = month_df.set_index(['time', 'code'])
            else:
                month_df = month_df[month_df.index.get_level_values('code').isin(codes)]

            # 【2026-12-22 文档走查 B5】日线：逐标的的新鲜度。上面的滞后检查按「整月最大时间」判定——
            # 只要有一只标的的行到了最新可见日，整月就算新鲜，其余标的的行可以停在很多天以前
            # （谁触发重载谁的行才更新）。实测 ma_cross 回测：601727.SH 在 09-30 取「前收盘」拿到 09-05 的、
            # 600895.SH 在 09-23 拿到 09-10 的——涨跌停价算错，真实可成交的订单被拒；策略按窗口取数读到的一样是旧行。
            # 这里只对请求窗口的最后一个月做：请求标的的最后一行早于缓存里可见的最新日期 → 直连补齐。
            if freq.endswith('d') and month_end_dt >= end_time and not month_df.empty:
                month_df = self._heal_stale_code_rows(month_df, codes, market, freq, adj_type,
                                                      cache_key, cached_df, query_end, fields)

            if not month_df.empty:
                all_data.append(month_df)

            # 移动到下个月
            current = month_end_dt + timedelta(seconds=1)

        if not all_data:
            return None

        # 合并所有月份数据
        result = pd.concat(all_data)

        # 选择需要的字段
        if fields:
            requested = [f for f in fields if f != 'time']
            available_fields = [f for f in requested if f in result.columns]
            # 缓存列不全（此前 fields=['close'] 之类窄查询回写建立的缓存）：
            # 直接返回会让调用方拿到缺 volume 的数据（撮合 volume=NaN 永不成交）。
            # 视为 miss，走 data_interface 全字段加载并回写加宽缓存。
            if len(available_fields) < len(requested):
                logger.debug(f"[缓存] 列不全({available_fields} < {requested})，回退 data_interface")
                return None
            result = result[available_fields]

        return result

    def _write_back_to_cache(self, data: pd.DataFrame, market: str, freq: str,
                             requested_codes=None, adj_type: str = 'none',
                             create_if_missing: bool = True):
        """【O1优化】将按需加载的数据写回月度缓存，避免后续重复从磁盘加载

        场景：crypto 1m 预加载跳过（>100标的），导致每次 get_klines 缓存未命中，
        重复读磁盘。写回后，同一月份数据的后续查询直接命中缓存。

        Args:
            data: 从 data_interface 加载的完整数据（未过滤未来数据），MultiIndex(time, code)
            market: 市场名称
            freq: 数据频率
            requested_codes: 本次加载请求的 codes（用于负缓存记录：确认该月
                确无数据的标的，避免 _get_from_cache 覆盖校验永远 miss）
            adj_type: data 的复权口径（必须与取数时的 adj_type 一致，见 _kline_cache_key）
            create_if_missing: 月缓存不存在时是否允许新建（单日窗口的重载结果应传 False——
                只含当日几行，建成的月缓存会让后续宽查询拿到被截断的历史）
        """
        if data.empty:
            return
        if not hasattr(data.index, 'names') or 'time' not in data.index.names:
            return

        try:
            time_level = data.index.get_level_values('time')
            # 按月份分组
            periods = time_level.to_period('M')
            unique_months = periods.unique()

            for period in unique_months:
                month_key = f"{period.year}-{period.month:02d}"
                cache_key = self._kline_cache_key(market, freq, adj_type, month_key)

                month_mask = (periods == period)

                # 【负缓存记录】requested_codes 中本月无行的 = data_interface
                # 确认该月无数据的标的（退市/停牌/未上市），记入负缓存——
                # _get_from_cache 覆盖校验据此放行，避免永远 miss 退化。
                # 已入正缓存的标的从负缓存移除（宽回写合并后应兑现）。
                if requested_codes:
                    try:
                        _month_codes = set(
                            data.index[month_mask].get_level_values('code').unique())
                        _cached = self.kline_cache.get(cache_key)
                        _cached_codes = (set(_cached.index.get_level_values('code').unique())
                                         if _cached is not None and len(_cached) else set())
                        with self._kline_cache_lock:
                            _neg = self._cache_missing_codes.setdefault(cache_key, set())
                            _neg.update(set(requested_codes) - _month_codes)
                            _neg -= _month_codes | _cached_codes
                    except Exception:
                        pass

                # 筛选该月数据
                month_data = data[month_mask].copy()

                if month_data.empty:
                    continue

                with self._kline_cache_lock:
                    if cache_key in self.kline_cache:
                        # 窄字段保护（同下方新建分支）：fields=['close'] 之类窄查询的回写
                        # 只有部分列，concat 后新 (time,code) 行的 open/high/low/volume 全为
                        # NaN，combine_first 只能回填旧缓存已有的行、救不了新行 → volume=NaN
                        # 入缓存 → 撮合"数据异常"跳单。窄数据不参与合并（每次走 data_interface）。
                        base_cols = {'open', 'high', 'low', 'close', 'volume'}
                        if not base_cols.issubset(set(month_data.columns)):
                            logger.debug(f"[缓存回写] 跳过窄字段合并: {cache_key}, "
                                       f"cols={list(month_data.columns)}")
                            continue
                        # 合并到已有缓存（去重+排序，保持searchsorted正确性）
                        existing = self.kline_cache[cache_key]
                        combined = pd.concat([existing, month_data])
                        combined = combined[~combined.index.duplicated(keep='last')]
                        # 窄字段回写保护：fields=['close'] 的按需加载回写只有部分列，
                        # 去重 keep='last' 会用它覆盖全字段旧行 → volume 等整列 NaN
                        # → 撮合 market_volume=NaN 永不成交。用旧缓存回填新行的 NaN 列。
                        combined = combined.combine_first(existing)
                        combined = combined.sort_index()
                        self.kline_cache[cache_key] = combined
                        logger.debug(f"[缓存回写] 合并: {cache_key}, "
                                   f"新增{len(month_data)}行, 总计{len(combined)}行")
                    else:
                        if not create_if_missing:
                            continue
                        # 新建分支的窄字段保护：fields=['close'] 之类窄查询的数据不建缓存——
                        # 否则该月后续宽查询命中"列名并集齐全但部分行缺列"的缓存
                        # （concat 宽月+窄月后 volume=NaN），撮合 volume=NaN 永不成交。
                        # 窄查询每次走 data_interface（其内部有缓存，代价可接受）。
                        base_cols = {'open', 'high', 'low', 'close', 'volume'}
                        if not base_cols.issubset(set(month_data.columns)):
                            logger.debug(f"[缓存回写] 跳过窄字段新建: {cache_key}, "
                                       f"cols={list(month_data.columns)}")
                            continue
                        self.kline_cache[cache_key] = month_data
                        logger.debug(f"[缓存回写] 新建: {cache_key}, {len(month_data)}行")
        except Exception as e:
            logger.debug(f"[缓存回写] 写回缓存失败（不影响正常流程）: {e}")

    # ---------------- S1 机制：策略级信号复权口径（默认关闭，2026-12-12） ----------------

    def set_signal_adj_type(self, adj_type: str):
        """设定策略的信号复权口径：此后策略经 self.get_klines 发出的、不带 adj_type 的
        查询按该口径取数（默认 'none'，零行为变化）。

        作用域仅限「策略绑定的取数入口」（get_klines_for_strategy）——引擎内部撮合/
        涨跌停/盯市直接调 get_klines，永远拿默认 'none'，不受本设置影响。
        仅 cn_stock/cn_fund 真做复权（其余市场框架内为 no-op，与显式传参一致）；
        月缓存按复权口径分键（B02），切换安全；建议仅在 initialize 调用。
        """
        if adj_type not in ('none', 'front', 'back'):
            raise ValueError(f"signal_adj_type 须为 'none'|'front'|'back'，收到 {adj_type!r}")
        self.signal_adj_type = adj_type

    def get_klines_for_strategy(self, codes, freq=None, start_time=None, end_time=None,
                                fields=None, adj_type=None, **kw):
        """策略绑定的取数入口（backtest_trader 把 strategy.get_klines / get_kline 绑到这里）。

        不带 adj_type 的调用继承 set_signal_adj_type 的口径；显式传参原样生效。
        """
        if adj_type is None:
            adj_type = getattr(self, 'signal_adj_type', None) or 'none'
        return self.get_klines(codes=codes, freq=freq, start_time=start_time,
                               end_time=end_time, fields=fields, adj_type=adj_type, **kw)

    # ---------------- S2 修复：#13 回退的日文件码集备忘（2026-12-12） ----------------

    def _resolve_tb_day_file(self, day_dir, market):
        """返回 timebased 日目录下的数据文件路径；目录/文件不存在返回 None。

        文件名形态：{market}_kline_merged.csv 优先，否则 glob 任意 {market}_kline_*.csv
        （与 #13 原实现一致）。"""
        import glob as _glob
        if not os.path.isdir(day_dir):
            return None
        mp = os.path.join(day_dir, f"{market}_kline_merged.csv")
        if not os.path.exists(mp):
            cands = sorted(_glob.glob(os.path.join(day_dir, f"{market}_kline_*.csv")))
            mp = cands[0] if cands else None
        return mp if (mp and os.path.exists(mp)) else None

    def _tb_day_codes(self, mp):
        """日文件内 code 集合（按 (路径, mtime, size) 备忘，有界 LRU）。只解析 code 列，
        比整表解析快得多；读失败返回 None（调用方不跳过，保持原行为）。"""
        try:
            st = os.stat(mp)
            key = (mp, st.st_mtime, st.st_size)
            with self._tb_day_codes_lock:
                hit = self._tb_day_codes_cache.get(key)
                if hit is not None:
                    self._tb_day_codes_cache.pop(key, None)
                    self._tb_day_codes_cache[key] = hit      # touch（LRU）
                    return hit
            with open(mp) as fh:
                head = fh.readline().lower()
            has_header = ('time' in head) or ('code' in head)
            col = pd.read_csv(mp, names=self._TB_CSV_COLS, header=0 if has_header else None,
                              usecols=['code'], dtype={'code': str})
            codes = frozenset(col['code'].astype(str))
            with self._tb_day_codes_lock:
                self._tb_day_codes_cache[key] = codes
                while len(self._tb_day_codes_cache) > self._tb_day_codes_max:
                    self._tb_day_codes_cache.pop(next(iter(self._tb_day_codes_cache)))
            return codes
        except Exception as e:
            logger.debug(f"[get_klines] #13 码集解析失败（不跳过该文件） {mp}: {e}")
            return None

    def _tb_candidates(self, codes, market, freq, start_time, end_time):
        """窗口内各 timebased 日文件里出现过的目标码（码集备忘 O(1) 判定）。

        返回空列表 = 目标码在窗口内任何日文件里都没有数据（未上市新股/换码前的
        新代码段），调用方据此跳过 #13 整表解析。预检自身异常或窗口过长时返回
        全部目标码（退回原 #13 行为，不拦截）。
        """
        try:
            cl = [codes] if isinstance(codes, str) else list(codes or [])
            if not cl:
                return []
            s0, e1 = pd.Timestamp(start_time), pd.Timestamp(end_time)
            if s0 is None or e1 is None or (e1 - s0).days > 400:
                return cl
            base = os.path.join(self.project_path, 'data', 'market', 'kline',
                                'timebased', market, freq)
            if not os.path.isdir(base):
                return []
            want, found = set(cl), set()
            d, end_n = s0.normalize(), e1.normalize() + pd.Timedelta(days=1)
            while d <= end_n:
                mp = self._resolve_tb_day_file(
                    os.path.join(base, f"{d.year}", f"{d.month:02d}", f"{d.day:02d}"), market)
                if mp is not None:
                    codes_in_file = self._tb_day_codes(mp)
                    if codes_in_file:
                        found |= want & codes_in_file
                        if want <= found:
                            break
                d += pd.Timedelta(days=1)
            return sorted(found)
        except Exception as e:
            logger.debug(f"[get_klines] #13 码集预检失败（退回原路径）: {e}")
            return [codes] if isinstance(codes, str) else list(codes or [])

    def _tb_record_missing(self, codes, tb, market, freq, adj_type, start_time, end_time):
        """#13 回退后仍无数据的代码 → 窗口「完整覆盖」的月份记入月负缓存。

        与回写路径同语义（_write_back_to_cache 的负缓存记录）；单日/部分窗口不登记
        （单日查不到 ≠ 整月无数据，停牌股次日照常交易）。之后同码同月查询在
        _get_from_cache 覆盖校验即被判「已知缺」，不再进 #13 分支。
        """
        try:
            cl = [codes] if isinstance(codes, str) else list(codes or [])
            got = set() if tb is None or tb.empty else set(tb.index.get_level_values('code').unique())
            still = [c for c in cl if c not in got]
            if not still:
                return
            s0, e1 = pd.Timestamp(start_time), pd.Timestamp(end_time)
            if pd.isna(s0) or pd.isna(e1):
                return
            cur = s0.normalize().replace(day=1)
            with self._kline_cache_lock:
                while cur <= e1:
                    m_end = (cur + pd.offsets.MonthEnd(0)).normalize() + pd.Timedelta(hours=23, minutes=59, seconds=59)
                    if s0 <= cur and e1 >= m_end:
                        key = self._kline_cache_key(market, freq, adj_type, cur.strftime('%Y-%m'))
                        neg = self._cache_missing_codes.setdefault(key, set())
                        neg.update(still)
                        cached = self.kline_cache.get(key)
                        if cached is not None and len(cached):
                            neg -= set(cached.index.get_level_values('code').unique())
                    cur = cur + pd.offsets.MonthBegin(1)
        except Exception as e:
            logger.debug(f"[get_klines] #13 负缓存登记失败（不影响主流程）: {e}")

    _TB_CSV_COLS = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']

    def _klines_from_timebased_files(self, codes, market, freq, start_time, end_time, fields=None):
        """#13：timebased 日目录直读（data_interface 空时的回退）。

        日历日遍历 {project}/data/market/kline/timebased/{market}/{freq}/年/月/日/，
        只读存在目录；表头嗅探（iquant 源带表头 vs tushare 源无）；文件名
        {market}_kline_merged.csv → glob 任意 {market}_kline_*.csv 多形态。
        返回 MultiIndex(time,code) DataFrame；无数据返回 None。
        """
        import glob as _glob
        try:
            base = os.path.join(self.project_path, 'data', 'market', 'kline',
                                'timebased', market, freq)
            if not os.path.isdir(base):
                return None
            s0 = pd.Timestamp(start_time) if start_time else None
            e1 = pd.Timestamp(end_time) if end_time else None
            if s0 is None or e1 is None:
                return None
            cl = [codes] if isinstance(codes, str) else list(codes or [])
            frames = []
            d = s0.normalize()
            end_n = e1.normalize() + pd.Timedelta(days=1)
            while d <= end_n:
                dp = os.path.join(base, f"{d.year}", f"{d.month:02d}", f"{d.day:02d}")
                if os.path.isdir(dp):
                    mp = self._resolve_tb_day_file(dp, market)
                    if mp:
                        try:
                            # 【S2 修复 2026-12-12】码集备忘：目标码都不在该日文件里 → 跳过解析
                            _in_file = self._tb_day_codes(mp)
                            if _in_file and cl and not (set(cl) & _in_file):
                                d += pd.Timedelta(days=1)
                                continue
                            with open(mp) as fh:
                                head = fh.readline().lower()
                            has_header = ('time' in head) or ('code' in head)
                            m_df = pd.read_csv(
                                mp, names=self._TB_CSV_COLS,
                                header=0 if has_header else None)
                            if cl:
                                m_df = m_df[m_df['code'].isin(cl)]
                            if not m_df.empty:
                                m_df['time'] = pd.to_datetime(
                                    m_df['time']).dt.tz_localize(None)
                                frames.append(m_df)
                        except Exception:
                            pass
                d += pd.Timedelta(days=1)
            if not frames:
                return None
            df = pd.concat(frames, ignore_index=True)
            df = df[(df['time'] >= s0) & (df['time'] <= e1)]
            if df.empty:
                return None
            # fields 过滤须始终保留 time/code（真凶实证：默认五字段不含它们，
            # df[avail] 丢列后 set_index KeyError 被 except 吞成静默 None）
            keep = [f for f in (fields or self._TB_CSV_COLS) if f in df.columns]
            for k in ('time', 'code'):
                if k in df.columns and k not in keep:
                    keep.append(k)
            return df[keep].set_index(['time', 'code']).sort_index()
        except Exception as e:
            logger.debug(f"[get_klines] #13 timebased 回退失败: {e}")
            return None

    def get_klines(self, codes: Union[str, List[str]], freq: str = '1d',
                  start_time: Union[str, datetime] = None, end_time: Union[str, datetime] = None,
                  fields: List[str] = None, adj_type: str = 'none') -> pd.DataFrame:
        """获取K线数据

        Args:
            codes: 股票代码或代码列表
            freq: 数据频率
            start_time: 开始时间
            end_time: 结束时间（会被限制为不超过回测当前时间）
            fields: 需要的字段列表
            adj_type: 复权类型 ('none': 不复权, 'front': 前复权, 'back': 后复权)

        Returns:
            pd.DataFrame: K线数据，MultiIndex(time, code)

        Note:
            会自动限制end_time不超过回测当前时间，防止未来函数
        """
        # 【性能诊断】计时
        import time as _time
        _t0 = _time.perf_counter()

        if fields is None:
            fields = ['open', 'high', 'low', 'close', 'volume']

        # freq 缺省=回测频率（A2）
        if freq is None:
            freq = (self.context.get('settings', {}).get('freq')
                    if self.context else None) or '1d'

        market = self._get_market_from_context()

        # 获取回测当前时间作为硬性上限
        backtest_time = self._get_backtest_time()

        # 【end语义修复】纯日期的 end_time（如 '2020-05-14'）解析为当日 00:00，
        # 早于日线 bar 时间戳（09:30/15:00），会把"当日"bar 永久排除——策略
        # 查"截至昨日"时实际拿到的是截至前日（T-1 信号变 T-2）。补到当日末尾，
        # 防未来由下方 backtest_time 截断保证。
        try:
            if end_time is not None:
                _end_pd = pd.Timestamp(end_time)
                if _end_pd == _end_pd.normalize():
                    end_time = _end_pd + pd.Timedelta(hours=23, minutes=59, seconds=59)
        except Exception:
            pass

        # 限制 end_time 不超过回测当前时间（加缓冲避免双重截断丢K线）
        if backtest_time and end_time:
            # 添加1个bar的缓冲，避免 end_time 截断 + _filter_future_data 双重过滤
            # 导致 backtest_time 处的K线因数据加载的exclusive边界而丢失
            if freq and freq.endswith('m'):
                buffer = pd.Timedelta(minutes=int(freq[:-1]))
            else:
                buffer = pd.Timedelta(hours=1)
            end_time = self._min_time(end_time, backtest_time + buffer)
            logger.debug(f"[时间约束] 限制end_time <= {backtest_time}")

        # 扩展 start_time 以提供盘前"最近一根完整K线"功能
        # 策略在盘前（如09:00）查询分钟线时，当天数据尚未生成（09:30开始）
        # 对于分钟线，回溯1天确保包含前一交易日的收盘K线
        # 对于日线，回溯2天确保包含前一交易日的K线
        if backtest_time and freq:
            if freq.endswith('m'):
                lookback_start = backtest_time - pd.Timedelta(days=1)
            elif freq.endswith('d'):
                lookback_start = backtest_time - pd.Timedelta(days=2)
            else:
                lookback_start = backtest_time - pd.Timedelta(days=1)
            # start_time为None或晚于lookback时，扩展到lookback_start
            if start_time is None or pd.to_datetime(start_time) > lookback_start:
                logger.debug(f"[时间约束] 扩展start_time至{lookback_start}以提供盘前数据")
                start_time = lookback_start

        logger.debug(f"[DataCenter] get_klines调用: market={market}, freq={freq}, "
                   f"codes_count={len(codes) if isinstance(codes, list) else 1}, "
                   f"start={start_time}, end={end_time}")

        # 检查频率是否支持
        if freq not in self.supported_frequencies:
            logger.warning(f"不支持的频率: {freq}, 将使用1m数据进行聚合")
            # 如果请求的频率不是1m，则从1m数据聚合
            if freq != '1m':
                return self._aggregate_klines(codes, '1m', freq, start_time, end_time, fields, adj_type)

        # 【新增】先检查预加载缓存
        cached_result = self._get_from_cache(codes, market, freq, start_time, end_time, fields,
                                           adj_type=adj_type)
        if cached_result is not None:
            # 【性能优化】改为debug级别，避免高频IO
            logger.debug(f"[DataCenter] 从缓存获取数据: shape={cached_result.shape}")
            # 仍然需要过滤未来数据
            filtered = self._filter_future_data(cached_result, backtest_time, freq=freq)
            logger.debug(f"[缓存] get_klines缓存命中: {len(filtered)}行")
            # 【性能诊断】
            _dt = _time.perf_counter() - _t0
            _key = 'get_klines(monthly_cache)'
            if _key not in self._perf_api_timings:
                self._perf_api_timings[_key] = [0.0, 0]
            self._perf_api_timings[_key][0] += _dt
            self._perf_api_timings[_key][1] += 1
            return self._normalize_return_codes(filtered, codes)

        logger.debug(f"[缓存] get_klines缓存未命中: {market} {freq} codes={codes[:3] if isinstance(codes, list) else codes} start={start_time} end={end_time}")

        # 【性能优化】月度缓存miss时，对1m频率尝试日级缓存
        # 【S3 修复 2026-12-11】复权请求跳过日级缓存分支：_get_or_load_daily_klines
        # 只按原始价加载（不传 adj_type、不按口径分键），复权请求走它会静默返回
        # 未复权价——跳过，落到下方 data_interface 链路（带 adj_type）。
        if freq == '1m' and not self._adj_skips_fast_path(adj_type, market):
            daily_result = self._get_or_load_daily_klines(
                codes, market, freq, backtest_time or pd.Timestamp.now(), fields
            )
            if daily_result is not None and not daily_result.empty:
                # 按请求的时间范围截取
                try:
                    if isinstance(start_time, str):
                        start_time_pd = pd.to_datetime(start_time)
                    else:
                        start_time_pd = pd.Timestamp(start_time) if start_time else None
                    if isinstance(end_time, str):
                        end_time_pd = pd.to_datetime(end_time)
                    else:
                        end_time_pd = pd.Timestamp(end_time) if end_time else None

                    time_level = daily_result.index.get_level_values('time')
                    if start_time_pd and end_time_pd:
                        mask = (time_level >= start_time_pd) & (time_level <= end_time_pd)
                        sliced = daily_result[mask]
                    elif end_time_pd:
                        sliced = daily_result[time_level <= end_time_pd]
                    else:
                        sliced = daily_result

                    if not sliced.empty:
                        filtered = self._filter_future_data(sliced, backtest_time, freq=freq)
                        # 【性能诊断】
                        _dt = _time.perf_counter() - _t0
                        _key = 'get_klines(daily_cache)'
                        if _key not in self._perf_api_timings:
                            self._perf_api_timings[_key] = [0.0, 0]
                        self._perf_api_timings[_key][0] += _dt
                        self._perf_api_timings[_key][1] += 1
                        return self._normalize_return_codes(filtered, codes)
                except Exception as e:
                    logger.debug(f"[get_klines] 日级缓存截取失败，回退到data_interface: {e}")

        # 缓存未命中，使用统一数据接口获取K线数据
        # 【性能诊断】辅助函数：记录 data_interface 路径耗时
        def _record_klines_perf():
            _dt = _time.perf_counter() - _t0
            _key = 'get_klines(data_interface)'
            if _key not in self._perf_api_timings:
                self._perf_api_timings[_key] = [0.0, 0]
            self._perf_api_timings[_key][0] += _dt
            self._perf_api_timings[_key][1] += 1

        # 对期货代码进行标准化（添加交易所后缀），确保与数据文件名匹配
        query_codes = codes
        if market == 'cn_future':
            query_codes = [_normalize_future_code(code) if isinstance(code, str) else code for code in codes]
            logger.debug(f"[DataCenter] 期货代码标准化: {codes[:3]} -> {query_codes[:3]}")

        # 【S4 配套修复 2026-12-11】月缓存快照完整性。
        # DataInterface.get_klines 现按请求时间精确裁剪（S4），而本函数把加载结果原样
        # 回写月缓存（_write_back_to_cache——「缓存应含完整数据，返回策略前再
        # _filter_future_data」）。若加载窗口右端停在回测时刻（end_time 已被钳到
        # backtest_time+1bar），回写的月缓存在回测当日就截断在首查时刻；月缓存自愈
        # 只按【日期粒度】判定（同日不触发），同日更晚的宽窗口查询命中月缓存即丢中间
        # bar（实测 1m 复权：10:13 首查后 11:00 再查只到 10:13，丢 10:14~10:59）。
        # 修复：加载窗口右端落在回测当日时扩到当日末尾——月缓存对「回测当日」始终是
        # 完整快照（与预加载/修复前整天加载语义一致），历史日仍享受 S4 精确裁剪。
        # 返回给策略前仍由下方 _filter_future_data 按 backtest_time 截断，无未来函数。
        load_end = end_time
        try:
            if backtest_time is not None and end_time is not None:
                _e = pd.Timestamp(end_time)
                if _e.date() == pd.Timestamp(backtest_time).date():
                    load_end = (_e.normalize() + pd.Timedelta(days=1)
                                - pd.Timedelta(seconds=1)).strftime('%Y-%m-%d %H:%M:%S')
        except Exception as _ee:
            logger.debug(f"[get_klines] 加载窗口右端扩展失败(用原窗口): {_ee}")

        result = self.data_interface.get_klines(
            codes=query_codes,
            market=market,
            freq=freq,
            start_date=start_time,
            end_date=load_end,
            fields=fields,
            adj_type=adj_type,
            use_cache=True
        )

        # 【性能优化】改为debug级别
        logger.debug(f"[DataCenter] get_klines返回: shape={result.shape if not result.empty else 'empty'}, "
                   f"empty={result.empty}")

        # 目标 codes 覆盖判定（#13）：空结果，或返回了数据但请求 codes 全部
        # 缺失（data_interface 可能返回全市场 df 非空但无目标 code——cn_option
        # 实证形态，空分支判断会漏掉）都视为未命中。
        _cl = [query_codes] if isinstance(query_codes, str) else list(query_codes or [])
        _have = set()
        if not result.empty:
            try:
                _names = getattr(result.index, 'names', None) or []
                if 'code' in _names:
                    _have = set(result.index.get_level_values('code').unique())
                elif 'code' in getattr(result, 'columns', []):
                    _have = set(result['code'].unique())
            except Exception:
                pass
        if result.empty or (_cl and not (set(_cl) & _have)):
            display_codes = query_codes[:3] if isinstance(query_codes, list) else query_codes
            logger.debug(f"[DataCenter] ⚠️ 返回空DataFrame！参数: codes={display_codes}, "
                         f"start={start_time}, end={end_time}")
            # 【engine-gaps #13 完整修复 2026-10-30】timebased 日文件回退：data_interface
            # 路径（codebased parquet 优先）对 timebased-only 标的（cn_option
            # 10008793.SHO 实证：parquet 无、日文件在货 136 日）返回空——直读
            # timebased 日目录（逻辑与 bt host _load_klines_timebased 对齐：表头
            # 嗅探[iquart 带表头 vs tushare 无] + 文件名 merged→glob 多形态）。
            # 只在空结果时触发，正常标的不进此路径；结果写回月缓存后续零成本。
            # 【S2 修复 2026-12-12】先做码集预检：目标码在窗口内任何日文件里都没出现
            # （未上市新股/换码前的新代码段）→ 不解析大文件，直接判无数据；只有确实
            # 出现在日文件里的码才进 #13 整表读取（原用例形态不变）。
            _probe = self._tb_candidates(query_codes, market, freq, start_time, load_end)
            tb = None
            if _probe:
                tb = self._klines_from_timebased_files(
                    _probe, market, freq, start_time, load_end, fields)
            else:
                logger.info(f"[get_klines] #13 码集预检：{len(_cl)} 个目标码在窗口内日文件"
                            f"均无数据，跳过整表解析 codes={display_codes}")
            if tb is not None and not tb.empty:
                logger.info(f"[get_klines] #13 timebased 日文件回退命中: "
                            f"{len(tb)} 行 codes={display_codes}")
                result = tb
                self._write_back_to_cache(result, market, freq, requested_codes=query_codes,
                                          adj_type=adj_type)
            # 【S2 修复】回退后仍无数据的代码：窗口完整覆盖的月份记入月负缓存——
            # 此前「全空 → #13 → 仍空 → 不留任何痕迹」，同码每次查询都重来一遍
            # （月预加载逐码触发，每个死代码 ≈ 21 个日文件 × 0.51s）。
            self._tb_record_missing(query_codes, tb, market, freq, adj_type,
                                    start_time, load_end)

        # 【O1优化】将加载的数据写回月度缓存，避免后续重复从磁盘加载
        # 注意：使用未过滤的result，因为缓存应包含完整月份数据；回写键按本次取数的
        # 复权口径隔离（B02），否则复权结果会污染撮合用的原始价月缓存
        if not result.empty:
            self._write_back_to_cache(result, market, freq, requested_codes=query_codes,
                                      adj_type=adj_type)

        # 双重保险：过滤可能超过回测时间的数据
        filtered = self._filter_future_data(result, backtest_time, freq=freq)
        if filtered.empty and not result.empty:
            # 盘前场景：所有加载数据都在backtest_time之后（如09:20查询，数据从09:30开始）
            # 尝试回溯加载前一个交易日的数据
            if backtest_time and freq and freq.endswith('m'):
                retry_start = (backtest_time - pd.Timedelta(days=5)).strftime('%Y-%m-%d 00:00:00')
                retry_end = backtest_time.strftime('%Y-%m-%d 23:59:59')
                try:
                    retry_result = self.data_interface.get_klines(
                        codes=query_codes, market=market, freq=freq,
                        start_date=retry_start, end_date=retry_end,
                        fields=fields, adj_type=adj_type, use_cache=True
                    )
                    # 【O1优化】盘前回退数据也写回缓存
                    if not retry_result.empty:
                        self._write_back_to_cache(retry_result, market, freq,
                                                  requested_codes=query_codes,
                                                  adj_type=adj_type)
                    retry_filtered = self._filter_future_data(retry_result, backtest_time, freq=freq)
                    if not retry_filtered.empty:
                        logger.info(f"[get_klines] 盘前回退成功: 获取到{len(retry_filtered)}行历史K线")
                        _record_klines_perf()
                        return self._normalize_return_codes(retry_filtered, codes)
                except UserFacingError:
                    raise   # 【v20 B174】行情文件读不出来：不能再往下算
                except Exception as e:
                    logger.debug(f"[get_klines] 盘前回退查询失败: {e}")

            # 【v19 R6 2026-12-16】原来这里对所有频率一律「返回窗口里的首根 K 线作为参考」——注释自己也写着
            # 「包含约 10-30 分钟的前瞻」。在日线上远不止 10-30 分钟：start_time 缺省会扩到「回测时刻 - 2 个自然日」，
            # 周一 / 节后早盘这个窗口里只有当日这一根 bar，过滤后为空，于是把**当日收盘价**在 09:00 交给了策略
            # （实证：周一 09:00 get_klines 返回当日 15:00 的 bar）。分钟线同理：窗口里首根在回测时刻之后就是未来 bar。
            # S2 修复已经把 get_quotes 三条路径的「首根回退」删掉，这里是对应的最后一处。
            # 现在：日线再向前多取 12 天（跨过周末 / 长假）过滤后返回；仍无可见数据就返回空，不再拿未来 bar 顶替。
            if backtest_time and not result.empty and freq and freq.endswith('d'):
                try:
                    retry_start = (backtest_time - pd.Timedelta(days=12)).strftime('%Y-%m-%d 00:00:00')
                    retry_end = backtest_time.strftime('%Y-%m-%d 23:59:59')
                    retry_result = self.data_interface.get_klines(
                        codes=query_codes, market=market, freq=freq,
                        start_date=retry_start, end_date=retry_end,
                        fields=fields, adj_type=adj_type, use_cache=True
                    )
                    if not retry_result.empty:
                        self._write_back_to_cache(retry_result, market, freq,
                                                  requested_codes=query_codes,
                                                  adj_type=adj_type)
                    retry_filtered = self._filter_future_data(retry_result, backtest_time, freq=freq)
                    if not retry_filtered.empty:
                        logger.info(f"[get_klines] 日线盘中回退: 取到 {len(retry_filtered)} 行已收盘的历史 K 线")
                        _record_klines_perf()
                        return self._normalize_return_codes(retry_filtered, codes)
                except UserFacingError:
                    raise   # 【v20 B174】行情文件读不出来：不能再往下算
                except Exception as e:
                    logger.debug(f"[get_klines] 日线盘中回退查询失败: {e}")

            logger.warning(f"[get_klines] 过滤后数据为空，不返回未来 bar！原始shape={result.shape}, backtest_time={backtest_time}")
        _record_klines_perf()
        return self._normalize_return_codes(filtered, codes)
    
    def _aggregate_klines(self, codes: Union[str, List[str]], source_freq: str, target_freq: str,
                         start_time: Union[str, datetime] = None, end_time: Union[str, datetime] = None,
                         fields: List[str] = None, adj_type: str = 'none') -> pd.DataFrame:
        """从低频数据聚合到高频数据
        
        Args:
            codes: 股票代码或代码列表
            source_freq: 源频率
            target_freq: 目标频率
            start_time: 开始时间
            end_time: 结束时间
            fields: 需要的字段列表
            adj_type: 复权类型
            
        Returns:
            pd.DataFrame: 聚合后的K线数据
        """
        # 获取1m数据 - 通过get_klines利用预加载缓存
        market = self._get_market_from_context()

        df_1m = self.get_klines(
            codes=codes,
            freq=source_freq,
            start_time=start_time,
            end_time=end_time,
            fields=fields,
            adj_type=adj_type
        )
        
        if df_1m.empty:
            return df_1m
        
        # 计算聚合规则
        if target_freq == '30m':
            rule = '30T'
        elif target_freq == '120m':
            rule = '120T'
        elif target_freq == '1d':
            rule = '1D'
        else:
            logger.warning(f"不支持的目标频率: {target_freq}")
            return df_1m
        
        # 聚合数据
        agg_dict = {}
        for field in fields:
            if field in ['open']:
                agg_dict[field] = 'first'
            elif field in ['high']:
                agg_dict[field] = 'max'
            elif field in ['low']:
                agg_dict[field] = 'min'
            elif field in ['close']:
                agg_dict[field] = 'last'
            elif field in ['volume', 'amount']:
                agg_dict[field] = 'sum'
            else:
                agg_dict[field] = 'mean'
        
        # 按时间和代码分组聚合
        df_agg = df_1m.groupby([pd.Grouper(level=0, freq=rule), pd.Grouper(level=1)]).agg(agg_dict)
        
        return df_agg
    
    def save_factors(self, df_factors, factor_list, market=None, freq='1d',
                      factor_type='matrix', **kwargs) -> bool:
        """保存因子数据到磁盘（转发 DataInterface.save_factors——策略「本地缺失→
        实时计算→回写复用」闭环的写侧；v21 探针实证原策略 API 无此绑定，
        因子管线只读不写。market 缺省取当前回测市场。）"""
        if market is None:
            market = self._get_market_from_context()
        try:
            return bool(self.data_interface.save_factors(
                df_factors, factor_list, market, freq, factor_type))
        except Exception as e:
            import logging
            logging.getLogger(__name__).warning(f'save_factors 失败: {e}')
            return False

    def get_factors(self, factor_names: Union[str, List[str]] = None, codes: Union[str, List[str]] = None,
                   freq: str = '1d', start_date: Union[str, datetime] = None,
                   end_date: Union[str, datetime] = None,
                   factor_list: Union[str, List[str]] = None,
                   **kwargs) -> pd.DataFrame:
        """获取因子数据 (matrix格式)

        Args:
            factor_names: 因子名称或名称列表
            codes: 股票代码列表，如果为None则获取所有
            freq: 数据频率
            start_date: 开始日期
            end_date: 结束日期
            factor_list: 因子名称或名称列表（兼容旧参数名，与factor_names等效）
        """
        # 兼容旧参数名 factor_list
        if factor_names is None and factor_list is not None:
            factor_names = factor_list
        if factor_names is None:
            return pd.DataFrame()

        market = self._get_market_from_context()

        result = self.data_interface.get_factors(
            factor_names=factor_names,
            codes=codes,
            market=market,
            freq=freq,
            start_date=start_date,
            end_date=end_date,
            factor_type='matrix',
            use_cache=True
        )

        # 防未来函数: 按 backtest_time 过滤(因子同样可能含当期/未来值, 如当日收盘才计算的因子)
        backtest_time = self._get_backtest_time()
        if backtest_time is not None and result is not None and not result.empty:
            result = self._filter_future_data(result, backtest_time, freq=freq)
        return result
    
    def get_trading_calendar(self, market: str = None, start_date=None, end_date=None, **kwargs) -> List[date]:
        """获取交易日历

        优先使用引擎已生成的完整日历（context['calendar']），
        避免策略API走DataInterface fallback导致结果不一致。
        当请求范围超出缓存日历时，自动补充DataInterface结果。

        Args:
            market: 市场名称（可选，默认使用当前回测市场）
            start_date: 开始日期（可选，不传则返回完整日历）
            end_date: 结束日期（可选，不传则返回完整日历）

        Returns:
            List[date]: 交易日期列表
        """
        if market is None:
            market = self._get_market_from_context()

        # 优先使用引擎已生成的完整日历
        cached_calendar = self.context.get('calendar') if self.context else None
        if cached_calendar:
            # engine calendar 是 datetime 列表，转为 date
            all_dates = [dt.date() if hasattr(dt, 'date') and callable(dt.date) else dt
                         for dt in cached_calendar]

            if not start_date and not end_date:
                # 不传日期，返回完整日历
                return list(all_dates)

            # 解析过滤边界
            sd = pd.to_datetime(start_date).date() if start_date else all_dates[0]
            ed = pd.to_datetime(end_date).date() if end_date else all_dates[-1]

            # 从缓存日历中过滤
            cached_result = [d for d in all_dates if sd <= d <= ed]

            # 检查请求范围是否超出缓存日历，需要补充
            cal_start = all_dates[0] if all_dates else None
            cal_end = all_dates[-1] if all_dates else None
            need_before = cal_start and sd < cal_start
            need_after = cal_end and ed > cal_end

            if not need_before and not need_after:
                # 请求范围完全在缓存内
                return cached_result

            # 部分超出，补充缺失段
            supplement = []
            try:
                supplement = self.data_interface.get_trading_calendar(
                    market=market, start_date=start_date, end_date=end_date,
                    use_cache=True
                )
            except Exception:
                pass

            if not supplement:
                return cached_result if cached_result else []

            # 合并去重
            merged = sorted(set(cached_result) | set(supplement))
            return merged

        # fallback: 无缓存日历，走DataInterface
        return self.data_interface.get_trading_calendar(
            market=market,
            start_date=start_date,
            end_date=end_date,
            use_cache=True
        )
    
    def get_corporate_actions(self, date, market):
        """获取指定日期的公司行为数据

        Args:
            date: 日期
            market: 市场名称

        Returns:
            List[Dict]: 公司行为事件列表
        """
        try:
            logger.info(f"[DataCenter] get_corporate_actions调用: date={date}, market={market}")
            # 使用统一数据接口获取公司行为数据
            corporate_actions = self.data_interface.get_corporate_actions(
                market=market,
                query_date=date,
                use_cache=True
            )

            logger.info(f"[DataCenter] get_corporate_actions返回: {len(corporate_actions)}条记录")
            return corporate_actions

        except Exception as e:
            logger.error(f"获取公司行为数据失败: {e}")
            return []
    
    def _get_backtest_time(self) -> Optional[datetime]:
        """获取回测当前时间

        Returns:
            回测当前时间，如果context未设置则返回None
        """
        if self.context:
            return self.context.get('current_dt')
        return None

    def _min_time(self, t1: Union[str, datetime], t2: datetime) -> datetime:
        """比较两个时间，返回较小的（较早的）

        Args:
            t1: 时间1（可能是str或datetime）
            t2: 时间2（datetime）

        Returns:
            较早的时间（datetime类型）
        """
        # 统一转换为datetime进行比较
        if isinstance(t1, str):
            # 尝试常见格式，避免警告
            import warnings
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                t1 = pd.to_datetime(t1, errors='coerce')
        if isinstance(t2, str):
            import warnings
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                t2 = pd.to_datetime(t2, errors='coerce')

        return min(t1, t2)

    def _get_daily_close_time(self) -> Optional[str]:
        """获取当前市场的日线收盘时刻（'HH:MM:SS'），用于日线收盘守卫。

        来源：MARKET_CONFIG[market]['daily_close_time']（cn 15:00 / hk、us 16:00 /
        crypto 23:59:59）。取不到时返回 None（不启用守卫，保持旧行为）。
        """
        cached = getattr(self, '_daily_close_time_cache', None)
        if cached is not None:
            return cached if cached != '' else None
        close_t = None
        try:
            from finhack.library.market_context import get_market_config
            market = self._get_market_from_context()
            if market:
                val = get_market_config(market).get('daily_close_time')
                if val:
                    close_t = str(val)
                    if len(close_t) == 5:  # 'HH:MM' -> 'HH:MM:SS'
                        close_t += ':00'
        except Exception as e:
            logger.debug(f"[时间约束] 获取日线收盘时刻失败: {e}")
        self._daily_close_time_cache = close_t or ''
        return close_t

    def _normalize_return_index(self, df, codes):
        """【D3】quotes 出口 index 归一为请求形态（单 index 版）。"""
        try:
            if df is None or df.empty:
                return df
            req = list(dict.fromkeys(str(c) for c in codes)) if not isinstance(codes, str) else [codes]
            req_bases = {c.split('.')[0]: c for c in req if '.' in str(c)}
            if not req_bases:
                return df
            new_idx = [req_bases.get(str(c).split('.')[0], c) for c in df.index]
            if list(new_idx) != list(df.index):
                df = df.copy()
                df.index = pd.Index(new_idx, name=df.index.name or 'code')
            return df
        except Exception:
            return df

    @staticmethod
    def _normalize_return_codes(df: pd.DataFrame, codes) -> pd.DataFrame:
        """【D3 API 出口归一 2026-10-29】返回数据的 code 归一为请求形态。

        背景：数据源 code 形态与请求可能不同（期货 ZN2611.SHFE 全称 vs
        策略 ZN2611.SHF 缩写；hk 双格式）——策略按请求 code 查行 miss
        （v7/px_diag 实锤）。契约：请求什么形态返回什么形态。base 匹配
        同撮合层 _match_quote_symbols 语义；请求 code 无后缀或数据侧无
        可映射项时原样保留（零风险回退）。
        """
        try:
            if df is None or df.empty or not isinstance(df.index, pd.MultiIndex):
                return df
            if 'code' not in df.index.names:
                return df
            req = list(dict.fromkeys(str(c) for c in codes)) if not isinstance(codes, str) else [codes]
            req_bases = {c.split('.')[0]: c for c in req if '.' in str(c)}
            if not req_bases:
                return df
            code_level = df.index.get_level_values('code').astype(str)
            data_bases = code_level.str.split('.').str[0]
            # 数据侧 code 与请求形态不一致且 base 可映射 → 重写
            need = (~code_level.isin(req)) & data_bases.isin(req_bases.keys())
            if not need.any():
                return df
            new_codes = [req_bases.get(b, c) for b, c in zip(data_bases[need], code_level[need])]
            mapper = dict(zip(code_level[need].unique(),
                              [req_bases[data_bases[need][list(code_level[need].unique()).index(c)]]
                               for c in code_level[need].unique()]))
            df = df.copy()
            idx = df.index
            codes_new = [mapper.get(c, c) for c in idx.get_level_values('code').astype(str)]
            other = [i for i, n in enumerate(idx.names) if n != 'code']
            if len(other) == 1:
                df.index = pd.MultiIndex.from_arrays(
                    [idx.get_level_values(other[0]), codes_new],
                    names=[idx.names[other[0]], 'code'])
            else:
                arrays = [idx.get_level_values(n) if n != 'code' else codes_new
                          for n in idx.names]
                df.index = pd.MultiIndex.from_arrays(arrays, names=idx.names)
            return df
        except Exception:
            return df

    def _filter_future_data(self, df: pd.DataFrame, backtest_time: Optional[datetime],
                            freq: str = None) -> pd.DataFrame:
        """过滤超过回测时间的数据（防止未来函数）

        注意：
        - 对于 get_klines 返回的 MultiIndex(time, symbol) 数据，进行时间过滤
        - 对于 get_quotes 返回的 index=symbol 数据，跳过过滤（无时间维度）
        - 日线(freq=*d)额外施加"收盘前当日bar不可见"守卫：当日bar在回测时刻
          未过市场收盘时刻(daily_close_time)前视为未来数据。撮合/收盘事件
          发生在收盘时刻之后，仍可见当日bar，保持"当日收盘价成交"语义。

        Args:
            df: 数据DataFrame
            backtest_time: 回测当前时间
            freq: 数据频率（日线时启用收盘守卫）

        Returns:
            过滤后的DataFrame
        """
        if backtest_time is None or df.empty:
            return df

        # 处理MultiIndex (time, symbol) 的情况
        if isinstance(df.index, pd.MultiIndex):
            time_index = df.index.get_level_values(0)
        else:
            time_index = df.index

        # 检查是否为时间索引：如果不是 datetime 类型，尝试转换
        # 如果已经是 datetime 类型，直接使用
        if not isinstance(time_index, pd.DatetimeIndex):
            # 尝试转换为 datetime
            try:
                # 智能处理多种时间格式
                if time_index.dtype in ['int64', 'int32', 'int16', 'float64', 'float32']:
                    # 可能是Unix时间戳（秒或毫秒）或YYYYMMDD格式
                    # 尝试Unix时间戳（先尝试秒，再尝试毫秒）
                    import warnings
                    with warnings.catch_warnings():
                        warnings.simplefilter("ignore")

                        # 首先尝试Unix时间戳（秒）
                        converted = pd.to_datetime(time_index, unit='s', errors='coerce')
                        # 检查转换是否成功（不是NaT）
                        if converted.isna().all():
                            # 如果秒级失败，尝试毫秒级
                            converted = pd.to_datetime(time_index, unit='ms', errors='coerce')
                        # 如果时间戳都失败，尝试YYYYMMDD格式
                        if converted.isna().all():
                            converted = pd.to_datetime(time_index.astype(str), format='%Y%m%d', errors='coerce')

                        # 如果全部成功，使用转换后的时间
                        if not converted.isna().all():
                            time_index = converted
                        else:
                            # 转换失败，可能是股票代码索引，直接返回
                            return df
                else:
                    # 字符串或其他格式，让pandas自动推断
                    import warnings
                    with warnings.catch_warnings():
                        warnings.simplefilter("ignore")
                        time_index = pd.to_datetime(time_index, errors='coerce', infer_datetime_format=True)
                    # 如果转换后全部是NaT，说明不是时间格式，直接返回
                    if time_index.isna().all():
                        return df
            except Exception:
                # 转换失败：可能是股票代码索引（get_quotes 的返回结果）
                # 这种情况不需要时间过滤，直接返回
                return df

        # 转换backtest_time以匹配index的时区（如果有）
        if hasattr(time_index, 'tz') and time_index.tz is not None:
            if backtest_time.tzinfo is None:
                backtest_time = backtest_time.tz_localize(time_index.tz)
            else:
                backtest_time = backtest_time.tz_convert(time_index.tz)

        # 过滤未来数据
        # 使用pd.to_datetime确保backtest_time也是datetime类型
        backtest_time_dt = pd.to_datetime(backtest_time)

        # 过滤时也要处理NaT（无效时间）
        valid_time_mask = time_index.notna()
        # 严格小于: 不返回 backtest_time 当根 bar(防未来函数)。
        # 1m: 策略在分钟M只能看到≤M-1的数据, 当根M的收盘价要到M+1才可见(配合撮合1分钟延迟)。
        price_filter_mask = time_index < backtest_time_dt
        mask = valid_time_mask & price_filter_mask

        # 日线收盘守卫：当日 bar 在回测时刻未过市场收盘时刻前不可见。
        # 此前严格<对 1d 无效（bar时间戳为开盘时刻，盘中任意时刻都<回测时刻），
        # 策略 09:35 即可看到当日 close 并以此成交——引擎级未来函数（bugverify v1 实锤）。
        if freq and str(freq).endswith('d'):
            close_t = self._get_daily_close_time()
            if close_t:
                bt_t = backtest_time_dt.strftime('%H:%M:%S')
                if bt_t < close_t:
                    # 收盘事件窗口容差：部分市场（如 hk）的日线撮合事件挂在
                    # 收盘时刻前一分钟（15:59 vs 16:00），距收盘 ≤60s 视为收盘后放行
                    _delta = (pd.Timestamp(f'2000-01-01 {close_t}')
                              - pd.Timestamp(f'2000-01-01 {bt_t}'))
                    in_close_window = _delta <= pd.Timedelta(seconds=60)
                    if not in_close_window:
                        same_day = time_index.normalize() == backtest_time_dt.normalize()
                        if same_day.any():
                            mask = mask & ~same_day
                            logger.debug(f"[时间约束] 日线收盘守卫: 回测时刻{bt_t}早于收盘{close_t}，"
                                        f"过滤当日bar {int(same_day.sum())}条")
        filtered = df[mask]

        # 记录被过滤的数据量
        filtered_count = len(df) - len(filtered)
        if filtered_count > 0:
            logger.debug(f"[时间约束] 过滤了 {filtered_count} 条未来数据 "
                        f"(backtest_time={backtest_time})")

        # 如果所有数据都被过滤，且原本有数据，记录警告
        if len(df) > 0 and len(filtered) == 0:
            # 输出调试信息
            if hasattr(time_index, 'min'):
                min_time = time_index.min()
                max_time = time_index.max()
                logger.warning(f"[时间约束] 所有数据被过滤！原始数据量: {len(df)}, "
                            f"时间范围: {min_time} - {max_time}, "
                            f"backtest_time={backtest_time_dt}, "
                            f"索引类型: {type(time_index)}, "
                            f"索引dtype: {time_index.dtype}")
                # 输出前几行数据用于调试
                logger.warning(f"[时间约束] DataFrame前几行:\n{df.head(3)}")

        return filtered

    def _get_market_from_context(self) -> str:
        """从context获取当前市场"""
        if self.context:
            return self.context.get('settings', {}).get('market', 'cn_stock')
        return self.market
    
    def stop(self):
        """停止数据中心"""
        # 清理数据接口缓存
        self.data_interface.clear_cache()

        logger.info("数据中心已停止")

    def calculate_indicator(
        self,
        func: Callable,
        codes: Union[str, List[str]],
        freq: str = '1d',
        start_time: Union[str, datetime] = None,
        end_time: Union[str, datetime] = None,
        price_field: str = 'close',
        **kwargs
    ) -> pd.DataFrame:
        """通用talib技术指标计算函数

        Args:
            func: talib函数，如 talib.MACD, talib.RSI
            codes: 股票代码或代码列表
            freq: 数据频率
            start_time: 开始时间
            end_time: 结束时间
            price_field: 价格字段，默认 'close'，某些指标需要 'high', 'low', 'open'
            **kwargs: 传递给talib函数的参数

        Returns:
            pd.DataFrame: 指标数据，MultiIndex(time, symbol)

        Examples:
            # 计算MACD
            df = data_center.calculate_indicator(talib.MACD, ['000001.SZ'],
                                                 '1d', '2024-01-01', '2024-12-31',
                                                 fastperiod=12, slowperiod=26, signalperiod=9)

            # 计算RSI
            df = data_center.calculate_indicator(talib.RSI, ['000001.SZ'],
                                                 '1d', '2024-01-01', '2024-12-31',
                                                 timeperiod=14)

            # 计算ATR（需要high/low/close）
            df = data_center.calculate_indicator(talib.ATR, ['000001.SZ'],
                                                 '1d', '2024-01-01', '2024-12-31',
                                                 price_field='ohlc', timeperiod=14)
        """
        func_name = getattr(func, '__name__', str(func))

        # 获取数据
        fields = ['open', 'high', 'low', 'close'] if price_field == 'ohlc' else ['close']
        data_df = self.get_klines(codes, freq, start_time, end_time, fields)

        if data_df.empty:
            return pd.DataFrame()

        # 计算指标
        results = {}
        for symbol in data_df.index.get_level_values(1).unique():
            symbol_data = data_df.xs(symbol, level=1)

            try:
                if price_field == 'ohlc':
                    result = func(
                        symbol_data['high'].values.astype('float64'),
                        symbol_data['low'].values.astype('float64'),
                        symbol_data['open'].values.astype('float64'),
                        symbol_data['close'].values.astype('float64'),
                        **kwargs
                    )
                else:
                    prices = symbol_data['close'].values.astype('float64')
                    result = func(prices, **kwargs)

                # 处理结果
                if isinstance(result, tuple):
                    output_dict = {f'output_{i}': r for i, r in enumerate(result)}
                else:
                    output_dict = {'value': result}

                results[symbol] = pd.DataFrame(output_dict, index=symbol_data.index)

            except Exception as e:
                logger.warning(f"计算{func_name}失败 {symbol}: {str(e)}")
                continue

        if results:
            return pd.concat(results, names=['code'])
        return pd.DataFrame()

    # 保留旧方法以兼容
    def calculate_macd(self, codes: Union[str, List[str]], freq: str = '1d',
                      start_time: Union[str, datetime] = None, end_time: Union[str, datetime] = None,
                      fast_period: int = 12, slow_period: int = 26, signal_period: int = 9) -> pd.DataFrame:
        return self.calculate_indicator(talib.MACD, codes, freq, start_time, end_time,
                                       fastperiod=fast_period, slowperiod=slow_period, signalperiod=signal_period)

    def calculate_rsi(self, codes: Union[str, List[str]], freq: str = '1d',
                     start_time: Union[str, datetime] = None, end_time: Union[str, datetime] = None,
                     period: int = 14) -> pd.DataFrame:
        return self.calculate_indicator(talib.RSI, codes, freq, start_time, end_time, timeperiod=period)

    def calculate_bollinger_bands(self, codes: Union[str, List[str]], freq: str = '1d',
                                start_time: Union[str, datetime] = None, end_time: Union[str, datetime] = None,
                                period: int = 20, std_dev: float = 2.0) -> pd.DataFrame:
        return self.calculate_indicator(talib.BBANDS, codes, freq, start_time, end_time,
                                       timeperiod=period, nbdevup=std_dev, nbdevdn=std_dev)

    # ========================================================================
    # 资源清理方法
    # ========================================================================

    def close(self):
        """关闭数据中心，释放所有资源

        释放的资源包括：
        - 线程池
        - 缓存
        - 其他系统资源
        """
        try:
            # 关闭线程池
            if hasattr(self, 'preload_thread_pool') and self.preload_thread_pool is not None:
                self.preload_thread_pool.shutdown(wait=True)
                logger.info("数据预加载线程池已关闭")

            # 清空缓存
            if hasattr(self, 'kline_cache'):
                self.kline_cache.clear()
                logger.debug("K线缓存已清空")

            if hasattr(self, 'factor_cache'):
                self.factor_cache.clear()
                logger.debug("因子缓存已清空")

            if hasattr(self, '_parquet_meta_cache'):
                self._parquet_meta_cache.clear()
                logger.debug("Parquet元数据缓存已清空")

            if hasattr(self, '_trading_status'):
                self._trading_status.clear()
                logger.debug("交易状态已清空")

            if hasattr(self, 'preloaded_months'):
                self.preloaded_months.clear()
                logger.debug("预加载记录已清空")

            if hasattr(self, '_stale_reload_done'):
                self._stale_reload_done.clear()

            logger.info("数据中心已关闭，所有资源已释放")

        except Exception as e:
            logger.error(f"关闭数据中心时发生错误: {e}")

    def __del__(self):
        """析构函数，确保资源被释放"""
        try:
            self.close()
        except Exception:
            # 析构函数中忽略所有异常，避免Python警告
            pass

    def __enter__(self):
        """支持上下文管理器协议"""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """支持上下文管理器协议"""
        self.close()
        return False