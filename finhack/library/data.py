"""
统一数据接口 - 增强版

提供整个项目的数据访问能力，包括K线数据、因子数据、参考数据等
支持高性能缓存、多线程处理、批量操作等优化功能
专门优化cn_fund、cn_future、cn_stock、global_cryptoswap、global_cryptospot市场支持
"""

import os
import sys
import io
import pickle
import logging
import re
import threading
import hashlib
from abc import ABC, abstractmethod
from datetime import datetime, date, timedelta
from typing import Dict, List, Any, Optional, Union, Tuple
from enum import Enum
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor, wait, ALL_COMPLETED
import time

import pandas as pd
import numpy as np

# 添加项目路径到sys.path以支持runtime模块
if 'BASE_DIR' not in os.environ:
    # 尝试从当前目录或父目录查找runtime
    possible_paths = [
        os.path.join(os.getcwd(), 'data', 'cache', 'runtime'),
        os.path.join(os.path.dirname(os.getcwd()), 'data', 'cache', 'runtime'),
        os.path.join(os.path.dirname(os.path.dirname(__file__)), '..', 'demo_project', 'data', 'cache', 'runtime'),
    ]
    
    for path in possible_paths:
        if os.path.exists(path):
            runtime_path = os.path.dirname(os.path.dirname(path))
            if runtime_path not in sys.path:
                sys.path.insert(0, runtime_path)
            break

try:
    from runtime.constant import *          # noqa: F401,F403 —— 项目内正常路径（项目自己的运行期常量）
except ImportError:                         # 【全面测试 D5】项目外 import（装好包直接 import / 单测 / Notebook）不该在这里就崩
    from finhack.library.runtime_paths import LazyProjectValue
    BASE_DIR = LazyProjectValue('BASE_DIR')  # 第一次被当路径用时才解析；没有项目 → 清晰报错，不落到 'None/…'

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------------------------- 行情文件「在但读不出来」
# 【v20 B174 2026-12-16】codebased 的年份 CSV / 整年 parquet 分片 / timebased 的日文件存在但读不出来（损坏、
# 权限、列数不对）时，原来只打一条 WARNING 就跳过，返回缺了这段的残缺行情——回测、因子计算照常进行，
# 结果里看不出少了一段。现在按策略处理（底层三种都支持）：
#   error  （默认）抛 UserFacingError：命令行退出码 4，消息写明是哪个文件、怎么修；年份 CSV 坏时先试从
#          整年 parquet 分片把这段补回来（按年核对），补上了照常跑、补不上才报错
#   warn   记 ERROR 点名文件，继续用残缺数据；命令结束前把本次读到的坏文件汇总打一遍
#   skip   保持原来的行为：一条 WARNING，静默跳过
# 策略来源：环境变量 FINHACK_KLINE_CORRUPT_POLICY > 项目 data/config/core.conf 的 [kline] corrupt_policy > error
from finhack.library.user_error import UserFacingError


def _to_yyyymmdd(value, name='日期'):
    """把常见的日期写法归一成 YYYYMMDD 整数；认不出就抛清晰的 ValueError。

    接受 'YYYY-MM-DD'、'YYYYMMDD'、非零填充的 'YYYY-M-D'、带时间的 'YYYY-MM-DD HH:MM:SS'、
    date/datetime 对象，以及 YYYYMMDD 的 int。纯数字串只认 8 位：'2024013' 这种 7 位
    既可能是 01-03 也可能是 1-21 的笔误，有歧义，直接报错让人写清楚。
    【全面测试 2026-12-20 D2/D3】
    """
    import re
    if isinstance(value, (bool, np.bool_)):
        raise ValueError(f"{name} 应为 YYYY-MM-DD 或 YYYYMMDD，收到 {value!r}")
    if isinstance(value, (int, np.integer)):
        s = str(int(value))
    else:
        s = str(value).strip()[:10]
    if s.isdigit() and len(s) != 8:
        raise ValueError(f"{name} 应为 YYYYMMDD 的 8 位整数或 'YYYY-MM-DD'，收到 {value!r}")
    m = re.match(r'^(\d{4})-?(\d{1,2})-?(\d{1,2})$', s)
    if not m:
        raise ValueError(f"{name} 应为 YYYY-MM-DD 或 YYYYMMDD，收到 {value!r}")
    y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    datetime(y, mo, d)      # 不是真实日期（13 月、2 月 30 日）由这里报 ValueError
    return y * 10000 + mo * 100 + d


def coerce_time(value, name='time'):
    """把 time / current_time 归一成 pandas Timestamp；datetime 原样返回（零行为变化）。

    接受 datetime、date、pd.Timestamp 或可解析的时间字符串（如 '2024-01-03 10:00:00'）；
    认不出抛清晰的 ValueError / TypeError。【全面测试 2026-12-20 D4】
    """
    if value is None or isinstance(value, datetime):      # pd.Timestamp 是 datetime 的子类
        return value
    if isinstance(value, date):
        return pd.Timestamp(datetime(value.year, value.month, value.day))
    if isinstance(value, str):
        v = value.strip()
        if not v:
            raise ValueError(f"{name} 不应是空字符串")
        try:
            return pd.Timestamp(v)
        except Exception as e:
            raise ValueError(f"{name} 应为可解析的时间字符串，收到 {value!r}") from e
    raise TypeError(f"{name} 应为 datetime，收到 {type(value).__name__}: {value!r}")


_PATH_SEP_RE = re.compile(r'[/\\\x00]')


def check_path_component(value, name):
    """【全面测试 2026-12-20 D5】codes / market / freq 会被原样拼进数据文件路径
    （codebased/<market>/<freq>/<年>/<code>.csv、reference/<market>/<market>_*.csv）：只接受不含路径分隔符、
    不是 '.' / '..' 的非空字符串，其余清晰报错——此前 codes=['../../outside/leak'] 能把数据目录之外的
    任意 .csv 当行情读出来。不设字符白名单：标的写法随市场变（000001.SZ / BTCUSDT / AAPL.SMART / au2612），
    只拦「路径语义」。"""
    if isinstance(value, bool) or not isinstance(value, str):
        raise TypeError(f"{name} 应为非空字符串，收到 {type(value).__name__}: {value!r}")
    if not value.strip():
        raise ValueError(f"{name} 不应是空字符串")
    if value.strip() in ('.', '..') or _PATH_SEP_RE.search(value):
        raise ValueError(f"{name} 含路径分隔符或 '..'（它会被拼进数据文件路径），收到 {value!r}")
    return value


def _norm_codes(codes):
    """【全面测试 2026-12-20 D5/D6】codes 归一成 list[str]：单个字符串 → 一个元素；ndarray / Index / Series /
    生成器 → 物化成 list；None、非字符串元素、含路径分隔符的代码清晰报错（此前在 get_klines 的 try 里
    抛 TypeError 后被吞成空表）。空列表照旧放行（「空股票池」返回空表是合法语义）。"""
    if isinstance(codes, str):
        codes = [codes]
    elif codes is None:
        raise ValueError("codes 不应为空：传单个代码字符串或代码列表")
    elif not hasattr(codes, '__iter__'):
        raise TypeError(f"codes 应为代码字符串或代码列表，收到 {type(codes).__name__}: {codes!r}")
    else:
        codes = list(codes)
    for c in codes:
        check_path_component(c, 'codes 里的代码')
    return codes


def _norm_kline_date(value, name, day_time):
    """【全面测试 2026-12-20 D6】get_klines 的 start_date / end_date 归一成 'YYYY-MM-DD HH:MM:SS'。
    接受：datetime（含 Timestamp）、date、整数 YYYYMMDD、'YYYYMMDD' / 'YYYY-MM-DD' / 非零填充 '2024-1-5' /
    带时间的字符串；紧凑串展开成带横杠（下游 csv 路径按 [5:7] 切月份，原实现把 '2024-1-2' 这种 8 个字符的
    非零填充串当紧凑串切坏）；认不出（空串、'abc'、'2024-13-45'…）清晰报错——此前这些在 get_klines 的 try 里
    抛出后被兜底 except 吞成空 DataFrame，调用方分不清「没数据」和「入参错了」。
    day_time：入参只给日期时补的时刻——start 补 ' 00:00:00'，end 补 ' 23:59:59'（沿用原规则）。"""
    if isinstance(value, datetime):                       # pd.Timestamp 是 datetime 的子类
        return value.strftime('%Y-%m-%d %H:%M:%S')
    if isinstance(value, date):
        return value.strftime('%Y-%m-%d') + day_time
    if isinstance(value, (bool, np.bool_)):
        raise ValueError(f"{name} 应为 'YYYY-MM-DD' / 'YYYYMMDD' 或 datetime，收到 {value!r}")
    if isinstance(value, (int, float, np.integer, np.floating)):
        try:
            value = str(_to_yyyymmdd(value, name))        # 整数 YYYYMMDD → 'YYYYMMDD'
        except (TypeError, ValueError) as e:
            raise ValueError(f"{name} 应为 YYYYMMDD 的 8 位整数，收到 {value!r}") from e
    if not isinstance(value, str):
        raise TypeError(f"{name} 应为 'YYYY-MM-DD' / 'YYYYMMDD' 字符串或 datetime，收到 {type(value).__name__}: {value!r}")
    s = value.strip()
    if not s:
        raise ValueError(f"{name} 不应是空字符串")
    if len(s) == 8 and s.isdigit():                       # 紧凑 YYYYMMDD（'2024-1-2' 也是 8 个字符，不走这支）
        s = f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    try:
        ts = pd.to_datetime(s)
    except Exception as e:
        raise ValueError(f"{name} 认不出：{value!r}（应为 'YYYY-MM-DD' / 'YYYYMMDD' 或带时间的字符串）") from e
    if not isinstance(ts, pd.Timestamp) or pd.isna(ts):
        raise ValueError(f"{name} 认不出：{value!r}")
    if re.search(r'\d{1,2}:\d{2}', s):                     # 入参自带时刻 → 保留时刻
        return ts.strftime('%Y-%m-%d %H:%M:%S')
    return ts.strftime('%Y-%m-%d') + day_time


from finhack.library.parquet_filter import KlinePushdownError, build_kline_filter


def _reject_numeric_date(value, name):
    """【全面测试第二轮 D3b】数字日期会被 pandas 当成纳秒纪元（20200101 → 1970-01-01 00:00:00.020230101），
    不报错、静默读全量或读空——与 parquet_filter.time_scalar 的数字边界闸（D3）同类。
    时间边界只认字符串（'YYYYMMDD' / 'YYYY-MM-DD'）与 datetime / Timestamp；None 表示不设界。"""
    if isinstance(value, (bool, int, float, np.integer, np.floating)):
        raise UserFacingError(f"{name} 不要用数字（{value!r} 会被当成纳秒纪元、解释到 1970 年）："
                              f"用 'YYYYMMDD' / 'YYYY-MM-DD' 字符串或 datetime")

_KLINE_CORRUPT_POLICIES = ('error', 'warn', 'skip')
_corrupt_klines = {}                       # 本进程读到过的坏文件：路径 -> {reason, where, action}
_corrupt_klines_lock = threading.Lock()
_BADROWS_WARNED = set()                    # 提示过「有坏行」的年份 CSV（每文件每进程一次）
_BADROWS_WARNED_LOCK = threading.Lock()

def _norm_date(value, name):
    """【合并整理·P4 裁决：整数日期口径统一成 m2 的归一化】整数 YYYYMMDD 归一成字符串再解析——pandas 会把整数
    当纳秒纪元（20200101 → 1970 年）静默读全量 / 读空；字符串（含带时间的）、datetime / Timestamp、None 原样返回；
    认不出（7 位数字、bool、非数字…）抛清晰的 ValueError（与 m2 的 _to_yyyymmdd 同口径）。"""
    if value is None or isinstance(value, str):
        return value
    try:
        if isinstance(value, (bool, int, float, np.bool_, np.integer, np.floating)):
            return str(_to_yyyymmdd(value, name))
        pd.Timestamp(value)
    except (TypeError, ValueError) as e:          # 认不出：带上参数名重新报清楚
        raise ValueError(f"{name} 认不出：{value!r}（{e}）") from None
    return value



def kline_corrupt_policy() -> str:
    """行情文件读不出来时怎么办：error（默认）/ warn / skip。"""
    v = (os.environ.get('FINHACK_KLINE_CORRUPT_POLICY') or '').strip().lower()
    if not v:
        try:
            from finhack.library.config import Config
            v = str((Config.get_config('core', 'kline') or {}).get('corrupt_policy', '') or '').strip().lower()
        except Exception:
            v = ''
    return v if v in _KLINE_CORRUPT_POLICIES else 'error'


def note_corrupt_kline(path, reason, where, action):
    """登记一个读不出来的行情文件；同一路径只留一条（action 以最后一次为准）。"""
    with _corrupt_klines_lock:
        _corrupt_klines[path] = {'reason': reason, 'where': where, 'action': action}


def pop_corrupt_klines() -> list:
    """取走本进程至今读到过的坏行情文件 [{path, reason, where, action}]（命令结束时汇总用）。"""
    with _corrupt_klines_lock:
        out = [dict(path=p, **v) for p, v in _corrupt_klines.items()]
        _corrupt_klines.clear()
    return out


_CORRUPT_ACTIONS = {'healed': '已从整年 parquet 分片把这段补回',
                    'degraded': '按 corrupt_policy=warn 带着缺口继续', 'skipped': '按 corrupt_policy=skip 跳过'}


def corrupt_klines_summary() -> str:
    """给用户看的汇总；没有坏文件返回空串。"""
    items = pop_corrupt_klines()
    if not items:
        return ''
    lines = [f"本次运行读到 {len(items)} 个读不出来的行情文件（没有把坏文件当数据来用）："]
    for it in items[:20]:
        lines.append(f"  - {it['path']}（{it['reason']}）—— {_CORRUPT_ACTIONS.get(it['action'], it['action'])}")
    if len(items) > 20:
        lines.append(f"  …另有 {len(items) - 20} 个")
    lines.append("修好这些文件（重新采集对应标的这段时间的行情，或从备份恢复）之后再跑，结果才是完整的。")
    return '\n'.join(lines)


def kline_corrupt_message(entries) -> str:
    """UserFacingError 的消息：哪些文件、为什么、怎么办。entries: [{path, reason}]。"""
    lines = [f"行情文件读不出来（{len(entries)} 个），不能当作「没有这段数据」继续算："]
    for it in entries[:20]:
        lines.append(f"  - {it['path']}（{it['reason']}）")
    if len(entries) > 20:
        lines.append(f"  …另有 {len(entries) - 20} 个")
    lines.append("重新采集对应标的这段时间的行情（finhack collector run -h 看参数），或把文件从备份恢复后再跑。")
    lines.append("确实要带着残缺数据跑：data/config/core.conf 里加 [kline] corrupt_policy=warn（继续，结束时列出坏文件）"
                 "或 skip（静默跳过），也可用环境变量 FINHACK_KLINE_CORRUPT_POLICY 临时指定。")
    return '\n'.join(lines)


# 【M3-15 2026-12-24】读取层兜底：开/高/低/收任一为空或 ≤ 0 的行不交给调用方。
# 口径与四处写入端清洗相同（collector save 导 CSV、build_codebased_parquet、kline cache 两处、finhack-dc time2code）。
# 为什么读取层还要兜：① 存量层（1m 整年 parquet 303 万行、按代码 1m CSV 2,297 万行）在写入端修好之前已经在盘上；
# ② 每晚由别的进程重建的层（time2code 19:40、parquet_1m 21:30）在它们的修复生效前还会写进新的坏行；
# ③ 第三方 / 用户自备的 CSV、parquet 不经过本项目的写入端。用户裁决（2026-12-24）：写入时过滤 + 读取层兜底，两处都做。
# 只过滤、不改值；四个价格列不全（调用方只要了 volume 之类）就不判；没有坏行时原对象原样返回（不多拷贝一份）。
_PRICE_COLS = ('open', 'high', 'low', 'close')


def drop_bad_price_rows(df):
    """去掉开/高/低/收任一为空或 ≤ 0 的行；没有坏行或无法判定时原样返回。"""
    if df is None or len(df) == 0:
        return df
    cols = [c for c in _PRICE_COLS if c in df.columns]
    if len(cols) < 4:
        return df
    prices = df[cols]
    if not all(pd.api.types.is_numeric_dtype(prices[c]) for c in cols):
        prices = prices.apply(pd.to_numeric, errors='coerce')
    keep = prices.notna().all(axis=1) & ~(prices <= 0).any(axis=1)
    n_bad = int((~keep).sum())
    if n_bad == 0:
        return df
    logger.debug(f"[Kline] 读取层丢弃 {n_bad}/{len(df)} 行（开/高/低/收任一为空或 ≤ 0）")
    return df[keep]


# 提高递归上限：pandas 的 dtype 推断(is_float_dtype 等)内部带递归，在回测引擎较深的事件
# 调用栈下，对个别空/畸形数据查询会触发 RecursionError(maximum recursion depth exceeded)，
# 导致 get_klines 卡死。提高到 6000 给 pandas 留足栈空间（Python 默认 1000，6000 仍安全）。
try:
    if sys.getrecursionlimit() < 6000:
        sys.setrecursionlimit(6000)
except Exception:
    pass

# Parquet支持检查
PARQUET_AVAILABLE = True
try:
    import pyarrow.parquet as pq
except ImportError:
    PARQUET_AVAILABLE = False
    logger.warning("pyarrow未安装，Parquet缓存功能不可用")


class DataType(Enum):
    """数据类型枚举"""
    KLINE = "kline"
    FACTOR_MATRIX = "factor_matrix"
    FACTOR_VECTOR = "factor_vector"
    REFERENCE = "reference"


class StorageFormat(Enum):
    """存储格式枚举"""
    CODE_BASED = "codebased"
    TIME_BASED = "timebased"
    MATRIX = "matrix"
    VECTOR = "vector"


class CacheStrategy(Enum):
    """缓存策略枚举"""
    LRU = "lru"
    TIME_EXPIRE = "time_expire"
    SIZE_LIMIT = "size_limit"


class LRUCache:
    """LRU缓存实现"""
    
    def __init__(self, max_size: int = 1000, ttl_seconds: int = 3600):
        """
        Args:
            max_size: 最大缓存条目数
            ttl_seconds: 缓存存活时间（秒）
        """
        self.max_size = max_size
        self.ttl_seconds = ttl_seconds
        self.cache = OrderedDict()
        self.timestamps = {}
        self.lock = threading.RLock()
    
    def get(self, key: str) -> Any:
        """获取缓存值"""
        with self.lock:
            if key not in self.cache:
                return None
            
            # 检查是否过期
            if self._is_expired(key):
                self._remove(key)
                return None
            
            # 移动到末尾（最近使用）
            value = self.cache.pop(key)
            self.cache[key] = value
            return value
    
    def put(self, key: str, value: Any) -> None:
        """设置缓存值"""
        with self.lock:
            if key in self.cache:
                self.cache.pop(key)
            elif len(self.cache) >= self.max_size:
                # 删除最旧的条目
                oldest_key = next(iter(self.cache))
                self._remove(oldest_key)
            
            self.cache[key] = value
            self.timestamps[key] = time.time()
    
    def remove(self, key: str) -> bool:
        """删除缓存条目"""
        with self.lock:
            return self._remove(key)
    
    def clear(self) -> None:
        """清空缓存"""
        with self.lock:
            self.cache.clear()
            self.timestamps.clear()
    
    def size(self) -> int:
        """获取缓存大小"""
        return len(self.cache)
    
    def _remove(self, key: str) -> bool:
        """内部删除方法"""
        removed = False
        if key in self.cache:
            self.cache.pop(key)
            removed = True
        if key in self.timestamps:
            self.timestamps.pop(key)
        return removed
    
    def _is_expired(self, key: str) -> bool:
        """检查是否过期"""
        if key not in self.timestamps:
            return True
        return time.time() - self.timestamps[key] > self.ttl_seconds
    
    def cleanup_expired(self) -> int:
        """清理过期条目"""
        with self.lock:
            expired_keys = []
            for key in list(self.cache.keys()):
                if self._is_expired(key):
                    expired_keys.append(key)
            
            for key in expired_keys:
                self._remove(key)
            
            return len(expired_keys)


class MarketConfig:
    """市场配置（thin wrapper，委托 library/market_context.MARKET_CONFIG 单一来源）。
    保留类方法向后兼容；市场属性（freq_support/adj/continuous/fees/...）以 market_context 为准。"""
    @classmethod
    def is_freq_supported(cls, market: str, freq: str) -> bool:
        from finhack.library.market_context import is_freq_supported
        return is_freq_supported(market, freq)

    @classmethod
    def supports_adjustment(cls, market: str) -> bool:
        from finhack.library.market_context import supports_adj
        return supports_adj(market)

    @classmethod
    def is_continuous_market(cls, market: str) -> bool:
        from finhack.library.market_context import is_continuous
        return is_continuous(market)


class DataInterface:
    """统一数据接口 - 增强版"""

    # 【复权分派 2026-12-20】get_klines 里标的数达到该值的帧走整表版 _apply_adjustment_fast，
    # 否则走逐标的版 _apply_adjustment（与 factor/default/baseFields.py 的分派阈值一致，B66）。
    _FAST_ADJ_MIN_CODES = 30

    def __init__(self, project_path: str, cache_config: Dict[str, Any] = None):
        """
        初始化数据接口
        
        Args:
            project_path: 项目路径
            cache_config: 缓存配置
        """
        self.project_path = project_path
        self.data_dir = os.path.join(project_path, 'data')
        
        # 数据路径配置
        self.market_data_dir = os.path.join(self.data_dir, 'market')
        self.factors_data_dir = os.path.join(self.data_dir, 'factors')
        self.reference_data_dir = os.path.join(self.market_data_dir, 'reference')
        
        # 缓存配置
        default_cache_config = {
            'max_size': 500,  # 减少缓存大小，避免内存占用过高
            'ttl_seconds': 1800,  # 减少缓存时间到30分钟
            'cleanup_interval': 60  # 1分钟清理一次过期缓存，更频繁
        }
        self.cache_config = {**default_cache_config, **(cache_config or {})}
        
        # 初始化缓存
        self._init_caches()
        
        # 线程池
        self.thread_pool = ThreadPoolExecutor(max_workers=4)  # 减少线程数，避免资源竞争
        
        # 预加载复权因子数据
        self.adj_factors_cache = {}  # 市场 -> DataFrame 的映射
        self._preload_adj_factors()
        
        # 启动缓存清理任务
        self._start_cache_cleanup()
        
        logger.info(f"数据接口初始化完成: {project_path}")
    
    def _init_caches(self):
        """初始化各类缓存"""
        cache_size = self.cache_config['max_size']
        cache_ttl = self.cache_config['ttl_seconds']
        
        self.kline_cache = LRUCache(cache_size, cache_ttl)
        self.factor_cache = LRUCache(cache_size, cache_ttl)
        self.reference_cache = LRUCache(cache_size, cache_ttl)
        self.calendar_cache = LRUCache(cache_size, cache_ttl)
        
        # 元数据缓存（股票列表等）
        self.metadata_cache = LRUCache(cache_size // 10, cache_ttl * 10)

        # codebased 代码存在性索引：{(market, freq, year): (codes_set, dir_mtime)}
        # 仅内存缓存（每次运行动态初始化），按目录 mtime 失效——不落盘、无 TTL，
        # 因此 codebased 被 time2code 重建后会自动刷新，不存在"永久漏判"过期问题。
        self._codebased_codes_index = {}

        # timebased 单文件 code→行块索引：{file_path: (mtime, size, {code: [(start_row, count)]})}
        # 内存级。配合磁盘 .idx（见 _get_tb_file_index）实现跨进程持久化。
        # 按 (mtime, size) 校验——数据被 collector 追加/重写时自动失效重建，自维护。
        self._tb_file_index_cache = {}

        # timebased 单文件 已解析df 的 LRU 缓存（整表读路径用）。
        # 解决"滑动窗口"查询：策略每分钟查 24h 回溯（窗口逐分钟滑动），同一日文件会被
        # 反复读取。缓存整文件解析结果(按mtime校验)，1440次滑窗查询复用一次解析。
        from collections import OrderedDict as _OD
        self._tb_file_df_cache = _OD()
        # 容量需覆盖策略最宽回溯窗口(crypto_swap 1m 有37天回溯→约37个日文件)，
        # 否则宽查询会淘汰缓存、紧随的滑窗查询被迫重解析92MB文件而卡死。留足余量。
        self._tb_file_df_cache_max = 60

        # codebased 单文件 时间范围缓存：{file_path: (mtime, size, min_dt, max_dt)}
        # 只读首尾行得到[min,max]，用于跳过"查询区间在文件数据范围之外"的情形
        # （如小币2023-11才上线，却每分钟查2023-06的24h滑窗 → 整文件逐行扫描后返回空，卡死）。
        self._cb_daterange_cache = {}
        try:
            self._tb_index_dir = os.path.join(os.path.dirname(self.market_data_dir), 'cache', 'tb_idx')
            os.makedirs(self._tb_index_dir, exist_ok=True)
        except Exception:
            self._tb_index_dir = None

    def _get_codebased_codes(self, market: str, freq: str, year: int):
        """返回某年 codebased 中存在的代码集合，作为 timebased 代码存在性的判据。

        依据：codebased 是从 timebased 抽取的"每个代码一个文件"，故其目录列表 = timebased
        中有数据的代码集合。os.listdir 仅微秒级，远快于扫描 timebased 内容。
        - 该年 codebased 未构建/为空时返回 None（不可作为判据，通常是当年尚未生成）；
        - 目录 mtime 变化（time2code 重建）时自动重建索引。
        """
        key = (market, freq, year)
        year_dir = os.path.join(self.market_data_dir, 'kline', 'codebased', market, freq, str(year))
        if not os.path.isdir(year_dir):
            return None
        try:
            mtime = os.stat(year_dir).st_mtime
        except OSError:
            return None
        cached = self._codebased_codes_index.get(key)
        if cached and cached[1] == mtime:
            return cached[0]
        try:
            codes = {f[:-4] for f in os.listdir(year_dir) if f.endswith('.csv')}
        except OSError:
            return None
        if not codes:
            return None  # 空目录（当年可能尚未生成），不可靠
        self._codebased_codes_index[key] = (codes, mtime)
        return codes

    def _preload_adj_factors(self):
        """预加载复权因子数据"""
        try:
            # 预加载支持复权的市场数据
            for market in ['cn_stock', 'cn_fund']:  # 目前只有这两个市场支持复权
                adj_file = os.path.join(self.reference_data_dir, market, f"{market}_adj.csv")
                if os.path.exists(adj_file):
                    logger.debug(f"预加载 {market} 复权因子数据...")
                    adj_factors = pd.read_csv(adj_file)
                    self.adj_factors_cache[market] = adj_factors
                    logger.debug(f"预加载 {market} 复权因子完成: {len(adj_factors)} 条记录")
                else:
                    logger.debug(f"复权因子文件不存在: {adj_file}")
        except Exception as e:
            logger.warning(f"预加载复权因子数据失败: {e}")
    
    def _start_cache_cleanup(self):
        """启动缓存清理任务（每个项目实例一个守护线程，按 cleanup_interval 清过期缓存）。

        【2026-12-22 文档走查】等待改用 Event.wait，两点：
        ① shutdown() 时能真正停下——原来是 `while True` 的守护线程，接口关了它还在跑，每个项目实例留一个；
        ② 不受 `time.sleep` 被替换的影响——有的测试会把 time.sleep 整体换成空函数（如 tests/test_tushare_audit_20261221.py
          的限流用例），存活的清理线程就变成忙等：全量测试跑到那里时进程里有二十几个这样的线程，
          主线程十分钟才走完一段本来 0.2 秒的代码。Event.wait 不走 time.sleep。
        （全面测试第三轮 2026-12-21 独立查到同一根因、给了同一修法；2026-12-24 合并时保留这段实现，
          另留线程句柄 self._cleanup_thread 供 shutdown() 等它退出。）
        """
        self._cleanup_stop = threading.Event()

        def cleanup_task():
            while not self._cleanup_stop.wait(self.cache_config['cleanup_interval']):
                try:
                    total_cleaned = 0
                    total_cleaned += self.kline_cache.cleanup_expired()
                    total_cleaned += self.factor_cache.cleanup_expired()
                    total_cleaned += self.reference_cache.cleanup_expired()
                    total_cleaned += self.calendar_cache.cleanup_expired()
                    total_cleaned += self.metadata_cache.cleanup_expired()

                    if total_cleaned > 0:
                        logger.debug(f"清理过期缓存条目: {total_cleaned}")

                except Exception as e:
                    logger.error(f"缓存清理任务异常: {e}")

        cleanup_thread = threading.Thread(target=cleanup_task, daemon=True, name='finhack-cache-cleanup')
        # 【全面测试第三轮 2026-12-21】留一个句柄：shutdown() 等这条线程退出后再关线程池
        self._cleanup_thread = cleanup_thread
        cleanup_thread.start()
    
    def _generate_cache_key(self, *args) -> str:
        """生成缓存键。

        【全面测试 D8 2026-12-20】用 JSON 编码入参：原实现把各参数用 "|" 拼接，相邻参数里的
        "|" 会粘连——("A|B", "C") 与 ("A", "B|C") 生成同一个键，两个不同的请求会拿到彼此的
        缓存数据。JSON 的引号与转义保证一一对应。键只在进程内的 LRU 缓存里用、不落盘，
        换编码没有迁移问题。
        """
        import json
        key_str = json.dumps(list(args), ensure_ascii=False, default=str)
        return hashlib.md5(key_str.encode('utf-8')).hexdigest()
    
    # ==================== K线数据接口 ====================
    
    def get_klines(self, codes: Union[str, List[str]], market: str = 'cn_stock', 
                   freq: str = '1d', start_date: Union[str, datetime] = None,
                   end_date: Union[str, datetime] = None, 
                   fields: List[str] = None,
                   adj_type: str = 'none',
                   use_cache: bool = True) -> pd.DataFrame:
        """
        获取K线数据 - 优化版
        
        Args:
            codes: 股票代码或代码列表
            market: 市场名称 (cn_stock, cn_fund, cn_future, global_cryptospot, global_cryptoswap等)
            freq: 数据频率 (1d, 1m)
            start_date: 开始时间
            end_date: 结束时间
            fields: 需要的字段列表
            adj_type: 复权类型 ('none': 不复权, 'front': 前复权, 'back': 后复权)
            use_cache: 是否使用缓存
            
        Returns:
            DataFrame: K线数据，索引为MultiIndex(datetime, code)
        """
        # 参数标准化
        # 【全面测试 2026-12-20 D5/D6】codes 归一与 market / freq 校验都放在 try 之外：入参错了就清晰报错，
        # 不再被下面的兜底 except 吞成空 DataFrame；三者都会拼进数据文件路径，拒绝路径分隔符与 '..'。
        codes = _norm_codes(codes)
        check_path_component(market, 'market')
        check_path_component(freq, 'freq')
        
        # 【D6】日期归一同样在 try 之外：int YYYYMMDD / 非零填充 / 带时间的字符串与交易日历（D2/D3）同口径，照常出数据。
        start_date = _norm_kline_date(
            start_date if start_date is not None else '2024-01-01', 'start_date', ' 00:00:00')

        end_date = _norm_kline_date(
            end_date if end_date is not None else datetime.now().strftime('%Y-%m-%d'),
            'end_date', ' 23:59:59')
        
        if fields is None:
            fields = ['open', 'high', 'low', 'close', 'volume', 'amount']
        elif isinstance(fields, str):
            fields = [fields]                               # 【D6】单个字段名是一列，不是逐字符拆开
        else:
            fields = list(fields)                          # ndarray / Index / 生成器 → list（同 codes）
            if not all(isinstance(f, str) and f for f in fields):
                raise TypeError(f"fields 应为字段名列表，收到 {fields!r}")
        
        # 生成缓存键
        cache_key = self._generate_cache_key(
            '|'.join(sorted(codes)), market, freq, start_date, end_date, 
            '|'.join(sorted(fields)), adj_type
        )
        
        # 尝试从缓存获取
        if use_cache:
            cached_data = self.kline_cache.get(cache_key)
            if cached_data is not None:
                # 【性能优化】改为debug级别
                logger.debug(f"[Cache] 从缓存获取K线数据: {len(codes)} 只股票, {len(cached_data)} 条记录")
                # 【S9 修复 2026-12-11】返回副本，防调用方就地修改污染缓存
                return cached_data.copy()
            else:
                logger.debug(f"[Cache] 缓存未命中: {len(codes)} 只股票")

        # 从数据源获取
        try:
            # 智能选择加载方式
            # 解析日期范围，判断是否跨年份
            start_date = _norm_date(start_date, 'start_date')
            start_dt = pd.to_datetime(start_date)
            end_date = _norm_date(end_date, 'end_date')
            end_dt = pd.to_datetime(end_date)
            is_cross_year = (start_dt.year != end_dt.year)

            # 【性能优化】所有调试日志改为debug级别
            logger.debug(f"[DataInterface] get_klines参数: codes数量={len(codes)}, market={market}, freq={freq}")

            # Parquet适合：单年份、代码数量多（>100）
            use_parquet = (
                not is_cross_year and  # 单年份
                len(codes) > 100 and  # 代码数量较多
                PARQUET_AVAILABLE and  # Parquet支持可用
                freq in ['1d', '1m']  # 支持的频率
            )

            logger.debug(f"[DataInterface] use_parquet={use_parquet}")

            # 根据条件选择加载方式
            if use_parquet:
                # 单年份+大量代码：优先使用parquet
                data = self._load_codebased_klines(codes, market, freq, start_date, end_date, fields)
                logger.debug(f"[DataInterface] Parquet/Codebased返回: {len(data)}条记录")
                # parquet/codebased返回空时，尝试回退到timebased
                if data.empty:
                    logger.info(f"[DataInterface] Parquet/Codebased数据为空，尝试Timebased回退")
                    data = self._load_timebased_klines(codes, market, freq, start_date, end_date, fields)
                    if not data.empty:
                        logger.info(f"[DataInterface] Timebased回退成功: {len(data)}条记录")
            elif freq == '1m' and len(codes) > 50:
                # 1分钟+中大量代码：使用timebased（CSV，减少文件数量）
                data = self._load_timebased_klines(codes, market, freq, start_date, end_date, fields)
                logger.debug(f"[DataInterface] Timebased返回: {len(data)}条记录")
            else:
                # 其他情况：使用codebased（少量代码或日线数据）
                data = self._load_codebased_klines(codes, market, freq, start_date, end_date, fields)
                logger.debug(f"[DataInterface] Codebased返回: {len(data)}条记录")

                # codebased返回空时，尝试回退到timebased加载
                if data.empty:
                    logger.info(f"[DataInterface] Codebased数据为空，尝试Timebased回退")
                    data = self._load_timebased_klines(codes, market, freq, start_date, end_date, fields)
                    if not data.empty:
                        logger.info(f"[DataInterface] Timebased回退成功: {len(data)}条记录")

            # 【P0-B1 时区归一】tz-aware 数据(如 flat parquet 的 Asia/Shanghai 戳)必须在复权/缓存前
            # 统一为"市场本地钟面 naive"。否则: ①复权 merge_asof 对 naive/tz 混比抛错，被
            # _apply_adjustment 整体 except 吞掉 → parquet 主路径静默失去复权;
            # ②CSV 路径(slice 保当地钟面)与 parquet 路径(上海钟面)产出两套时间戳，
            # 横截面算子 groupby('time') 分裂(如 us_stock 夏令时 21:30/22:30 双戳)。
            data = self._normalize_kline_time(data, market)

            # 【S4 修复 2026-12-11】按请求时间精确过滤。
            # 原实现：timebased 路径只按日期挑文件不裁时间（6 分钟请求返回 86,400 行，
            # crypto 最远越过 end 8h54m）；CSV 路径 normalize() 放宽整天。加载粒度是
            # 「天」，这里统一裁到 [start_dt, end_dt]。此时钟面已归一为市场本地 naive，
            # 与请求时间同钟面可直接比较。DataCenter 策略路径有 _filter_future_data
            # 兜上界，但 factor/baseFields、indicatorEngine 等直接调用方没有——必须在此收口。
            if not data.empty:
                try:
                    if isinstance(data.index, pd.MultiIndex) and 'time' in (data.index.names or []):
                        _t = data.index.get_level_values('time')
                    elif 'time' in data.columns:
                        _t = pd.DatetimeIndex(data['time'])
                    else:
                        _t = None
                    if _t is not None and isinstance(_t, pd.DatetimeIndex) and len(_t):
                        _in_window = (_t >= start_dt) & (_t <= end_dt)
                        if not bool(_in_window.all()):
                            before = len(data)
                            data = data.loc[_in_window] if _in_window.ndim == 1 else data
                            logger.debug(f"[S4] 按请求时间裁剪: {before} -> {len(data)} 行 "
                                         f"({start_dt} ~ {end_dt})")
                except Exception as _e:
                    logger.warning(f"[S4] 时间过滤失败(返回未裁剪数据): {_e}")

            # 应用复权
            # 【复权分派 2026-12-20】多标的的帧走整表版（算法与结果相同，见 _apply_adjustment_auto）：
            # 此前一律走逐标的循环版，500 只 × 90 天的前复权查询实测 55 秒（未复权 0.2 秒）。
            if adj_type != 'none' and market in ['cn_stock', 'cn_fund']:
                data = self._apply_adjustment_auto(data, market, adj_type)

            # 【S9 修复 2026-12-11】先完成索引修复与 dtype 优化再入缓存，且返回副本：
            # 原实现 put 原对象后由 _optimize_dtypes 就地改缓存对象，且命中时直接
            # 返回缓存对象——调用方就地修改即污染缓存（close 改 -1 后下次同参查询
            # 拿到 -1，实证）。

            # 检查返回数据的索引结构
            if not data.empty:
                if not hasattr(data.index, 'names') or 'code' not in data.index.names:
                    logger.warning(f"[DataInterface] 索引结构不正确，尝试修复")
                    if 'code' in data.columns and 'time' in data.columns:
                        data = data.set_index(['time', 'code'])
                    elif 'code' in data.columns:
                        data = data.set_index('code')

            data = self._optimize_dtypes(data)

            # 缓存结果（含负缓存：空结果也缓存）
            # 否则对"无数据 symbol+日期组合"（crypto 小币/退市币）每次查询都触发慢速
            # codebased→timebased 全扫描，回测会卡死在反复扫描上。LRUCache 带 TTL，
            # 同一回测内数据静态、空结果稳定；后续补数据后 TTL 过期自动重查。
            if use_cache:
                self.kline_cache.put(cache_key, data)
                if data.empty:
                    logger.debug(f"[Cache] 缓存空结果(负缓存): codes={len(codes)}")
                else:
                    logger.debug(f"[Cache] 已缓存数据: {len(data)}条记录")

            if data.empty:
                logger.warning(f"[DataInterface] 返回空DataFrame！codes={len(codes)}, market={market}, freq={freq}")

            return data.copy()

        except RecursionError:
            # 栈溢出（多见于 pandas dtype 推断在深栈/畸形数据下触发）。
            # 处理须极简（此时栈已近耗尽）：仅记一行警告并优雅返回空，避免级联卡死。
            # 已在模块级把递归上限提到 6000，正常情况不应再触发；此处为兜底。
            try:
                logger.warning(f"get_klines 触发 RecursionError(codes={codes[:3]}, market={market}, freq={freq})，返回空")
            except Exception:
                pass
            return pd.DataFrame()
        except UserFacingError:
            raise
        except Exception as e:
            logger.error(f"获取K线数据失败: {e}")
            import traceback
            traceback.print_exc()
            return pd.DataFrame()
    
    def _load_timebased_klines(self, codes: List[str], market: str, freq: str, 
                              start_date: str, end_date: str, fields: List[str]) -> pd.DataFrame:
        """使用timebased方式加载K线数据 - 优化版"""
        check_path_component(market, 'market')       # 【D5】纵深防御：market / freq 拼进 timebased/<market>/<freq>/…
        check_path_component(freq, 'freq')
        try:
            logger.info(f"[Timebased] 开始加载: market={market}, freq={freq}, "
                       f"date_range={start_date}~{end_date}, codes={len(codes)}")
            
            # 解析日期（支持两种格式：'YYYY-MM-DD' 和 'YYYY-MM-DD HH:MM:SS'）
            try:
                start_dt = datetime.strptime(start_date, '%Y-%m-%d %H:%M:%S')
            except ValueError:
                start_dt = datetime.strptime(start_date, '%Y-%m-%d')
            
            try:
                end_dt = datetime.strptime(end_date, '%Y-%m-%d %H:%M:%S')
            except ValueError:
                end_dt = datetime.strptime(end_date, '%Y-%m-%d')

            # 【性能】早退优化：剔除 codebased 判定为"区间内不存在"的代码，避免对无数据代码
            # （如已退市/无数据的 AIOUSDT、ETHDOWN 等）扫描全部 timebased 月文件后返回空。
            # 正确性守卫：仅当区间内【每个】年份的 codebased 都"新鲜"（codebased 不早于本查询涉及
            # 月份的 timebased 目录）才剔除——这样用户回填 timebased 数据后，只要还没重建 codebased，
            # 该年会被判为不新鲜而回退到完整扫描，绝不漏数据。索引按 codebased 目录 mtime 失效。
            # 可用环境变量 DISABLE_TIMEBASED_EARLY_EXIT=1 全局关闭。
            if os.environ.get('DISABLE_TIMEBASED_EARLY_EXIT') != '1':
                years_in_range = list(range(start_dt.year, end_dt.year + 1))
                cb_root = os.path.join(self.market_data_dir, 'kline', 'codebased', market, freq)
                tb_root = os.path.join(self.market_data_dir, 'kline', 'timebased', market, freq)
                # 收集每年涉及到的月份
                qmonths = {}
                _cd = start_dt
                while _cd <= end_dt:
                    qmonths.setdefault(_cd.year, set()).add(_cd.month)
                    _cd += timedelta(days=1)
                year_indices = []
                for _y in years_in_range:
                    _idx = self._get_codebased_codes(market, freq, _y)
                    if _idx is None:
                        year_indices.append((_y, None)); continue
                    # 新鲜度：codebased/{year} mtime 必须 >= 涉及月份的 timebased 目录 mtime
                    try:
                        cb_mtime = os.stat(os.path.join(cb_root, str(_y))).st_mtime
                    except OSError:
                        year_indices.append((_y, None)); continue
                    fresh = True
                    for _m in qmonths.get(_y, ()):
                        tb_month = os.path.join(tb_root, str(_y), f"{_m:02d}")
                        try:
                            if os.path.isdir(tb_month) and os.stat(tb_month).st_mtime > cb_mtime:
                                fresh = False; break
                        except OSError:
                            pass
                    year_indices.append((_y, _idx if fresh else None))
                if all(idx is not None for _, idx in year_indices):
                    if market == 'cn_future':
                        existing_base = set()
                        for _, idx in year_indices:
                            existing_base |= {c.split('.')[0] for c in idx}
                        filtered = [c for c in codes if (c.split('.')[0] if '.' in c else c) in existing_base]
                    else:
                        existing = set()
                        for _, idx in year_indices:
                            existing |= idx
                        filtered = [c for c in codes if c in existing]
                    skipped = len(codes) - len(filtered)
                    if skipped > 0:
                        logger.info(f"[Timebased] 早退：{skipped}/{len(codes)} 个代码在 codebased 中不存在，跳过其 timebased 扫描")
                        codes = filtered
                        if not codes:
                            logger.info("[Timebased] 全部代码均无数据，跳过 timebased 扫描")
                            return pd.DataFrame()

            # 生成日期列表
            date_list = []
            current_dt = start_dt
            while current_dt <= end_dt:
                date_list.append(current_dt)
                current_dt += timedelta(days=1)

            logger.debug(f"[Timebased] 需要加载的日期数: {len(date_list)}")

            # 按月分组，减少文件读取次数
            monthly_groups = {}
            for dt in date_list:
                month_key = (dt.year, dt.month)
                if month_key not in monthly_groups:
                    monthly_groups[month_key] = []
                monthly_groups[month_key].append(dt)

            logger.debug(f"[Timebased] 需要加载的月份数: {len(monthly_groups)}")
            
            # 并行加载各月数据。
            # 定点读适用于: cn_stock / cn_fund / global_cryptospot（文件按 code 连续排序、
            #   码数适中，定点读显著快于整表读）。
            # 整表读保留: cn_future（按 base code 匹配需上游过滤）、global_cryptoswap
            #   （单文件 ~92MB/92万行/多块布局，定点读索引开销反而不划算，整表读更稳）。
            # 【B83 2026-12-24】按下标顺序收结果（而不是 as_completed 的完成顺序）：下面的去重「保留最后一条」
            # 要有确定的含义——按月份顺序排在后面的文件赢，与 codebased 路径的 keep='last' 同口径。
            codes_for_read = None if market in ('cn_future', 'global_cryptoswap') else codes
            futures = []
            for (year, month), dates in sorted(monthly_groups.items()):
                future = self.thread_pool.submit(
                    self._load_month_timebased, year, month, dates, market, freq, fields, codes_for_read
                )
                futures.append(((year, month), future))
            
            # 合并结果
            all_data = []
            for (year, month), future in futures:
                try:
                    month_data = future.result()
                    if not month_data.empty:
                        # 过滤出需要的股票（期货支持多后缀匹配）
                        if market == 'cn_future':
                            base_codes = set(c.split('.')[0] if '.' in c else c for c in codes)
                            cache_base = month_data.index.get_level_values(1).str.split('.').str[0]
                            filtered_data = month_data[cache_base.isin(base_codes)]
                            # 统一code格式：reset_index → map → set_index
                            code_map = {}
                            for c in codes:
                                base = c.split('.')[0] if '.' in c else c
                                code_map[base] = c
                            filtered_data = filtered_data.reset_index()
                            filtered_data['code'] = filtered_data['code'].apply(
                                lambda c: code_map.get(c.split('.')[0] if '.' in c else c, c)
                            )
                            filtered_data = filtered_data.set_index(['time', 'code'])
                        else:
                            filtered_data = month_data[month_data.index.get_level_values(1).isin(codes)]
                        all_data.append(((year, month), filtered_data))
                except UserFacingError:
                    raise
                except Exception as e:
                    logger.error(f"加载月份数据失败: {e}")
            
            if all_data:
                result = pd.concat([d for _, d in sorted(all_data, key=lambda x: x[0])], ignore_index=False)
                # 【B83】同一 (time, code) 去重——与 codebased 主路径同口径（那边合并后一直有 drop_duplicates 兜底，
                # 这边没有）：日文件里同一行被追加两次、或某天的文件里带着别的日期的行时，原来会重复计数
                # （成交量翻倍、收益算错、回测撮合重复）。没有重复时不动数据。
                dup_mask = result.index.duplicated(keep='last')
                if bool(dup_mask.any()):
                    n_dup = int(dup_mask.sum())
                    result = result[~dup_mask]
                    logger.warning(f"[Timebased] 同一 (time, code) 重复 {n_dup} 行，已去重（保留最后一条）："
                                   f"market={market}, freq={freq}, {start_date}~{end_date}")
                # 按日期和股票代码排序
                result.sort_index(inplace=True)
                return result
            else:
                return pd.DataFrame()
                
        except UserFacingError:
            raise
        except Exception as e:
            logger.error(f"加载timebased K线数据失败: {e}")
            return pd.DataFrame()
    
    def _tb_disk_index_path(self, file_path):
        if not self._tb_index_dir:
            return None
        h = hashlib.md5(os.path.abspath(file_path).encode()).hexdigest()[:16]
        return os.path.join(self._tb_index_dir, h + '.idx')

    def _load_tb_disk_index(self, file_path, mtime, size):
        p = self._tb_disk_index_path(file_path)
        if not p or not os.path.exists(p):
            return None
        try:
            with open(p, 'rb') as f:
                obj = pickle.load(f)
            if obj.get('mtime') == mtime and obj.get('size') == size and obj.get('path') == file_path:
                return obj
        except Exception:
            pass
        return None

    def _save_tb_disk_index(self, file_path, mtime, size, byte_idx, sorted_layout, total_rows):
        p = self._tb_disk_index_path(file_path)
        if not p:
            return
        try:
            with open(p, 'wb') as f:
                pickle.dump({'mtime': mtime, 'size': size, 'path': file_path,
                             'byte_idx': byte_idx, 'sorted': sorted_layout,
                             'total_rows': total_rows}, f, protocol=pickle.HIGHEST_PROTOCOL)
        except Exception:
            pass

    def _get_tb_byte_index(self, file_path):
        """返回 timebased 单文件的字节索引。

        扫描文件一次，记录每个 code 块的字节区间 {code: (byte_start, byte_end)} 及是否按
        code 连续排序。按 (mtime, size) 做 内存→磁盘 两级缓存，collector 追加/重写数据后
        (mtime 变) 自动重建——自维护、跨进程持久。用于定点 seek 读取目标 code 的字节，
        避免整表读 47MB/64万行。
        返回 {'byte_idx': {...}, 'sorted': bool, 'total_rows': int} 或 None。
        """
        try:
            st = os.stat(file_path)
            mtime, size = st.st_mtime, st.st_size
        except OSError:
            return None
        cached = self._tb_file_index_cache.get(file_path)
        if cached and cached[0] == mtime and cached[1] == size:
            return cached[2]
        disk = self._load_tb_disk_index(file_path, mtime, size)
        if disk is not None:
            self._tb_file_index_cache[file_path] = (mtime, size, disk)
            return disk
        # 构建：逐行扫描，记录每个 code 块起始字节
        block_starts = []   # [(byte_start, code)]
        seen_codes = set()
        unsorted = False
        total_rows = 0
        try:
            with open(file_path, 'rb') as f:
                prev_code = None
                while True:
                    pos = f.tell()
                    line = f.readline()
                    if not line:
                        break
                    total_rows += 1
                    seg = line.split(b',', 2)
                    if len(seg) < 2:
                        continue
                    try:
                        code = seg[1].decode('utf-8', 'replace').strip()
                    except Exception:
                        continue
                    if code != prev_code:
                        if code in seen_codes:
                            unsorted = True   # 同 code 多块 → 非连续，回退整表读
                        seen_codes.add(code)
                        block_starts.append((pos, code))
                        prev_code = code
        except Exception as e:
            logger.debug(f"[TBIndex] 扫描失败 {file_path}: {e}")
            return None
        byte_idx = {}
        for i, (pos, code) in enumerate(block_starts):
            end = block_starts[i + 1][0] if i + 1 < len(block_starts) else size
            byte_idx[code] = (pos, end)
        result = {'byte_idx': byte_idx, 'sorted': (not unsorted), 'total_rows': total_rows}
        self._tb_file_index_cache[file_path] = (mtime, size, result)
        self._save_tb_disk_index(file_path, mtime, size, byte_idx, (not unsorted), total_rows)
        return result

    def _read_tb_full(self, file_path):
        names = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']
        return pd.read_csv(file_path, header=None, names=names)

    def _get_tb_file_df(self, file_path):
        """整表读路径的按文件已解析df缓存(mtime校验, LRU)。

        策略常做"滑动窗口"查询(每分钟查24h回溯，窗口逐分钟滑动)→ 同一日文件被反复读取。
        缓存整文件解析结果，1440 次滑窗查询复用一次解析(解析才是耗时大头)。
        返回的 df 已建好(time,code)索引；调用方只读/过滤/列选取，不就地修改。
        """
        try:
            st = os.stat(file_path)
            mtime, size = st.st_mtime, st.st_size
        except OSError:
            return self._clean_tb_df(self._read_tb_full(file_path))
        cache = self._tb_file_df_cache
        cached = cache.get(file_path)
        if cached and cached[0] == mtime and cached[1] == size:
            cache.move_to_end(file_path)  # LRU
            return cached[2]
        df = self._clean_tb_df(self._read_tb_full(file_path))
        cache[file_path] = (mtime, size, df)
        cache.move_to_end(file_path)
        while len(cache) > self._tb_file_df_cache_max:
            cache.popitem(last=False)  # 淘汰最旧
        return df

    def _clean_tb_df(self, df):
        """对原始 K线 df 做类型/时间清洗（保持与原 _load_month_timebased 一致）。"""
        if df is None or df.empty:
            return df
        df = df[df['open'].apply(lambda x: not isinstance(x, str) or x.replace('.', '').replace('-', '').isdigit())]
        for col in ['open', 'high', 'low', 'close', 'volume', 'amount']:
            df[col] = pd.to_numeric(df[col], errors='coerce')
        df = df.dropna(subset=['close'])
        df = drop_bad_price_rows(df)        # 【M3-15】开/高/低/收任一为空或 ≤ 0 的行不交给调用方
        df['time'] = df['time'].str.strip()
        try:
            df['time'] = pd.to_datetime(df['time'], format='mixed')
            if hasattr(df['time'].dt, 'tz') and df['time'].dt.tz is not None:
                df['time'] = df['time'].dt.tz_localize(None)
        except Exception:
            try:
                df['time'] = df['time'].str.replace(r'[+-]\d{2}:\d{2}$', '', regex=True)
                df['time'] = pd.to_datetime(df['time'], errors='coerce')
            except Exception:
                df['time'] = pd.to_datetime(df['time'], errors='coerce')
        df.set_index(['time', 'code'], inplace=True)
        return df

    def _read_tb_file_codes(self, file_path, codes):
        """用字节索引定点读取目标 codes 的字节块；索引不可用/非连续/目标过半时回退整表读。"""
        names = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']
        code_set = set(codes)
        idx_info = self._get_tb_byte_index(file_path)
        if idx_info and idx_info.get('sorted', False):
            byte_idx = idx_info['byte_idx']
            present = [c for c in code_set if c in byte_idx]
            if not present:
                return pd.DataFrame()  # 文件中无目标 code，整文件跳过
            n_total = len(byte_idx)
            if n_total > 0 and len(present) / n_total > 0.5:
                # 目标过半，定点读不划算，整表读
                return self._clean_tb_df(self._read_tb_full(file_path))
            # 收集字节区间并合并相邻
            ranges = sorted(byte_idx[c] for c in present)
            merged = []
            for s, e in ranges:
                if merged and s <= merged[-1][1]:
                    merged[-1] = (merged[-1][0], max(merged[-1][1], e))
                else:
                    merged.append([s, e])
            chunks = []
            try:
                with open(file_path, 'rb') as f:
                    for s, e in merged:
                        f.seek(s)
                        chunks.append(f.read(e - s))
            except Exception as e:
                logger.debug(f"[TBIndex] 定点读失败 {file_path}: {e}，回退整表")
                return self._clean_tb_df(self._read_tb_full(file_path))
            raw = b''.join(chunks)   # 每个 chunk 已以 \n 结尾（区间 [s, e)，e 为下一块行首），直接拼接
            try:
                df = pd.read_csv(io.BytesIO(raw), header=None, names=names)
            except Exception:
                return self._clean_tb_df(self._read_tb_full(file_path))
            return self._clean_tb_df(df)
        # 非连续布局或无索引 → 整表读
        return self._clean_tb_df(self._read_tb_full(file_path))

    def _load_month_timebased(self, year: int, month: int, dates: List[datetime],
                             market: str, freq: str, fields: List[str],
                             codes: Optional[List[str]] = None) -> pd.DataFrame:
        """加载指定月份的timebased数据。

        codes 非 None 时，用 _read_tb_file_codes 按字节索引定点读取目标 code 的字节块，
        避免整表读 47MB/64万行/446码（仅读目标码的行）。codes 为 None 时回退原整表读。
        """
        try:
            logger.debug(f"[LoadMonth] 加载 {year}-{month:02d}，日期数: {len(dates)}")
            month_data = []
            files_found = 0
            files_missing = 0

            for dt in dates:
                # 构建文件路径
                # 尝试两种文件名格式：{market}_kline_{freq}.csv 和 {market}_kline_merged.csv
                file_path_freq = os.path.join(
                    self.market_data_dir, 'kline', 'timebased', market, freq,
                    f"{year:04d}", f"{month:02d}", f"{dt.day:02d}",
                    f"{market}_kline_{freq}.csv"
                )
                file_path_merged = os.path.join(
                    self.market_data_dir, 'kline', 'timebased', market, freq,
                    f"{year:04d}", f"{month:02d}", f"{dt.day:02d}",
                    f"{market}_kline_merged.csv"
                )
                # 【M3-9 2026-12-19】merged 优先（与 data_center._resolve_tb_day_file / library.kline /
                # convert_1m_to_1d 的约定一致）：merged 是各源去重合并后的权威文件。原实现「{freq} 命名
                # 文件存在即优先」会被残缺的同名文件抢占——生产实证 cn_index 1d 2026-03-02 同目录里
                # 既有 1 行列错位的 cn_index_kline_1d.csv（解析成 high=335454.3 / low=0.0），又有 233 行
                # 正确的 merged，读到的是前者。merged 为空文件时仍回退到 {freq} 命名文件（保持旧行为）。
                file_path = file_path_freq
                if os.path.exists(file_path_merged) and os.path.getsize(file_path_merged) > 0:
                    file_path = file_path_merged

                if os.path.exists(file_path):
                    files_found += 1
                    try:
                        if codes is not None:
                            df = self._read_tb_file_codes(file_path, codes)
                        else:
                            df = self._get_tb_file_df(file_path)  # 整表读+按文件缓存(滑窗查询复用)
                    except Exception as _te:
                        # 【v20 B174】日文件在、但读不出来：原来整月的加载在这里被外层 except 吞成空 DataFrame
                        self._kline_unreadable(file_path, f"{type(_te).__name__}: {str(_te)[:160]}", 'timebased',
                                               skip_log=f"加载 {file_path} 失败: {_te}")
                        continue

                    if df is not None and not df.empty:
                        # 选择需要的字段
                        available_fields = [f for f in fields if f in df.columns]
                        if available_fields:
                            df = df[available_fields]
                        month_data.append(df)
                    # df 为空（如该文件无目标 code）则跳过，等价于"缺失"
                else:
                    files_missing += 1
                    logger.debug(f"[LoadMonth] 文件不存在: {file_path}")

            logger.debug(f"[LoadMonth] {year}-{month:02d} 加载完成: 找到{files_found}个文件, 缺失{files_missing}个")

            if month_data:
                result = pd.concat(month_data, ignore_index=False)
                logger.debug(f"[LoadMonth] 合并后: {len(result)}条记录")
                return result
            else:
                # 【v19】同上：该月没有日文件是常态，不算告警
                logger.debug(f"[LoadMonth] {year}-{month:02d} 没有加载到任何数据")
                return pd.DataFrame()

        except UserFacingError:
            raise
        except Exception as e:
            logger.error(f"加载月份 {year}-{month:02d} 数据失败: {e}")
            return pd.DataFrame()

    def _load_codebased_klines(self, codes: List[str], market: str, freq: str,
                              start_date: str, end_date: str, fields: List[str]) -> pd.DataFrame:
        """使用codebased方式加载K线数据，优先使用Parquet缓存"""
        check_path_component(market, 'market')       # 【D5】纵深防御：market / freq 拼进 codebased/<market>/<freq>/…
        check_path_component(freq, 'freq')
        try:
            # 解析日期范围，获取年份
            start_date = _norm_date(start_date, 'start_date')
            start_dt = pd.to_datetime(start_date)
            end_date = _norm_date(end_date, 'end_date')
            end_dt = pd.to_datetime(end_date)
            years = set(range(start_dt.year, end_dt.year + 1))

            logger.debug(f"[CodeBased] 开始加载: {len(codes)}只股票, 时间范围={start_date}~{end_date}")

            # 智能判断：决定使用Parquet还是CSV
            # Parquet适合：代码数量多（>100）、单年份（大文件一次性读取高效）
            # CSV适合：代码数量少（<=100）、任意年份（日期前缀预过滤已大幅优化）
            # flat parquet 是完整源(DB 直生), 优先用它(不再限制单年/>100 代码)。
            # 原来 single-code/跨年 走 per-code CSV, 而 CSV 可能部分缺失(如 2026 只有1-3月),
            # 导致查 4-6 月拿到不完整数据。改用 parquet 为主路径可避免。
            # 【1m 性能修复】少量码(≤50)恢复 CSV 优先：parquet 按日排序写入、row group 统计
            # 无法跳过无关行组，2 码查询也要全读(cn 1m 3.9GB/年 → 按需冷启动 12 分钟)；
            # CSV 逐票文件天然精准(秒级)，且 CSV 缺时间覆盖时下方已有 flat parquet 兜底。
            use_parquet = PARQUET_AVAILABLE and (codes is None or len(codes) > 50)

            logger.debug(f"[CodeBased] use_parquet={use_parquet}, 年份={years}, 代码数={len(codes)}")

            # 尝试优先使用Parquet缓存（如果满足条件）
            if use_parquet:
                logger.debug(f"[CodeBased] 尝试Parquet加载")
                parquet_result = self._try_load_parquet_cache(
                    market, freq, start_dt, end_dt, codes, fields
                )
                if parquet_result is not None:
                    logger.debug(f"[CodeBased] 成功使用Parquet缓存: {len(parquet_result)}条")
                    return parquet_result
                else:
                    logger.debug(f"[CodeBased] Parquet缓存不可用，回退到CSV加载")

            # 回退到CSV加载（多年份或Parquet不可用或代码数量少时）
            
            # 回退到CSV加载（多年份或Parquet不可用或代码数量少时）
            # 并行加载各股票数据
            futures = []
            for code in codes:
                future = self.thread_pool.submit(
                    self._load_single_codebased_kline, market, code, freq, start_date, end_date, fields
                )
                futures.append((code, future))
            
            # 收集结果
            all_data = []
            corrupt = []        # 【v20 B174】读不出来的年份文件 [{code, year, path, reason}]（只有 error 策略会抛上来）
            for code, future in futures:
                try:
                    klines = future.result()
                    if not klines.empty:
                        # 设置股票代码
                        klines['code'] = code
                        all_data.append(klines)
                except UserFacingError as _ue:
                    corrupt.append(getattr(_ue, 'kline_corrupt', None)
                                   or {'code': code, 'path': '?', 'reason': str(_ue)[:160]})
                except Exception as e:
                    logger.warning(f"获取{code}的K线数据失败: {e}")
                    continue

            # 【v20 B174】年份 CSV 读不出来的标的先从整年 parquet 分片补（完整源）；补不上的才报错
            _healed = self._heal_corrupt_csv_from_parquet(market, freq, start_dt, end_dt, fields, corrupt)
            if _healed is not None:
                _hc = set(_healed['code'].unique())
                all_data = [d for d in all_data if d['code'].iloc[0] not in _hc]
                all_data.append(_healed)

            if all_data:
                result = pd.concat(all_data, ignore_index=True)
                # 确保有 code 列再设置索引
                if 'code' not in result.columns:
                    logger.error(f"[CodeBased] 合并后的数据缺少 'code' 列")
                    # 尝试从索引中获取 code
                    if result.index.name == 'code' or (hasattr(result.index, 'names') and 'code' in result.index.names):
                        result = result.reset_index()
                    else:
                        logger.error(f"[CodeBased] 无法恢复 'code' 列")
                        return pd.DataFrame()
                if 'time' not in result.columns:
                    logger.error(f"[CodeBased] 合并后的数据缺少 'time' 列")
                    return pd.DataFrame()
                # 去重：防止同一(time, code)重复（期货跨年后缀统一可能导致）
                result = result.drop_duplicates(subset=['time', 'code'], keep='last')
                result.set_index(['time', 'code'], inplace=True)
                if not result.empty:
                    return result
                # CSV 有数据但不在查询区间(如 2026 只有1-3月而查4-6月) → 落到下面 parquet 兜底
            # 【兜底】CSV 无数据 / 不在区间 / 缺失 → 从 flat parquet 读(完整源)
            # _try_load_parquet_cache 内部已按 codes+时间过滤并建好(time,code)索引, 直接返回即可
            if PARQUET_AVAILABLE:
                try:
                    fb = self._try_load_parquet_cache(market, freq, start_dt, end_dt, codes, fields)
                    if fb is not None and not fb.empty:
                        logger.info(f"[CodeBased] CSV 无数据/不在区间, 兜底从 flat parquet 读 {len(fb)} 条 (market={market})")
                        return fb
                except UserFacingError:
                    raise
                except Exception as fe:
                    logger.warning(f"[CodeBased] parquet 兜底读取失败: {fe}")
            return pd.DataFrame()

        except UserFacingError:
            raise
        except Exception as e:
            logger.error(f"加载codebased K线数据失败: {e}")
            return pd.DataFrame()
    
    def _try_load_parquet_cache(self, market: str, freq: str, start_dt: pd.Timestamp,
                               end_dt: pd.Timestamp, codes: List[str], fields: List[str],
                               max_workers: int = 4) -> Optional[pd.DataFrame]:
        """
        尝试从Parquet缓存加载K线数据（优化版，支持跨年查询）

        Args:
            market: 市场名称
            freq: 频率
            start_dt: 开始时间
            end_dt: 结束时间
            codes: 股票代码列表
            fields: 需要的字段列表
            max_workers: 最大工作线程数

        Returns:
            DataFrame: 加载的数据，如果失败则返回None
        """
        try:
            # 【全面测试 2026-12-20】代码集合先物化：生成器只能迭代一次，而下面「下推的代码子句」与「pandas 侧的
            # isin 兜底」各要用一次（公开入口 get_klines 已归一，这里兜住直接调用本方法的写法）。
            if codes is not None and not isinstance(codes, list):
                codes = list(codes)
            # 获取所有涉及的年份
            start_year = start_dt.year
            end_year = end_dt.year
            years = list(range(start_year, end_year + 1))

            logger.debug(f"[Parquet] 查询跨越{len(years)}个年份: {years}")

            # 定义需要的列（列裁剪）
            required_columns = ['time', 'code'] + [f for f in fields if f in ['open', 'high', 'low', 'close', 'volume', 'amount']]

            all_data = []
            for year in years:
                parquet_file = os.path.join(
                    self.market_data_dir, 'kline', 'codebased', market, freq, f'{year}.parquet'
                )

                logger.debug(f"[Parquet] [{year}] 检查文件: {parquet_file}")

                # 检查Parquet文件是否存在
                # 【v19】某一年没有分片文件是常态（还没上市 / 还没采到那一年），不是告警：原来 WARNING，
                # 全市场逐只逐年查一遍就是几万行「文件不存在」（空项目 factor init 实测 24 万行输出）。
                if not os.path.exists(parquet_file):
                    logger.debug(f"[Parquet] [{year}] 文件不存在")
                    continue

                file_size = os.path.getsize(parquet_file) / 1024 / 1024 / 1024
                logger.debug(f"[Parquet] [{year}] 文件大小: {file_size:.2f}GB")

                try:
                    # 计算该年的过滤时间范围
                    year_start = pd.Timestamp(f'{year}-01-01 00:00:00')
                    year_end = pd.Timestamp(f'{year}-12-31 23:59:59')
                    filter_start = max(start_dt, year_start)
                    filter_end = min(end_dt, year_end)

                    # 使用多线程读取
                    # 【过滤下推 2026-12-20】整年分片在 row group 级裁不掉（每组的 time 跨全年、code 的 min/max
                    # 覆盖几乎整个代码空间），原来整年 3.1 亿行全部物化后才在 pandas 侧过滤：全空查询（无行情
                    # 代码 / 窗口里没有行）实测 18~72 秒、峰值 38~43 GB，最后返回 0 行。把时间窗口 + 代码
                    # 集合交给读取器后只物化窗口内的行；下方 pandas 侧的过滤原样保留兜底。
                    # 期货的代码按 base code 匹配（下方），精确串会误裁，只下推时间窗口。
                    try:
                        filters = None
                        try:
                            filters = build_kline_filter(parquet_file, filter_start, filter_end,
                                                         None if market == 'cn_future' else codes,
                                                         inclusive_end=True)
                        except KlinePushdownError as fe:
                            logger.warning(f"[Parquet] [{year}] 过滤条件构造失败，整年读: {fe}")
                        try:
                            table = pq.read_table(
                                parquet_file,
                                columns=required_columns,
                                use_threads=True,
                                filters=filters,
                            )
                        except Exception as read_err:
                            if filters is None:
                                raise
                            # 带过滤的读取失败（旧文件 / 类型问题）→ 退回整年读。这一下不算「文件读不出来」：
                            # 真读不出来由下面整年读的失败去报。
                            logger.warning(f"[Parquet] [{year}] 过滤下推失败，退回整年读: {read_err}")
                            table = pq.read_table(
                                parquet_file,
                                columns=required_columns,
                                use_threads=True
                            )
                        df = table.to_pandas()

                        # 移除时区信息
                        if hasattr(df['time'].dt, 'tz') and df['time'].dt.tz is not None:
                            df['time'] = df['time'].dt.tz_localize(None)

                        # 过滤时间范围
                        before_time_filter = len(df)
                        df = df[(df['time'] >= filter_start) & (df['time'] <= filter_end)]
                        if len(df) < before_time_filter:
                            logger.debug(f"[Parquet] [{year}] 时间过滤: {before_time_filter:,} -> {len(df):,}")

                        if df.empty:
                            logger.debug(f"[Parquet] [{year}] 时间过滤后结果为空")
                            continue

                        # 过滤代码（期货支持多后缀匹配）
                        before_filter = len(df)
                        if market == 'cn_future':
                            # 期货：按base code（去掉后缀）匹配
                            base_codes = set(c.split('.')[0] if '.' in c else c for c in codes)
                            df['_base'] = df['code'].str.split('.').str[0]
                            df = df[df['_base'].isin(base_codes)]
                            df = df.drop(columns=['_base'])
                            # 将code统一为查询时的格式
                            code_map = {}
                            for c in codes:
                                base = c.split('.')[0] if '.' in c else c
                                code_map[base] = c
                            df['code'] = df['code'].apply(
                                lambda x: code_map.get(x.split('.')[0] if '.' in x else x, x)
                            )
                        else:
                            df = df[df['code'].isin(codes)]
                        if len(df) < before_filter:
                            logger.debug(f"[Parquet] [{year}] 代码过滤: {before_filter:,} -> {len(df):,}")

                        if len(df) == 0:
                            continue

                        # 数据已过滤，直接添加
                        all_data.append(df)

                    except Exception as e:
                        # 【v20 B174】整年分片在、但读不出来：原来 WARNING 后跳过——这一年对全市场都没了。
                        # error 策略下在这里就报错（分片挪走后重跑会改用逐标的 CSV）
                        self._kline_unreadable(parquet_file, f"{type(e).__name__}: {str(e)[:160]}", 'parquet',
                                               skip_log=f"[Parquet] [{year}] 读取失败: {e}")
                        continue

                except UserFacingError:
                    raise
                except Exception as e:
                    logger.warning(f"加载 {year}.parquet 失败: {e}")
                    continue

            if not all_data:
                logger.debug(f"[Parquet] 所有年份的数据加载后结果为空")
                return None

            # 合并所有年份的数据
            df = pd.concat(all_data, ignore_index=True)
            logger.debug(f"[Parquet] 合并后共 {len(df)} 条数据")

            # 期货去重：跨年后缀统一可能产生重复(time, code)
            if market == 'cn_future' and len(df) > 0:
                before = len(df)
                df = df.drop_duplicates(subset=['time', 'code'], keep='last')
                if len(df) < before:
                    logger.debug(f"[Parquet] 期货去重: {before} -> {len(df)}条")

            # 设置MultiIndex
            df = df.set_index(['time', 'code'])
            df = drop_bad_price_rows(df)       # 【M3-15】存量整年 parquet 里的坏行在读取层兜底

            # 确保只包含请求的字段
            available_fields = [f for f in fields if f in df.columns]
            if available_fields:
                df = df[available_fields]

            # 【S5 读取端兜底 2026-12-11】价格列统一 float64：存量 parquet（写入端
            # 2026-12-11 之前生成）schema 为 float32，同一数据经 parquet 与 CSV 路径
            # 返回的 dtype 不同（S10 的 dtype 漂移源之一）；float32 价 ×100 股仍是
            # float32，污染撮合/账务（invariant I1 float32 精度带）。写入端修复后
            # 新建 parquet 即 float64，此处兜住旧文件。
            for _pf in ('open', 'high', 'low', 'close'):
                if _pf in df.columns and df[_pf].dtype != 'float64':
                    df[_pf] = df[_pf].astype('float64')

            # 排序索引
            df = df.sort_index()

            logger.debug(f"[Parquet] 加载成功: {len(df)} 条数据, {len(codes)} 个代码")
            return df

        except UserFacingError:
            raise
        except Exception as e:
            logger.warning(f"Parquet缓存加载失败: {e}, 将回退到CSV加载")
            import traceback
            traceback.print_exc()
            return None
    
    def _get_future_code_variants(self, symbol: str) -> List[str]:
        """获取期货代码的所有可能变体（不同年份的数据文件可能使用不同的交易所后缀）

        Args:
            symbol: 期货代码，可能带后缀也可能不带

        Returns:
            所有可能的代码变体列表
        """
        # 已知的交易所后缀变体映射（同一交易所在不同年份使用不同的后缀）
        EXCHANGE_SUFFIX_VARIANTS = {
            'CCFX': ['CCFX', 'CFFEX', 'CFX'],       # 中金所
            'SHFE': ['SHFE', 'XSGE', 'XSHF'],       # 上期所
            'DCE':  ['DCE', 'XDCE'],                  # 大商所
            'XZCE': ['XZCE', 'CZCE', 'XZCE'],        # 郑商所
            'GFEX': ['GFEX'],                         # 广期所
            'INE':  ['INE', 'XINE'],                  # 能源中心
        }

        # 品种代码到交易所的映射
        VARIETY_EXCHANGE = {
            'IF': 'CCFX', 'IH': 'CCFX', 'IC': 'CCFX', 'IM': 'CCFX',
            'TS': 'CCFX', 'TF': 'CCFX', 'T': 'CCFX', 'TL': 'CCFX',
            'CU': 'SHFE', 'AL': 'SHFE', 'ZN': 'SHFE', 'PB': 'SHFE',
            'NI': 'SHFE', 'SN': 'SHFE', 'AU': 'SHFE', 'AG': 'SHFE',
            'RB': 'SHFE', 'WR': 'SHFE', 'HC': 'SHFE', 'SS': 'SHFE',
            'FU': 'SHFE', 'BU': 'SHFE', 'RU': 'SHFE', 'SP': 'SHFE',
            'AO': 'SHFE',
            'A': 'DCE', 'B': 'DCE', 'M': 'DCE', 'Y': 'DCE',
            'P': 'DCE', 'C': 'DCE', 'CS': 'DCE', 'JD': 'DCE',
            'L': 'DCE', 'V': 'DCE', 'PP': 'DCE', 'FB': 'DCE',
            'BB': 'DCE', 'J': 'DCE', 'JM': 'DCE', 'I': 'DCE',
            'PG': 'DCE', 'EB': 'DCE', 'EG': 'DCE', 'LH': 'DCE',
            'SR': 'XZCE', 'CF': 'XZCE', 'TA': 'XZCE', 'OI': 'XZCE',
            'MA': 'XZCE', 'FG': 'XZCE', 'RM': 'XZCE', 'ZC': 'XZCE',
            'SF': 'XZCE', 'SM': 'XZCE', 'UR': 'XZCE', 'SA': 'XZCE',
            'PK': 'XZCE', 'AP': 'XZCE', 'CJ': 'XZCE', 'RS': 'XZCE',
            'RI': 'XZCE', 'JR': 'XZCE', 'LR': 'XZCE', 'WH': 'XZCE',
            'WT': 'XZCE', 'PM': 'XZCE',
            'SI': 'GFEX', 'LC': 'GFEX',
            'BC': 'INE', 'SC': 'INE', 'NR': 'INE', 'LU': 'INE',
        }

        variants = set()
        base = symbol

        # 去掉现有后缀
        if '.' in symbol:
            base = symbol.split('.')[0]

        # 查找品种对应的交易所
        exchange = None
        for prefix in sorted(VARIETY_EXCHANGE.keys(), key=len, reverse=True):
            if base.startswith(prefix):
                exchange = VARIETY_EXCHANGE[prefix]
                break

        if exchange and exchange in EXCHANGE_SUFFIX_VARIANTS:
            for suffix in EXCHANGE_SUFFIX_VARIANTS[exchange]:
                variants.add(f"{base}.{suffix}")
        else:
            # 无法识别，保留原始代码和去后缀的版本
            variants.add(symbol)
            if '.' in symbol:
                variants.add(base)

        # 也加入无后缀的原始代码（某些场景可能用到）
        variants.add(base)
        # 保留原始输入
        variants.add(symbol)

        return list(variants)

    def _get_cb_daterange(self, file_path):
        """读 codebased 文件首尾行，得到数据时间范围 (min_dt, max_dt)。按(mtime,size)缓存。

        用于跳过"查询区间在文件数据范围外"的查询——避免对部分数据币(如小币晚于查询期才上线)
        反复整文件逐行扫描后返回空。返回 None 表示无法判定(回退原行为)。
        """
        try:
            st = os.stat(file_path)
            mtime, size = st.st_mtime, st.st_size
        except OSError:
            return None
        cached = self._cb_daterange_cache.get(file_path)
        if cached and cached[0] == mtime and cached[1] == size:
            return (cached[2], cached[3])
        try:
            with open(file_path, 'r') as f:
                first = f.readline()
                f.seek(max(0, size - 8192))
                tail_lines = f.read().splitlines()
            last = tail_lines[-1] if tail_lines else ''
            if not first or not last:
                return None
            # CSV: time,code,... 取首列时间(前19字符 'YYYY-MM-DD HH:MM:SS')
            def _parse(line):
                t = line.split(',', 1)[0].strip()[:19]
                try:
                    return datetime.strptime(t, '%Y-%m-%d %H:%M:%S')
                except Exception:
                    try:
                        return datetime.strptime(t[:10], '%Y-%m-%d')
                    except Exception:
                        return None
            mn = _parse(first); mx = _parse(last)
            if mn and mx:
                self._cb_daterange_cache[file_path] = (mtime, size, mn, mx)
                return (mn, mx)
        except Exception:
            pass
        return None

    def _kline_unreadable(self, path, reason, where, code=None, year=None, skip_log=None):
        """行情文件在、但读不出来：按 kline_corrupt_policy() 处理。

        error  → 抛 UserFacingError（命令行退出码 4；消息写明是哪个文件、怎么修），异常对象上带
                 kline_corrupt={path, reason, where, code, year}，供上层先试着从整年 parquet 分片补回来；
        warn   → 记一条 ERROR 点名文件，带着缺口继续（命令结束前 corrupt_klines_summary() 汇总）；
        skip   → 保持原来的行为：一条 WARNING（skip_log），静默跳过。
        同一个文件每进程只打一遍日志（回测里同一个文件会被逐日反复读）。
        """
        policy = kline_corrupt_policy()
        info = {'path': path, 'reason': reason, 'where': where, 'code': code, 'year': year}
        if policy == 'error':
            # 不进「结束时汇总」的登记：异常消息本身已经点名了这个文件
            err = UserFacingError(kline_corrupt_message([info]))
            err.kline_corrupt = info
            raise err
        with _corrupt_klines_lock:
            first_time = path not in _corrupt_klines
            _corrupt_klines[path] = {'reason': reason, 'where': where,
                                     'action': 'degraded' if policy == 'warn' else 'skipped'}
        if policy == 'warn':
            if first_time:
                logger.error(f"行情文件读不出来，按 corrupt_policy=warn 带着缺口继续：{path}（{reason}）")
            return
        if first_time:
            logger.warning(skip_log or f"读取{path}失败: {reason}")

    def _heal_corrupt_csv_from_parquet(self, market, freq, start_dt, end_dt, fields, corrupt):
        """年份 CSV 读不出来的标的，改从整年 parquet 分片取（完整源）。

        逐个核对「那一年」在分片里有没有这个标的的数据：补得上的换成 parquet 的数据（返回 time / code 为列的
        DataFrame），补不上的抛 UserFacingError。只有 error 策略才会有 corrupt 传进来。
        """
        if not corrupt:
            return None
        codes_bad = sorted({str(c.get('code')) for c in corrupt if c.get('code')})
        fb = None
        if PARQUET_AVAILABLE and codes_bad:
            try:
                fb = self._try_load_parquet_cache(market, freq, start_dt, end_dt, codes_bad, fields)
            except UserFacingError:
                fb = None                # 分片也读不出来：按没补上处理（分片那一条已经登记）
        still, healed = [], []
        if fb is not None and not fb.empty:
            _in_fb = set(fb.index.get_level_values('code'))
        else:
            _in_fb = set()
        for c in corrupt:
            ok = False
            if c.get('code') in _in_fb:
                _years = set(fb.xs(c['code'], level='code').index.get_level_values('time').year)
                ok = c.get('year') is None or int(c['year']) in _years
            (healed if ok else still).append(c)
        for c in healed:
            note_corrupt_kline(c['path'], c['reason'], 'csv', 'healed')
        if healed:
            logger.warning(f"{len(healed)} 个年份文件读不出来，已从整年 parquet 分片把这段补回："
                           + '; '.join(c['path'] for c in healed))
        if still:
            err = UserFacingError(kline_corrupt_message(still))
            err.kline_corrupt = still[0]            # 单个文件时带上明细；全部明细在 kline_corrupt_list
            err.kline_corrupt_list = list(still)
            raise err
        return fb.reset_index()

    def _load_single_codebased_kline(self, market: str, symbol: str, freq: str,
                                    start_date: str, end_date: str, fields: List[str]) -> pd.DataFrame:
        """加载单个股票的codebased数据"""
        check_path_component(market, 'market')       # 【D5】纵深防御：market / freq / symbol 直接拼文件路径
        check_path_component(freq, 'freq')
        check_path_component(symbol, 'symbol')
        try:
            logger.debug(f"加载{symbol}的codebased数据: 市场={market}, 频率={freq}, 开始日期={start_date}, 结束日期={end_date}")
            logger.debug(f"[{symbol}] 参数类型: start_date类型={type(start_date)}, end_date类型={type(end_date)}")

            # 确定数据文件路径
            kline_dir = os.path.join(self.market_data_dir, 'kline', 'codebased', market, freq)

            # 获取年份范围
            start_year = int(start_date[:4])
            end_year = int(end_date[:4])

            logger.debug(f"数据目录: {kline_dir}, 年份范围: {start_year}-{end_year}")

            all_data = []

            # 按年加载数据
            for year in range(start_year, end_year + 1):
                year_dir = os.path.join(kline_dir, str(year))

                # 【期货多后缀支持】尝试多种后缀变体查找文件
                symbol_file = None
                actual_symbol = symbol  # 记录实际找到文件时的代码（用于保留原始code列）

                if market == 'cn_future':
                    code_variants = self._get_future_code_variants(symbol)
                    for variant in code_variants:
                        candidate = os.path.join(year_dir, f"{variant}.csv")
                        if os.path.exists(candidate):
                            symbol_file = candidate
                            actual_symbol = variant
                            logger.debug(f"[期货多后缀] 找到文件: {variant}.csv (查询: {symbol})")
                            break
                    if symbol_file is None:
                        # 最后尝试目录扫描：按base code前缀匹配
                        base = symbol.split('.')[0] if '.' in symbol else symbol
                        if os.path.exists(year_dir):
                            for fname in os.listdir(year_dir):
                                if fname.startswith(base + '.') and fname.endswith('.csv'):
                                    symbol_file = os.path.join(year_dir, fname)
                                    actual_symbol = fname[:-4]  # 去掉.csv
                                    logger.debug(f"[期货目录扫描] 找到文件: {fname} (查询: {symbol})")
                                    break
                else:
                    symbol_file = os.path.join(year_dir, f"{symbol}.csv")

                if symbol_file is None:
                    continue

                # 【v19】这个年份没有该标的的文件是常态（还没上市 / 只采了部分年份）：直接跳过。
                # 原来走到下面 open() 才抛 FileNotFoundError，再以 WARNING 打出「读取 X 的 YYYY 年数据失败」。
                if market != 'cn_future' and not os.path.exists(symbol_file):
                    continue

                # 【性能】区间外快速跳过：若查询区间完全在该文件数据范围之外，直接跳过
                # （部分数据币如小币晚于查询期才上线，对早期区间逐行扫描必为空却反复执行，卡死回测）。
                try:
                    start_date = _norm_date(start_date, 'start_date')
                    _qs = pd.to_datetime(start_date)
                    end_date = _norm_date(end_date, 'end_date')
                    _qe = pd.to_datetime(end_date)
                    _dr = self._get_cb_daterange(symbol_file)
                    if _dr and (_qe < _dr[0] or _qs > _dr[1]):
                        continue
                except Exception:
                    pass

                try:
                    # 【性能优化】日期前缀预过滤：只读取匹配日期范围的行
                    # 原方式：read_csv读全量58000行 → strip+regex替换 → to_datetime → 过滤
                    # 优化后：按日期前缀过滤只读目标行(~480行) → slice去时区 → to_datetime
                    from io import StringIO as _StringIO
                    from datetime import date as _date, timedelta as _timedelta

                    # 计算日期前缀集合（支持跨年）
                    date_prefixes = set()
                    _sd = _date(int(start_date[:4]), int(start_date[5:7]), int(start_date[8:10]))
                    _ed = _date(int(end_date[:4]), int(end_date[5:7]), int(end_date[8:10]))
                    _d = _sd
                    while _d <= _ed:
                        date_prefixes.add(_d.isoformat())
                        _d += _timedelta(days=1)

                    # 按行预过滤：只保留时间列前10字符匹配目标日期的行
                    filtered_lines = []
                    with open(symbol_file, 'r') as _f:
                        for _line in _f:
                            if len(_line) > 10 and _line[:10] in date_prefixes:
                                filtered_lines.append(_line)

                    if not filtered_lines:
                        logger.debug(f"{year}年{symbol}数据: 日期范围内无数据")
                        continue

                    year_data = pd.read_csv(_StringIO('\n'.join(filtered_lines)), header=None,
                                          names=['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount'])

                    logger.debug(f"读取{year}年{symbol}数据: 预过滤后行数={len(year_data)}")

                    # 转换时间格式：用slice替代regex（"2023-06-01 09:30:00+08:00" → "2023-06-01 09:30:00"）
                    year_data['time'] = year_data['time'].str.slice(0, 19)
                    # 【全面测试 D1 2026-12-20】同时接受不带时分秒的日线时间戳（'YYYY-MM-DD'，
                    # 自备/第三方导出的日线 CSV 常见）。原实现只认 '%Y-%m-%d %H:%M:%S'，整个
                    # 文件被判成坏行 → 抛「行情文件读不出来」，而同文件的区间快跳
                    # _get_cb_daterange 却接受该格式。真坏行（时间列不是日期）仍是 NaT，照旧丢弃。
                    _t = pd.to_datetime(year_data['time'], errors='coerce', format='%Y-%m-%d %H:%M:%S')
                    _na = _t.isna()
                    if _na.any():
                        _t2 = pd.to_datetime(year_data['time'][_na], errors='coerce', format='%Y-%m-%d')
                        _t[_na] = _t2
                    year_data['time'] = _t
                    # 【v20 B174】行被截断 / 坏行时 read_csv 不报错而是补 NaN：时间解析成 NaT 的行原来悄悄被
                    # 下面的区间过滤丢掉；时间正常但 close 是 NaN 的行（写到一半被掐断的最后一行）原来会原样
                    # 进入行情。两种都当坏行丢弃，每个文件每进程提示一次，不影响继续。
                    _bad_rows = year_data['time'].isna() | pd.to_numeric(year_data['close'], errors='coerce').isna()
                    _n_bad = int(_bad_rows.sum())
                    if _n_bad:
                        year_data = year_data[~_bad_rows]
                        if year_data.empty:
                            # 匹配到的行一行都解析不出：文件在，但读不出来（列数变多时 read_csv 不报错，而是把第一列
                            # 当成索引、整体错位；或者时间格式变了）。按策略处理，不能当作「这一年没有数据」。
                            self._kline_unreadable(symbol_file, f"{_n_bad} 行都解析不出（列数 / 时间格式不对？）首行："
                                                                   f"{filtered_lines[0][:80]!r}", 'csv', code=symbol, year=year,
                                                   skip_log=f"读取{symbol}的{year}年数据失败: {_n_bad} 行都解析不出")
                            continue
                        with _BADROWS_WARNED_LOCK:
                            _first = symbol_file not in _BADROWS_WARNED
                            _BADROWS_WARNED.add(symbol_file)
                        if _first:
                            logger.warning(f"{symbol_file} 有 {_n_bad} 行是坏的（时间解析不出 / 没有收盘价，多半是写到一半被掐断），已丢弃")

                    # 【M3-15】开/高/低/收任一为空或 ≤ 0 的行不交给调用方（每晚由 time2code 重建的这一层，
                    # 写入端修好之前还会带进新的坏行；第三方 / 自备 CSV 也不经过本项目的写入端）
                    year_data = drop_bad_price_rows(year_data)
                    if year_data.empty:
                        continue

                    # 【期货多后缀】将code列统一为查询时的symbol，确保后续过滤能匹配
                    if market == 'cn_future' and actual_symbol != symbol:
                        year_data['code'] = symbol

                    # 精确过滤（前缀过滤是粗筛，这里做精确时间范围过滤）
                    # 【S4 修复 2026-12-11】按原始起止时间过滤（原 normalize() 把时间
                    # 放宽到整天：请求 10:00~10:05 返回整天 720 行）。get_klines 入口
                    # 已对「只传日期」的 start/end 补 00:00:00/23:59:59，整天请求不受影响。
                    start_date = _norm_date(start_date, 'start_date')
                    start_dt = pd.to_datetime(start_date)
                    end_date = _norm_date(end_date, 'end_date')
                    end_dt = pd.to_datetime(end_date)

                    # 已通过slice去掉了时区，无需再tz_localize(None)
                    filtered_count = len(year_data)
                    year_data = year_data[(year_data['time'] >= start_dt) & (year_data['time'] <= end_dt)]

                    logger.debug(f"过滤后数据: 预过滤={filtered_count}, 精确过滤={len(year_data)}")

                    if not year_data.empty:
                        # 选择需要的字段（保留code列，期货去重时需要）
                        available_fields = ['time', 'code'] + [f for f in fields if f in year_data.columns]
                        year_data = year_data[available_fields]
                        all_data.append(year_data)

                except UserFacingError:
                    raise                       # 坏行判定那一步已经按策略处理过，不能再当成「读不出来」重新包一层
                except Exception as e:
                    # 【v20 B174】文件在、但读不出来（损坏 / 权限 / 列数不对）：不再只是 WARNING + 跳过
                    # （返回缺了这一年的残缺行情，回测 / 因子计算照常进行），按 kline_corrupt_policy() 处理
                    if not os.path.exists(symbol_file):
                        continue                       # 文件不存在是常态（没上市 / 没采到）
                    self._kline_unreadable(symbol_file, f"{type(e).__name__}: {str(e)[:160]}", 'csv',
                                           code=symbol, year=year,
                                           skip_log=f"读取{symbol}的{year}年数据失败: {e}")
                    continue
            
            if all_data:
                result = pd.concat(all_data, ignore_index=True)
                result = result.sort_values('time').reset_index(drop=True)
                # 期货多后缀去重：同合约跨年数据可能有重叠时间戳
                if market == 'cn_future' and len(result) > 0:
                    before = len(result)
                    result = result.drop_duplicates(subset=['time', 'code'], keep='last')
                    if len(result) < before:
                        logger.debug(f"期货{symbol}去重: {before} -> {len(result)}条")
                return result
            else:
                return pd.DataFrame()

        except UserFacingError:
            raise
        except Exception as e:
            logger.error(f"加载{symbol}的codebased数据失败: {e}")
            return pd.DataFrame()
    
    def get_quotes(self, codes: Union[str, List[str]], market: str = 'cn_stock',
                   freq: str = '1d', time: datetime = None, 
                   fields: List[str] = None,
                   adj_type: str = 'none',
                   use_cache: bool = True) -> pd.DataFrame:
        """
        获取指定时间点的行情数据
        
        Args:
            codes: 股票代码或代码列表
            market: 市场名称
            freq: 数据频率
            time: 时间点
            fields: 需要的字段列表
            adj_type: 复权类型
            use_cache: 是否使用缓存
            
        Returns:
            DataFrame: 行情数据，索引为symbol
        """
        # 参数标准化
        # 【全面测试 2026-12-20 D5/D6】codes 归一与 market / freq 校验都放在 try 之外：入参错了就清晰报错，
        # 不再被下面的兜底 except 吞成空 DataFrame；三者都会拼进数据文件路径，拒绝路径分隔符与 '..'。
        codes = _norm_codes(codes)
        check_path_component(market, 'market')
        check_path_component(freq, 'freq')
        
        if fields is None:
            fields = ['open', 'high', 'low', 'close', 'volume']
        
        # 如果没有指定时间，使用当前时间
        if time is None:
            time = datetime.now()
        # 【全面测试 D4 2026-12-20】time 传字符串（如 '2024-01-03 10:00:00'）原来直接
        # AttributeError: 'str' object has no attribute 'strftime'——归一成 Timestamp，认不出则清晰报错
        time = coerce_time(time, 'time')
        
        # 生成缓存键
        time_str = time.strftime('%Y-%m-%d %H:%M:%S')
        cache_key = self._generate_cache_key(
            '|'.join(sorted(codes)), market, freq, time_str, 
            '|'.join(sorted(fields)), adj_type
        )
        
        # 尝试从缓存获取
        if use_cache:
            cached_data = self.kline_cache.get(cache_key)
            if cached_data is not None:
                logger.debug(f"从缓存获取行情数据: {len(codes)} 只股票")
                # 【S9 修复 2026-12-11】返回副本，防调用方就地修改污染缓存
                return cached_data.copy()
        
        # 从数据源获取
        try:
            # 获取指定时间点的K线数据 - 扩大范围以确保包含目标时间
            # 对于日线数据，向前回溯30天以确保停牌股票也能获取最近价格
            # 对于分钟数据，查询当日00:00到23:59
            if freq == '1d':
                # 【v19 R5 2026-12-16】日线只向过去回溯 30 天，不再向后多取 7 天。
                # 原来「目标日全部代码都没有行情」时取窗口内每个 code 的最后一根——窗口含未来 7 天，
                # 停牌 / 尚未上市的标的因此拿到复牌后（未来）的价格。回测引擎 DataCenter.get_quotes 的
                # 缓存路径为空时会落到这里，而返回值 index=code、绕过引擎尾部的「双重保险」过滤
                # （实证：回测停在 12-10，返回 12-14 的收盘价）。本函数的契约是「目标时刻没有数据时
                # 用最近的历史数据」，所以窗口与回退都只看目标时刻之前（含当日）。
                start_time_dt = time - timedelta(days=30)
                start_time = start_time_dt.strftime('%Y-%m-%d 00:00:00')
                end_time = time.strftime('%Y-%m-%d 23:59:59')
            else:
                # 分钟数据：查询当天整个交易时段
                start_time = time.strftime('%Y-%m-%d 00:00:00')
                end_time = time.strftime('%Y-%m-%d 23:59:59')

            logger.debug(f"[get_quotes] 查询时间范围: {start_time} - {end_time}")

            # 使用get_klines方法获取数据
            klines_df = self.get_klines(
                codes=codes,
                market=market,
                freq=freq,
                start_date=start_time,
                end_date=end_time,
                fields=fields,
                adj_type=adj_type,
                use_cache=use_cache
            )

            # 提取指定时间点的数据
            if not klines_df.empty:
                logger.debug(f"[get_quotes] klines_df shape={klines_df.shape}")

                # 查找指定时间点的数据
                target_time = time

                # 根据频率调整匹配策略
                if freq == '1d':
                    # 对于日线数据，优先匹配目标日期，无数据则取最近的前一个交易日
                    target_date = target_time.date()
                    time_index = klines_df.index.get_level_values('time')

                    # 先尝试精确匹配目标日期
                    if hasattr(time_index, 'date'):
                        exact_match = klines_df[time_index.date == target_date]
                    else:
                        exact_match = klines_df[time_index == target_time]

                    if not exact_match.empty:
                        matching_data = exact_match
                        # 检查是否有缺失的股票，为缺失的股票向前回溯
                        matched_codes = set(matching_data.index.get_level_values('code'))
                        missing_codes = [c for c in codes if c not in matched_codes]
                        if missing_codes:
                            logger.debug(f"[get_quotes] 以下股票在目标日期无数据，向前回溯: {missing_codes}")
                            # 筛选目标日期之前的数据
                            if hasattr(time_index, 'date'):
                                before_target = klines_df[time_index.date < target_date]
                            else:
                                before_target = klines_df[time_index < target_time]

                            if not before_target.empty:
                                for code in missing_codes:
                                    code_before = before_target[before_target.index.get_level_values('code') == code]
                                    if not code_before.empty:
                                        # 取最近的一条数据
                                        latest = code_before.groupby(level='code').tail(1)
                                        matching_data = pd.concat([matching_data, latest])
                                        logger.debug(f"[get_quotes] {code} 使用回溯价格: 日期={latest.index.get_level_values('time')[0]}")
                    else:
                        # 目标日期完全没有数据：每个 code 取「目标日期之前（含当日）」的最后一根。
                        # 【v19 R5】原来直接取整个窗口的最后一根——窗口含未来 7 天时这就是未来 bar。
                        if hasattr(time_index, 'date'):
                            upto = klines_df[time_index.date <= target_date]
                        else:
                            upto = klines_df[time_index <= target_time]
                        matching_data = upto.sort_index(level='time', sort_remaining=False).groupby(level='code').tail(1)
                        logger.debug(f"[get_quotes] 目标日期无数据，使用最近历史数据: {matching_data.shape}")

                    logger.debug(f"[get_quotes] 日线匹配后: matching_data.shape={matching_data.shape}")
                else:
                    # 对于分钟数据，找到小于等于目标时间的最近数据
                    time_index = klines_df.index.get_level_values('time')
                    # 只保留小于等于目标时间的数据
                    before_or_at_target = klines_df[time_index <= target_time]
                    if not before_or_at_target.empty:
                        # 按code分组，取每个code最新的数据
                        matching_data = before_or_at_target.groupby(level='code').tail(1)
                    else:
                        matching_data = before_or_at_target

                if not matching_data.empty:
                    # 提取指定时间点的数据
                    quotes_df = matching_data.copy()
                    # 重置索引，将symbol作为列
                    quotes_df = quotes_df.reset_index(level=0, drop=True).reset_index()
                    quotes_df = quotes_df.rename(columns={'symbol': 'code'})
                    quotes_df.set_index('code', inplace=True)

                    # 缓存结果
                    if use_cache:
                        self.kline_cache.put(cache_key, quotes_df)

                    logger.debug(f"获取行情数据: {len(codes)} 只股票, 时间点: {time}")
                    return quotes_df
                else:
                    # 如果精确时间没有数据，尝试查找最近的有效数据（向前回溯）
                    logger.debug(f"精确时间点 {time} 无数据，尝试查找最近数据")

                    if freq == '1d':
                        # 日线数据：向前回溯最多30天，找最近的交易日价格
                        lookback_start = (time - timedelta(days=30)).strftime('%Y-%m-%d 00:00:00')
                        lookback_end = time.strftime('%Y-%m-%d 23:59:59')

                        lookback_df = self.get_klines(
                            codes=codes,
                            market=market,
                            freq=freq,
                            start_date=lookback_start,
                            end_date=lookback_end,
                            fields=fields,
                            adj_type=adj_type,
                            use_cache=use_cache
                        )

                        if not lookback_df.empty:
                            closest_data = []
                            for code in codes:
                                code_data = lookback_df[lookback_df.index.get_level_values('code') == code]
                                if not code_data.empty:
                                    # 取该code在目标日期之前（含当日）的最新一条数据
                                    time_index = code_data.index.get_level_values('time')
                                    before_target = code_data[time_index <= time]
                                    if not before_target.empty:
                                        latest_row = before_target.groupby(level='code').tail(1).iloc[0]
                                        closest_data.append((code, latest_row))
                                    # 【v19 R5】没有不晚于目标时刻的数据就不给（原来退回「全部数据里最新的一条」，
                                    # 可能是目标时刻之后的 bar）；调用方按空结果处理。

                            if closest_data:
                                quotes_df = pd.DataFrame([row for _, row in closest_data])
                                quotes_df['code'] = [code for code, _ in closest_data]
                                quotes_df.set_index('code', inplace=True)

                                if use_cache:
                                    self.kline_cache.put(cache_key, quotes_df)

                                found_codes = [code for code, _ in closest_data]
                                logger.debug(f"日线向前回溯找到最近数据: {found_codes}")
                                return quotes_df
                    else:
                        # 分钟数据：只向过去回看 5 分钟，取每个 code 不晚于目标时刻的最近一根。
                        # 【v19 R5】原来按「与目标时刻的绝对时间差最小」在 ±5 分钟里找——当日此前一根 bar 都
                        # 没有（盘前 / 停牌）时会取到目标时刻之后的 bar（实证：09:30 查询返回 09:34 的收盘价）。
                        start_time = (time - timedelta(minutes=5)).strftime('%Y-%m-%d %H:%M:%S')
                        end_time = time.strftime('%Y-%m-%d %H:%M:%S')

                        klines_df = self.get_klines(
                            codes=codes,
                            market=market,
                            freq=freq,
                            start_date=start_time,
                            end_date=end_time,
                            fields=fields,
                            adj_type=adj_type,
                            use_cache=use_cache
                        )

                        if not klines_df.empty:
                            closest_data = []

                            for code in codes:
                                code_data = klines_df[klines_df.index.get_level_values('code') == code]
                                if code_data.empty:
                                    continue
                                seen = time_values = code_data.index.get_level_values('time')
                                seen = seen[seen <= time]
                                if seen.empty:
                                    continue
                                closest_timestamp = seen[seen.argmax()]
                                closest_row = code_data.loc[(closest_timestamp, code)]
                                closest_data.append(closest_row)

                            if closest_data:
                                quotes_df = pd.DataFrame(closest_data)
                                symbols = [row.name[1] if isinstance(row.name, tuple) else row.name for row in closest_data]
                                quotes_df['code'] = symbols
                                quotes_df.set_index('code', inplace=True)

                                if use_cache:
                                    self.kline_cache.put(cache_key, quotes_df)

                                logger.debug(f"使用最近数据获取行情: {len(codes)} 只股票")
                                return quotes_df

                    return pd.DataFrame()
            else:
                return pd.DataFrame()

        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            logger.error(f"获取行情数据失败: {e}")
            import traceback
            traceback.print_exc()
            return pd.DataFrame()
    
    # ==================== 因子数据接口 ====================
    
    def get_factors(self, factor_names: Union[str, List[str]], 
                   codes: Union[str, List[str]] = None,
                   market: str = 'cn_stock', freq: str = '1d',
                   start_date: Union[str, datetime] = None, 
                   end_date: Union[str, datetime] = None,
                   factor_type: str = 'matrix',
                   use_cache: bool = True) -> pd.DataFrame:
        """
        获取因子数据
        
        Args:
            factor_names: 因子名称或名称列表
            codes: 股票代码列表，如果为None则获取所有
            market: 市场名称 (目前主要支持cn_stock)
            freq: 数据频率
            start_date: 开始日期
            end_date: 结束日期
            factor_type: 因子类型 ('matrix' 或 'vector')
            use_cache: 是否使用缓存
        
        Returns:
            pd.DataFrame: 因子数据，MultiIndex(date, code)
        """
        if isinstance(factor_names, str):
            factor_names = [factor_names]
        
        if isinstance(codes, str):
            codes = [codes]
        elif codes is not None and hasattr(codes, '__iter__') and not isinstance(codes, list):
            codes = list(codes)       # 【全面测试第二轮 2026-12-20】ndarray / Index / Series / 生成器先物化：下一行 `if codes` 对多元素容器是真值歧义
        codes = self.clean_codes(codes) if codes else codes      # 【B61】显式传入的代码里混着 None / NaN 时，下面 sorted() 就会炸
        
        # 生成缓存键
        cache_key = self._generate_cache_key(
            'factors', tuple(sorted(factor_names)), 
            tuple(sorted(codes)) if codes else None,
            market, freq, str(start_date), str(end_date), factor_type
        )
        
        # 尝试从缓存获取
        if use_cache:
            cached_result = self.factor_cache.get(cache_key)
            if cached_result is not None:
                logger.debug(f"从缓存获取因子数据: {len(factor_names)} factors")
                return cached_result
        
        if factor_type == 'matrix':
            result_df = self._load_matrix_factors(
                factor_names, codes, market, freq, start_date, end_date
            )
        elif factor_type == 'vector':
            result_df = self._load_vector_factors(
                factor_names, codes, market, freq, start_date, end_date
            )
        else:
            raise ValueError(f"不支持的因子类型: {factor_type}")
        
        # 缓存结果
        if use_cache and not result_df.empty:
            self.factor_cache.put(cache_key, result_df)
        
        return result_df
    
    def save_factors(self, df_factors: pd.DataFrame, factor_list: List[str],
                     market: str, freq: str, factor_type: str = 'matrix',
                     max_workers: int = 8, buffer_size: int = 50) -> bool:
        """保存因子数据到磁盘，与 get_factors 读取格式严格对称。

        matrix: {factors}/matrix/{market}/{freq}/{year}/{code}/{factor_name}.pkl
                每个 pkl 为一个 pd.Series，index=time(datetime, name='time')，value=因子值
        vector: {factors}/vector/{market}/{freq}/{factor_name}.pkl （整表，含 time/code 列）

        Args:
            df_factors: MultiIndex(time, code) 的 DataFrame，需包含 factor_list 中的列
            factor_list: 要保存的因子名列表
            market/freq: 市场与频率
            factor_type: 'matrix' 或 'vector'
        Returns:
            bool: 是否保存成功
        """
        try:
            if df_factors is None or df_factors.empty:
                logger.warning("save_factors: 输入为空，跳过保存")
                return False
            if not isinstance(df_factors.index, pd.MultiIndex) or \
               'time' not in df_factors.index.names or 'code' not in df_factors.index.names:
                logger.error(f"save_factors: 索引需为 MultiIndex(time, code)，实际 {getattr(df_factors.index, 'names', None)}")
                return False

            # 重建索引确保 time 为 datetime（与读取端 tz 处理对称：写无 tz）
            times = pd.to_datetime(df_factors.index.get_level_values('time'))
            codes = df_factors.index.get_level_values('code')
            df = df_factors.set_axis(
                pd.MultiIndex.from_arrays([times, codes], names=['time', 'code']))

            if factor_type == 'vector':
                base = os.path.join(self.factors_data_dir, 'vector', market, freq)
                os.makedirs(base, exist_ok=True)
                for factor_name in factor_list:
                    if factor_name not in df.columns:
                        continue
                    df[[factor_name]].reset_index().to_pickle(
                        os.path.join(base, f"{factor_name}.pkl"))
                logger.info(f"save_factors: vector 保存完成 {factor_list}")
                return True

            # matrix: 按 (year, code, factor) 写 pkl
            count = 0
            for factor_name in factor_list:
                if factor_name not in df.columns:
                    logger.warning(f"save_factors: 因子 {factor_name} 不在列中，跳过")
                    continue
                # 按 code 分组，每组为一个 Series(index=time)；再按 year 分文件
                for code, grp in df[factor_name].groupby(level='code'):
                    s = grp.droplevel('code')
                    s.name = factor_name
                    for year, year_s in s.groupby(s.index.year):
                        if year_s.empty:
                            continue
                        save_dir = os.path.join(self.factors_data_dir, 'matrix',
                                                market, freq, str(year), str(code))
                        os.makedirs(save_dir, exist_ok=True)
                        year_s.to_pickle(os.path.join(save_dir, f"{factor_name}.pkl"))
                        count += 1
            logger.info(f"save_factors: matrix 保存完成, 因子={factor_list}, 写入文件数={count}")
            return True
        except Exception as e:
            logger.exception(f"save_factors 失败: {e}")
            return False

    def _load_matrix_factors(self, factor_names: List[str], codes: List[str],
                           market: str, freq: str, start_date: str, end_date: str) -> pd.DataFrame:
        """加载matrix格式因子数据"""
        # 统一处理时间格式
        start_date, end_date = self._normalize_dates(start_date, end_date)
        start_date = _norm_date(start_date, 'start_date')
        start_dt = pd.to_datetime(start_date)
        # 【走查 B82 2026-12-13】_normalize_dates 把结束日统一成 'YYYY-MM-DD'，直接转成 datetime 是当天 00:00，
        # 下面按 `index <= end_dt` 过滤时，最后一天 09:30 的 bar 被截掉——指标 / 估值 pkl 系统性地缺 12-31
        # （只要 12-31 是交易日：2014 / 2015 / 2019 / 2020 / 2021 / 2024 / 2025 年都是）。日期区间的结束日按整天包含。
        end_date = _norm_date(end_date, 'end_date')
        end_dt = pd.to_datetime(end_date).normalize() + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
        
        # 获取年份范围
        start_year = start_dt.year
        end_year = end_dt.year

        all_factor_data = []
        fallback_names = set()      # 【2026-12-12 走查 B57】没有 {名}.pkl、按旧文件名 {名}_0.pkl 读到的字段

        # 确定要加载的股票代码
        target_codes = self.clean_codes(codes) if codes else codes
        if target_codes is None:
            stock_list_df = self.get_stock_list(market=market)
            if not stock_list_df.empty:
                target_codes = self.clean_codes(stock_list_df['code'].tolist())
            else:
                logger.warning(f"无法获取市场 {market} 的股票列表，因子加载受限")
                return pd.DataFrame()

        # 按年份和股票代码加载数据
        for year in range(start_year, end_year + 1):
            factor_base_path = os.path.join(self.factors_data_dir, 'matrix', market, freq, str(year))
            if not os.path.exists(factor_base_path):
                continue

            for code in target_codes:
                stock_path = os.path.join(factor_base_path, code)
                if not os.path.exists(stock_path):
                    continue
                
                for factor_name in factor_names:
                    # 尝试不同的因子文件命名格式
                    factor_files = [
                        os.path.join(stock_path, f"{factor_name}.pkl"),
                        os.path.join(stock_path, f"{factor_name}_0.pkl")
                    ]
                    
                    factor_file = None
                    for potential_file in factor_files:
                        if os.path.exists(potential_file):
                            factor_file = potential_file
                            break
                    if factor_file is not None and factor_file.endswith('_0.pkl'):
                        fallback_names.add(factor_name)
                    
                    if factor_file is None:
                        logger.debug(f"Factor file not found for {factor_name} in {stock_path}")
                        continue

                    try:
                        with open(factor_file, 'rb') as f:
                            factor_series = pickle.load(f)
                        
                        if isinstance(factor_series, pd.Series) and not factor_series.empty:
                            logger.debug(f"Loaded factor {factor_name} for {code} in {year}, size: {len(factor_series)}")
                            
                            # 处理时区信息 - 保持本地时间不变，只移除时区信息
                            if hasattr(factor_series.index, 'tz') and factor_series.index.tz is not None:
                                # 直接移除时区信息，保持本地时间不变
                                factor_series.index = factor_series.index.tz_localize(None)
                            else:
                                factor_series.index = pd.to_datetime(factor_series.index)
                            
                            # 按日期过滤
                            filtered_series = factor_series[(factor_series.index >= start_dt) & (factor_series.index <= end_dt)]
                            
                            if not filtered_series.empty:
                                logger.debug(f"Filtered series for {factor_name} has {len(filtered_series)} records.")
                                df = filtered_series.to_frame(name=factor_name)
                                df['code'] = code
                                df = df.reset_index().set_index(['time', 'code'])
                                all_factor_data.append(df)

                    except Exception as e:
                        logger.warning(f"读取或处理因子文件失败 {factor_file}: {e}")

        if not all_factor_data:
            logger.debug("No factor data loaded.")
            index = pd.MultiIndex.from_arrays([[], []], names=['time', 'code'])
            return pd.DataFrame(columns=factor_names, index=index)
        
        # 合并所有DataFrame
        logger.debug(f"Concatenating {len(all_factor_data)} factor dataframes.")
        
        # 使用concat合并所有数据
        result_df = pd.concat(all_factor_data, axis=0, sort=False)
        
        # 如果有重复的索引，进行分组聚合（取平均值或最后一个值）
        if result_df.index.duplicated().any():
            logger.debug("Found duplicated index, aggregating...")
            result_df = result_df.groupby(level=[0, 1]).last()
        
        # 确保所有请求的列都存在
        existing_cols = [col for col in factor_names if col in result_df.columns]
        missing_cols = set(factor_names) - set(existing_cols)
        
        for col in missing_cols:
            result_df[col] = np.nan
        
        # 按时间和代码排序
        result_df = result_df.sort_index()
        
        logger.info(f"Successfully loaded factors: {existing_cols}, missing: {list(missing_cols)}")
        if fallback_names:
            # 【2026-12-12 走查 B57】说清读的是哪个口径：factor run 的基础字段组写的是 {字段}_0.pkl（2026-12-12 起与
            # factor init 同口径：有复权因子的市场前复权）；更早的项目里那份是未复权价——重跑一次 factor run 会按同一口径重写。
            logger.info(f"字段 {sorted(fallback_names)} 没有 {{名}}.pkl，按 {{名}}_0.pkl 读取"
                        f"（factor run 的基础字段组写的；2026-12-12 之前写的是未复权价，重跑 factor run 会按 factor init 的口径重写）")
        return result_df[factor_names]
    
    def _iter_matrix_factors_by_code_chunk(self, factor_names: List[str], codes: List[str],
                                            market: str, freq: str, start_date: str, end_date: str,
                                            chunk_size: int = 50):
        """按 code chunk 迭代加载 matrix 因子（1m 等大数据集用，避免全量进内存）。
        每个 chunk yield 一个 DataFrame（索引 time,code）。逻辑与 _load_matrix_factors 一致，
        仅外层按 code 分批。"""
        import glob
        start_date, end_date = self._normalize_dates(start_date, end_date)
        start_date = _norm_date(start_date, 'start_date')
        start_dt = pd.to_datetime(start_date)
        # 【走查 B82 2026-12-13】_normalize_dates 把结束日统一成 'YYYY-MM-DD'，直接转成 datetime 是当天 00:00，
        # 下面按 `index <= end_dt` 过滤时，最后一天 09:30 的 bar 被截掉——指标 / 估值 pkl 系统性地缺 12-31
        # （只要 12-31 是交易日：2014 / 2015 / 2019 / 2020 / 2021 / 2024 / 2025 年都是）。日期区间的结束日按整天包含。
        end_date = _norm_date(end_date, 'end_date')
        end_dt = pd.to_datetime(end_date).normalize() + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
        start_year = start_dt.year
        end_year = end_dt.year

        target_codes = self.clean_codes(codes) if codes else codes
        if target_codes is None:
            sl = self.get_stock_list(market=market)
            target_codes = self.clean_codes(sl['code'].tolist()) if (sl is not None and not sl.empty) else []
        if not target_codes:
            return

        for i in range(0, len(target_codes), chunk_size):
            chunk_codes = target_codes[i:i + chunk_size]
            chunk_data = []
            for year in range(start_year, end_year + 1):
                base = os.path.join(self.factors_data_dir, 'matrix', market, freq, str(year))
                if not os.path.exists(base):
                    continue
                for code in chunk_codes:
                    stock_path = os.path.join(base, code)
                    if not os.path.exists(stock_path):
                        continue
                    for fn in factor_names:
                        factor_file = None
                        for ff in [os.path.join(stock_path, f"{fn}.pkl"),
                                   os.path.join(stock_path, f"{fn}_0.pkl")]:
                            if os.path.exists(ff):
                                factor_file = ff
                                break
                        if factor_file is None:
                            continue
                        try:
                            with open(factor_file, 'rb') as f:
                                s = pickle.load(f)
                            if isinstance(s, pd.Series) and not s.empty:
                                if hasattr(s.index, 'tz') and s.index.tz is not None:
                                    s.index = s.index.tz_localize(None)
                                else:
                                    s.index = pd.to_datetime(s.index)
                                fs = s[(s.index >= start_dt) & (s.index <= end_dt)]
                                if not fs.empty:
                                    df = fs.to_frame(name=fn)
                                    df['code'] = code
                                    chunk_data.append(df.reset_index().set_index(['time', 'code']))
                        except Exception as e:
                            logger.warning(f"读取或处理因子文件失败 {factor_file}: {e}")
            if chunk_data:
                df = pd.concat(chunk_data, axis=0, sort=False)
                if df.index.duplicated().any():
                    df = df.groupby(level=[0, 1]).last()
                yield df

    def _load_vector_factors(self, factor_names: List[str], codes: List[str],
                           market: str, freq: str, start_date: str, end_date: str) -> pd.DataFrame:
        """加载vector格式因子数据"""
        base_vector_path = os.path.join(self.factors_data_dir, 'vector', market, freq)
        
        all_factors = []
        
        for factor_name in factor_names:
            vector_path = os.path.join(base_vector_path, f"{factor_name}.pkl")
            
            if os.path.exists(vector_path):
                try:
                    vector_df = pd.read_pickle(vector_path)
                    
                    # 确保time列为字符串格式（并归一去横线：兼容 Timestamp / 'YYYY-MM-DD'
                    # / 'YYYYMMDD' 三种历史落盘——区间比较统一按无横线字典序，否则
                    # '2024-01-02' >= '20240101' 恒 False 会把整表滤空，实测 save→get
                    # roundtrip 全空即此因，2026-10-29 tests/test_data_reference_apis.py）
                    if 'time' in vector_df.columns:
                        vector_df['time'] = vector_df['time'].astype(str).str.replace('-', '')
                        
                    # 根据日期范围过滤
                    if start_date and end_date and 'time' in vector_df.columns:
                        start_date_str = start_date.replace('-', '')
                        end_date_str = end_date.replace('-', '')
                        # 【走查 B82】time 带时刻（'20241231 09:30:00'）时整串比较会把最后一天滤掉，按日期前 8 位比
                        _t8 = vector_df['time'].astype(str).str[:8]
                        vector_df = vector_df[(_t8 >= start_date_str) & (_t8 <= end_date_str)]
                    
                    # 如果codes不为空，则筛选
                    if codes and 'code' in vector_df.columns:
                        vector_df = vector_df[vector_df['code'].isin(codes)]
                    
                    # 重命名因子列
                    if factor_name in vector_df.columns:
                        vector_df = vector_df[['code', 'time', factor_name]]
                        all_factors.append(vector_df)
                        
                except Exception as e:
                    logger.error(f"加载向量因子{factor_name}失败: {e}")
                    continue
        
        if not all_factors:
            index = pd.MultiIndex.from_arrays([[], []], names=['time', 'code'])
            return pd.DataFrame(columns=factor_names, index=index)
        
        # 合并所有因子
        result_df = all_factors[0]
        for factor_df in all_factors[1:]:
            result_df = result_df.merge(factor_df, on=['code', 'time'], how='outer')
        
        # 设置索引
        if 'code' in result_df.columns and 'time' in result_df.columns:
            result_df['time'] = pd.to_datetime(result_df['time'])
            result_df = result_df.set_index(['time', 'code'])
            result_df.index.names = ['time', 'code']

        return result_df
    
    # ==================== 参考数据接口 ====================
    
    @staticmethod
    def clean_codes(codes):
        """把标的代码清成「非空字符串」列表：None / NaN / 空串 / 纯空白一律丢掉，其它类型转成字符串并去掉首尾空白。

        【2026-12-12 走查 B61】生产项目的 us_stock 合并清单里有 1 行代码为空（pandas 读成 NaN）：
        _load_matrix_factors 拿它去拼路径，整次加载抛 TypeError 返回空表；回退到 get_klines 时，
        与它同一批（200 只）的标的整批比较失败——那一批标的的指标每晚漏更新，日志里每天 100 多条
        ERROR / WARNING。清单是数据，框架不该假设它没有脏行。"""
        out, dropped = [], 0
        for c in (codes if codes is not None else []):
            if c is None or (isinstance(c, float) and c != c):
                dropped += 1
                continue
            s = str(c).strip()
            if not s or s.lower() in ('nan', 'none'):
                dropped += 1
                continue
            out.append(s)
        if dropped:
            logger.warning(f"标的有 {dropped} 个代码为空（None / NaN / 空串），已忽略")
        return out

    def get_stock_list(self, market: str = 'cn_stock', use_cache: bool = True) -> pd.DataFrame:
        """获取股票列表"""
        check_path_component(market, 'market')       # 【D5】market 拼进 reference/<market>/<market>_list.csv
        cache_key = f"stock_list_{market}"
        
        if use_cache:
            cached_result = self.metadata_cache.get(cache_key)
            if cached_result is not None:
                return cached_result
        
        list_file = os.path.join(self.reference_data_dir, market, f"{market}_list.csv")

        # 如果标准文件名不存在，尝试查找其他可能的文件名
        if not os.path.exists(list_file):
            ref_dir = os.path.join(self.reference_data_dir, market)
            if os.path.isdir(ref_dir):
                for f in os.listdir(ref_dir):
                    if f.endswith('_list.csv') or f.endswith('_lst.csv'):
                        list_file = os.path.join(ref_dir, f)
                        logger.debug(f"[StockList] 使用替代列表文件: {f}")
                        break

            # 如果reference目录也没找到，尝试在list目录查找
            if not os.path.exists(list_file):
                list_dir = os.path.join(self.market_data_dir, 'list')
                if os.path.isdir(list_dir):
                    for f in os.listdir(list_dir):
                        if f.startswith(market) and '_list' in f and f.endswith('.csv'):
                            list_file = os.path.join(list_dir, f)
                            logger.debug(f"[StockList] 使用list目录文件: {f}")
                            break

        if os.path.exists(list_file):
            stock_list = pd.read_csv(list_file)
            if 'code' in stock_list.columns:
                # 【2026-12-12 走查 B61】代码列为空的行丢掉（pandas 读成 NaN，后面拼路径 / 比较都会出错）
                _ok = stock_list['code'].map(lambda x: isinstance(x, str) and bool(x.strip()))
                if not _ok.all():
                    logger.warning(f"股票列表 {os.path.basename(list_file)} 里有 {int((~_ok).sum())} 行代码为空，已忽略")
                    stock_list = stock_list[_ok]
            
            if use_cache:
                self.metadata_cache.put(cache_key, stock_list)
            
            return stock_list
        else:
            logger.warning(f"股票列表文件不存在: {list_file}")
            return pd.DataFrame()
    
    def get_adj_factors(self, market: str = 'cn_stock', codes: List[str] = None,
                       start_date: str = None, end_date: str = None,
                       use_cache: bool = True) -> pd.DataFrame:
        """获取复权因子"""
        check_path_component(market, 'market')       # 【D5】market 拼进 reference/<market>/<market>_adj.csv
        if not MarketConfig.supports_adjustment(market):
            logger.debug(f"市场 {market} 不支持复权")
            return pd.DataFrame()
        
        if codes is not None:
            codes = _norm_codes(codes)                # 【D5/D6】None = 全部代码；其余归一成 list[str] 并校验
        cache_key = self._generate_cache_key('adj_factors', market, tuple(sorted(codes)) if codes else None, start_date, end_date)
        
        if use_cache:
            cached_result = self.reference_cache.get(cache_key)
            if cached_result is not None:
                return cached_result
        
        # 使用预加载的复权因子数据
        if market in self.adj_factors_cache:
            adj_factors = self.adj_factors_cache[market].copy()
        else:
            # 如果预加载失败，则回退到文件读取
            adj_file = os.path.join(self.reference_data_dir, market, f"{market}_adj.csv")
            if os.path.exists(adj_file):
                adj_factors = pd.read_csv(adj_file)
            else:
                logger.debug(f"复权因子文件不存在: {adj_file}")
                return pd.DataFrame()
        
        # 过滤条件
        if codes:
            adj_factors = adj_factors[adj_factors['code'].isin(codes)]

        # 【全面测试 2026-12-20 D7】日期只认 _to_yyyymmdd 认得的写法（int / 'YYYYMMDD' / 'YYYY-MM-DD' / 非零填充 /
        # 带时间 / datetime），认不出直接清晰报错。原先 pd.to_datetime 把 int 当纳秒纪元（20240102 → 1970 年，
        # 下界形同虚设），解析失败又退到「不过滤」——写错的日期静默返回全量因子；上界还嵌在 `if start_date` 里，
        # 单独给 end_date 不生效。'' / None 仍按「不设界」处理（调用方约定）。
        start_date_int = _to_yyyymmdd(start_date, 'start_date') if start_date else None
        end_date_int = _to_yyyymmdd(end_date, 'end_date') if end_date else None
        if start_date_int is not None:
            adj_factors = adj_factors[adj_factors['date'] >= start_date_int]
        if end_date_int is not None:
            adj_factors = adj_factors[adj_factors['date'] <= end_date_int]
            
        if use_cache:
            self.reference_cache.put(cache_key, adj_factors)
        
        return adj_factors
    
    def get_trading_calendar(self, market: str = 'cn_stock',
                           start_date: Union[str, date] = None,
                           end_date: Union[str, date] = None,
                           use_cache: bool = True) -> List[date]:
        """获取交易日历"""
        check_path_component(market, 'market')       # 【D5】market 拼进 reference/<market>/<market>_calendar.csv
        cache_key = self._generate_cache_key('calendar', market, str(start_date), str(end_date))

        if use_cache:
            cached_result = self.calendar_cache.get(cache_key)
            if cached_result is not None:
                return cached_result

        calendar_file = os.path.join(self.reference_data_dir, market, f"{market}_calendar.csv")

        if not os.path.exists(calendar_file):
            logger.warning(f"交易日历文件不存在: {calendar_file}")
            # 生成默认交易日历
            if MarketConfig.is_continuous_market(market):
                # 连续市场按天生成
                # 【全面测试 D2/D3 2026-12-20】int / 非零填充日期同样归一（int 原来会被当成 epoch 纳秒）
                start_dt = (pd.Timestamp(datetime.strptime(str(_to_yyyymmdd(start_date, 'start_date')), '%Y%m%d'))
                            if start_date is not None else pd.NaT)
                end_dt = (pd.Timestamp(datetime.strptime(str(_to_yyyymmdd(end_date, 'end_date')), '%Y%m%d'))
                          if end_date is not None else pd.NaT)

                date_range = pd.date_range(start_dt, end_dt, freq='D')
                result_dates = [d.date() for d in date_range]
            else:
                # 传统市场排除周末
                # 【全面测试 D2/D3 2026-12-20】int / 非零填充日期同样归一（int 原来会被当成 epoch 纳秒）
                start_dt = (pd.Timestamp(datetime.strptime(str(_to_yyyymmdd(start_date, 'start_date')), '%Y%m%d'))
                            if start_date is not None else pd.NaT)
                end_dt = (pd.Timestamp(datetime.strptime(str(_to_yyyymmdd(end_date, 'end_date')), '%Y%m%d'))
                          if end_date is not None else pd.NaT)

                date_range = pd.date_range(start_dt, end_dt, freq='D')
                trading_days = date_range[date_range.weekday < 5]
                result_dates = [d.date() for d in trading_days]
        else:
            calendar_df = pd.read_csv(calendar_file)

            # 过滤条件
            # 【S7 修复 2026-12-11】is_open==1 过滤移出日期分支：原实现只在传了
            # start/end 日期时过滤，无日期参数返回全部行（13,527 天含 3,864 个周末，
            # is_open==1 仅 9,040 行）。带日期参数的行为（日期过滤 + is_open）不变。
            calendar_df['cal_date'] = calendar_df['cal_date'].astype(str)

            if start_date or end_date:
                # 【全面测试 D2/D3 2026-12-20】日期入参统一归一：原实现只认 (str, date)，传 int
                # （YYYYMMDD）时 start_date_int 未赋值 → UnboundLocalError；非零填充的 '2024-1-5'
                # 被当成整数 202415 参与比较 → 静默返回错误的区间。
                start_date_int = _to_yyyymmdd(start_date, 'start_date') if start_date else None
                end_date_int = _to_yyyymmdd(end_date, 'end_date') if end_date else None

                if start_date:
                    calendar_df = calendar_df[calendar_df['cal_date'].astype(int) >= start_date_int]
                if end_date:
                    calendar_df = calendar_df[calendar_df['cal_date'].astype(int) <= end_date_int]

            if 'is_open' in calendar_df.columns:
                calendar_df = calendar_df[calendar_df['is_open'] == 1]

            # 转换为date对象
            result_dates = []
            for date_str in calendar_df['cal_date'].tolist():
                if len(str(date_str)) == 8:  # YYYYMMDD
                    trade_date = datetime.strptime(str(date_str), '%Y%m%d').date()
                else:  # YYYY-MM-DD
                    trade_date = datetime.strptime(str(date_str), '%Y-%m-%d').date()
                result_dates.append(trade_date)

        result_dates = sorted(result_dates)

        if use_cache:
            self.calendar_cache.put(cache_key, result_dates)

        return result_dates

    def get_corporate_actions(self, market: str = 'cn_stock', query_date: Union[str, datetime.date] = None,
                              use_cache: bool = True) -> List[Dict[str, Any]]:
        """获取指定日期的公司行为数据（分红送股等）

        Args:
            market: 市场名称
            query_date: 查询日期
            use_cache: 是否使用缓存

        Returns:
            List[Dict]: 公司行为事件列表，每个事件包含:
                - symbol: 股票代码
                - action_date: 除权除息日
                - split_ratio: 送股比例（每10股送X股）
                - dividend_ratio: 分红比例（每10股派X元）
                - transfer_ratio: 转增比例（每10股转增X股）
        """
        try:
            # 转换日期格式
            if isinstance(query_date, date):
                date_str = query_date.strftime('%Y-%m-%d')
            elif isinstance(query_date, str):
                date_str = query_date
            else:
                date_str = datetime.now().strftime('%Y-%m-%d')

            # 尝试从reference目录读取分红送股数据
            # 优先使用 astock_finance_dividend.csv（Tushare格式）
            # 备选使用 market_corporate_actions.csv（通用格式）
            dividend_file = os.path.join(self.reference_data_dir, market, "astock_finance_dividend.csv")
            action_file = os.path.join(self.reference_data_dir, market, f"{market}_corporate_actions.csv")

            # 确定要使用的文件
            data_file = None
            use_tushare_format = False

            if os.path.exists(dividend_file):
                data_file = dividend_file
                use_tushare_format = True
            elif os.path.exists(action_file):
                data_file = action_file
                use_tushare_format = False
            else:
                logger.debug(f"公司行为文件不存在: {dividend_file} 或 {action_file}")
                return []

            # 读取CSV文件
            df = pd.read_csv(data_file)

            if use_tushare_format:
                # Tushare格式: astock_finance_dividend.csv
                # 列: code,end_date,ann_date,div_proc,stk_div,stk_bo_rate,stk_co_rate,cash_div,cash_div_tax,record_date,ex_date,pay_date,...
                # 只处理 "实施" 状态的记录
                if 'div_proc' in df.columns:
                    df = df[df['div_proc'] == '实施']

                # 按 ex_date（除权除息日）过滤
                # ex_date 格式可能是浮点数 20240607.0 或整数 20240607 或字符串 2024-06-07
                if 'ex_date' in df.columns:
                    df = df[df['ex_date'].notna()]

                    # 将查询日期转换为整数进行比较 (2024-06-07 -> 20240607)
                    query_date_int = int(date_str.replace('-', ''))

                    # 处理不同格式的 ex_date
                    def normalize_ex_date(x):
                        if pd.isna(x):
                            return None
                        # 如果是浮点数或整数，直接转换为整数
                        if isinstance(x, (int, float)):
                            try:
                                return int(x)
                            except:
                                return None
                        # 如果是字符串，尝试解析
                        x = str(x).strip()
                        # 尝试 YYYYMMDD 格式
                        if len(x) == 8 and x.isdigit():
                            return int(x)
                        # 尝试 YYYY-MM-DD 格式
                        if '-' in x:
                            try:
                                return int(x.replace('-', ''))
                            except:
                                return None
                        return None

                    df['ex_date_normalized'] = df['ex_date'].apply(normalize_ex_date)
                    df = df[df['ex_date_normalized'] == query_date_int]
                else:
                    return []

                # 转换为字典列表
                result = []
                for _, row in df.iterrows():
                    # stk_bo_rate: 送股比例（每10股送X股）
                    # stk_co_rate: 转增比例（每10股转增X股）
                    # cash_div: 现金分红（每10股派X元）
                    # cash_div_tax: 扣税后现金分红

                    stk_bo_rate = row.get('stk_bo_rate', 0)
                    stk_co_rate = row.get('stk_co_rate', 0)
                    cash_div = row.get('cash_div', 0)
                    stk_div = row.get('stk_div', None)

                    # 跳过没有任何公司行为的记录
                    if pd.isna(stk_bo_rate) and pd.isna(stk_co_rate) and pd.isna(cash_div) \
                            and (stk_div is None or pd.isna(stk_div)):
                        continue

                    # 2026-10-30 修复（v17 探针实锤）：split_ratio 取 stk_div
                    # （送转合计：送股+转增都扩股本）——原映射只取 stk_bo_rate
                    # （纯送股），转增型分配（002984.SZ 2024-04-19：stk_div=0.4/
                    # bo 空/co=0.4）的股本扩张在数据层整条丢失（split_ratio=0 →
                    # 事件退化为纯现金分红）。stk_div 缺失时回退 bo+co 合计。
                    _stk_div = float(stk_div) if stk_div is not None and not pd.isna(stk_div) and str(stk_div).strip() != '' else None
                    if _stk_div and _stk_div > 0:
                        _split = _stk_div
                    else:
                        _bo = float(stk_bo_rate) if pd.notna(stk_bo_rate) else 0
                        _co = float(stk_co_rate) if pd.notna(stk_co_rate) else 0
                        _split = _bo + _co
                    action = {
                        'symbol': row.get('code', ''),
                        'action_date': date_str,
                        'split_ratio': _split,
                        'dividend_ratio': float(cash_div) if pd.notna(cash_div) else 0,
                        'transfer_ratio': float(stk_co_rate) if pd.notna(stk_co_rate) else 0,
                        'record_date': row.get('record_date', ''),
                    }
                    result.append(action)

            else:
                # 通用格式: market_corporate_actions.csv
                # 过滤指定日期的数据
                if 'action_date' in df.columns:
                    df['action_date'] = pd.to_datetime(df['action_date']).dt.strftime('%Y-%m-%d')
                    df = df[df['action_date'] == date_str]
                elif 'date' in df.columns:
                    df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d')
                    df = df[df['date'] == date_str]

                if df.empty:
                    return []

                # 转换为字典列表
                result = []
                for _, row in df.iterrows():
                    action = {
                        'symbol': row.get('symbol', row.get('code', '')),
                        'action_date': row.get('action_date', row.get('date', date_str)),
                        'split_ratio': row.get('split_ratio', row.get('bonus_ratio', 0)),
                        'dividend_ratio': row.get('dividend_ratio', row.get('cash_dividend', 0)),
                        'transfer_ratio': row.get('transfer_ratio', 0),
                        'record_date': row.get('record_date', ''),
                    }
                    result.append(action)

            if result:
                logger.info(f"[公司行为] {date_str} 找到{len(result)}条事件")
                for action in result:
                    logger.debug(f"  {action['symbol']}: 送股={action['split_ratio']}, "
                                f"分红={action['dividend_ratio']}, 转增={action['transfer_ratio']}")

            return result

        except Exception as e:
            logger.warning(f"获取公司行为数据失败: {e}")
            return []
    
    # ==================== 工具方法 ====================
    
    def _normalize_dates(self, start_date: Union[str, datetime], 
                        end_date: Union[str, datetime]) -> Tuple[str, str]:
        """统一日期格式为YYYY-MM-DD"""
        if start_date is None:
            start_date = datetime.now().strftime('%Y-%m-%d')
        elif isinstance(start_date, datetime):
            start_date = start_date.strftime('%Y-%m-%d')
        elif len(start_date) == 8:  # YYYYMMDD
            start_date = f"{start_date[:4]}-{start_date[4:6]}-{start_date[6:8]}"
        
        if end_date is None:
            end_date = datetime.now().strftime('%Y-%m-%d')
        elif isinstance(end_date, datetime):
            end_date = end_date.strftime('%Y-%m-%d')
        elif len(end_date) == 8:  # YYYYMMDD
            end_date = f"{end_date[:4]}-{end_date[4:6]}-{end_date[6:8]}"
        
        return start_date, end_date
    
    def _has_price_fields(self, fields: List[str]) -> bool:
        """检查字段列表中是否包含价格字段"""
        price_fields = {'open', 'high', 'low', 'close'}
        return bool(set(fields) & price_fields)
    
    def _normalize_kline_time(self, df: pd.DataFrame, market: str) -> pd.DataFrame:
        """K线时间戳归一：tz-aware → 市场本地时区钟面 → 剥 tz(naive)。【P0-B1】

        - MultiIndex(time,code) 与普通 'time' 列两种形态均处理；
        - naive 输入直接返回(零开销)——cn/hk 的 CSV 路径已是本地钟面 naive；
        - 市场时区取 market_context.MARKET_CONFIG[market]['tz']，未知市场按 UTC。
        """
        if df is None or df.empty:
            return df
        from finhack.library.market_context import MARKET_CONFIG
        tz_str = MARKET_CONFIG.get(market, {}).get('tz', 'UTC')
        try:
            if isinstance(df.index, pd.MultiIndex) and 'time' in (df.index.names or []):
                t = df.index.get_level_values('time')
            elif 'time' in df.columns:
                t = df['time']
            else:
                return df
            if not isinstance(getattr(t, 'dtype', None), pd.DatetimeTZDtype):
                return df  # naive 已是本地钟面，无需处理
            if isinstance(t, pd.Index):
                t = t.to_series()
            converted = t.dt.tz_convert(tz_str).dt.tz_localize(None)
            df = df.copy()
            if isinstance(df.index, pd.MultiIndex) and 'time' in (df.index.names or []):
                # set_levels 要求"去重后的 level 值"，与逐行值不等长——必须整索引重建
                arrays = [converted.values if name == 'time'
                          else df.index.get_level_values(name)
                          for name in df.index.names]
                df.index = pd.MultiIndex.from_arrays(arrays, names=df.index.names)
            else:
                df['time'] = converted.values
            logger.debug(f"[tz-normalize] {market}: tz-aware → {tz_str} 钟面 naive")
            return df
        except Exception as e:
            logger.warning(f"[tz-normalize] {market} 时间戳归一失败(返回原数据): {e}")
            return df

    def _normalize_adj_type(self, adj_type: str) -> str:
        """标准化复权类型参数"""
        adj_type_mapping = {
            'qfq': 'front',  # 前复权
            'hfq': 'back',   # 后复权  
            'front': 'front',
            'back': 'back',
            'none': 'none'
        }
        return adj_type_mapping.get(adj_type, adj_type)
    
    def _apply_adjustment_auto(self, df: pd.DataFrame, market: str, adj_type: str) -> pd.DataFrame:
        """get_klines 的复权入口：按帧里的标的数选实现，算法与结果相同。

        - 标的数 ≥ _FAST_ADJ_MIN_CODES：整表版 _apply_adjustment_fast（不逐标的循环、不逐标的去筛
          复权因子表；它自己出错会退回逐标的版）。
        - 否则：逐标的版 _apply_adjustment（因子子表小，循环开销可以忽略）。

        此前 get_klines 一律走逐标的版：每只标的都在「本次查询的因子子表」上做一次全表比较、再用
        DataFrame.update 对齐回写，耗时与标的数的平方成正比（500 只 × 90 天实测 55 秒，未复权 0.2 秒）；
        默认策略按前复权取信号，等于每个交易日白等一分钟。
        """
        adj_type = self._normalize_adj_type(adj_type)
        try:
            many = (isinstance(df.index, pd.MultiIndex) and 'code' in (df.index.names or [])
                    and df.index.get_level_values('code').nunique() >= self._FAST_ADJ_MIN_CODES)
        except Exception:
            many = False
        if many and adj_type != 'none' and MarketConfig.supports_adjustment(market):
            return self._apply_adjustment_fast(df, market, adj_type)
        return self._apply_adjustment(df, market, adj_type)

    def _apply_adjustment_fast(self, df: pd.DataFrame, market: str, adj_type: str) -> pd.DataFrame:
        """与 _apply_adjustment 同一套算法的整表版：前复权 = 价格 × 当日因子 ÷ 该标的最新因子；后复权 = ÷ 该标的首个因子；
        因子按交易日向后对齐；该标的完全没有因子则不动。区别只是不再逐标的循环、逐标的去筛复权因子表
        （merge_asof 按标的分组一次对齐）。

        【2026-12-12 走查 B66】_apply_adjustment 对每只标的都做一次 merge_asof、并把整张复权因子表按代码筛一遍——
        300 只标的前复权 + 后复权 23 秒，全市场 5600 只一次 7 分钟。基础字段入库（`finhack factor init`）与 `factor run` 的
        基础字段组要用它，等于每跑一次因子都白等几分钟。这个版本同样的数据 1～2 秒，结果与 _apply_adjustment 逐值相同
        （tests/test_oob_base_field_alignment.py::TestFastAdjustment 用真实的 DataInterface 对照）；对齐不了（带时区等）就退回逐标的版。"""
        adj_type = self._normalize_adj_type(adj_type)
        if df.empty or adj_type == 'none' or not MarketConfig.supports_adjustment(market):
            return df
        fields = [f for f in ('open', 'high', 'low', 'close', 'vwap') if f in df.columns]
        if not fields or not isinstance(df.index, pd.MultiIndex) or 'code' not in df.index.names:
            return df
        try:
            # 先按帧里的标的筛复权因子表（isin 比对整张表排序 / 分组便宜得多——整表上千万行）
            adj = self.get_adj_factors(market=market, codes=None, start_date=None, end_date=None, use_cache=True)
            adj = adj[adj['code'].isin(df.index.get_level_values('code').unique())]
            if adj.empty:
                return df
            a = pd.DataFrame({'code': adj['code'].to_numpy(),
                              'time': pd.to_datetime(adj['date'].astype(str), format='%Y%m%d'),
                              'adj_factor': adj['adj_factor'].to_numpy()}).sort_values('time', kind='stable')
            # 【2026-12-12 晚 走查 B67】首个 / 最新因子按日期取：该标的最早的一天 / 最晚的一天（a 已按日期排好序）。
            # 原来按文件行序取（groupby.first / last）：生产的 cn_stock_adj.csv 是「按日期分块追加」的，后补的历史块
            # 排在文件后段（行序 ≠ 日期序），788 只标的的首行不是它最早的一天——后复权的基准取错。
            grouped = a.groupby('code', sort=False)['adj_factor']
            first, last = grouped.first(), grouped.last()
            left = df.reset_index().sort_values('time', kind='stable')
            m = pd.merge_asof(left, a, on='time', by='code', direction='backward')
            m = m.set_index(['time', 'code']).reindex(df.index)          # 回到原来的行序
            # 【2026-12-20 修复】基准因子必须在还原行序「之后」取：原来在上面按「按时间排好序的行序」取 anchor、
            # 下面按「原行序」取 factor——输入没按时间排序时（1m 路径的帧是按代码成组的）两者错位，价格完全算错
            # （真实 1m 子集实测原价 2.89 → 761.5）。日线帧本就按时间排序，所以此前只有走 get_klines 分派的
            # 多标的 1m 复权查询会踩到。
            codes_here = m.index.get_level_values('code')
            anchor = (codes_here.map(last) if adj_type == 'front' else codes_here.map(first)).astype(float).to_numpy()
            factor = m['adj_factor'].to_numpy(dtype=float)
            ok = ~np.isnan(factor) & ~np.isnan(anchor)                      # 该标的有因子、且这一行对得上因子
            out = df.copy()
            for f in fields:
                v = m[f].to_numpy()
                # 与逐标的版一致（连运算顺序都一样）：它用 DataFrame.update 回写，update 不覆盖 NaN——对不上因子的行保持原价
                # 【全面测试 2026-12-20】保持输入价格列的 dtype：逐标的版经 DataFrame.update 回写，float32 列仍是
                # float32；这里直接赋值会把列提升成 float64（随机 150 例与逐标的版不等价）。float64 输入下 astype
                # 是空操作，结果逐位不变。
                out[f] = np.where(ok, v * factor / anchor, v).astype(df[f].dtype, copy=False)
            return out
        except Exception as e:
            logger.warning(f"应用复权（整表版）失败: {e}，改用逐标的版")
            return self._apply_adjustment(df, market, adj_type)

    def _apply_adjustment(self, df: pd.DataFrame, market: str, adj_type: str) -> pd.DataFrame:
        """
        应用复权计算
        
        Args:
            df: K线数据，index为MultiIndex(time, symbol)
            market: 市场名称
            adj_type: 复权类型 ('qfq'/'front': 前复权, 'hfq'/'back': 后复权)
            
        Returns:
            pd.DataFrame: 复权后的数据
        """
        # 标准化复权类型
        adj_type = self._normalize_adj_type(adj_type)
        
        if df.empty or adj_type == 'none' or not MarketConfig.supports_adjustment(market):
            return df
        
        try:
            # 获取复权因子
            symbols = df.index.get_level_values('code').unique().tolist()
            adj_factors = self.get_adj_factors(
                market=market,
                codes=symbols,
                start_date=None,
                end_date=None,  # 获取全部历史数据
                use_cache=True
            )
            
            if adj_factors.empty:
                logger.debug(f"未找到{market}的复权因子数据，返回原始数据")
                return df
            
            # 转换复权因子日期格式
            adj_factors = adj_factors.copy()
            adj_factors['date'] = pd.to_datetime(adj_factors['date'].astype(str), format='%Y%m%d')
            
            result_df = df.copy()
            
            # 价格字段(vwap 随价格同口径复权：amount/volume 口径不含复权信息，需与 OHLC 一致缩放)【P0-B2 配套】
            price_fields = ['open', 'high', 'low', 'close', 'vwap']
            available_price_fields = [field for field in price_fields if field in result_df.columns]
            
            if not available_price_fields:
                return result_df
            
            # 按股票分组处理复权
            for symbol in symbols:
                if symbol not in df.index.get_level_values('code'):
                    continue
                
                # 获取该股票的复权因子
                symbol_adj = adj_factors[adj_factors['code'] == symbol].copy()
                if symbol_adj.empty:
                    continue
                
                # 获取该股票的K线数据
                symbol_data = result_df.xs(symbol, level='code').reset_index()

                if symbol_data.empty:
                    continue
                
                # 合并复权因子（使用向前填充）
                symbol_data['time'] = pd.to_datetime(symbol_data['time'])
                
                # 准备复权因子数据，确保时间戳类型一致
                adj_for_merge = symbol_adj[['date', 'adj_factor']].copy()
                adj_for_merge['time'] = pd.to_datetime(adj_for_merge['date'])
                
                # 确保两个时间序列都是相同的datetime精度
                symbol_data['time'] = symbol_data['time'].astype('datetime64[ns]')
                adj_for_merge['time'] = adj_for_merge['time'].astype('datetime64[ns]')
                
                # 将复权因子数据与K线数据对齐
                # 【全面测试第三轮 2026-12-21】右侧按稳定排序：复权因子表同一代码同一天有重复行时，「取哪一条」要有定数——
                # 规格是保留文件中靠后的一条（与 drop_duplicates(keep='last') 一致）。整表版本来就是稳定排序，这里原来用默认快排，
                # 取到靠前还是靠后取决于数据，两版结果就随标的数而变。
                merged_data = pd.merge_asof(
                    symbol_data.sort_values('time', kind='stable'),
                    adj_for_merge[['time', 'adj_factor']].sort_values('time', kind='stable'),
                    on='time',
                    direction='backward'  # 使用向前查找
                )
                
                # 应用复权计算
                # 【S6+S8 修复 2026-12-11】首/末因子直接从 symbol_adj（本查询已加载的
                # 该标的全部历史因子）按日期排序取。
                # S6：原实现 iloc[0]/iloc[-1] 按文件行序取——cn_stock_adj.csv 主体按
                #   日期分块、2000 年前是后补行，788/6178 个 code 的首行不是其最早日期
                #   （600881.SH 9.80 vs 87.86），后复权价被等比低估 1.1~9 倍。
                # S8：原实现每标的再调 2 次 get_adj_factors → 整表 copy+isin 过滤
                #   1874 万行（实测 0.3s/标的，5500 只约 24 分钟/次），且缓存键按
                #   codes 列表区分逐标的撑爆 reference_cache。
                _sym_factors = symbol_adj[['date', 'adj_factor']].dropna(
                    subset=['adj_factor']).sort_values('date', kind='stable')      # 首个 / 最新因子：同一天重复时取靠后的一条

                if adj_type == 'front':
                    # 前复权：当前价格 = 原始价格 * 当前复权因子 / 最新复权因子
                    latest_adj_factor = (
                        _sym_factors['adj_factor'].iloc[-1] if not _sym_factors.empty else 1.0)

                    for field in available_price_fields:
                        if field in merged_data.columns and not merged_data['adj_factor'].isna().all():
                            merged_data[field] = merged_data[field] * merged_data['adj_factor'] / latest_adj_factor

                elif adj_type == 'back':
                    # 后复权：当前价格 = 原始价格 * 当前复权因子 / 首个复权因子
                    first_adj_factor = (
                        _sym_factors['adj_factor'].iloc[0] if not _sym_factors.empty else 1.0)

                    for field in available_price_fields:
                        if field in merged_data.columns and not merged_data['adj_factor'].isna().all():
                            merged_data[field] = merged_data[field] * merged_data['adj_factor'] / first_adj_factor
                
                # 更新结果数据
                merged_data = merged_data.set_index(['time'])
                merged_data['code'] = symbol
                merged_data = merged_data.set_index(['code'], append=True).reorder_levels(['time', 'code'])

                # 更新result_df中对应股票的数据
                result_df.update(merged_data[available_price_fields])
            
            logger.debug(f"应用{adj_type}复权完成，处理{len(symbols)}只股票")
            return result_df
            
        except Exception as e:
            logger.warning(f"应用复权失败: {e}，返回原始数据")
            return df

    def _optimize_dtypes(self, df: pd.DataFrame) -> pd.DataFrame:
        """优化DataFrame的数据类型以减少内存占用

        Args:
            df: 原始DataFrame

        Returns:
            优化后的DataFrame
        """
        if df.empty:
            return df

        try:
            original_memory = df.memory_usage(deep=True).sum()

            # 价格列保持 float64（2026-10-30 定性修复，与 data_center._optimize_dtypes
            # 同款）：float32 价格经撮合/账务运算污染现金账户（np.float32 标量与
            # Python float 运算保持 float32——百万级现金 ulp≈0.06 元，equity 守恒
            # 伪差 17 日实证 [invariant I1 float32 精度带]；值落 0.0625 网格铁证）。
            # 代价：价格 4 列 float64（总宽 +~25%）——正确性优先于内存。
            # CSV 优先路径（本函数）是 cryptospot/swap 等用例实际加载链——仅修
            # data_center 侧时本路径仍产生 float32 污染（probe 实证 17 日 warn 未消）。

            # 优化成交量 (int64 -> int32；float 量列[如 crypto 小数币量]保持不动)
            if 'volume' in df.columns and df['volume'].dtype == 'int64':
                df['volume'] = df['volume'].astype('int32')

            # 优化成交额 (float64 -> float32)
            if 'amount' in df.columns and df['amount'].dtype == 'float64':
                df['amount'] = df['amount'].astype('float32')

            new_memory = df.memory_usage(deep=True).sum()
            if original_memory > 0:
                saved_pct = (original_memory - new_memory) / original_memory * 100
                if saved_pct > 1:  # 只记录显著的节省
                    logger.debug(f"[内存优化] 数据类型优化节省 {saved_pct:.1f}% 内存 ({original_memory/1024**2:.1f}MB -> {new_memory/1024**2:.1f}MB)")

        except Exception as e:
            logger.debug(f"[内存优化] 数据类型优化失败: {e}")

        return df

    def clear_cache(self, cache_type: str = None):
        """清空缓存"""
        if cache_type is None or cache_type == 'all':
            self.kline_cache.clear()
            self.factor_cache.clear()
            self.reference_cache.clear()
            self.calendar_cache.clear()
            self.metadata_cache.clear()
            logger.info("已清空所有缓存")
        elif cache_type == 'kline':
            self.kline_cache.clear()
            logger.info("已清空K线缓存")
        elif cache_type == 'factor':
            self.factor_cache.clear()
            logger.info("已清空因子缓存")
        elif cache_type == 'reference':
            self.reference_cache.clear()
            self.calendar_cache.clear()
            self.metadata_cache.clear()
            logger.info("已清空参考数据缓存")
    
    def get_cache_stats(self) -> Dict[str, Dict[str, int]]:
        """获取缓存统计信息"""
        return {
            'kline_cache': {
                'size': self.kline_cache.size(),
                'max_size': self.kline_cache.max_size
            },
            'factor_cache': {
                'size': self.factor_cache.size(),
                'max_size': self.factor_cache.max_size
            },
            'reference_cache': {
                'size': self.reference_cache.size(),
                'max_size': self.reference_cache.max_size
            },
            'calendar_cache': {
                'size': self.calendar_cache.size(),
                'max_size': self.calendar_cache.max_size
            },
            'metadata_cache': {
                'size': self.metadata_cache.size(),
                'max_size': self.metadata_cache.max_size
            }
        }
    
    def shutdown(self):
        """关闭数据接口（缓存清理线程一并停下）"""
        if getattr(self, '_cleanup_stop', None) is not None:
            self._cleanup_stop.set()
        # 【全面测试第三轮 2026-12-21】等缓存清理线程把手里这一轮做完（最多 5 秒），再关线程池、清缓存
        cleanup_thread = getattr(self, '_cleanup_thread', None)
        if cleanup_thread is not None and cleanup_thread is not threading.current_thread():
            cleanup_thread.join(timeout=5)
        self.thread_pool.shutdown(wait=True)
        self.clear_cache()
        logger.info("数据接口已关闭")


# 全局数据接口实例：按「解析后的项目路径」分键（【走查 B18 2026-12-14】原来是单个全局实例——同进程里
# get_data_interface(项目A) 之后再 get_data_interface(项目B) 返回的还是 A 的实例，dashboard / 多项目脚本读到别的项目的数据）
_data_interfaces: Dict[str, DataInterface] = {}


def _resolve_interface_key(project_path) -> str:
    if project_path is None:
        try:
            from runtime.constant import BASE_DIR
            project_path = BASE_DIR
        except ImportError:
            raise ValueError("未指定project_path且无法从runtime获取BASE_DIR")
    return os.path.realpath(os.path.abspath(str(project_path)))


def get_data_interface(project_path: str = None, cache_config: Dict[str, Any] = None) -> DataInterface:
    """获取数据接口：每个项目路径一个实例（同一项目多次调用拿到同一个）"""
    key = _resolve_interface_key(project_path)
    di = _data_interfaces.get(key)
    if di is None:
        di = _data_interfaces[key] = DataInterface(key, cache_config)
    return di


def shutdown_data_interface():
    """关闭数据接口（全部项目实例）"""
    for di in list(_data_interfaces.values()):
        try:
            di.shutdown()
        except Exception as e:
            logger.warning(f"关闭数据接口失败: {e}")
    _data_interfaces.clear()
