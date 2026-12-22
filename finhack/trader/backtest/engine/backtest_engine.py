"""
主回测引擎

协调EventCenter、TradeCenter、DataCenter三大组件实现完整的回测流程
（策略调度由 EventCenter 的 scheduled_tasks + _handle_on_time_sync 驱动）
"""

from finhack.library.user_error import UserFacingError


class NoMarketDataError(UserFacingError):
    """回测区间内没有任何行情文件（【v19】）：命令行按退出码 4 结束并打印「怎么办」，不再「成功」跑完一条空曲线。"""

import os
import pickle
from datetime import datetime, timedelta, date
from pathlib import Path
from typing import Dict, List, Optional, Any
import pandas as pd
import numpy as np

import finhack.library.log as Log
from finhack.library.return_alignment import align_daily_returns, align_positional, to_date_key

from ..constants import (
    SHORT_POSITION_SUFFIX,
    ANNUAL_TRADING_DAYS,
    DEFAULT_INITIAL_CASH,
    DEFAULT_RISK_FREE_RATE,
    MIN_ORDER_QUANTITY,
    ABNORMAL_DAILY_RETURN_THRESHOLD,
    POSITION_DUST_THRESHOLD,
    ZOMBIE_ORDER_THRESHOLD,
)
from ..models.enums import *  # Engine 段（强制平仓/风控）仍直接使用 Side 等枚举
from ..models.account import Account
from ..models.position import Position
from ..models.order import Order
from ..models.trade import Trade


# ========== 回测前预校验用的两个小工具（【v24 OSS-16 / OSS-20 2026-12-17】，只读文件、不碰数据库） ==========

def _corporate_action_file(market_data_dir, market):
    """回测入账分红送股读的是哪个文件（与 finhack/library/data.py::get_corporate_actions 同一查找顺序）。

    返回 (路径, 格式)，格式为 'tushare'（astock_finance_dividend.csv）或 'generic'（<市场>_corporate_actions.csv）；都不在返回 (None, None)。"""
    ref = os.path.join(str(market_data_dir), 'reference', str(market))
    if os.path.exists(os.path.join(ref, 'astock_finance_dividend.csv')):
        return os.path.join(ref, 'astock_finance_dividend.csv'), 'tushare'
    generic = os.path.join(ref, f'{market}_corporate_actions.csv')
    if os.path.exists(generic):
        return generic, 'generic'
    return None, None


def _count_corporate_actions_in_range(path, kind, start_date, end_date):
    """分红送股文件里除权除息日落在 [start_date, end_date] 内的记录数（筛选口径同 get_corporate_actions）。

    读不出来（列不对、文件坏了）返回 None；读取失败不抛，预校验不能因为一个文件挡住回测。"""
    try:
        s = int(str(start_date)[:10].replace('-', ''))
        e = int(str(end_date)[:10].replace('-', ''))
        if kind == 'tushare':
            df = pd.read_csv(path, usecols=lambda c: c in ('div_proc', 'ex_date'))
            if 'ex_date' not in df.columns:
                return None
            if 'div_proc' in df.columns:
                df = df[df['div_proc'] == '实施']
            ex = df['ex_date']
            if ex.empty:
                return 0
            num = pd.to_numeric(ex, errors='coerce')                       # 20240607 / 20240607.0
            txt = pd.to_numeric(ex.astype(str).str.replace('-', '', regex=False).str.strip(), errors='coerce')
            ex_int = num.where(num.notna(), txt)
            return int(((ex_int >= s) & (ex_int <= e)).sum())
        df = pd.read_csv(path)
        col = 'action_date' if 'action_date' in df.columns else ('date' if 'date' in df.columns else None)
        if col is None:
            return None
        d = pd.to_datetime(df[col], errors='coerce').dt.strftime('%Y%m%d')
        return int(((d >= str(s)) & (d <= str(e))).sum())
    except Exception:
        return None


def _has_bars_before_start(market_data_dir, market, frequency, start_date, sample=20):
    """回测起点之前有没有前序行情（只看文件口径的三种布局）。

    日线收盘守卫（有意的防未来设计）下，首个交易日只能用到「前一根 bar」：起点就是行情第一天时没有前一根、不会成交。
    返回 True（有）/ False（没有）/ None（看不出来：行情目录不在、或起点当年一只标的的行情文件都没有）。
    """
    s = str(start_date)[:10]
    try:
        sy = int(s[:4])
    except ValueError:
        return None
    cb = os.path.join(str(market_data_dir), 'kline', 'codebased', str(market), str(frequency))
    tb = os.path.join(str(market_data_dir), 'kline', 'timebased', str(market), str(frequency))
    if not (os.path.isdir(cb) or os.path.isdir(tb)):
        return None
    # 1) 上一年整年的数据在（年份目录 / 年分片 parquet / timebased 年目录）→ 起点前一定有行情
    prev = os.path.join(cb, str(sy - 1))
    if os.path.isdir(prev) and any(f.endswith(('.csv', '.parquet')) for f in os.listdir(prev)):
        return True
    if os.path.exists(os.path.join(cb, f'{sy - 1}.parquet')) or os.path.isdir(os.path.join(tb, str(sy - 1))):
        return True
    # 2) 起点当年：抽样若干标的的年份 CSV，看最早一根 bar 是否早于起点（列序 time,code,open,…，无表头）
    yd = os.path.join(cb, str(sy))
    files = sorted(f for f in os.listdir(yd) if f.endswith('.csv')) if os.path.isdir(yd) else []
    if files:
        step = max(1, len(files) // sample)
        earliest = []
        for fn in files[::step][:sample]:
            try:
                with open(os.path.join(yd, fn)) as fh:
                    for _ in range(3):
                        p = fh.readline().split(',')
                        d = str(p[0])[:10]
                        if len(d) == 10 and d[4] == '-' and d[:4].isdigit():
                            earliest.append(d)
                            break
            except Exception:
                continue
        if earliest:
            return min(earliest) < s
    # 3) 年分片 parquet：time 列最小值
    pq = os.path.join(cb, f'{sy}.parquet')
    if os.path.exists(pq):
        try:
            t = pd.read_parquet(pq, columns=['time'])
            return bool(len(t)) and (str(t['time'].min())[:10] < s)
        except Exception:
            return None
    # 4) timebased：{年}/{月}/{日}/ 目录名（月、日各取两位数字，与起点的月日比较）
    ty = os.path.join(tb, str(sy))
    if os.path.isdir(ty):
        first_md = None
        for m in sorted(os.listdir(ty)):
            md = os.path.join(ty, m)
            if not os.path.isdir(md) or not str(m)[-2:].isdigit():
                continue
            for d in sorted(os.listdir(md)):
                if os.path.isdir(os.path.join(md, d)) and str(d)[-2:].isdigit():
                    v = int(str(m)[-2:]) * 100 + int(str(d)[-2:])
                    first_md = v if first_md is None else min(first_md, v)
        if first_md is None:
            return None
        return first_md < int(s[5:7] + s[8:10])
    return None


# ========== 性能优化工具类 ==========

class TimeFormatter:
    """
    时间字符串格式化缓存器 - 性能优化

    避免重复调用 strftime，缓存格式化结果
    同一分钟的多个事件共享同一个格式化字符串
    """
    _cache: Dict[tuple, str] = {}
    _cache_date: Optional[date] = None

    @classmethod
    def format(cls, dt: datetime) -> str:
        """格式化时间为字符串，使用缓存加速"""
        if dt is None:
            return '--:--:--'

        current_date = dt.date()

        # 新的一天，清空缓存
        if cls._cache_date != current_date:
            cls._cache.clear()
            cls._cache_date = current_date

        # 以 (hour, minute) 为键缓存
        minute_key = (dt.hour, dt.minute)
        if minute_key not in cls._cache:
            cls._cache[minute_key] = dt.strftime('%Y-%m-%d %H:%M:%S')

        return cls._cache[minute_key]

    @classmethod
    def format_range(cls, start: datetime, end: datetime) -> tuple:
        """批量格式化开始和结束时间"""
        return cls.format(start), cls.format(end)

    @classmethod
    def clear(cls):
        """清空缓存（用于测试）"""
        cls._cache.clear()
        cls._cache_date = None


from .trade_center import TradeCenter, _match_quote_symbols, _is_positive_finite_number as _is_positive_finite  # TradeCenter 拆分至独立模块（再导出保持兼容）

def _safe_float(val, default=0.0):
    """安全转换为float，处理pd.NA/NaN等异常值"""
    try:
        if val is pd.NA or pd.isna(val):
            return default
        return float(val)
    except (TypeError, ValueError):
        return default

def extract_latest_prices_batch(klines_df: pd.DataFrame, symbols: List[str]) -> Dict[str, Dict]:
    """
    批量提取最新价格 - 性能优化

    使用 groupby 代替循环查询 MultiIndex，性能提升 5-10 倍

    Args:
        klines_df: K线数据，MultiIndex(time, code)
        symbols: 需要提取的股票代码列表

    Returns:
        Dict[symbol, {'close': price, 'volume': vol}]
    """
    if klines_df.empty:
        return {}

    result = {}

    try:
        # 方法1: 使用 groupby 批量获取每个股票的最后一行（最快）
        # groupby().last() 一次性获取所有股票的最新数据
        latest = klines_df.groupby(level='code').last()

        has_volume = 'volume' in latest.columns

        # 【期货多后缀支持】构建base code到查询symbol的映射
        # 处理如 IF2401 vs IF2401.CCFX vs IF2401.CFFEX 等不同格式
        symbol_base_map = {}  # base_code -> query_symbol
        for s in symbols:
            base = s.split('.')[0] if '.' in s else s
            symbol_base_map[base] = s

        # 构建 DataFrame 索引中 base code 到 index key 的映射
        index_base_map = {}  # base_code -> actual_index_key
        for idx_key in latest.index:
            base = idx_key.split('.')[0] if '.' in str(idx_key) else str(idx_key)
            index_base_map[base] = idx_key

        for symbol in symbols:
            try:
                # 先精确匹配
                if symbol in latest.index:
                    row = latest.loc[symbol]
                    result[symbol] = {
                        'close': _safe_float(row['close']),
                        'volume': _safe_float(row['volume']) if has_volume else 0
                    }
                else:
                    # 模糊匹配：通过base code
                    base = symbol.split('.')[0] if '.' in symbol else symbol
                    if base in index_base_map:
                        idx_key = index_base_map[base]
                        row = latest.loc[idx_key]
                        result[symbol] = {
                            'close': _safe_float(row['close']),
                            'volume': _safe_float(row['volume']) if has_volume else 0
                        }
            except (KeyError, IndexError):
                continue

    except Exception as e:
        # 回退方案: 使用 xs 逐个查询（仍然比 get_level_values 快）
        Log.logger.debug(f"[extract_latest_prices_batch] groupby失败，回退到xs方式: {e}")
        for symbol in symbols:
            try:
                symbol_data = klines_df.xs(symbol, level='code')
                if not symbol_data.empty:
                    result[symbol] = {
                        'close': _safe_float(symbol_data['close'].iloc[-1]),
                        'volume': _safe_float(symbol_data['volume'].iloc[-1]) if 'volume' in symbol_data.columns else 0
                    }
            except (KeyError, IndexError):
                continue

    return result
from ..events.event_types import EventTypeEnum, BaseEvent
class BacktestEngine:
    """回测引擎主类"""

    def __init__(self, context: Dict, data_center, event_center, event_bus):
        self.context = context
        self.data_center = data_center
        self.event_center = event_center
        self.event_bus = event_bus

        # 初始化交易中心 - 注入market_adapter实现市场规则委托
        market_name = context.get('settings', {}).get('market', 'cn_stock')
        market_adapter = None
        if self.event_center and hasattr(self.event_center, 'market_adapters'):
            market_adapter = self.event_center.market_adapters.get(market_name)
        self.trade_center = TradeCenter(context, market_adapter=market_adapter, data_center=data_center)
        self._last_synced_date = None  # 日期同步缓存

        # 智能加速跳过追踪（用于合并日志）
        self._skip_total_minutes = 0.0
        self._skip_start_time = None

        # 撮合跳过追踪（用于合并无活跃订单的日志）
        self._match_skip_count = 0
        self._match_skip_start_time = None
        
        # 注册所有市场事件的默认处理器
        market_events = [
            EventTypeEnum.DAY_START,
            EventTypeEnum.BEFORE_MARKET,
            EventTypeEnum.PRE_OPENING_START,
            EventTypeEnum.PRE_OPENING_END,
            EventTypeEnum.MATCHING_START,
            EventTypeEnum.OPENING_PRICE_DETERMINED,
            EventTypeEnum.MARKET_START,
            EventTypeEnum.MORNING_END,
            EventTypeEnum.AFTERNOON_START,
            EventTypeEnum.CLOSING_START,
            EventTypeEnum.CLOSING_END,
            EventTypeEnum.CLOSING_PRICE_DETERMINED,
            EventTypeEnum.MARKET_END,
            EventTypeEnum.DAILY_BAR_CLOSED,
            EventTypeEnum.AFTER_MARKET,
            EventTypeEnum.DAY_END
        ]
        
        for event_type in market_events:
            self.event_center.event_bus.register_handler(event_type, self._process_event_sync)
        
        # 注册动态事件的默认处理器
        dynamic_events = [
            EventTypeEnum.ON_TIME,
            EventTypeEnum.TRY_MATCH,
            EventTypeEnum.ORDER_SUBMISSION,
            EventTypeEnum.ORDER_CANCELLATION,
            EventTypeEnum.ORDER_REJECT,
            EventTypeEnum.ORDER_FILL
        ]
        
        for event_type in dynamic_events:
            self.event_center.event_bus.register_handler(event_type, self._process_event_sync)

    def _is_cn_future(self):
        """检查当前市场是否为期货（有交割）。优先问 adapter，否则 fallback market==。"""
        adapter = getattr(self, 'market_adapter', None)
        if adapter:
            try: return adapter.has_delivery()
            except Exception: pass
        market = self.context.get('settings', {}).get('market', '')
        return market == 'cn_future'

    def _is_crypto_swap(self):
        """检查当前市场是否为加密永续（有资金费率）。优先问 adapter。"""
        adapter = getattr(self, 'market_adapter', None)
        if adapter:
            try: return adapter.has_funding_rate()
            except Exception: pass
        market = self.context.get('settings', {}).get('market', '')
        return market == 'global_cryptoswap'

    def _uses_margin(self):
        """检查当前市场是否使用保证金（衍生品）。优先问 adapter。"""
        adapter = getattr(self, 'market_adapter', None)
        if adapter:
            try: return adapter.is_derivatives()
            except Exception: pass
        return self._is_cn_future() or self._is_crypto_swap()

    def _sync_backtest_date(self, current_date: date):
        """同步回测日期到所有市场适配器

        确保所有适配器使用回测日期而非系统日期，
        避免历史回测使用当前的交易规则、佣金率、保证金比例等。

        Args:
            current_date: 回测当前日期
        """
        if self._last_synced_date == current_date:
            return
        self._last_synced_date = current_date

        # 通过 TradeCenter 获取 market_adapter 并同步
        adapter = getattr(self.trade_center, 'market_adapter', None)
        if adapter and hasattr(adapter, 'set_current_date'):
            adapter.set_current_date(current_date)
        # 同步数据中心引用（供 validate_order 取前收盘/标的元数据，如 cn_stock 涨跌停校验）
        if adapter and hasattr(adapter, 'set_data_center') and self.data_center is not None:
            adapter.set_data_center(self.data_center)

    def _has_pending_orders(self):
        """检查是否有挂单（未成交的订单）

        Returns:
            bool: True表示有挂单，False表示没有挂单
        """
        # 使用 active_orders，性能更好
        return len(self.trade_center.active_orders) > 0
        
    def _handle_order_submission(self, event: Dict):
        """处理订单提交事件"""
        # 订单提交逻辑已在place_order中处理
        pass
        
    def _handle_order_cancellation(self, event: Dict):
        """处理订单撤销事件"""
        # 订单撤销逻辑已在cancel_order中处理
        pass
        
    def _get_context_filepath(self) -> Optional[str]:
        """获取上下文文件路径"""
        settings = self.context.get('settings', {})
        base_dir = settings.get('base_dir', os.getcwd())
        running_dir = Path(base_dir) / "data" / "running"
        running_dir.mkdir(parents=True, exist_ok=True)

        # 使用策略名和market生成文件名
        strategy_name = settings.get('strategy_name', 'unknown')
        market = settings.get('market', 'unknown')
        filename = f"backtest_{market}_{strategy_name}.pkl"
        return str(running_dir / filename)

    def _save_context(self) -> bool:
        """保存上下文到文件（用于模拟盘续跑）

        Returns:
            bool: 是否保存成功
        """
        try:
            filepath = self._get_context_filepath()
            if not filepath:
                return False

            # 准备保存的数据
            save_data = {
                'context': self.context,
                'trade_center_state': {
                    'account': self.trade_center.account.to_dict() if hasattr(self.trade_center.account, 'to_dict') else self.trade_center.account.__dict__,
                    'positions': {k: v.to_dict() if hasattr(v, 'to_dict') else v.__dict__
                                 for k, v in self.trade_center.positions.items()},
                    'orders': {k: v.to_dict() if hasattr(v, 'to_dict') else v.__dict__
                              for k, v in self.trade_center.orders.items()},
                    'order_id_counter': self.trade_center.order_id_counter,
                    'trade_id_counter': self.trade_center.trade_id_counter,
                },
                'saved_at': datetime.now().isoformat(),
                'saved_end_date': self.context.get('settings', {}).get('end_date'),
            }

            with open(filepath, 'wb') as f:
                pickle.dump(save_data, f)

            Log.logger.info(f"上下文已保存到: {filepath}")
            return True
        except Exception as e:
            Log.logger.error(f"保存上下文失败: {e}")
            return False

    def _load_context(self) -> Optional[Dict]:
        """加载保存的上下文

        Returns:
            Optional[Dict]: 保存的上下文数据，如果不存在则返回None
        """
        try:
            filepath = self._get_context_filepath()
            if not filepath or not os.path.exists(filepath):
                return None

            with open(filepath, 'rb') as f:
                save_data = pickle.load(f)

            Log.logger.info(f"从文件加载上下文: {filepath}")
            Log.logger.info(f"保存时间: {save_data.get('saved_at')}")
            Log.logger.info(f"保存时的结束日期: {save_data.get('saved_end_date')}")
            return save_data
        except Exception as e:
            Log.logger.error(f"加载上下文失败: {e}")
            return None

    def _restore_from_saved_context(self, saved_data: Dict) -> datetime:
        """从保存的上下文恢复状态

        Args:
            saved_data: 保存的上下文数据

        Returns:
            datetime: 恢复的开始时间（从保存的结束时间的下一天开始）
        """
        # 恢复context状态
        saved_context = saved_data['context']
        self.context.update(saved_context)

        # 恢复TradeCenter状态
        tc_state = saved_data['trade_center_state']
        if 'account' in tc_state:
            from ..models.account import Account
            self.trade_center.account = Account.from_dict(tc_state['account'])

        # 恢复positions
        from ..models.position import Position
        self.trade_center.positions = {}
        for symbol, pos_data in tc_state.get('positions', {}).items():
            self.trade_center.positions[symbol] = Position.from_dict(pos_data)

        # 恢复orders
        from ..models.order import Order
        self.trade_center.orders = {}
        for order_id, order_data in tc_state.get('orders', {}).items():
            self.trade_center.orders[order_id] = Order.from_dict(order_data)

        # 恢复活跃订单
        self.trade_center.active_orders = {
            k: v for k, v in self.trade_center.orders.items()
            if v.status not in [OrderStatus.FILLED, OrderStatus.CANCELLED, OrderStatus.REJECTED]
        }

        # 恢复计数器
        self.trade_center.order_id_counter = tc_state.get('order_id_counter', 1)
        self.trade_center.trade_id_counter = tc_state.get('trade_id_counter', 1)

        # 计算新的开始时间：从保存结束日期的下一天开始
        saved_end_date_str = saved_data.get('saved_end_date')
        if saved_end_date_str:
            saved_end_date = datetime.strptime(saved_end_date_str, '%Y-%m-%d %H:%M:%S')
            new_start_date = saved_end_date + timedelta(days=1)
            Log.logger.info(f"从保存的上下文恢复，新的开始日期: {new_start_date.strftime('%Y-%m-%d')}")
            return new_start_date

        return None

    def _precheck_data(self, market, frequency, universe, start_date, end_date, calendar):
        """回测前数据预校验（warning 模式：只告警，绝不阻断回测）。

        防止坏数据（残缺/缺失/异常值）静默流入回测——这是"坏数据→坏回测"的最后一道闸门。
        检查项：
          1. universe 覆盖率：codebased 有数据的标的数 / universe
          2. OHLC 合理性：抽样 high>=low>0、close>0、无空值
          3. adj_factor 对齐(cn_stock/cn_fund)：复权因子表存在且非空
          4. 分红送股(cn_stock)：文件在不在；在的话区间内有没有除权除息记录（【v24 OSS-16】原来只查区间中点那一天）
          5. 回测起点之前有没有前序行情（【v24 OSS-20】：没有的话首个交易日不成交）
        任何异常只 Log.logger.warning；预校验自身出错也被吞掉，确保不影响回测。
        """
        import os as _os
        tag = "[数据预校验]"
        self._precheck_reminders = []          # 回测结束时在绩效行后面再提一遍的事（如「没入账分红」）
        try:
            mdir = getattr(self.data_center, 'market_data_dir', None)
            if not mdir:
                Log.logger.warning(f"{tag} 取不到数据目录，跳过预校验")
                return
            _src = str((self.context.get('settings') or {}).get('data_source') or 'file')
            if not _os.path.isdir(mdir) and _src != 'file':
                Log.logger.warning(f"{tag} 取不到数据目录({mdir})，跳过预校验")
                return
            if not _os.path.isdir(mdir):
                # 【v19】行情目录本身都不存在（新项目还没采过行情）= 零行情，按下面同一句指引处理，不能「跳过预校验」后跑一条空曲线
                Log.logger.error(f"{tag} 行情目录不存在: {mdir}")
                return ("回测区间 {0}～{1} 内 {2}/{3} 没有任何行情文件（行情目录 {4} 都还不存在——项目还没采过行情）。\n"
                        "  最省事：finhack demo init（仓库自带的演示数据包，100 只 A 股 + 8 个指数 2019～2025；零网络、不用 token）；\n"
                        "  自己采：finhack collector run --vendor=akshare limit=50（免费；有 token 用 --vendor=tushare）；\n"
                        "  已有行情文件就拷到 data/market/kline/（格式见 docs/数据格式.md）；\n"
                        "  或者区间写错了：核对 start_time / end_time。"
                        ).format(str(start_date)[:10], str(end_date)[:10], market, frequency, mdir)
            # 解析年份范围
            try:
                sy = int(str(start_date)[:4]); ey = int(str(end_date)[:4])
                years = list(range(sy, ey + 1))
            except Exception:
                years = []
            risks = []

            # ---- 0. 零行情（【v19 2026-12-16】致命，不再只是告警）----
            # 整个回测区间在行情目录下一行数据都没有时，回测原来会「成功」跑完一条全是初始资金的空曲线、
            # 结果落盘、退出码 0——脚本 / 定时任务 / 新用户都看不出有问题（实测：空项目 trader run）。
            # 两种 codebased 布局（{年}/{代码}.csv、{年}.parquet）与 timebased（{年}/{月}/{日}/）都看。
            if years and _src == 'file':
                cb_base0 = _os.path.join(mdir, 'kline', 'codebased', str(market), str(frequency))
                tb_base0 = _os.path.join(mdir, 'kline', 'timebased', str(market), str(frequency))
                _has_any = False
                for y in years:
                    if _os.path.exists(_os.path.join(cb_base0, f"{y}.parquet")):
                        _has_any = True
                        break
                    _yd = _os.path.join(cb_base0, str(y))
                    if _os.path.isdir(_yd) and any(fn.endswith(('.csv', '.parquet')) for fn in _os.listdir(_yd)):
                        _has_any = True
                        break
                    if _os.path.isdir(_os.path.join(tb_base0, str(y))):
                        _has_any = True
                        break
                if not _has_any:
                    Log.logger.error(f"{tag} 回测区间内没有任何行情文件")
                    return ("回测区间 {0}～{1} 内 {2}/{3} 没有任何行情文件（{4} 与 timebased 目录下都没有这些年份的数据）。\n"
                            "  最省事：finhack demo init（仓库自带的演示数据包，100 只 A 股 + 8 个指数 2019～2025；零网络、不用 token）；\n"
                        "  自己采：finhack collector run --vendor=akshare limit=50（免费；有 token 用 --vendor=tushare）；\n"
                            "  已有行情文件就拷到 data/market/kline/（格式见 docs/数据格式.md）；\n"
                            "  或者区间写错了：核对 start_time / end_time。"
                            ).format(str(start_date)[:10], str(end_date)[:10], market, frequency, cb_base0)

            # ---- 1. universe 覆盖率 ----
            if universe and years:
                cb_base = _os.path.join(mdir, 'kline', 'codebased', str(market), str(frequency))
                avail = set()
                for y in years:
                    yd = _os.path.join(cb_base, str(y))
                    if _os.path.isdir(yd):
                        for fn in _os.listdir(yd):
                            if fn.endswith('.csv'):
                                avail.add(fn[:-4])
                uni = set(universe)
                covered = uni & avail
                cov = len(covered) / len(uni) if uni else 1.0
                if cov < 0.5:
                    risks.append(f"universe 覆盖率仅 {cov*100:.1f}%({len(covered)}/{len(uni)})，大量标的缺 codebased {frequency} 数据 → 可能静默用空/缺数据")
                elif cov < 0.9:
                    risks.append(f"universe 覆盖率 {cov*100:.1f}%({len(covered)}/{len(uni)})，部分标的缺数据")

            # ---- 2. OHLC 合理性（抽样最近年份的若干标的）----
            if years:
                sample_dir = _os.path.join(mdir, 'kline', 'codebased', str(market), str(frequency), str(years[-1]))
                if _os.path.isdir(sample_dir):
                    import random as _r
                    files = [f for f in _os.listdir(sample_dir) if f.endswith('.csv')]
                    _r.shuffle(files)
                    bad = 0; checked = 0
                    for fn in files[:10]:
                        try:
                            with _os.open(_os.path.join(sample_dir, fn)) as fh:
                                rows = fh.read().strip().split('\n')[-200:]
                            for line in rows:
                                p = line.split(',')
                                if len(p) < 8: continue
                                try:
                                    o, h, l, c = float(p[2]), float(p[3]), float(p[4]), float(p[5])
                                except ValueError:
                                    continue
                                checked += 1
                                if not (h >= l > 0 and o > 0 and c > 0):
                                    bad += 1
                        except Exception:
                            continue
                    if checked and bad / checked > 0.001:
                        risks.append(f"OHLC 异常：抽样 {checked} 行有 {bad} 行 high<low/≤0/NaN({bad*100//checked}%)")

            # ---- 3. adj_factor 对齐(cn_stock/cn_fund) ----
            if market in ('cn_stock', 'cn_fund') and years:
                adj_name = 'cn_stock_adj.csv' if market == 'cn_stock' else 'cn_fund_adj.csv'
                adj_file = _os.path.join(mdir, 'reference', str(market), adj_name)
                if not _os.path.exists(adj_file) or _os.path.getsize(adj_file) < 100:
                    risks.append(f"复权因子表缺失或为空：{adj_file} → 复权价不正确(除权日虚假跳变)")

            # ---- 4. 分红送股：文件在不在 + 区间内有没有除权除息（cn_stock） ----
            # 【v24 OSS-16 2026-12-17】原来只拿区间中点那一天去查、查到空就告警：没有分红文件的项目与有文件的项目打的是
            # 同一句「corporate_actions 在 <某日> 返回空」，用户看不出自己少算了分红（只拷三样参考文件复现文档数字时
            # ma_cross 96.19% vs 80.78%）；有文件时中点那天恰好没有除权除息也会误报。现在直接看文件：不在 → 写明路径与
            # 影响，并在回测结束的绩效行后面再提一遍；在 → 数区间内的除权除息记录，为 0 才提示。
            if market == 'cn_stock':
                ca_path, ca_kind = _corporate_action_file(mdir, market)
                ref_dir = _os.path.join(mdir, 'reference', str(market))
                if ca_path is None:
                    risks.append(f"分红送股文件不存在（{ref_dir}/astock_finance_dividend.csv，或同目录的 {market}_corporate_actions.csv）"
                                 f" → 回测不入账任何分红送股，持仓期间除息的收益会少算（照文档做数字对不上时先查这个）；"
                                 f"补上文件后重跑，格式见 docs/数据格式.md")
                    self._precheck_reminders.append(
                        f"本次回测没有入账分红送股（项目里没有 {ref_dir}/astock_finance_dividend.csv）——"
                        f"持仓期间除息的收益会少算；照文档复现数字对不上时，先补这个文件再重跑")
                else:
                    n_ca = _count_corporate_actions_in_range(ca_path, ca_kind, start_date, end_date)
                    if n_ca is None:
                        risks.append(f"分红送股文件读不出来：{ca_path} → 分红送股可能整体未加载")
                    elif n_ca == 0 and calendar and len(calendar) > 60:
                        risks.append(f"分红送股文件 {_os.path.basename(ca_path)} 里没有除权除息日落在 "
                                     f"{str(start_date)[:10]}～{str(end_date)[:10]} 的记录 → 这段回测等于没有分红；核对文件覆盖的年份")

            # ---- 5. 回测起点之前有没有前序行情（文件口径） ----
            # 【v24 OSS-20 2026-12-17】日线收盘守卫（有意的防未来设计）下，首个交易日只能用到「前一根 bar」；
            # 只拷了回测当年的行情时起点就是行情第一天、没有前一根 → 首日不成交（买入持有 22.27% vs 文档 22.75%）。
            if _src == 'file' and calendar:
                has_prev = _has_bars_before_start(mdir, market, frequency, start_date)
                if has_prev is False:
                    risks.append(f"回测起点 {str(start_date)[:10]} 之前没有任何 {market}/{frequency} 行情 → 首个交易日（{str(calendar[0])[:10]}）"
                                 f"拿不到前一根 bar、不会成交；要首日成交请把前一年的行情也放进来（或把 start_time 往后挪一个交易日）")
                    self._precheck_reminders.append(
                        f"回测起点 {str(start_date)[:10]} 之前没有行情，首个交易日没有成交（日线收盘守卫要用到前一根 bar）——"
                        f"要首日成交，把前一年的行情也放进 data/market/kline/")

            # ---- 输出 ----
            if risks:
                Log.logger.warning(f"{tag} 发现 {len(risks)} 项数据风险(warning模式未阻断，但回测结果可信度存疑)：")
                for r in risks:
                    Log.logger.warning(f"{tag}   - {r}")
            else:
                Log.logger.info(f"{tag} 通过：universe 覆盖/adj/分红送股/前序行情/OHLC 抽样均正常")
        except Exception as e:
            Log.logger.warning(f"{tag} 预校验自身异常(已忽略，不影响回测)：{e}")

    def run_sync(self, start_date: str, end_date: str, strategy, scheduled_tasks: List):
        """运行回测 - 同步版本"""
        import time as _run_perf_time
        _run_start = _run_perf_time.perf_counter()
        Log.logger.info(f"开始回测: {start_date} -> {end_date}")

        # 保存策略引用
        self.strategy = strategy

        # 初始化全局函数
        self.initialize_global_functions()

        # 如果策略有set_order_functions函数，则调用它
        if hasattr(strategy, 'set_order_functions'):
            strategy.set_order_functions(
                globals()['order_value'],
                globals()['order_volume']
            )

        # ========== 模拟盘：检查是否有保存的上下文 ==========
        settings = self.context.get('settings', {})
        simulation_mode = settings.get('simulation_mode', False)
        context_persistence = settings.get('context_persistence', False)

        if simulation_mode and context_persistence:
            saved_data = self._load_context()
            if saved_data:
                saved_end_date_str = saved_data.get('saved_end_date')
                current_end_date = datetime.strptime(end_date, '%Y-%m-%d %H:%M:%S')

                # 如果当前结束日期 > 保存的结束日期，说明用户延长了回测时间
                if saved_end_date_str:
                    saved_end_date = datetime.strptime(saved_end_date_str, '%Y-%m-%d %H:%M:%S')
                    if current_end_date > saved_end_date:
                        Log.logger.info(f"检测到延长结束日期：{saved_end_date} -> {current_end_date}")
                        Log.logger.info("从保存的上下文恢复状态...")
                        restored_start = self._restore_from_saved_context(saved_data)
                        if restored_start:
                            start_date = restored_start.strftime('%Y-%m-%d %H:%M:%S')
                            Log.logger.info(f"新的开始日期: {start_date}")
                        else:
                            Log.logger.warning("恢复上下文失败，使用原始配置")
                    else:
                        Log.logger.info("检测到保存的上下文，但结束日期未延长，正常回测")

        # 生成交易日历
        calendar = self._generate_calendar_sync(start_date, end_date)
        Log.logger.info(f"交易日历已生成，共{len(calendar)}天")

        # 将日历存入context，供策略API（get_trading_calendar）直接使用
        self.context['calendar'] = calendar

        # 设置调度任务
        self.event_center.set_scheduled_tasks(scheduled_tasks)
        
        # 获取市场设置
        market = self.context.get('settings', {}).get('market', 'cn_stock')
        frequency = self.context.get('settings', {}).get('freq', '1d')

        # ===== 数据预校验（warning 模式）：回测前体检，坏数据只告警不阻断 =====
        # 【v19】唯一的例外是「区间内一行行情都没有」：那不是数据质量存疑，是根本没法回测 → NoMarketDataError。
        try:
            _fatal = self._precheck_data(
                market=market,
                frequency=frequency,
                universe=self.context.get('universe', None),
                start_date=start_date,
                end_date=end_date,
                calendar=calendar,
            )
        except Exception as _e:
            Log.logger.warning(f"[数据预校验] 预校验调用异常(已忽略，不影响回测)：{_e}")
            _fatal = ''
        if _fatal:
            raise NoMarketDataError(_fatal)

        # 1m 预加载的开关与月数：命令行 / 配置文件（见 data_center.resolve_preload_options）。
        # 【2026-12-20】原来两处都写 `hasattr(self.context, 'data_config')` 再取属性，而 context 是普通 dict——
        # 开关读不到（配了 false 照样预加载），且这里的 extra_months=3 只进了日志、从没传给 DataCenter
        # （它内部按 1 个月加载）。现在解析一次、两处调用都用它、日志说的是实际加载的月数。
        from finhack.trader.backtest.core.data_center import resolve_preload_options
        enable_preload, extra_months = resolve_preload_options(self.context)

        # 如果是1分钟频率，预加载当前月及前几个月的数据
        if frequency == '1m':
            if enable_preload:
                Log.logger.info(f"检测到1分钟频率回测，启用预加载策略（当前月 + 前{extra_months}个月）")

                # 预加载第一个交易日所在月及前N个月的数据
                if calendar:
                    first_trade_date = calendar[0]
                    Log.logger.info(f"开始预加载初始数据: {first_trade_date}（当前月 + 前{extra_months}个月）")
                    Log.logger.info(f"开始预加载 {market} 数据（当前月及前{extra_months}个月历史数据）...")

                    # 获取universe（股票池）
                    universe = self.context.get('universe', None)

                    self.data_center.ensure_monthly_data_loaded(
                        market=market,
                        current_date=first_trade_date,
                        universe=universe,
                        frequency=frequency,
                        extra_months=extra_months,
                    )
                    Log.logger.info(f"初始数据预加载完成（已加载当前月及前{extra_months}个月历史数据）")
            else:
                Log.logger.info("检测到1分钟频率回测，使用按需加载策略（禁用预加载）")
                Log.logger.info("使用按需加载策略，数据将在策略需要时加载")
        
        # 记录上一次处理的月份，用于检测月份变化
        last_processed_month = None

        # 【性能诊断】启动耗时
        _startup_time = _run_perf_time.perf_counter() - _run_start
        Log.logger.info(f"[性能] 启动耗时: {_startup_time:.2f}s")
        
        # 主循环：遍历每个交易日
        # BUG 4 fix: 账户清零检测计数器
        self._zero_asset_days = 0
        self._bankruptcy_triggered = False
        _initial_capital = self.context.get('settings', {}).get('initial_capital', 1000000)

        for trade_date in calendar:
            import time as _perf_time
            _day_t0 = _perf_time.perf_counter()

            self.context['current_dt'] = trade_date
            self._sync_backtest_date(trade_date.date())
            Log.logger.debug(f"交易日: {trade_date.strftime('%Y-%m-%d')}")
            
            # 检查是否进入新的月份
            if frequency == '1m':
                current_month = f"{trade_date.year}-{trade_date.month:02d}"
                if current_month != last_processed_month:
                    Log.logger.info(f"检测到进入新月份: {current_month}")

                    # 是否启用预加载、加载几个月：开关与月数在主循环之前解析好了（见上）
                    if enable_preload:
                        Log.logger.info(f"进入新月份 {current_month}，预加载本月及前{extra_months}个月数据")

                        # 预加载当前月及前N个月的数据
                        self.data_center.ensure_monthly_data_loaded(
                            market=market,
                            current_date=trade_date,
                            universe=self.context.get('universe', None),
                            frequency=frequency,
                            extra_months=extra_months,
                        )
                    else:
                        Log.logger.info(f"进入新月份 {current_month}，使用按需加载")

                    last_processed_month = current_month
            
            # 生成当日事件列表
            daily_events = self.event_center.generate_daily_events(trade_date.date())

            # 调试：打印前3个事件
            Log.logger.debug(f"生成了 {len(daily_events)} 个事件")
            for idx in range(min(3, len(daily_events))):
                e = daily_events[idx]
                Log.logger.info(f"  [{idx}] {e.event_time} ({e.event_type.value})")
                Log.logger.debug(f"[事件列表] [{idx}] {e.event_time} ({e.event_type.value})")
            
            # 按时间顺序处理事件
            i = 0
            while i < len(daily_events):
                # 即时空转检测：账户完全归零时跳过当天剩余事件
                if i == 0:
                    try:
                        acct = self.account
                        pos = self.trade_center.positions if hasattr(self.trade_center, 'positions') else {}
                        if (acct.cash_available <= 0
                            and len(pos) == 0
                            and getattr(acct, 'margin_used', 0) <= 0):
                            Log.logger.info(f"账户已完全归零（无现金、无持仓、无保证金），"
                                          f"跳过 {trade_date.date()} 剩余事件")
                            self._zero_asset_days += 1
                            if self._zero_asset_days >= 3:
                                Log.logger.warning(f"账户归零连续{self._zero_asset_days}天，回测提前终止")
                                break
                            break  # 跳过当天剩余事件
                    except Exception:
                        pass

                event = daily_events[i]

                # 【性能诊断】事件级计时
                _evt_t0 = __import__('time').perf_counter()
                self._process_event_sync(event, strategy)
                _evt_dt = __import__('time').perf_counter() - _evt_t0
                _evt_key = event.event_type.value
                if not hasattr(self, '_perf_event_timings'):
                    self._perf_event_timings = {}
                if _evt_key not in self._perf_event_timings:
                    self._perf_event_timings[_evt_key] = [0.0, 0]
                self._perf_event_timings[_evt_key][0] += _evt_dt
                self._perf_event_timings[_evt_key][1] += 1
                # 慢事件告警（>1秒）
                if _evt_dt > 1.0:
                    Log.logger.warning(f"[性能] 慢事件 {_evt_key} @ {event.event_time}: {_evt_dt:.3f}s")

                # 穿仓破产检测：强平导致负余额后立即终止
                if self._bankruptcy_triggered:
                    Log.logger.warning(f"账户穿仓破产，回测提前终止于 {trade_date.date()}")
                    break

                # 智能加速逻辑：仅在1分钟频率下生效
                frequency = self.context.get('settings', {}).get('freq', '1d')

                # 检查策略是否注册了MARKET_BAR_1M事件处理器
                strategy_has_bar_handler = (
                    hasattr(strategy, 'event_handlers') and
                    EventTypeEnum.MARKET_BAR_1M in strategy.event_handlers
                )

                # 如果没有注册1分钟K线处理器，在MARKET_BAR_1M事件时跳过
                if frequency == '1m' and not strategy_has_bar_handler:
                    if event.event_type == EventTypeEnum.MARKET_BAR_1M:
                        Log.logger.debug(f"智能加速：跳过MARKET_BAR_1M事件 {event.event_time}")
                        i += 1
                        continue
                    elif event.event_type == EventTypeEnum.TRY_MATCH:
                        # 检查是否有需要即时撮合的订单
                        has_pending_orders = self._has_pending_orders()
                        active_count = len(self.trade_center.active_orders) if hasattr(self.trade_center, 'active_orders') else 0
                        # 检查是否有需要即时撮合的市价单（排除僵尸单：remaining_volume < ZOMBIE_ORDER_THRESHOLD）
                        has_market_orders = False
                        if hasattr(self.trade_center, 'active_orders') and active_count > 0:
                            from ..models.order import OrderType
                            has_market_orders = any(
                                o.order_type == OrderType.MARKET and o.remaining_volume > ZOMBIE_ORDER_THRESHOLD
                                for o in self.trade_center.active_orders.values()
                            )
                        has_only_stale_orders = has_pending_orders and not has_market_orders

                        can_skip = not has_pending_orders or has_only_stale_orders
                        if can_skip:
                            # 无挂单或仅有限价单时，跳过所有TRY_MATCH，直达下一个ON_TIME或重要事件
                            next_event_idx = i + 1
                            important_events = [
                                EventTypeEnum.ON_TIME,
                                EventTypeEnum.MARKET_START,
                                EventTypeEnum.MORNING_END,
                                EventTypeEnum.AFTERNOON_START,
                                EventTypeEnum.CLOSING_START,
                                EventTypeEnum.MARKET_END,
                            ]
                            while next_event_idx < len(daily_events):
                                next_event = daily_events[next_event_idx]
                                if next_event.event_type in important_events:
                                    break
                                next_event_idx += 1

                            if next_event_idx > i + 1 and next_event_idx < len(daily_events):
                                target_event = daily_events[next_event_idx]
                                time_diff = (target_event.event_time - event.event_time).total_seconds() / 60

                                if self._skip_start_time is None:
                                    self._skip_start_time = event.event_time
                                self._skip_total_minutes += time_diff

                                i = next_event_idx
                                continue

                i += 1

            # 每日结束时，输出剩余的累积跳过日志
            if self._skip_total_minutes > 0:
                Log.logger.info(f"智能加速：累计跳过 {self._skip_total_minutes:.0f} 分钟 (从 {self._skip_start_time} 到交易日结束)")
                self._skip_total_minutes = 0
                self._skip_start_time = None

            # 每日结束时，输出剩余的撮合跳过日志
            if self._match_skip_count > 0:
                Log.logger.debug(f"[TRY_MATCH] 累计跳过撮合 {self._match_skip_count} 次 (从 {self._match_skip_start_time} 到交易日结束)")
                self._match_skip_count = 0
                self._match_skip_start_time = None

            # 【性能诊断】日终性能报告
            if hasattr(self, '_perf_event_timings') and self._perf_event_timings:
                _day_total = sum(v[0] for v in self._perf_event_timings.values())
                Log.logger.info(f"[性能] ===== {trade_date.date()} 性能报告 =====")
                Log.logger.info(f"[性能] 事件总耗时: {_day_total:.2f}s")
                for _k, (_total, _count) in sorted(self._perf_event_timings.items(), key=lambda x: -x[1][0]):
                    _avg = _total / _count * 1000 if _count > 0 else 0
                    Log.logger.info(f"[性能]   {_k}: total={_total:.2f}s, count={_count}, avg={_avg:.1f}ms")
                self._perf_event_timings.clear()

            # 【性能诊断】数据中心API计时报告
            if hasattr(self.data_center, '_perf_api_timings') and self.data_center._perf_api_timings:
                Log.logger.info(f"[性能] 数据API耗时:")
                for _k, (_total, _count) in sorted(self.data_center._perf_api_timings.items(), key=lambda x: -x[1][0]):
                    _avg = _total / _count * 1000 if _count > 0 else 0
                    Log.logger.info(f"[性能]   {_k}: total={_total:.2f}s, count={_count}, avg={_avg:.1f}ms")
                self.data_center._perf_api_timings.clear()

            # 穿仓破产后跳出外层循环
            if self._bankruptcy_triggered:
                break

            # 检测账户清零：总资产极低或归零状态持续，提前终止
            try:
                total_assets = self.account.total_assets
                pos = self.trade_center.positions if hasattr(self.trade_center, 'positions') else {}
                # 无持仓且总资产极低（< 0.1%初始资金）视为空转
                if total_assets < _initial_capital * 0.001 and len(pos) == 0:
                    self._zero_asset_days += 1
                    if self._zero_asset_days >= 3:
                        Log.logger.warning(f"账户资产连续{self._zero_asset_days}天极低（{total_assets:.2f}），回测提前终止")
                        break
                else:
                    self._zero_asset_days = 0
            except Exception:
                pass

            # 更新前一交易日
            self.context['previous_date'] = trade_date.date()

            # 【性能诊断】日级总耗时（含非事件开销）
            _day_total = _perf_time.perf_counter() - _day_t0
            _evt_total = sum(v[0] for v in self._perf_event_timings.values()) if hasattr(self, '_perf_event_timings') and self._perf_event_timings else 0
            Log.logger.info(f"[性能] 日总耗时: {_day_total:.2f}s (事件: {_evt_total:.2f}s, 非事件: {_day_total - _evt_total:.2f}s)")

        # 计算绩效
        self._calculate_performance_sync()

        Log.logger.info("回测完成")

        # ========== 模拟盘：保存上下文 ==========
        if simulation_mode and context_persistence:
            Log.logger.info("模拟盘模式：保存上下文状态...")
            self._save_context()

        # 返回回测结果
        return self.context['performance']
    
    def initialize_global_functions(self):
        """初始化全局函数"""
        global order_value, order_volume
        
        def order_value(security, amount, side, order_type=OrderType.MARKET, 
                         order_cost=None, slippage=None):
            """下单函数 - 按金额下单"""
            try:
                # 获取当前价格
                current_time = self.context['current_dt']
                freq = self.context['settings']['freq']
                
                # 获取价格数据
                quote_df = self.data_center.get_quotes([security], freq, current_time)
                if quote_df.empty or security not in quote_df.index:
                    Log.logger.warning(f"无法获取 {security} 的价格数据")
                    return None
                
                price = quote_df.loc[security, 'close']
                if isinstance(price, pd.Series):
                    price = float(price.iloc[-1])

                # 计算数量 - 期货需考虑合约乘数和保证金比率
                if price <= 0:
                    Log.logger.warning(f"[order_value] {security} 价格无效({price})，无法下单")
                    return None
                if self._is_cn_future() or self._is_crypto_swap():
                    contract_size = self.trade_center._get_contract_size(security)
                    margin_ratio = self.trade_center._get_margin_ratio(security)
                    if contract_size > 0 and margin_ratio > 0:
                        volume = amount / (price * contract_size * margin_ratio)
                    else:
                        volume = amount / price
                else:
                    volume = amount / price

                # 按市场规则取整（委托给trade_center的_normalize_volume）
                lot_size = self.trade_center._get_lot_size(security)
                if lot_size > 0 and side.lower() == 'buy':
                    # 【M7-07 2026-12-20 用户裁决】金额 <= 0 / 非数 / NaN·inf 一律拒单：原来只拦负数，0 元下单会被
                    # 下面的「至少买入 1 手」变成买 1 手（与 place_order_sync 拒 0 的口径不一致）。正数但不足一手
                    # 仍按既有设计买 1 手（保留）。
                    if not _is_positive_finite(amount):
                        Log.logger.warning(f"[order_value] {security} 下单金额无效({amount!r})，已拒绝下单")
                        return None
                    if volume < 0:
                        Log.logger.warning(f"[order_value] {security} 计算数量为负({volume})，已拒绝下单")
                        return None
                    volume = int(volume / lot_size) * lot_size
                    if volume <= 0:
                        volume = lot_size  # 至少买入1手

                # 转换订单类型
                from finhack.trader.backtest.models.enums import Side
                order_side = Side.BUY if side.lower() == "buy" else Side.SELL
                # 支持做空方向
                if side.lower() == "short_open":
                    order_side = Side.SHORT_OPEN
                elif side.lower() == "short_close":
                    order_side = Side.SHORT_CLOSE
                
                # 调用TradeCenter同步下单核心（与 order_buy/sell 同一验证链：
                # 做空准入/退市停牌/涨跌停/资金冻结在 validate_order_sync 统一生效）
                order_id = self.trade_center.place_order_sync(
                    symbol=security,
                    side=order_side,
                    order_type=order_type,
                    volume=volume,
                    price=price
                )

                return order_id

            except UserFacingError:
                raise   # 【v20 B174】行情文件读不出来：不能再往下算
            except Exception as e:
                current_time = self.context.get('current_dt')
                time_str = TimeFormatter.format(current_time)
                Log.logger.error(f"[{time_str}] 下单失败: {e}")
                return None

        def order_volume(security, volume, side, order_type=OrderType.MARKET,
                          order_cost=None, slippage=None):
            """下单函数 - 按数量下单"""
            try:
                # 获取当前价格
                current_time = self.context['current_dt']
                freq = self.context['settings']['freq']
                
                # 获取价格数据
                quote_df = self.data_center.get_quotes([security], freq, current_time)
                if quote_df.empty or security not in quote_df.index:
                    Log.logger.warning(f"无法获取 {security} 的价格数据")
                    return None
                
                price = quote_df.loc[security, 'close']
                if isinstance(price, pd.Series):
                    price = float(price.iloc[-1])

                # 按市场规则取整（委托给trade_center的_normalize_volume）
                lot_size = self.trade_center._get_lot_size(security)
                if lot_size > 0 and side.lower() == 'buy':
                    # 【M7-07 2026-12-20 用户裁决】数量 <= 0 / 非数 / NaN·inf 一律拒单（原来 0 会被「至少 1 手」变成买 1 手）
                    if not _is_positive_finite(volume):
                        Log.logger.warning(f"[order_volume] {security} 下单数量无效({volume!r})，已拒绝下单")
                        return None
                    volume = int(volume / lot_size) * lot_size
                    if volume <= 0:
                        volume = lot_size

                # 转换订单类型
                from finhack.trader.backtest.models.enums import Side
                order_side = Side.BUY if side.lower() == "buy" else Side.SELL
                # 支持做空方向
                if side.lower() == "short_open":
                    order_side = Side.SHORT_OPEN
                elif side.lower() == "short_close":
                    order_side = Side.SHORT_CLOSE
                
                # 调用TradeCenter同步下单核心（与 order_buy/sell 同一验证链：
                # 做空准入/退市停牌/涨跌停/资金冻结在 validate_order_sync 统一生效）
                order_id = self.trade_center.place_order_sync(
                    symbol=security,
                    side=order_side,
                    order_type=order_type,
                    volume=volume,
                    price=price
                )

                return order_id

            except UserFacingError:
                raise   # 【v20 B174】行情文件读不出来：不能再往下算
            except Exception as e:
                current_time = self.context.get('current_dt')
                time_str = TimeFormatter.format(current_time)
                Log.logger.error(f"[{time_str}] 下单失败: {e}")
                return None

        # 设置全局函数
        globals()['order_value'] = order_value
        globals()['order_volume'] = order_volume
        
        # 设置全局变量'engine'
        globals()['engine'] = self
        
        # 如果策略有set_order_functions函数，则调用它
        if hasattr(self, 'strategy') and hasattr(self.strategy, 'set_order_functions'):
            self.strategy.set_order_functions(order_value, order_volume)
    
    def _generate_calendar_sync(self, start_date: str, end_date: str) -> List[datetime]:
        """生成交易日历 - 同步版本

        使用真实交易日历过滤非交易日（节假日等）
        """
        # 尝试多种日期格式
        date_formats = ['%Y-%m-%d %H:%M:%S', '%Y-%m-%d']

        start_dt = None
        end_dt = None

        # 尝试解析开始日期
        for fmt in date_formats:
            try:
                start_dt = datetime.strptime(start_date, fmt)
                break
            except ValueError:
                continue

        # 尝试解析结束日期
        for fmt in date_formats:
            try:
                end_dt = datetime.strptime(end_date, fmt)
                break
            except ValueError:
                continue

        if start_dt is None or end_dt is None:
            raise ValueError(f"无法解析日期: start_date={start_date}, end_date={end_date}")

        # 获取市场类型
        market_name = self.context.get('settings', {}).get('market', 'cn_stock')

        # 加密货币市场是7x24交易，不跳过周末和节假日
        if market_name.startswith('global_crypto'):
            calendar = []
            current_dt = start_dt
            while current_dt <= end_dt:
                calendar.append(current_dt)
                current_dt += timedelta(days=1)
            return calendar

        # 尝试从交易日历文件加载真实交易日
        trade_dates = self._load_trade_calendar(market_name, start_dt, end_dt)

        if trade_dates:
            # 使用真实交易日历
            calendar = []
            for trade_date in trade_dates:
                dt = datetime.combine(trade_date, datetime.min.time())
                if start_dt <= dt <= end_dt:
                    calendar.append(dt)
            Log.logger.info(f"使用交易日历，共{len(calendar)}个交易日")
            return calendar
        else:
            # 回退：只过滤周末
            Log.logger.warning("未找到交易日历文件，使用简单工作日过滤")
            calendar = []
            current_dt = start_dt
            while current_dt <= end_dt:
                if current_dt.weekday() < 5:  # 跳过周末
                    calendar.append(current_dt)
                current_dt += timedelta(days=1)
            return calendar

    def _load_trade_calendar(self, market: str, start_dt: datetime, end_dt: datetime) -> List[date]:
        """从交易日历文件加载交易日列表

        Args:
            market: 市场名称
            start_dt: 开始日期
            end_dt: 结束日期

        Returns:
            交易日列表（date对象），如果加载失败返回空列表
        """
        import os

        try:
            # 尝试多个可能的路径
            ref_paths = []
            try:
                from finhack.library.data import get_data_interface
                ref_paths.append(os.path.join(get_data_interface().reference_data_dir, market, f'{market}_calendar.csv'))
            except Exception:
                pass
            possible_paths = ref_paths + [
                # demo_project 路径
                os.path.join(self.context.get('project_path', ''), 'data', 'market', 'reference', market, f'{market}_calendar.csv'),
                # cwd 路径
                os.path.join(os.getcwd(), 'demo_project', 'data', 'market', 'reference', market, f'{market}_calendar.csv'),
                # mysql_project 路径
                os.path.join(os.path.dirname(self.context.get('project_path', '')), 'mysql_project', 'data', 'market', 'reference', market, f'{market}_calendar.csv'),
            ]

            calendar_file = None
            for path in possible_paths:
                if os.path.exists(path):
                    calendar_file = path
                    break

            if not calendar_file:
                Log.logger.debug(f"未找到交易日历文件: {possible_paths[0]}")
                return []

            # 读取交易日历
            import pandas as pd
            df = pd.read_csv(calendar_file)

            # 将 cal_date 转换为整数进行比较（CSV中是int64类型）
            start_date_int = int(start_dt.strftime('%Y%m%d'))
            end_date_int = int(end_dt.strftime('%Y%m%d'))

            trade_df = df[
                (df['is_open'] == 1) &
                (df['cal_date'] >= start_date_int) &
                (df['cal_date'] <= end_date_int)
            ]

            # 期货日历包含多个交易所（CFFEX/DCE/CZCE/SHFE），交易日相同，需去重
            trade_df = trade_df.drop_duplicates(subset=['cal_date'])

            # 转换为date列表
            trade_dates = []
            for date_val in trade_df['cal_date'].values:
                trade_dates.append(datetime.strptime(str(int(date_val)), '%Y%m%d').date())

            Log.logger.info(f"从交易日历加载 {len(trade_dates)} 个交易日")
            return sorted(trade_dates)

        except Exception as e:
            Log.logger.warning(f"加载交易日历失败: {e}")
            import traceback
            traceback.print_exc()
            return []
    
    def _sync_context_state(self):
        """【B148】context['account'] / context['positions'] ← 撮合中心的实时状态（每个事件分发前调一次）。

        positions 的形态：{code: {volume, available_volume, cost_price / avg_price, last_price / last_close,
        market_value / total_value, unrealized_pnl, side}}（尘埃持仓不列）。只改这两个键，
        引擎自身不读它们（撮合 / 盯市仍直接走 trade_center），不影响既有回测结果。
        """
        tc = getattr(self, 'trade_center', None)
        if tc is None or not self.context:
            return
        acct = getattr(tc, 'account', None)
        if acct is not None:
            ctx_acc = self.context.setdefault('account', {})
            for k in ('total_assets', 'cash_available', 'cash_frozen', 'market_value',
                      'pnl_unrealized', 'pnl_realized', 'pnl_funding', 'margin_used', 'margin_free'):
                v = getattr(acct, k, None)
                if v is not None:
                    ctx_acc[k] = v
        positions = {}
        for sym, p in (getattr(tc, 'positions', None) or {}).items():
            vol = float(getattr(p, 'volume', 0) or 0)
            if vol <= 1e-4:
                continue
            side = getattr(p, 'position_side', None)
            cost = float(getattr(p, 'cost_price', 0) or 0)
            last = float(getattr(p, 'last_price', 0) or 0)
            mv = float(getattr(p, 'market_value', 0) or 0)
            positions[sym] = {
                'volume': vol,
                'available_volume': float(getattr(p, 'available_volume', 0) or 0),
                'cost_price': cost, 'avg_price': cost,
                'last_price': last, 'last_close': last,
                'market_value': mv, 'total_value': mv,
                'unrealized_pnl': float(getattr(p, 'unrealized_pnl', 0) or 0),
                'side': getattr(side, 'value', side),
            }
        self.context['positions'] = positions

    def _process_event_sync(self, event: BaseEvent, strategy=None):
        """处理单个事件 - 同步版本"""
        if strategy is None:
            strategy = getattr(self, 'strategy', None)
        event_name = event.event_type.value
        event_time = event.event_time
        
        # 更新当前时间
        self.context['current_dt'] = event_time
        self._sync_backtest_date(event_time.date())
        # 【B148 2026-12-15】把账户 / 持仓的实时状态写回 context：原来 context['account'] 自初始化后
        # 恒为初始资金、context['positions'] 从不存在（恒空）——按 README 写的策略（读
        # context['positions'] / context['account']['cash_available']）会从不卖出、每次调仓都下买不成的单。
        self._sync_context_state()

        # 添加调试日志
        if event.event_type == EventTypeEnum.TRY_MATCH:
            Log.logger.debug(f"处理撮合事件: {event_time}")
        
        # ====== 调用策略注册的事件处理器 ======
        if hasattr(strategy, 'event_handlers'):
            # 尝试通过枚举值和枚举对象本身查找处理器
            handlers = None

            # 方法1：直接用枚举对象查找
            if event.event_type in strategy.event_handlers:
                handlers = strategy.event_handlers[event.event_type]
            else:
                # 方法2：通过枚举值查找（防止不同模块的枚举对象不相等）
                for registered_event_type, registered_handlers in strategy.event_handlers.items():
                    if registered_event_type.value == event.event_type.value:
                        handlers = registered_handlers
                        break

            if handlers:
                Log.logger.debug(f"[事件分发] 调用策略事件处理器: {event.event_type.value}，共{len(handlers)}个处理器")
                for handler in handlers:
                    try:
                        handler(self.context, event)
                    except Exception as e:
                        Log.logger.error(f"调用策略事件处理器失败 ({event.event_type.value}): {e}")
                        import traceback
                        traceback.print_exc()
            else:
                Log.logger.debug(f"事件 {event.event_type.value} 没有注册处理器")
        else:
            Log.logger.warning("策略没有event_handlers属性！")
        
        # 调用策略的handle_bar函数（如果有）
        if hasattr(strategy, 'handle_bar') and event.event_type in [
            EventTypeEnum.MARKET_BAR_1D, EventTypeEnum.MARKET_BAR_1M, 
            EventTypeEnum.MARKET_BAR_30M, EventTypeEnum.MARKET_BAR_120M,
            EventTypeEnum.DAILY_BAR_CLOSED
        ]:
            try:
                # 创建bar_dict
                bar_dict = {
                    'datetime': event_time,
                    'open': 0,  # 这里可以获取实际价格
                    'high': 0,
                    'low': 0,
                    'close': 0,
                    'volume': 0
                }
                strategy.handle_bar(self.context, bar_dict)
            except Exception as e:
                Log.logger.error(f"调用策略handle_bar失败: {e}")
        
        # 根据事件类型直接处理
        if event.event_type == EventTypeEnum.ON_TIME:
            self._handle_on_time_sync(event)
        elif event.event_type == EventTypeEnum.TRY_MATCH:
            self._handle_try_match_sync(event)
        elif event.event_type == EventTypeEnum.MARKET_END:
            self._handle_market_end_sync(event)
        elif event.event_type == EventTypeEnum.DAILY_BAR_CLOSED:
            self._handle_day_end_sync(event)
        elif event.event_type == EventTypeEnum.DAY_END:
            self._handle_day_end_sync(event)
        elif event.event_type == EventTypeEnum.BEFORE_MARKET:
            self._handle_before_market_sync(event)
        elif event.event_type == EventTypeEnum.CORPORATE_ACTION:
            self._handle_corporate_action_sync(event)
        elif event.event_type == EventTypeEnum.DELISTING:
            self._handle_delisting_sync(event)
        elif event.event_type == EventTypeEnum.MARGIN_CALL_CHECK:
            self._handle_margin_call_check_sync(event)
        elif event.event_type == EventTypeEnum.FUNDING_RATE_SETTLE:
            self._handle_funding_rate_settle_sync(event)
        else:
            # 其他市场事件的默认处理
            Log.logger.debug(f"市场事件 {event.event_type.value} 已处理")
    
    def _handle_on_time_sync(self, event):
        """处理定时任务事件 - 同步版本"""
        try:
            # 从上下文中查找定时任务
            if not self.context or 'scheduled_tasks' not in self.context:
                return

            function_name = getattr(event, 'function_name', None)
            if not function_name:
                Log.logger.warning("ON_TIME事件缺少function_name属性")
                return

            # 查找对应的函数对象
            func = None
            for task in self.context['scheduled_tasks']:
                if task.get('function_name') == function_name:
                    func = task.get('function_object')
                    break

            if func:
                # 调用策略函数 - 强制同步调用
                func(self.context)
                Log.logger.debug(f"执行定时任务成功: {function_name}")

                # 注意：不在此处立即擬合——部分市场（cn_stock）当日后续还有
                # TRY_MATCH 事件，提前擬合会改变撮合时点/价格语义（v1/ma_cross
                # 基线漂移实测）。当日无后续擬合事件的订单由
                # _handle_market_end_sync 的收盘前兜底擬合救回（us_stock 黑洞修复）。

            else:
                Log.logger.warning(f"未找到定时任务函数: {function_name}")

        except Exception as e:
            Log.logger.error(f"执行定时任务失败: {e}")

    # ============ 停牌状态推断（数据驱动生产者，防误报相对判定） ============

    SUSPEND_INFER_REASON = ('no_bar_inferred: 最后可见bar滞后于市场（非权威停牌公告，'
                            '数据缺口可能误报；识别依据仅为「已收盘事实」——'
                            '其他标的最后bar已更新而本标的未更新）')

    @staticmethod
    def _infer_suspension_changes(watch: set, last_bar_dates: dict,
                                  prev_trading_date: str,
                                  trading_day: bool, prev_status: dict,
                                  d_str: str = '') -> dict:
        """纯函数：由「各标的最后可见 bar 日期」推断停牌/复牌（可单测）。

        判定基于**已收盘事实**（滞后判定，无未来函数风险）：
          标的最后 bar 日期 < 上一交易日（即至少一根已收盘 bar 缺失）且
          watch 内存在最后 bar == 上一交易日的标的（相对判定锚）→ suspended。

        防误报规则（用户点名：无 bar 可能是数据不全而非真停牌）：
          - 非交易日：不做任何判定；
          - 无相对锚（watch 内没有任何标的最后 bar 达到上一交易日——
            疑似数据缺口日/市场级缺文件，如 hk 2026-09-08）：
            返回 __DATA_GAP__ 整体跳过，绝不批量判停牌；
          - delisted 为终态，不被覆盖；
          - 已 suspended 且最后 bar 更新 → 复牌 active；
          - reason 固定携带 no_bar_inferred 标注（推断属性可追溯）。

        Args:
          last_bar_dates: {base_code: 'YYYY-MM-DD'}（截止当前可见的最后 bar）
          prev_trading_date: 上一交易日 'YYYY-MM-DD'（已收盘基准）
        """
        changes = {}
        if not trading_day or not watch:
            return changes
        anchored = {s for s in watch
                    if (last_bar_dates.get(s) or '') >= prev_trading_date}
        if not anchored:
            # 无相对锚：市场级数据缺口嫌疑，防误报优先（宁可漏判不可误判）
            return {'__DATA_GAP__': (
                'skip', f'{d_str} watch 内无任何标的最后 bar 达到上一交易日'
                f' {prev_trading_date}——疑似数据缺口，不判定停牌')}
        for s in watch:
            st = (prev_status.get(s) or {}).get('status', 'active')
            if st == 'delisted':
                continue                    # 退市终态优先
            last = last_bar_dates.get(s)
            if last is None or last < prev_trading_date:
                if st == 'active':
                    changes[s] = ('suspended', BacktestEngine.SUSPEND_INFER_REASON)
                # 已 suspended 保持（幂等，不重复置位）
            else:
                if st == 'suspended':
                    changes[s] = ('active',
                                  f'复牌：{d_str} 最后 bar 已更新至 {last}'
                                  f'（此前为 no_bar_inferred 推断停牌）')
        return changes

    def _update_suspension_status(self, trade_date):
        """每日开盘前更新停牌状态（suspended 状态的唯一生产者）。

        背景（2026-10-28 用户拍板 A）：update_trading_status('suspended') 此前
        全库零写点，消费端（trade_center is_tradable 拒单链）为死分支。本方法
        补建生产者。识别依据 = **已收盘事实的数据推断**（非权威停牌公告）：
          - 各标的「截止当前的最后可见 bar 日期」落后于上一交易日 → 停牌
            （滞后判定：第一版曾用「当日无 bar」，开盘前当日 bar 本就不可见
            → 活跃股被大面积误判 suspended、ma_cross 基线漂移 -3.57%——
            已证伪勿回退）；
          - 相对锚缺失（整市场无新鲜 bar）= 数据缺口嫌疑 → 跳过；
          - 关注集 = 持仓 ∪ 活跃订单标的（停牌的实际影响面）；
          - 误报兜底：reason 携带 no_bar_inferred 标注，拒单文案经
            trade_center 状态检查自动透传。
        失败降级：任何异常只 warning 不抛（停牌推断不得阻断回测主链）。
        """
        try:
            dc = getattr(self, 'data_center', None)
            if dc is None or not hasattr(dc, 'update_trading_status'):
                return
            watch = set(self.trade_center.positions.keys()) | {
                o.symbol for o in self.trade_center.active_orders.values()}
            # 空头仓后缀（IF2401.CFFEX_SHORT）剥离回 base code
            watch = {s[:-len(SHORT_POSITION_SUFFIX)] if s.endswith(SHORT_POSITION_SUFFIX) else s
                     for s in watch}
            if not watch:
                return
            d_str = trade_date.strftime('%Y-%m-%d')
            # 上一交易日：交易日历回溯（已收盘基准；日历不可用时降级跳过——
            # 宁可漏判不可误判）
            prev_trading_date = None
            try:
                # 参数名陷阱（2026-10-29 实锤）：签名是 end_date；传 end_time 会落入 **kwargs 被静默忽略 → 返回完整日历 → cal[-2]=回测末尾（未来日）→ 停牌推断永远走防误报跳过（从未真正激活）
                cal = dc.get_trading_calendar(end_date=d_str)
                if cal is not None and len(cal) >= 2:
                    prev_trading_date = str(cal[-2])[:10]
            except Exception:
                prev_trading_date = None
            if not prev_trading_date:
                return
            # 截止当前的最后可见 bar（不指定当日窗口——可见性由引擎统一把关，
            # v13a 四形态实证无未来泄露）
            freq = self.context.get('settings', {}).get('freq') or '1d'
            freqs = [freq] if freq == '1d' else [freq, '1d']
            last_bar_dates = {}
            for fq in freqs:
                try:
                    start = (trade_date - __import__('datetime').timedelta(days=30)).strftime('%Y-%m-%d')
                    # 时序纪律：本查询在**日终**执行（当日已收盘，当日 bar
                    # 合法可见）；曾挂开盘前——任意 get_klines（含纯历史窗口）
                    # 均触发跨月缓存加载干扰自愈去抖时序，ma_cross -3.48%
                    # 三连漂移实锤（A/B 注释法定位），勿回退到盘前。
                    kl = dc.get_klines(codes=list(watch), freq=fq,
                                       start_time=start, end_time=d_str)
                except UserFacingError:
                    raise   # 【v20 B174】行情文件读不出来：不能再往下算
                except Exception:
                    continue
                if kl is not None and not kl.empty:
                    try:
                        df = kl.reset_index() if kl.index.nlevels > 1 else kl
                        tcol = next((c for c in ('time', 'datetime', 'date')
                                     if c in df.columns), None)
                        ccol = next((c for c in ('code', 'symbol')
                                     if c in df.columns), None)
                        if tcol and ccol:
                            g = df.groupby(df[ccol].astype(str).str.split('.').str[0])[tcol].max()
                            last_bar_dates = {k: str(v)[:10] for k, v in g.items()}
                    except Exception:
                        last_bar_dates = {}
                    if last_bar_dates:
                        break
            # base ↔ 原 code 映射：判定用 base，状态读写用原 code
            base_map = {s.split('.')[0]: s for s in watch}
            watch_base = set(base_map.keys())
            prev = {}
            if hasattr(dc, 'get_trading_status'):
                prev = {b: dc.get_trading_status(orig) for b, orig in base_map.items()}
            changes = self._infer_suspension_changes(
                watch_base, last_bar_dates, prev_trading_date, True, prev, d_str)
            for b, (st, reason) in changes.items():
                if st == 'skip':
                    Log.logger.warning(f"[停牌推断] {reason}（watch={sorted(watch_base)[:5]}）")
                    continue
                dc.update_trading_status(base_map[b], st, reason)
                Log.logger.info(f"[停牌推断] {d_str} {base_map[b]}: {st}")
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.warning(f"[停牌推断] 失败（降级跳过，不影响回测）: {e}")

    def _filter_market_data_today(self, market_data: Dict[str, Dict], current_time) -> Dict[str, Dict]:
        """1d 撮合快照过滤：仅保留「当日有 bar」的标的（停牌日 stale 价不得成交）。

        动机（v14 探针，2026-10-28）：1d 撮合快照来自 get_quotes，它返回
        「≤当前时刻的最后可见报价」——真停牌日即停牌前收盘价，以它撮合等于
        停牌日以 stale 价成交（现实中不可能）。（注：v14 首个样本 600584
        经数据复核实为连续交易（断档为扫描脚本误报），本过滤为防御性加固
        而非实锤 bug 修复；真停牌样本验证后可升级定性。）
        语义：按「当日 bar 存在」过滤快照——停牌日标的被剔除 → 订单走
        「不在市场数据」路径挂起，复牌日正常成交（符合现实）。

        降级语义：查询异常（非数据缺失）时原样放行，不拦截正常撮合；
        正常交易日零漂移（当日有 bar → 全保留）。期货后缀兼容：
        两侧代码 base 化匹配（A.DCE↔A）。
        """
        try:
            if not market_data or not current_time or not getattr(self, 'data_center', None):
                return market_data
            d_str = current_time.strftime('%Y-%m-%d')
            kl = self.data_center.get_klines(
                codes=list(market_data.keys()), freq='1d',
                start_time=d_str, end_time=d_str, fields=['close'])
            if kl is None:            # 查询异常（非数据缺失）→ 保守放行
                return market_data
            if kl.empty:
                return {}             # 当日无任何 bar（休市日/数据缺口日）→ 全挂起
            codes_today = {str(c).split('.')[0]
                           for c in kl.index.get_level_values('code')}
            return {s: v for s, v in market_data.items()
                    if str(s).split('.')[0] in codes_today}
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.warning(f"_filter_market_data_today 降级放行: {e}")
            return market_data

    def _try_match_after_scheduled_task_sync(self):
        """定时任务执行后尝试撮合订单 - 同步版本

        性能优化版本:
        - 使用 TimeFormatter 缓存时间格式化
        - 使用 extract_latest_prices_batch 批量提取价格
        """
        try:
            current_time = self.context.get('current_dt')
            if not current_time:
                return

            market = self.context.get('settings', {}).get('market', 'cn_stock')
            freq = self.context.get('settings', {}).get('freq', '1d')

            # 获取所有需要行情的标的
            symbols = set()
            for order in self.trade_center.active_orders.values():
                symbols.add(order.symbol)

            if not symbols:
                return

            # 获取行情数据
            try:
                market_data = {}
                symbols_list = list(symbols)

                if freq == '1d':
                    # 日线数据批量获取
                    quote_df = self.data_center.get_quotes(symbols_list, freq=freq, time=current_time, fields=['close', 'volume'])
                    if not quote_df.empty:
                        market_data = _match_quote_symbols(quote_df, symbols_list)
                    else:
                        # 静默黑洞可见性：行情快照为空时活跃订单永挂（us_stock 实测）
                        Log.logger.warning(
                            f"[{TimeFormatter.format(current_time)}] 定时任务后撮合: "
                            f"get_quotes 返回空（symbols={symbols_list[:3]}, freq={freq}）")
                else:
                    # 分钟线数据
                    start_time = current_time - timedelta(minutes=5)
                    end_time = current_time + timedelta(minutes=1)

                    # 【优化】使用缓存的时间格式化器
                    start_time_str, end_time_str = TimeFormatter.format_range(start_time, end_time)

                    klines_df = self.data_center.get_klines(
                        codes=symbols_list,
                        freq=freq,
                        start_time=start_time_str,
                        end_time=end_time_str,
                        fields=['close', 'volume']
                    )

                    if not klines_df.empty:
                        # 【性能优化】使用批量提取函数
                        market_data = extract_latest_prices_batch(klines_df, symbols_list)

                # 执行撮合
                if market_data:
                    # 停牌过滤（仅 1d）：当日无 bar 的标的不得以 stale 价成交
                    if freq == '1d':
                        market_data = self._filter_market_data_today(market_data, current_time)
                    if market_data:
                        # 【优化】使用缓存的时间格式化器
                        time_str = TimeFormatter.format(current_time)
                        Log.logger.debug(f"[{time_str}] [定时任务后撮合] 活跃订单={len(self.trade_center.active_orders)}, 标的={list(symbols)}")
                        self.trade_center.try_match_orders_sync(market_data)

            except UserFacingError:
                raise   # 【v20 B174】行情文件读不出来：不能再往下算
            except Exception as e:
                Log.logger.error(f"定时任务后撮合失败: {e}")

        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.error(f"_try_match_after_scheduled_task_sync 失败: {e}")
            
    def _handle_try_match_sync(self, event):
        """处理撮合事件 - 同步版本

        性能优化版本:
        - 使用 TimeFormatter 缓存时间格式化
        - 使用 extract_latest_prices_batch 批量提取价格
        """
        # 获取当前市场数据
        current_time = self.context['current_dt']
        # 【优化】使用缓存的时间格式化器
        time_str = TimeFormatter.format(current_time)
        market = self.context['settings']['market']
        freq = self.context['settings']['freq']

        # 获取所有需要行情的标的（使用 active_orders）
        symbols = set()
        for order_id, order in self.trade_center.active_orders.items():
            symbols.add(order.symbol)

        # 如果没有活跃订单，合并日志输出
        if not symbols:
            self._match_skip_count += 1
            if self._match_skip_start_time is None:
                self._match_skip_start_time = current_time
            # 不立即输出日志，等待有订单或结束时再输出
            return

        # 如果之前有累积的跳过记录，先输出合并后的日志
        if self._match_skip_count > 0:
            # 【优化】使用缓存的时间格式化器
            start_str = TimeFormatter.format(self._match_skip_start_time)
            Log.logger.debug(f"[{time_str}] [TRY_MATCH] 累计跳过撮合 {self._match_skip_count} 次 ({start_str} -> {time_str})")
            self._match_skip_count = 0
            self._match_skip_start_time = None

        Log.logger.debug(f"[{time_str}] [TRY_MATCH] 活跃订单={len(self.trade_center.active_orders)}, 标的={list(symbols)}")

        # 获取行情数据 - 批量获取以提高性能
        try:
            market_data = {}
            symbols_list = list(symbols)

            # 批量获取行情数据而不是逐个获取
            if freq == '1m':
                # 【性能优化】优先使用快速价格查找，避免DataFrame copy
                market_data = self.data_center.get_minute_prices(
                    codes=symbols_list, market=market, freq=freq,
                    current_time=current_time
                )

                if market_data:
                    Log.logger.debug(f"[{time_str}] [TRY_MATCH] 快速查找命中: {len(market_data)}个标的")
                else:
                    # 回退到get_klines
                    start_time = current_time - timedelta(minutes=5)
                    end_time = current_time + timedelta(minutes=1)

                    start_time_str, end_time_str = TimeFormatter.format_range(start_time, end_time)
                    Log.logger.debug(f"[{time_str}] [TRY_MATCH] 查询K线: codes={len(symbols_list)}个, start={start_time_str}, end={end_time_str}")

                    klines_df = self.data_center.get_klines(
                        codes=symbols_list,
                        freq=freq,
                        start_time=start_time_str,
                        end_time=end_time_str,
                        fields=['close', 'volume']
                    )

                    Log.logger.debug(f"[{time_str}] [TRY_MATCH] get_klines返回: empty={klines_df.empty}, shape={klines_df.shape if not klines_df.empty else 'N/A'}")

                    if not klines_df.empty:
                        market_data = extract_latest_prices_batch(klines_df, symbols_list)
                        found_count = len(market_data)
                        Log.logger.debug(f"[{time_str}] [TRY_MATCH] 共找到{found_count}个标的的价格")
                        if found_count <= 3 and found_count > 0:
                            for symbol, data in list(market_data.items())[:3]:
                                Log.logger.debug(f"[{time_str}] [TRY_MATCH] 找到{symbol}价格: {data['close']}, 成交量: {data['volume']}")
            else:
                # 对于日线数据，批量获取
                quote_df = self.data_center.get_quotes(symbols_list, freq=freq, time=current_time, fields=['close', 'volume'])
                if not quote_df.empty:
                    market_data = _match_quote_symbols(quote_df, symbols_list)

            # 执行撮合
            Log.logger.debug(f"[{time_str}] [TRY_MATCH] 获取到市场数据: {len(market_data)}个标的, 数据内容: {list(market_data.items())[:3]}...")
            # 停牌过滤（仅 1d）：当日无 bar 的标的不得以 stale 价成交
            # （v14 探针实锤：停牌日以停牌前收盘价×滑点成交——与
            # _try_match_after_scheduled_task_sync 同一过滤语义）
            if market_data and freq == '1d':
                market_data = self._filter_market_data_today(market_data, current_time)
            self.trade_center.try_match_orders_sync(market_data)

            # 期货/永续合约：撮合后立即检查保证金
            if self._is_cn_future() or self._is_crypto_swap():
                self._handle_margin_call_check_sync(event)

        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.error(f"[{time_str}] 撮合过程中发生错误: {e}")
            import traceback
            traceback.print_exc()

    def _handle_market_end_sync(self, event):
        """处理收盘事件 - 同步版本"""
        # 收盘前兜底擬合（仅 1d）：部分市场 adapter 的 1d 事件序列中
        # TRY_MATCH 早于策略调度时刻（us_stock 09:30 vs 策略 09:35），
        # 当日再无擬合事件 → 订单被收盘静默撤销永不成交（实测黑洞）。
        # 在收盘守卫窗口内（daily_close_time+60s 容差），get_quotes 可见
        # 当日 bar → 兜底擬合用当日收盘价，与 cn_stock 原生 TRY_MATCH 语义一致。
        # 1m 不兑底：每分钟都有 TRY_MATCH，提前兑底会破坏防未来函数的延迟擬合。
        try:
            freq_me = self.context.get('settings', {}).get('freq', '1d')
            if freq_me == '1d' and self.trade_center.active_orders:
                self._try_match_after_scheduled_task_sync()
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.error(f"收盘前兜底擬合失败: {e}")

        # 取消所有未成交订单（市价单和限价单）
        # 限价单不应跨日存活：A股限价单有效期仅为当日，期货亦然
        for order_id, order in list(self.trade_center.active_orders.items()):
            # 解冻订单占用的资金
            frozen_amount = getattr(order, '_frozen_amount', 0)
            if frozen_amount > 0:
                self.trade_center.account.unfreeze_cash(frozen_amount)
                order._frozen_amount = 0
            order.status = OrderStatus.CANCELLED
            order.rejected_reason = "收盘时未成交自动撤销"
            # 从活跃订单中移除
            del self.trade_center.active_orders[order_id]
                
    def _handle_day_end_sync(self, event):
        """处理日终事件 - 同步版本"""
        try:
            current_time = self.context['current_dt']
            Log.logger.debug(f"处理日终事件: {current_time}")

            # 停牌状态推断（数据驱动生产者，2026-10-28 补建）：收盘后用
            # 当日已收盘事实判定，T+1 生效（真实世界停牌公告亦为盘后可知）。
            try:
                self._update_suspension_status(current_time)
            except UserFacingError:
                raise   # 【v20 B174】行情文件读不出来：不能再往下算
            except Exception as se:
                Log.logger.warning(f"[停牌推断] 日终更新失败（降级跳过）: {se}")

            freq = self.context['settings']['freq']

            # 撤销所有未成交的市场订单（1d模式下MARKET_END事件不存在，需在此处理）
            cancelled_count = 0
            for order_id, order in list(self.trade_center.active_orders.items()):
                if order.order_type == OrderType.MARKET and order.status in [OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED]:
                    # 解冻订单占用的资金
                    frozen_amount = getattr(order, '_frozen_amount', 0)
                    if frozen_amount > 0:
                        self.trade_center.account.unfreeze_cash(frozen_amount)
                        order._frozen_amount = 0
                    order.status = OrderStatus.CANCELLED
                    order.rejected_reason = "收盘时未成交自动撤销"
                    del self.trade_center.active_orders[order_id]
                    cancelled_count += 1
            if cancelled_count > 0:
                Log.logger.info(f"[日终] 撤销{cancelled_count}个未成交的市场订单")

            # 更新所有持仓的市值
            market = self.context['settings']['market']
            
            # 获取所有持仓的标的（需要分离多头和空头）
            # 空头仓的symbol如 IF2401.CFFEX_SHORT，需要提取base code来查行情
            position_keys = list(self.trade_center.positions.keys())
            quote_symbols = []
            for pos_key in position_keys:
                if pos_key.endswith(SHORT_POSITION_SUFFIX):
                    quote_symbols.append(pos_key[:-len(SHORT_POSITION_SUFFIX)])  # 去掉 _SHORT 后缀
                else:
                    quote_symbols.append(pos_key)

            if quote_symbols:
                try:
                    # 获取最新价格（get_quotes 已内置向前回溯逻辑）
                    quote_df = self.data_center.get_quotes(quote_symbols, freq, current_time)
                    if not quote_df.empty:
                        matched = _match_quote_symbols(quote_df, quote_symbols)
                    else:
                        matched = {}

                    for pos_key in position_keys:
                        # 确定用于查行情的symbol
                        if pos_key.endswith(SHORT_POSITION_SUFFIX):
                            quote_key = pos_key[:-len(SHORT_POSITION_SUFFIX)]
                        else:
                            quote_key = pos_key

                        position = self.trade_center.positions[pos_key]

                        # 获取最新价格，三级fallback：报价数据 → last_price → cost_price
                        if quote_key in matched:
                            latest_price = matched[quote_key]['close']
                            # 确保latest_price是标量，而非Series
                            if isinstance(latest_price, pd.Series):
                                latest_price = float(latest_price.iloc[-1])
                            # 防御性检查：价格为0或异常
                            if latest_price <= 0:
                                Log.logger.warning(f"[日终] {quote_key} 价格异常({latest_price})，使用fallback")
                                latest_price = getattr(position, 'last_price', None) or position.cost_price
                        else:
                            # 报价数据缺失，使用上一次价格或成本价
                            latest_price = getattr(position, 'last_price', None) or position.cost_price
                            Log.logger.debug(f"[日终] {quote_key} 无报价数据，使用{'last_price' if hasattr(position, 'last_price') and position.last_price else 'cost_price'}: {latest_price:.4f}")

                        if latest_price and latest_price > 0:
                            # 使用 Position 模型的 update_market_price() 方法
                            # 该方法已正确处理 contract_multiplier 和多空方向
                            position.update_market_price(latest_price)
                            Log.logger.debug(f"更新持仓市值: {pos_key} 数量:{position.volume} 价格:{latest_price} 乘数:{position.contract_multiplier} 市值:{position.market_value}")
                except UserFacingError:
                    raise   # 【v20 B174】行情文件读不出来：不能再往下算
                except Exception as e:
                    Log.logger.warning(f"更新持仓市值失败: {e}")

            # 保证金市场：基于当前价格重算保证金占用
            # 注意：margin_used 已在 _update_account_value 中实时重算，
            # 此处只需在持仓重定价后执行强平检查
            if self._is_cn_future() or self._is_crypto_swap():
                # 日终保证金检查：持仓重定价后检查是否需要强平
                self._handle_margin_call_check_sync(event)

            # 更新账户价值
            self.trade_center._update_account_value()
            
            # 调试信息
            Log.logger.debug(f"调试 - 更新后账户总资产: {self.trade_center.account.total_assets:.2f}")
            Log.logger.debug(f"调试 - 更新后持仓市值: {self.trade_center.account.market_value:.2f}")
            Log.logger.debug(f"调试 - 更新后现金: {self.trade_center.account.cash_available:.2f}")
            
            # 记录每日净值
            daily_record = {
                'date': current_time.strftime('%Y-%m-%d'),
                'total_assets': self.trade_center.account.total_assets,
                'cash': self.trade_center.account.cash_available,
                'cash_frozen': self.trade_center.account.cash_frozen,
                'margin_used': getattr(self.trade_center.account, 'margin_used', 0.0),
                'positions_value': self.trade_center.account.market_value,
                'pnl_realized': self.trade_center.account.pnl_realized,
                'pnl_unrealized': sum(pos.unrealized_pnl for pos in self.trade_center.positions.values()),
                'pnl_funding': self.trade_center.account.pnl_funding
            }
            self.context['logs']['daily_history'].append(daily_record)

            Log.logger.debug(f"记录每日净值: {daily_record['date']}, 总资产: {daily_record['total_assets']:.2f}")

            # 打印每日资产情况
            # 对账关系: 总资产 = 可用现金 + 冻结资金 + 保证金占用 + 持仓市值
            #   非保证金市场: 保证金占用=0, 持仓市值=持仓市价
            #   保证金市场:   持仓市值=浮动盈亏(开仓只扣保证金未扣全额)
            # 盈亏归因: 总资产 - 起始资金 ≈ 已实现盈亏 + 未实现盈亏 + 资金费 - 累计手续费(开/平仓)
            Log.logger.info(f"日期: {daily_record['date']}, 总资产: {daily_record['total_assets']:.2f}, "
                           f"可用现金: {daily_record['cash']:.2f}, 冻结资金: {daily_record['cash_frozen']:.2f}, 保证金占用: {daily_record['margin_used']:.2f}, 持仓市值: {daily_record['positions_value']:.2f}, "
                           f"已实现盈亏: {daily_record['pnl_realized']:.2f}, 未实现盈亏: {daily_record['pnl_unrealized']:.2f}, 资金费: {daily_record['pnl_funding']:.2f}")
            
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.error(f"处理日终事件失败: {e}")
            
    def _handle_before_market_sync(self, event):
        """处理盘前事件 - 同步版本

        注意：分红送股等公司行为由 CORPORATE_ACTION 事件统一处理，
        不在此处处理，以避免重复计算。
        """
        try:
            current_time = self.context['current_dt']
            current_date = current_time.date()

            Log.logger.debug(f"[盘前事件] {current_date} 盘前准备 - 当前账户: 现金={self.trade_center.account.cash_available:.2f}, "
                           f"持仓市值={sum(p.market_value for p in self.trade_center.positions.values()):.2f}, "
                           f"持仓数={len(self.trade_center.positions)}")

            # 期货合约到期检查（在T+1解冻和市值更新之前执行）
            self.trade_center.check_futures_expiry()

            # T+1规则：日始时解冻昨日买入的持仓
            for symbol, position in list(self.trade_center.positions.items()):
                if not self.trade_center._is_t_plus_one(symbol):
                    continue  # T+0产品跳过解冻逻辑
                if hasattr(position, 'buy_dates') and position.buy_dates:
                    # 解冻昨日及之前买入的持仓
                    newly_available = 0.0
                    remaining_buy_dates = []
                    for buy_time, buy_volume in position.buy_dates:
                        if buy_time.date() < current_date:
                            # 昨日及之前买入的，解冻
                            newly_available += buy_volume
                        else:
                            # 今日买入的，保持冻结
                            remaining_buy_dates.append((buy_time, buy_volume))

                    if newly_available > 0:
                        position.available_volume += newly_available
                        position.buy_dates = remaining_buy_dates
                        Log.logger.info(f"[T+1解冻] {symbol}: 解冻{newly_available}股, 可用{position.available_volume}股, 冻结{position.frozen_volume}股")

            # 更新持仓市值（使用上一交易日收盘价，因为当前日收盘价在盘前还不可用）
            freq = self.context.get('settings', {}).get('freq', '1d')
            previous_date = self.context.get('previous_date')

            # 【性能优化】批量获取所有持仓标的的报价，替代逐个调用get_quotes
            positions_items = list(self.trade_center.positions.items())
            if positions_items:
                # 收集所有需要查询的quote_symbol，同时记录映射关系
                quote_symbols = []
                quote_to_pos = []  # [(pos_key, position, quote_symbol)]
                for pos_key, position in positions_items:
                    quote_symbol = pos_key[:-len(SHORT_POSITION_SUFFIX)] if pos_key.endswith(SHORT_POSITION_SUFFIX) else pos_key
                    quote_symbols.append(quote_symbol)
                    quote_to_pos.append((pos_key, position, quote_symbol))

                # 去重查询（同一标的可能有多空头）
                unique_symbols = list(dict.fromkeys(quote_symbols))
                try:
                    all_quotes = self.data_center.get_quotes(unique_symbols, freq, current_time)
                except UserFacingError:
                    raise   # 【v20 B174】行情文件读不出来：不能再往下算
                except Exception as e:
                    Log.logger.warning(f"批量获取盘前报价失败: {e}")
                    all_quotes = pd.DataFrame()

                # 逐持仓更新市值
                for pos_key, position, quote_symbol in quote_to_pos:
                    try:
                        if not all_quotes.empty and quote_symbol in all_quotes.index:
                            current_price = all_quotes.loc[quote_symbol, 'close']
                            if isinstance(current_price, pd.Series):
                                current_price = float(current_price.iloc[-1])
                            if current_price <= 0:
                                Log.logger.warning(f"[盘前] {quote_symbol} 价格异常({current_price})，使用fallback")
                                current_price = getattr(position, 'last_price', None) or position.cost_price
                        else:
                            current_price = getattr(position, 'last_price', None) or position.cost_price
                            Log.logger.debug(f"[盘前] {quote_symbol} 无报价数据，使用fallback价格: {current_price:.4f}")

                        if current_price and current_price > 0:
                            position.update_market_price(current_price)
                    except Exception as e:
                        Log.logger.warning(f"更新{pos_key}持仓市值失败: {e}")

            # 更新账户总资产
            self.trade_center._update_account_value()

        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.error(f"处理盘前事件失败: {e}")
            import traceback
            traceback.print_exc()

    def _handle_funding_rate_settle_sync(self, event):
        """处理资金费率结算事件 - 每8小时从持仓中收取/支付funding rate

        仅对 global_cryptoswap 市场生效。
        正费率时多头付空头，负费率时空头付多头。
        结算后紧接的 MARGIN_CALL_CHECK 会反映扣除后的真实权益。
        """
        if not self._is_crypto_swap():
            return

        settings = self.context.get('settings', {})
        funding_mode = settings.get('funding_rate_mode', 'fixed')
        if funding_mode == 'none':
            return

        current_time = self.context.get('current_dt')
        if not current_time:
            return

        total_paid = 0.0
        total_received = 0.0
        funding_rate = 0.0

        for pos_key in list(self.trade_center.positions.keys()):
            position = self.trade_center.positions.get(pos_key)
            if not position or position.volume <= 0:
                continue

            current_price = getattr(position, 'last_price', None) or position.cost_price
            if not current_price or current_price <= 0:
                continue

            # 持仓价值 = 数量 × 当前价 × 合约乘数
            contract_multiplier = getattr(position, 'contract_multiplier', 1)
            position_value = position.volume * current_price * contract_multiplier

            # 确定费率
            if funding_mode == 'fixed':
                funding_rate = settings.get('funding_rate', 0.0001)
            elif funding_mode == 'dynamic':
                funding_rate = self._calculate_dynamic_funding_rate(
                    position.symbol, current_price, current_time)
            else:
                continue

            if funding_rate == 0.0:
                continue

            # 计算资金费: |费率| × 持仓价值
            funding_fee = position_value * abs(funding_rate)

            # 正费率: 多头支付，空头收取
            # 负费率: 空头支付，多头收取
            if position.is_long:
                if funding_rate > 0:
                    self.trade_center.account.cash_available -= funding_fee
                    total_paid += funding_fee
                else:
                    self.trade_center.account.cash_available += funding_fee
                    total_received += funding_fee
            else:
                if funding_rate > 0:
                    self.trade_center.account.cash_available += funding_fee
                    total_received += funding_fee
                else:
                    self.trade_center.account.cash_available -= funding_fee
                    total_paid += funding_fee

        # 记录结算日志
        if total_paid > 0 or total_received > 0:
            self.trade_center._update_account_value()
            net = total_received - total_paid
            # 资金费已计入 cash_available(并经_update_account_value反映到总资产),
            # 此处单列累计到 pnl_funding, 使盈亏归因可对账(已实现+未实现+资金费 ≈ 总资产-起始),
            # 不并入 pnl_realized 以保留"交易盈亏"与"资金费收入"的区分。
            self.trade_center.account.pnl_funding += net
            Log.logger.info(
                f"[资金费率结算] 支付={total_paid:.4f}, 收取={total_received:.4f}, "
                f"净额={net:.4f}, 费率={funding_rate:.6f}, 累计资金费={self.trade_center.account.pnl_funding:.4f}"
            )

    def _calculate_dynamic_funding_rate(self, symbol, current_price, current_time):
        """动态计算资金费率（使用已有的 CryptoFundingRateCalculator）

        注意: 回测中 mark_price 与 index_price 通常相同（单一数据源），
        因此动态模式下费率可能接近0。如需精确动态费率，需要独立的
        mark/index 价格数据。推荐使用 fixed 模式。
        """
        try:
            from ..markets.global_cryptospot.crypto_calculator import CryptoFundingRateCalculator
            result = CryptoFundingRateCalculator.calculate_funding_rate(
                symbol=symbol,
                mark_price=current_price,
                index_price=current_price,
                query_date=current_time.date()
            )
            return result.get('funding_rate', 0.0)
        except Exception as e:
            Log.logger.debug(f"动态资金费率计算失败 {symbol}: {e}")
            return 0.0

    def _handle_margin_call_check_sync(self, event):
        """处理保证金检查事件 - 检查是否需要强制平仓

        对 cn_future 和 global_cryptoswap 市场生效。
        遍历所有持仓，计算维持保证金/强平价，
        如果触发条件则强制平仓。
        """
        if not self._is_cn_future() and not self._is_crypto_swap():
            return

        current_time = self.context.get('current_dt')
        if not current_time:
            return

        if self._is_cn_future():
            self._check_futures_margin(current_time)
        elif self._is_crypto_swap():
            self._check_crypto_swap_margin(current_time)

    def _check_futures_margin(self, current_time):
        """期货保证金检查（cn_future）"""
        from ..markets.cn_future.future_calculator import FutureMarginCalculator

        for pos_key in list(self.trade_center.positions.keys()):
            position = self.trade_center.positions.get(pos_key)
            if not position or position.volume <= 0:
                continue

            symbol = position.symbol
            current_price = getattr(position, 'last_price', None) or position.cost_price
            if not current_price or current_price <= 0:
                continue

            position_signed = position.volume if position.is_long else -position.volume

            try:
                # 强平权益口径（v19 探针实证修复 2026-11-01）：
                # 客户权益 = 可用现金 + 保证金占用 + 浮动盈亏（交易所「静态权益+动态权益」）。
                # 原实现只传 cash_available（已扣保证金）→ 漏算 margin_used，
                # 开仓当日即「权益<维持保证金」误触发强平（EG2605 35 手全仓实证：
                # cash 63168 + pnl 0 < 维持 97597 → 开仓日强平 @开仓价）。
                # 原注释顾虑的「margin_used 实时重算」已在 v7 修复（61e0947 定格
                # 开仓价）后失效：cash+margin_used 恒=total_cash，浮盈亏走 pnl 通道。
                account_balance = (
                    float(getattr(self.trade_center.account, 'cash_available', 0) or 0)
                    + float(getattr(self.trade_center.account, 'margin_used', 0) or 0)
                )

                margin_result = FutureMarginCalculator.check_margin_call(
                    symbol=symbol,
                    position=position_signed,
                    entry_price=position.cost_price,
                    current_price=current_price,
                    account_balance=account_balance,
                    query_date=current_time.date()
                )
            except Exception as e:
                Log.logger.warning(f"[保证金检查] {symbol} 计算失败: {e}")
                continue

            if margin_result['need_margin_call']:
                self._force_liquidate_position(pos_key, position, current_price, current_time, margin_result)

    def _check_crypto_swap_margin(self, current_time):
        """加密货币永续合约保证金检查（global_cryptoswap）"""
        from ..markets.global_cryptospot.crypto_calculator import CryptoLiquidationCalculator

        for pos_key in list(self.trade_center.positions.keys()):
            position = self.trade_center.positions.get(pos_key)
            if not position or position.volume <= 0:
                continue

            symbol = position.symbol
            current_price = getattr(position, 'last_price', None) or position.cost_price
            if not current_price or current_price <= 0:
                continue

            # 获取杠杆信息
            leverage = 10
            if hasattr(self, 'trade_center') and self.trade_center.market_adapter and hasattr(self.trade_center.market_adapter, 'get_leverage_info'):
                try:
                    leverage_info = self.trade_center.market_adapter.get_leverage_info(symbol)
                    leverage = leverage_info.get('leverage', leverage)
                except Exception:
                    pass

            # 计算强平价（crypto swap 市场中所有交易对都视为期货）
            position_side = 'long' if position.is_long else 'short'
            try:
                liq_result = CryptoLiquidationCalculator.calculate_liquidation_price(
                    symbol=symbol,
                    entry_price=position.cost_price,
                    leverage=leverage,
                    position_side=position_side,
                    query_date=current_time.date()
                )
                liq_price = liq_result.get('liquidation_price')
            except Exception as e:
                Log.logger.warning(f"[保证金检查] {symbol} 强平价计算失败: {e}")
                liq_price = None

            # 如果计算器返回None（因pair_type被识别为spot），手动计算
            if liq_price is None:
                mmr = 0.005  # 默认维持保证金率
                if position_side == 'long':
                    liq_price = position.cost_price * (1 - 1.0 / leverage + mmr)
                else:
                    liq_price = position.cost_price * (1 + 1.0 / leverage - mmr)

            # 判断是否触发强平
            need_liquidation = False
            if position.is_long and current_price <= liq_price:
                need_liquidation = True
            elif not position.is_long and current_price >= liq_price:
                need_liquidation = True

            if need_liquidation:
                # 直接使用账户总资产（已在 _update_account_value 中正确计算）
                total_equity = self.trade_center.account.total_assets
                contract_value = abs(position.volume) * current_price * getattr(position, 'contract_multiplier', 1)
                maintenance_margin = contract_value * 0.005  # 默认维持保证金率

                margin_result = {
                    'need_margin_call': True,
                    'current_equity': total_equity,
                    'maintenance_margin': maintenance_margin,
                    'shortfall': max(0, maintenance_margin - total_equity),
                }
                Log.logger.warning(
                    f"[强制平仓] {symbol} {'多头' if position.is_long else '空头'}触发强平: "
                    f"当前价={current_price:.6g}, 强平价={liq_price:.6g}, "
                    f"权益={total_equity:.2f}, 维持保证金={maintenance_margin:.2f}, "
                    f"杠杆={leverage}x"
                )
                self._force_liquidate_position(pos_key, position, current_price, current_time, margin_result)

        # 账户级资金检查：遍历完所有持仓后，如果现金仍为负且总权益为正，
        # 说明资金费率等扣除导致现金缺口，需要主动平仓弥补
        cash_avail = self.trade_center.account.cash_available
        total_assets = getattr(self.trade_center.account, 'total_assets', 0)
        if cash_avail < -1.0 and total_assets > 0:
            Log.logger.warning(
                f"[账户资金检查] 遍历持仓后现金={cash_avail:.2f}，总权益={total_assets:.2f}，"
                f"主动平仓弥补缺口"
            )
            self._liquidate_to_cover_deficit(current_time)

    def _force_liquidate_position(self, pos_key, position, current_price, current_time, margin_result):
        """强制平仓（保证金不足时）

        复用 check_futures_expiry 的模式：创建Trade，更新持仓和账户，删除持仓。
        """
        symbol = position.symbol
        volume = position.volume

        if volume <= 0 or current_price <= 0:
            return

        if position.is_long:
            side = Side.SELL
            side_desc = "卖出平仓"
        else:
            side = Side.SHORT_CLOSE
            side_desc = "平空仓"

        Log.logger.warning(
            f"[强制平仓] {symbol} {side_desc}: "
            f"权益={margin_result.get('current_equity', 0):.2f}, "
            f"维持保证金={margin_result.get('maintenance_margin', 0):.2f}, "
            f"平仓 {volume} @{current_price:.6g}"
        )

        # 创建平仓Trade（绕过撮合直接执行）
        trade = Trade(
            trade_id=f"margin_{pos_key}_{int(current_time.timestamp())}",
            order_id=f"margin_order_{pos_key}_{int(current_time.timestamp())}",
            account_id=self.context.get('account', {}).get('account_id', 'default'),
            symbol=symbol,
            side=side,
            volume=volume,
            price=current_price,
            amount=volume * current_price * getattr(position, 'contract_multiplier', 1),
            commission=0,
            tax=0,
            trade_time=current_time,
        )

        position.update_market_price(current_price)
        total_cost = 0.0
        sell_cost_price = self.trade_center._update_position_sync(trade, total_cost)
        self.trade_center._update_account_sync(trade, total_cost, sell_cost_price)
        # 强平成交入 trades 容器（v19 实证修复 2026-11-01）：原实现只更新
        # 持仓/账户，漏 append trade_center.trades → 强平成交从策略 get_trades/
        # trades_df 报表/invariant 对账全部不可见（显示层族 bug，同 3eb2e59）。
        try:
            self.trade_center.trades.append(trade)
        except Exception:
            pass

        if pos_key in self.trade_center.positions:
            del self.trade_center.positions[pos_key]

        # 穿仓处理：现金为负数时，清算所有剩余持仓并终止回测
        # 修复：增加浮点容差和总权益检查，避免浮点精度导致盈利账户被误判为破产
        cash_avail = self.trade_center.account.cash_available
        total_assets = getattr(self.trade_center.account, 'total_assets', 0)
        FLOAT_TOLERANCE = 1.0  # 浮点容差，1元以内视为0
        # 只有当现金显著为负（超过容差）且总权益也为负时，才判定为真正穿仓
        is_truly_bankrupt = (cash_avail < -FLOAT_TOLERANCE) and (total_assets < -FLOAT_TOLERANCE)
        if cash_avail < 0 and is_truly_bankrupt:
            if not getattr(self, '_bankruptcy_triggered', False):
                # 先设置标志，防止递归调用重复进入清算循环
                self._bankruptcy_triggered = True

                # 首次穿仓：平掉所有剩余持仓
                Log.logger.warning(
                    f"[穿仓] {symbol} 强平后现金={self.trade_center.account.cash_available:.2f}，"
                    f"开始清算所有剩余持仓"
                )
                for remaining_key in list(self.trade_center.positions.keys()):
                    remaining_pos = self.trade_center.positions.get(remaining_key)
                    if not remaining_pos or remaining_pos.volume <= 0:
                        continue
                    remaining_price = getattr(remaining_pos, 'last_price', None) or remaining_pos.cost_price
                    if not remaining_price or remaining_price <= 0:
                        continue
                    self._force_liquidate_position(
                        remaining_key, remaining_pos, remaining_price, current_time,
                        {'current_equity': 0, 'maintenance_margin': 0, 'shortfall': 0}
                    )

                # 修正 margin_used（所有持仓已平）
                self.trade_center.account.margin_used = max(0.0, self.trade_center.account.margin_used)

                Log.logger.warning(
                    f"[穿仓] 清算完成，最终现金={self.trade_center.account.cash_available:.2f}"
                )
                self.trade_center._update_account_value()
        elif cash_avail < 0:
            # 现金为负但总权益为正
            if abs(cash_avail) <= FLOAT_TOLERANCE:
                # 微小浮点误差，修正为0
                Log.logger.debug(
                    f"[浮点修正] {symbol} 强平后现金微负({cash_avail:.2f})，"
                    f"总权益={total_assets:.2f}，修正现金为0"
                )
                self.trade_center.account.cash_available = 0.0
                if hasattr(self.trade_center.account, 'cash'):
                    self.trade_center.account.cash = max(0.0, getattr(self.trade_center.account, 'cash', 0))
            else:
                # 现金显著为负但总权益为正（如资金费率持续扣除导致），
                # 需要平仓来弥补资金缺口，而非简单归零
                Log.logger.warning(
                    f"[账户资金不足] {symbol} 强平后现金={cash_avail:.2f}，"
                    f"总权益={total_assets:.2f}，开始平仓弥补资金缺口"
                )
                self._liquidate_to_cover_deficit(current_time)

        self.trade_center._update_account_value()

        Log.logger.info(f"[强制平仓] {symbol} 已{side_desc}: {volume}手 @{current_price:.6g}")

    def _liquidate_to_cover_deficit(self, current_time):
        """账户现金为负但总权益为正时，按未实现盈亏从差到好依次平仓，直到现金回正

        适用于 global_cryptoswap 等保证金市场，资金费率持续扣除可能导致
        单个持仓未触发强平但账户现金已经为负的场景。
        """
        cash_avail = self.trade_center.account.cash_available
        if cash_avail >= 0:
            return

        # 按未实现盈亏排序（最差的先平）
        positions_info = []
        for pos_key in list(self.trade_center.positions.keys()):
            pos = self.trade_center.positions.get(pos_key)
            if not pos or pos.volume <= 0:
                continue
            price = getattr(pos, 'last_price', None) or pos.cost_price
            if not price or price <= 0:
                continue
            unrealized = (price - pos.cost_price) * pos.volume * getattr(pos, 'contract_multiplier', 1)
            if not pos.is_long:
                unrealized = -unrealized
            positions_info.append((pos_key, pos, price, unrealized))

        # 按未实现盈亏升序排列（亏损最多的先平）
        positions_info.sort(key=lambda x: x[3])

        for pos_key, pos, price, unrealized in positions_info:
            cash_avail = self.trade_center.account.cash_available
            if cash_avail >= -1.0:
                break

            Log.logger.warning(
                f"[账户资金弥补] 平仓 {pos.symbol} 未实现盈亏={unrealized:.2f}，"
                f"当前现金={cash_avail:.2f}"
            )
            margin_result = {
                'current_equity': self.trade_center.account.total_assets,
                'maintenance_margin': 0,
                'shortfall': abs(cash_avail),
            }
            self._force_liquidate_position(pos_key, pos, price, current_time, margin_result)

        # 最终检查：如果平仓后现金仍为负，修正为0（剩余微小误差）
        final_cash = self.trade_center.account.cash_available
        if final_cash < 0 and final_cash > -1.0:
            self.trade_center.account.cash_available = 0.0
            if hasattr(self.trade_center.account, 'cash'):
                self.trade_center.account.cash = max(0.0, getattr(self.trade_center.account, 'cash', 0))

    def _handle_corporate_action_sync(self, event):
        """处理公司行为事件 - 同步版本

        只处理与持仓相关的公司行为，非持仓股票的公司行为不会输出日志。
        """
        try:
            # 获取基本信息（需要先获取symbol来检查持仓）
            if hasattr(event, 'data') and event.data:
                symbol = event.data.get('symbol', '')
                action_type = event.data.get('action_type', '')
            else:
                symbol = getattr(event, 'symbol', '')
                action_type = getattr(event, 'action_type', '')

            # 先检查是否在持仓中，不在持仓中则直接返回（不处理也不输出日志）
            if not symbol or symbol not in self.trade_center.positions:
                return

            # 调用TradeCenter处理公司行为事件
            self.trade_center.handle_corporate_action(event)

            # 记录事件 - 构建详细的日志信息
            log_parts = []

            log_parts.append(f"{symbol}")

            # 根据事件类型添加详细信息
            action_type_lower = action_type.lower() if action_type else ''

            if action_type_lower == 'dividend':
                # 分红事件
                dividend = getattr(event, 'dividend_per_share', None) or (event.data.get('dividend_per_share') if hasattr(event, 'data') else 0)
                if dividend:
                    log_parts.append(f"现金分红 每股{float(dividend):.4f}元")

            elif action_type_lower == 'bonus':
                # 送股事件
                ratio = getattr(event, 'bonus_ratio', None) or (event.data.get('bonus_ratio') if hasattr(event, 'data') else 0)
                if ratio:
                    # 转换显示格式：0.1 -> 10送1
                    log_parts.append(f"送股 每10股送{float(ratio)*10:.0f}股")

            elif action_type_lower == 'dividend_bonus':
                # 分红送股事件
                dividend = getattr(event, 'dividend_per_share', None) or (event.data.get('dividend_per_share') if hasattr(event, 'data') else 0)
                ratio = getattr(event, 'bonus_ratio', None) or (event.data.get('bonus_ratio') if hasattr(event, 'data') else 0)
                parts = []
                if dividend:
                    parts.append(f"分红{float(dividend):.4f}元")
                if ratio:
                    parts.append(f"送{float(ratio)*10:.0f}股")
                if parts:
                    log_parts.append(f"10股: {' '.join(parts)}")

            elif action_type_lower == 'transfer':
                # 转增事件
                ratio = getattr(event, 'transfer_ratio', None) or (event.data.get('transfer_ratio') if hasattr(event, 'data') else 0)
                if ratio:
                    log_parts.append(f"转增 每10股转增{float(ratio)*10:.0f}股")

            elif action_type_lower == 'split':
                # 拆股事件
                ratio = getattr(event, 'split_ratio', None) or (event.data.get('split_ratio') if hasattr(event, 'data') else 0)
                if ratio:
                    # 转换显示格式：2 -> 1拆2
                    log_parts.append(f"拆股 1拆{float(ratio):.0f}")

            elif action_type_lower == 'rights':
                # 配股事件
                ratio = getattr(event, 'rights_ratio', None) or (event.data.get('rights_ratio') if hasattr(event, 'data') else 0)
                price = getattr(event, 'rights_price', None) or (event.data.get('rights_price') if hasattr(event, 'data') else 0)
                if ratio:
                    log_parts.append(f"配股 每10股配{float(ratio)*10:.0f}股 配股价{float(price):.2f}元")

            else:
                # 其他类型或未知类型
                log_parts.append(f"{action_type}")

            # 获取除权除息日期
            ex_date = getattr(event, 'ex_date', None) or (event.data.get('ex_date') if hasattr(event, 'data') else None)
            if ex_date:
                log_parts.append(f"除权除息日{ex_date}")

            Log.logger.info(f"公司行为: {' | '.join(log_parts)}")

        except Exception as e:
            Log.logger.error(f"处理公司行为事件失败: {e}")

    def _handle_delisting_sync(self, event):
        """处理退市事件 - 强制清算持仓"""
        try:
            # 获取symbol
            symbol = getattr(event, 'symbol', None) or ''
            if not symbol and hasattr(event, 'data') and event.data:
                symbol = event.data.get('symbol', '')

            if not symbol:
                return

            delisting_date = getattr(event, 'delisting_date', None)
            delisting_reason = getattr(event, 'delisting_reason', '退市')
            if hasattr(event, 'data') and event.data:
                if not delisting_date:
                    delisting_date = event.data.get('delisting_date')
                if delisting_reason == '退市':
                    delisting_reason = event.data.get('delisting_reason', '退市')

            Log.logger.info(f"[退市处理] {symbol} 退市日期: {delisting_date}, 原因: {delisting_reason}")

            # 更新交易状态为退市
            data_center = getattr(self, 'data_center', None)
            if data_center and hasattr(data_center, 'update_trading_status'):
                data_center.update_trading_status(symbol, 'delisted', delisting_reason)

            # 强制清算持仓
            positions = self.trade_center.positions if hasattr(self, 'trade_center') else {}
            if symbol in positions:
                position = positions[symbol]
                shares = position.volume

                if shares > 0:
                    # 使用最后价格或清算价格
                    last_price = position.last_price
                    liquidation_price = getattr(event, 'liquidation_price', 0)
                    if liquidation_price and liquidation_price > 0:
                        last_price = liquidation_price

                    # 退市价可能为0（停牌/无数据），尝试获取退市前最后交易日的收盘价
                    if last_price <= 0:
                        try:
                            market = self.context.get('settings', {}).get('market', 'cn_stock')
                            last_quotes = self.data_center.get_klines(
                                codes=symbol, market=market, freq='1d',
                                start_date=None, end_date=None,
                                fields=['close'], backtest_time=None
                            )
                            if last_quotes is not None and not last_quotes.empty:
                                # 取最后一根有收盘价的K线
                                close_col = 'close' if 'close' in last_quotes.columns else last_quotes.columns[-1]
                                valid_closes = last_quotes[last_quotes[close_col] > 0][close_col]
                                if not valid_closes.empty:
                                    last_price = float(valid_closes.iloc[-1])
                                    Log.logger.info(f"[退市处理] {symbol} 从历史K线获取最后有效价格: {last_price:.4f}")
                        except UserFacingError:
                            raise   # 【v20 B174】行情文件读不出来：不能再往下算
                        except Exception as e:
                            Log.logger.debug(f"[退市处理] {symbol} 获取历史价格失败: {e}")

                    # 如果仍然为0，使用持仓成本价作为兜底
                    if last_price <= 0 and hasattr(position, 'cost_price') and position.cost_price > 0:
                        last_price = position.cost_price
                        Log.logger.warning(f"[退市处理] {symbol} 无有效市场价格，使用成本价 {last_price:.4f} 作为清算价")

                    if last_price <= 0:
                        Log.logger.warning(f"[退市处理] {symbol} 无法获取有效清算价格，清算价值为0")

                    liquidation_value = shares * last_price

                    # 更新现金
                    if hasattr(self, 'trade_center'):
                        self.trade_center.account.cash_available += liquidation_value
                    else:
                        self.account.cash_available += liquidation_value

                    del positions[symbol]

                    Log.logger.info(f"[退市处理] 强制清仓: {symbol}, 数量: {shares}, "
                                   f"清算价格: {last_price:.4f}, 清算价值: {liquidation_value:.2f}")
            else:
                Log.logger.debug(f"[退市处理] {symbol} 不在持仓中，无需清仓")

        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.error(f"处理退市事件失败: {e}")
            
    def _calculate_performance_sync(self):
        """计算绩效指标 - 同步版本"""
        Log.logger.info("开始计算绩效指标")

        daily_history = self.context['logs']['daily_history']
        Log.logger.info(f"每日历史记录数量: {len(daily_history)}")

        if len(daily_history) < 2:
            Log.logger.warning("每日历史记录不足，无法计算绩效指标")
            return

        # BUG 5 fix: 使用 initial_capital 作为净值基准
        initial_capital = self.context.get('settings', {}).get('initial_capital', 1000000)

        # 构建完整净值序列：[initial_capital, day1_assets, day2_assets, ...]
        nav_values = [initial_capital] + [dh['total_assets'] for dh in daily_history]

        # 计算日收益率（基于完整净值序列，含首日相对初始资金的变化）
        returns = []
        for i in range(1, len(nav_values)):
            prev_value = nav_values[i-1]
            curr_value = nav_values[i]
            # 防御性检查：避免除以0或负数
            if prev_value > 0:
                daily_return = (curr_value - prev_value) / prev_value
            else:
                Log.logger.warning(f"第{i-1}天总资产异常({prev_value:.2f})，无法计算收益率")
                daily_return = 0.0
            returns.append(daily_return)

        self.context['performance']['returns'] = returns

        # 计算基本统计指标
        if returns:
            import numpy as np
            returns_array = np.array(returns)

            # BUG 5 fix: 总收益率使用 initial_capital 作为基准
            total_return = (daily_history[-1]['total_assets'] / initial_capital) - 1
            # 确保是实数
            if isinstance(total_return, complex):
                total_return = total_return.real
            trading_days = len(returns)
            market = self.context.get('settings', {}).get('market', 'cn_stock')
            annual_trading_days = ANNUAL_TRADING_DAYS.get(market, 252)
            annual_return = (1 + total_return) ** (annual_trading_days / trading_days) - 1
            # 确保是实数
            if isinstance(annual_return, complex):
                annual_return = annual_return.real
            
            # 年化波动率
            annual_volatility = np.std(returns_array) * np.sqrt(annual_trading_days)
            
            # 夏普比率
            risk_free_rate = DEFAULT_RISK_FREE_RATE  # 假设无风险利率3%
            sharpe_ratio = (annual_return - risk_free_rate) / annual_volatility if annual_volatility > 0 else 0
            
            # 最大回撤
            # nav_values已在上文构建: [initial_capital, day1_assets, day2_assets, ...]
            cumulative_returns = np.array(nav_values) / initial_capital
            peak = np.maximum.accumulate(cumulative_returns)
            drawdown = (cumulative_returns - peak) / peak
            max_drawdown = np.min(drawdown)

            # 打印历史净值曲线（用于排查回撤问题）
            self._print_equity_curve(daily_history, cumulative_returns, drawdown, max_drawdown, nav_values)

            # 胜率
            win_trades = len([r for r in returns if r > 0])
            win_ratio = win_trades / len(returns) if returns else 0
            
            # 更新绩效指标
            self.context['performance']['indicators'] = {
                'total_return': total_return,
                'annual_return': annual_return,
                'annual_volatility': annual_volatility,
                'sharpe_ratio': sharpe_ratio,
                'max_drawdown': max_drawdown
            }
            self.context['performance']['win_ratio'] = win_ratio
            self.context['performance']['trade_num'] = len(self.trade_center.trades)
            # 捕获交易到引擎实例属性（context['logs'] 可能被清理清空；to_dict 可能抛异常→手动兜底）
            self._captured_trades = []
            try:
                self._captured_trades = [t.to_dict() for t in self.trade_center.trades.values()]
            except Exception:
                try:
                    self._captured_trades = [{'symbol': str(getattr(t,'symbol','')), 'side': str(getattr(t,'side','')),
                        'volume': float(getattr(t,'volume',0)), 'price': float(getattr(t,'price',0)),
                        'amount': float(getattr(t,'amount',0)), 'trade_time': str(getattr(t,'trade_time',''))}
                        for t in self.trade_center.trades.values()]
                except Exception:
                    pass
            
            # 显示层修复（2026-10-30 用户实证质疑触发）：总收益 %.2% 会把小额真实
            # 盈亏吞成 0.00%（3.71 元/100 万 = 0.0004% → 显示 0.00%，被误读为
            # 「没成交/没赚钱」）——精度提到 %.4% 并补净盈亏绝对额与期末权益；
            # win_ratio 实为「盈利日占比」（盈利交易日/总交易日，1/76=1.32%
            # 实证）而非交易胜率——口径改名防误读；夏普在近零波动下除法放大
            # （短持仓窗日收益近全零 → -408 之类极端值）——低波动 guard 置 0。
            _net_pnl = daily_history[-1]['total_assets'] - initial_capital
            _sharpe_disp = sharpe_ratio if annual_volatility > 1e-4 else 0.0
            # 【B21 修复】盈亏与权益的计价单位取自账户币种——原硬编码「元」把 crypto /
            # 港股 / 美股回测的净盈亏也标成元（实为 USD/HKD）。CNY 显示「元」，其余显示币种代码。
            _ccy = str(((self.context or {}).get('account') or {}).get('currency') or 'CNY').upper()
            _unit = '元' if _ccy == 'CNY' else _ccy
            print(f"回测绩效 - 总收益: {total_return:.4%} (净盈亏 {_net_pnl:+,.2f} {_unit}, "
                          f"期末权益 {daily_history[-1]['total_assets']:,.2f} {_unit}), 年化收益: {annual_return:.2%}, "
                          f"夏普比率: {_sharpe_disp:.2f}, 最大回撤: {max_drawdown:.2%}, "
                          f"盈利日占比: {win_ratio:.2%}, 交易次数: {len(self.trade_center.trades)}", flush=True)
            # 【2026-12-22 净室走查 B10】三行结果直接 print（不经日志级别）：文档让用户「只想要结果就加 --log_level=WARNING」，
            # 原来 INFO 级别被一起掐掉——rc=0 却看不到任何绩效数字。loguru 的 success(25) 也低于 WARNING(30)，同样会被过滤。
            # 【v24 OSS-16 / OSS-20】预校验里「直接影响这次结果怎么读」的两件事，在绩效行后面再提一遍：
            # 只拷三样参考文件时少算了分红（96.19% vs 80.78%）、只拷当年行情时首日没成交——预校验那几行 WARNING
            # 在几千行日志的最上面，用户对着结果数字时早翻不到了。
            for _note in (getattr(self, '_precheck_reminders', None) or []):
                Log.logger.warning(f"回测提示 - {_note}")

            # ========== 计算基准收益率和超额收益 ==========
            self._calculate_benchmark_performance(daily_history, returns_array, trading_days)

    def _print_equity_curve(self, daily_history: List[Dict], cumulative_returns: np.ndarray,
                            drawdown: np.ndarray, max_drawdown: float, nav_values: list = None):
        """打印历史净值曲线和回撤曲线，用于排查回撤问题

        Args:
            daily_history: 每日历史记录列表
            cumulative_returns: 累计收益率数组
            drawdown: 回撤数组
            max_drawdown: 最大回撤值
        """
        if not daily_history or len(daily_history) < 2:
            return

        # BUG 5 fix: 使用 initial_capital 显示真实初始资金
        _initial_capital = self.context.get('settings', {}).get('initial_capital', 1000000)

        Log.logger.info("=" * 80)
        Log.logger.info("【净值曲线分析】")

        # 基本信息
        start_date = daily_history[0].get('date', 'N/A')
        end_date = daily_history[-1].get('date', 'N/A')
        start_value = daily_history[0].get('total_assets', 0)
        end_value = daily_history[-1].get('total_assets', 0)

        Log.logger.info(f"回测区间: {start_date} ~ {end_date}")
        Log.logger.info(f"初始资金: {_initial_capital:,.2f}, 首日收盘资金: {start_value:,.2f}, 最终资金: {end_value:,.2f}")

        # 找到关键点位
        max_dd_idx = np.argmin(drawdown)
        peak_idx = np.argmax(cumulative_returns[:max_dd_idx + 1]) if max_dd_idx > 0 else 0

        # 累计净值曲线关键点
        Log.logger.info("-" * 80)
        Log.logger.info("【累计净值关键点】")
        Log.logger.info(f"起点    : 净值=1.0000, 初始资金={_initial_capital:,.2f}")

        # 最高点 (cumulative_returns[0]是初始资金, cumulative_returns[i+1]对应daily_history[i])
        max_nav_idx = np.argmax(cumulative_returns)
        max_nav_dh_idx = max(0, min(max_nav_idx - 1, len(daily_history) - 1))
        max_nav_date = daily_history[max_nav_dh_idx].get('date', start_date) if max_nav_idx > 0 else '初始'
        max_nav_value = nav_values[max_nav_idx] if nav_values is not None else cumulative_returns[max_nav_idx] * _initial_capital
        Log.logger.info(f"最高点  : 日期={max_nav_date}, 净值={cumulative_returns[max_nav_idx]:.4f}, 资金={max_nav_value:,.2f}")

        # 最低点
        min_nav_idx = np.argmin(cumulative_returns)
        min_nav_dh_idx = max(0, min(min_nav_idx - 1, len(daily_history) - 1))
        min_nav_date = daily_history[min_nav_dh_idx].get('date', start_date) if min_nav_idx > 0 else '初始'
        min_nav_value = nav_values[min_nav_idx] if nav_values is not None else cumulative_returns[min_nav_idx] * _initial_capital
        Log.logger.info(f"最低点  : 日期={min_nav_date}, 净值={cumulative_returns[min_nav_idx]:.4f}, 资金={min_nav_value:,.2f}")

        # 终点
        Log.logger.info(f"终点    : 日期={end_date}, 净值={cumulative_returns[-1]:.4f}, 资金={end_value:,.2f}")

        # 最大回撤详情
        Log.logger.info("-" * 80)
        Log.logger.info("【最大回撤详情】")
        if max_drawdown < 0:
            peak_dh_idx = max(0, min(peak_idx - 1, len(daily_history) - 1))
            trough_dh_idx = max(0, min(max_dd_idx - 1, len(daily_history) - 1))
            peak_date = daily_history[peak_dh_idx].get('date', 'N/A') if peak_idx > 0 else '初始'
            trough_date = daily_history[trough_dh_idx].get('date', 'N/A') if max_dd_idx > 0 else '初始'
            peak_nav = cumulative_returns[peak_idx]
            trough_nav = cumulative_returns[max_dd_idx]
            Log.logger.info(f"回撤区间: {peak_date} ~ {trough_date}")
            Log.logger.info(f"峰值净值: {peak_nav:.4f} (日期: {peak_date})")
            Log.logger.info(f"谷值净值: {trough_nav:.4f} (日期: {trough_date})")
            Log.logger.info(f"最大回撤: {max_drawdown:.2%}")
            Log.logger.info(f"回撤天数: {max_dd_idx - peak_idx} 天")
        else:
            Log.logger.info("无回撤（最大回撤=0）")

        # 如果回撤异常（>50%），打印详细的历史数据
        if max_drawdown < -0.5:
            Log.logger.info("-" * 80)
            Log.logger.info("【关键】回撤区间详细记录（峰值前5天 ~ 谷值后5天）：")
            Log.logger.info(f"{'序号':>6} | {'日期':>12} | {'总资产':>15} | {'累计净值':>10} | {'回撤':>10} | {'备注':>10}")
            Log.logger.info("-" * 80)

            # 计算回撤区间的起始和结束索引（cumulative_returns[0]=1.0 对应 daily_history[0]）
            start_idx = max(0, peak_idx - 5)  # 峰值前5天
            end_idx = min(len(daily_history) - 1, max_dd_idx + 5)  # 谷值后5天

            for i in range(start_idx, end_idx + 1):
                date = daily_history[i].get('date', 'N/A')
                total = daily_history[i].get('total_assets', 0)
                nav = cumulative_returns[i] if i < len(cumulative_returns) else 0
                dd = drawdown[i] if i < len(drawdown) else 0

                # 添加备注标记关键点位
                remark = ""
                if i == peak_idx:
                    remark = "【峰值】"
                elif i == max_dd_idx:
                    remark = "【谷值】"

                Log.logger.info(f"{i + 1:>6} | {date:>12} | {total:>15,.2f} | {nav:>10.4f} | {dd:>9.2%} | {remark:>10}")

            Log.logger.info("-" * 80)
            Log.logger.info("【警告】最大回撤超过50%，同时打印完整净值历史（前20条和后20条）：")
            Log.logger.info(f"{'序号':>6} | {'日期':>12} | {'总资产':>15} | {'累计净值':>10} | {'回撤':>10}")
            Log.logger.info("-" * 80)

            # 打印前20条
            for i in range(min(20, len(daily_history) - 1)):
                date = daily_history[i].get('date', 'N/A')
                total = daily_history[i].get('total_assets', 0)
                nav = cumulative_returns[i] if i < len(cumulative_returns) else 0
                dd = drawdown[i] if i < len(drawdown) else 0
                Log.logger.info(f"{i + 1:>6} | {date:>12} | {total:>15,.2f} | {nav:>10.4f} | {dd:>9.2%}")

            if len(daily_history) > 40:
                Log.logger.info(f"{'...':>6} | {'...':>12} | {'...':>15} | {'...':>10} | {'...':>10}")

            # 打印后20条
            for i in range(max(20, len(daily_history) - 20), len(daily_history)):
                date = daily_history[i].get('date', 'N/A')
                total = daily_history[i].get('total_assets', 0)
                nav = cumulative_returns[i] if i < len(cumulative_returns) else 0
                dd = drawdown[i] if i < len(drawdown) else 0
                Log.logger.info(f"{i + 1:>6} | {date:>12} | {total:>15,.2f} | {nav:>10.4f} | {dd:>9.2%}")

        # 月度/季度统计摘要
        Log.logger.info("-" * 80)
        Log.logger.info("【收益分布统计】")
        # 使用已计算好的returns（与_calculate_performance_sync一致），而非独立重算
        returns_array = cumulative_returns_pct = None
        if len(daily_history) > 1:
            # 复用已有的收益率计算逻辑（与_calculate_performance_sync一致）
            returns_list = []
            for i in range(1, len(daily_history)):
                prev_value = daily_history[i-1].get('total_assets', 0)
                curr_value = daily_history[i].get('total_assets', 0)
                if prev_value > 0:
                    returns_list.append((curr_value - prev_value) / prev_value)
                else:
                    returns_list.append(0.0)
            returns_array = np.array(returns_list)

        if returns_array is not None and len(returns_array) > 0:
            positive_days = len([r for r in returns_array if r > 0])
            negative_days = len([r for r in returns_array if r < 0])
            zero_days = len(returns_array) - positive_days - negative_days
            Log.logger.info(f"盈利天数: {positive_days} ({positive_days/len(returns_array):.1%})")
            Log.logger.info(f"亏损天数: {negative_days} ({negative_days/len(returns_array):.1%})")
            Log.logger.info(f"持平天数: {zero_days} ({zero_days/len(returns_array):.1%})")

            max_daily_return = float(np.max(returns_array))
            min_daily_return = float(np.min(returns_array))
            Log.logger.info(f"最大单日盈利: {max_daily_return:.2%}")
            Log.logger.info(f"最大单日亏损: {min_daily_return:.2%}")

            # 异常值告警：A股涨跌停10%，超过20%基本不可能
            abnormal_threshold = ABNORMAL_DAILY_RETURN_THRESHOLD
            abnormal_days = [(i, returns_array[i]) for i in range(len(returns_array))
                           if abs(returns_array[i]) > abnormal_threshold]
            if abnormal_days:
                Log.logger.warning(f"【异常收益率告警】共{len(abnormal_days)}天收益率超过±{abnormal_threshold:.0%}：")
                for idx, ret in abnormal_days[:10]:  # 最多显示10条
                    date = daily_history[idx + 1].get('date', 'N/A')
                    prev_assets = daily_history[idx].get('total_assets', 0)
                    curr_assets = daily_history[idx + 1].get('total_assets', 0)
                    Log.logger.warning(f"  {date}: {ret:.2%} "
                                     f"(前日资产={prev_assets:,.2f} → 当日={curr_assets:,.2f})")
                if len(abnormal_days) > 10:
                    Log.logger.warning(f"  ... 还有{len(abnormal_days) - 10}天异常")
        else:
            Log.logger.warning("数据不足，无法计算收益分布")

        Log.logger.info("=" * 80)

    def _calculate_benchmark_performance(self, daily_history: List[Dict], strategy_returns_array, trading_days: int):
        """计算基准收益率和超额收益指标

        Args:
            daily_history: 每日历史记录
            strategy_returns_array: 策略日收益率数组
            trading_days: 交易日数量
        """
        benchmark = self.context.get('benchmark')
        if not benchmark:
            Log.logger.info("未设置基准，跳过基准收益率计算")
            return

        try:
            # 获取年化交易日数
            market = self.context.get('settings', {}).get('market', 'cn_stock')
            annual_trading_days = ANNUAL_TRADING_DAYS.get(market, 252)

            # 获取回测起止日期
            start_date = daily_history[0].get('date') if isinstance(daily_history[0], dict) else daily_history[0]
            end_date = daily_history[-1].get('date') if isinstance(daily_history[-1], dict) else daily_history[-1]

            # 如果是 datetime 对象，转为字符串
            if hasattr(start_date, 'strftime'):
                start_date = start_date.strftime('%Y-%m-%d')
            if hasattr(end_date, 'strftime'):
                end_date = end_date.strftime('%Y-%m-%d')

            # 获取基准市场：优先使用配置，否则根据代码后缀智能推断
            benchmark_market = self.context.get('settings', {}).get('benchmark_market')
            if not benchmark_market:
                # 根据基准代码后缀推断市场
                benchmark_market = self._infer_benchmark_market(benchmark)

            Log.logger.info(f"获取基准数据: {benchmark}, 市场: {benchmark_market}, {start_date} -> {end_date}")

            # 获取基准K线数据 - 基准通常是指数，直接调用 data_interface
            # 不能使用 data_center.get_klines()，因为后者会从 context 获取市场（默认 cn_stock）
            benchmark_df = self.data_center.data_interface.get_klines(
                codes=benchmark,
                market=benchmark_market,
                freq='1d',
                start_date=start_date,
                end_date=end_date,
                fields=['close'],
                adj_type='none',
                use_cache=True
            )

            if benchmark_df is None or benchmark_df.empty:
                # BUG 6 fix: 加密货币市场fallback逻辑
                if benchmark_market in ('global_cryptospot', 'global_cryptoswap'):
                    fallback_market = 'global_cryptoswap' if benchmark_market == 'global_cryptospot' else 'global_cryptospot'
                    Log.logger.info(f"基准数据在 {benchmark_market} 中未找到，尝试 fallback 到 {fallback_market}")
                    benchmark_df = self.data_center.data_interface.get_klines(
                        codes=benchmark,
                        market=fallback_market,
                        freq='1d',
                        start_date=start_date,
                        end_date=end_date,
                        fields=['close'],
                        adj_type='none',
                        use_cache=True
                    )
                if benchmark_df is None or benchmark_df.empty:
                    # 【走查 B93 2026-12-14】基准行情没入库时说清楚后果与补法（原来一行 WARNING，绩效里基准 / 跟踪误差 /
                    # 信息比率静默缺失）。cn 系基准是指数：要先 finhack factor init（或 collector 采指数日线）把它入库。
                    Log.logger.warning(f"无法获取基准数据: {benchmark}（{benchmark_market} {start_date}~{end_date}）——"
                                       f"本次绩效不算基准收益 / 跟踪误差 / 信息比率；要算请先把基准行情入库"
                                       f"（指数基准：finhack collector run 采指数日线后 finhack factor init；或 trader run benchmark=<已入库代码>)")
                    return

            # 提取基准收盘价（处理 MultiIndex），同时记下每个收盘价的日期
            # 【对齐口径 2026-12-13】策略日收益有 N 个（首日是「首日总资产 / 初始资金 - 1」），
            # 基准日收益只有 N-1 个（首日没有前收盘）。原来按长度从头截断 strategy[:N-1] - bench[:N-1]，
            # 等于拿策略第 t 天对基准第 t+1 天：日收益相关系数掉到 0 附近，跟踪误差被高估约 60%。
            # 现在按交易日历逐日配对（finhack/library/return_alignment.py）：回测首日没有基准收益
            # 可配，不参与；基准缺收盘价的日子不硬凑。
            bench_dates = None
            if hasattr(benchmark_df.index, 'levels') and len(benchmark_df.index.levels) > 0:
                # MultiIndex (time, symbol)，按 symbol 过滤
                if benchmark in benchmark_df.index.get_level_values(1):
                    benchmark_prices = benchmark_df.loc[(slice(None), benchmark), 'close']
                    bench_dates = benchmark_prices.index.get_level_values(0)
                else:
                    Log.logger.warning(f"基准 {benchmark} 不在返回数据中")
                    return
            else:
                # 单一 index，直接使用
                benchmark_prices = benchmark_df['close']
                if isinstance(benchmark_df.index, pd.DatetimeIndex):
                    bench_dates = benchmark_df.index
                elif 'time' in benchmark_df.columns:
                    bench_dates = benchmark_df['time'].values
                elif len(benchmark_df) and to_date_key(benchmark_df.index[0]) is not None:
                    bench_dates = benchmark_df.index

            # 基准自身的日收益（相邻两个收盘价之间），算基准波动用
            benchmark_daily = benchmark_prices.pct_change().dropna().values

            # 【对齐口径】策略第 i 个交易日的收益对基准在同一天的收益
            hist_dates = [dh.get('date') if isinstance(dh, dict) else dh for dh in daily_history]
            pairs = align_daily_returns(hist_dates, strategy_returns_array, bench_dates, benchmark_prices.values)
            aligned_dates = None
            if pairs is not None and len(pairs) >= 2:
                idx = np.array([i for i, _ in pairs], dtype=int)
                aligned_strategy_returns = np.asarray(strategy_returns_array, dtype=float)[idx]
                aligned_benchmark_returns = np.array([r for _, r in pairs], dtype=float)
                aligned_dates = [to_date_key(hist_dates[i]) for i in idx]
                dropped = (len(strategy_returns_array) - 1) - len(pairs)
                Log.logger.info(f"基准收益按交易日逐日配对 {len(pairs)} 天（回测首日没有基准前收盘，不参与）"
                                + (f"；{dropped} 天因基准缺收盘价未配对" if dropped > 0 else ""))
            elif pairs is None:
                # 拿不到日期（数据接口没给可识别的日期）：退回按位置、末一天对末一天
                aligned_strategy_returns, aligned_benchmark_returns = align_positional(strategy_returns_array, benchmark_daily)
                Log.logger.warning("基准数据没有可识别的日期索引，按位置对齐策略与基准的日收益（末一天对末一天）")
            else:
                Log.logger.warning("基准与策略的交易日能配上的天数不足，无法计算基准指标")
                return

            if len(aligned_strategy_returns) < 2:
                Log.logger.warning("数据点不足，无法计算基准指标")
                return

            # 计算基准指标
            # 总收益 = 首末收盘价之间；年化期数 = 这两个收盘价之间隔的基准交易日数
            # （原来用策略的 trading_days=N，而基准首末收盘价之间只有 N-1 期）
            _bk = [to_date_key(d) for d in bench_dates] if bench_dates is not None else None
            if _bk is not None and _bk and all(k is not None for k in _bk):
                _cl = {}
                for _k, _v in zip(_bk, benchmark_prices.values):
                    try:
                        _fv = float(_v)
                    except (TypeError, ValueError):
                        continue
                    if np.isfinite(_fv):
                        _cl[_k] = _fv
                _seq = sorted(_cl.items())
            else:
                _seq = None
            if _seq:
                benchmark_total_return = (_seq[-1][1] / _seq[0][1]) - 1
                benchmark_periods = len(_seq) - 1
            else:
                benchmark_total_return = (benchmark_prices.iloc[-1] / benchmark_prices.iloc[0]) - 1
                benchmark_periods = len(benchmark_prices) - 1
            benchmark_annual_return = (1 + benchmark_total_return) ** (annual_trading_days / max(benchmark_periods, 1)) - 1
            benchmark_volatility = np.std(benchmark_daily) * np.sqrt(annual_trading_days)

            # 超额收益
            strategy_total_return = self.context['performance']['indicators']['total_return']
            excess_return = strategy_total_return - benchmark_total_return

            # 跟踪误差（策略收益与基准收益的差值的标准差）
            excess_returns_daily = aligned_strategy_returns - aligned_benchmark_returns
            tracking_error = np.std(excess_returns_daily) * np.sqrt(annual_trading_days)

            # 信息比率（年化超额收益 / 跟踪误差）
            # 跟踪误差小到只剩浮点残差（策略与基准同涨同跌，比如指数复制策略）时按 0 处理——
            # 否则「超额 / 1e-15」会算出十几位数的「信息比率」
            information_ratio = excess_return / tracking_error if tracking_error > 1e-12 else 0

            # 更新绩效指标
            self.context['performance']['benchmark'] = {
                'total_return': float(benchmark_total_return),
                'annual_return': float(benchmark_annual_return),
                'volatility': float(benchmark_volatility),
            }

            self.context['performance']['indicators'].update({
                'excess_return': float(excess_return),
                'tracking_error': float(tracking_error),
                'information_ratio': float(information_ratio),
            })

            # 持久化基准日收益序列（供 dashboard 画基准/超额净值曲线；此前算了即弃）
            # 口径：bench_returns[i] 是基准在「回测第 i+2 个交易日」的收益（首日不参与）——
            # 与 performance['returns'][1:] 逐位对应；bench_dates 记下每个收益落在哪一天。
            try:
                self.context['performance']['bench_returns'] = [float(x) for x in aligned_benchmark_returns]
                if aligned_dates is not None:
                    self.context['performance']['bench_dates'] = list(aligned_dates)
            except Exception:
                pass

            print(f"基准收益率 - 总收益: {benchmark_total_return:.2%}, 年化收益: {benchmark_annual_return:.2%}")
            print(f"超额收益 - 超额收益: {excess_return:.2%}, 跟踪误差: {tracking_error:.2%}, 信息比率: {information_ratio:.2f}")

        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.error(f"计算基准收益率失败: {e}")

    def _infer_benchmark_market(self, benchmark: str) -> str:
        """根据策略市场和基准代码推断市场类型

        Args:
            benchmark: 基准代码，如 000001.SH, 000300.SZ, HSI.HK

        Returns:
            str: 市场类型 (cn_index, cn_fund, hk_index, global_index等)
        """
        strategy_market = self.context.get('settings', {}).get('market')

        # 1. 如果策略市场是cn_fund，基准也应该优先在cn_fund查找
        #    ETF代码如510300.SH在cn_index中不存在，需要从cn_fund查找
        if strategy_market == 'cn_fund':
            Log.logger.debug(f"基准 {benchmark} ETF市场，使用策略市场: cn_fund")
            return 'cn_fund'

        # 2. 根据基准代码后缀推断市场
        suffix_to_market = {
            '.SH': 'cn_index',   # 上证
            '.SZ': 'cn_index',   # 深证
            '.HK': 'hk_index',   # 香港
            '.US': 'us_index',   # 美国
            '.UK': 'global_index',
            '.JP': 'global_index',
        }

        for suffix, market in suffix_to_market.items():
            if benchmark.endswith(suffix):
                Log.logger.debug(f"基准 {benchmark} 后缀 {suffix} 推断为市场: {market}")
                return market

        # BUG 6 fix: 2.5 检测加密货币交易对（如BTCUSDT, ETHUSDT）
        # 加密货币基准的K线数据在 global_cryptospot 中
        crypto_suffixes = ('USDT', 'BUSD', 'BTC', 'ETH', 'BNB')
        if any(benchmark.endswith(s) for s in crypto_suffixes):
            Log.logger.debug(f"基准 {benchmark} 识别为加密货币交易对，使用市场: global_cryptospot")
            return 'global_cryptospot'

        # 3. 回退到策略所在市场
        if strategy_market:
            Log.logger.debug(f"基准 {benchmark} 使用策略市场: {strategy_market}")
            return strategy_market

        # 4. 默认返回 cn_index
        Log.logger.debug(f"基准 {benchmark} 无法推断市场，使用默认: cn_index")
        return 'cn_index'