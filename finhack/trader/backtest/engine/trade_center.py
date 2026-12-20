"""
交易中心 TradeCenter —— 模拟交易所撮合核心

职责：下单验证（validate_order_sync）、统一下单入口（place_order_sync）、
撮合（try_match_orders_sync）、成交执行与账务（_execute_trade_sync）、费用
（佣金/印花税/滑点）、持仓与保证金管理、公司行为处理。
由 BacktestEngine 装配并注入 event_center/data_center/market_adapter。

历史注记：本类自 backtest_engine.py 拆出（纯移动，无行为变化）；更早的
core/trade_center.py 是已废弃的并行实现（3408 行死代码，早已删除）。
"""

from datetime import datetime
from typing import Dict, List, Optional, Any
import pandas as pd

import finhack.library.log as Log

from ..constants import (
    DEFAULT_INITIAL_CASH,
    MIN_ORDER_QUANTITY,
    POSITION_DUST_THRESHOLD,
    SHORT_POSITION_SUFFIX,
    ZOMBIE_ORDER_THRESHOLD,
)
from ..models.enums import *
from ..models.account import Account
from ..models.position import Position
from ..models.order import Order
from ..models.trade import Trade
from finhack.library.user_error import UserFacingError


def _match_quote_symbols(quote_df: pd.DataFrame, symbols_list: List[str]) -> Dict[str, Dict]:
    """从quote_df中提取市场数据，支持期货多后缀匹配

    Args:
        quote_df: get_quotes返回的DataFrame，index为code
        symbols_list: 需要查找的代码列表

    Returns:
        Dict[symbol, {field: value}]
    """
    market_data = {}
    # 构建base code映射
    index_base_map = {}
    for idx in quote_df.index:
        base = idx.split('.')[0] if '.' in str(idx) else str(idx)
        index_base_map[base] = idx
    for symbol in symbols_list:
        row = None
        if symbol in quote_df.index:
            row = quote_df.loc[symbol]
        else:
            base = symbol.split('.')[0] if '.' in symbol else symbol
            if base in index_base_map:
                row = quote_df.loc[index_base_map[base]]
        if row is not None:
            # 处理MultiIndex情况：loc可能返回DataFrame
            if isinstance(row, pd.DataFrame):
                row = row.iloc[-1]
            result = row.to_dict()
            # 确保所有值都是标量，而非Series
            market_data[symbol] = {
                k: float(v.iloc[-1]) if isinstance(v, pd.Series) else v
                for k, v in result.items()
            }
    return market_data


def _consume_lots_fifo(buy_dates, volume):
    """按成交量先进先出消费买入批次台账。

    平今/平昨拆分计费（F9，_close_today_volume）与卖出消费（_update_position_sync）
    共用同一套顺序：旧批次先平。卖出量超过台账总量时台账清空（超出部分视为台账外
    的存量，如送股/拆股等未入账份额）。

    Args:
        buy_dates: [(buy_time, buy_volume), ...]，按买入时间先后排列
        volume: 本次卖出量

    Returns:
        tuple: (remaining_lots, closed_lots) —— 剩余批次 / 各批被平掉的量
            [(buy_time, closed_volume), ...]
    """
    remaining, closed = [], []
    sell_remaining = float(volume)
    for buy_time, buy_volume in buy_dates:
        if sell_remaining <= 0:
            remaining.append((buy_time, buy_volume))
        elif sell_remaining >= buy_volume:
            sell_remaining -= buy_volume
            closed.append((buy_time, buy_volume))
        else:
            closed.append((buy_time, sell_remaining))
            remaining.append((buy_time, buy_volume - sell_remaining))
            sell_remaining = 0
    return remaining, closed


def _is_positive_finite_number(val) -> bool:
    """有限正数（排除 bool / 字符串 / NaN / inf）——订单数量与委托价的有效性判据"""
    import math
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return False
    return math.isfinite(val) and val > 0


def _safe_quote_number(val) -> float:
    """撮合行情数值归一：None / 字符串 / pd.NA / NaN / inf 一律回 0（= 价格无效或无成交量 → 跳过撮合）"""
    import math
    try:
        f = float(val)
    except (TypeError, ValueError):
        return 0.0
    return f if math.isfinite(f) else 0.0


def _is_finite_number(val) -> bool:
    """有限数值（排除 bool / 字符串 / NaN / inf）——公司行为事件比例与金额的有效性判据"""
    import math
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return False
    return math.isfinite(val)


class TradeCenter:
    """交易中心 - 模拟交易所功能"""

    def __init__(self, context: Dict, market_adapter=None, data_center=None):
        self.context = context
        self.market_adapter = market_adapter
        self.data_center = data_center  # 数据中心引用

        # 事件中心（由BacktestEngine注入）
        self.event_center = None

        # 初始化账户
        self.account = Account.from_dict(context['account'])
        self.positions = {}  # symbol -> Position
        self.orders = {}     # order_id -> Order (所有订单历史)
        self.active_orders = {}  # order_id -> Order (仅活跃订单，用于撮合)
        self.trades = []     # List[Trade]

        # 订单ID计数器
        self.order_id_counter = 1
        self.trade_id_counter = 1

        # ========== 部分成交比例配置 ==========
        # 从配置文件获取，如果没有则使用默认值
        settings = context.get('settings', {})
        partial_fill_config = settings.get('partial_fill_ratio', {
            'large_order_threshold': 10000,    # 大订单阈值（股）
            'large_order_min': 0.3,             # 大订单最小成交比例
            'large_order_max': 0.5,             # 大订单最大成交比例
            'medium_order_threshold': 5000,    # 中订单阈值（股）
            'medium_order_min': 0.5,            # 中订单最小成交比例
            'medium_order_max': 0.7,            # 中订单最大成交比例
            'small_order_min': 0.7,             # 小订单最小成交比例
            'small_order_max': 1.0,             # 小订单最大成交比例
        })
        # 兼容旧格式：如果配置是单个数字，则作为统一比例
        if isinstance(partial_fill_config, (int, float)):
            ratio = partial_fill_config
            partial_fill_config = {
                'large_order_threshold': 10000,
                'large_order_min': ratio,
                'large_order_max': ratio,
                'medium_order_threshold': 5000,
                'medium_order_min': ratio,
                'medium_order_max': ratio,
                'small_order_min': ratio,
                'small_order_max': ratio,
            }
        self.partial_fill_config = partial_fill_config

        # 防重复处理：已处理的公司行为记录
        # 格式: {(symbol, ex_date, action_type): True}
        self._processed_corporate_actions: set = set()

        # 撮合行情获取的连续失败计数（F2 2026-12-12）：>=3 次升 ERROR
        self._match_data_fail_streak = 0

    # ========== 市场规则委托方法 ==========

    def _get_lot_size(self, symbol: str) -> float:
        """获取最小交易单位（委托给market_adapter）"""
        if self.market_adapter and hasattr(self.market_adapter, 'get_lot_size'):
            try:
                return float(self.market_adapter.get_lot_size(symbol))
            except Exception:
                pass
        # 默认值：根据市场类型返回
        market = self.context.get('settings', {}).get('market', 'cn_stock')
        return MIN_ORDER_QUANTITY.get(market, 100.0)

    def _get_min_fill_volume(self, symbol: str) -> float:
        """获取最小成交量"""
        return self._get_lot_size(symbol)

    def _normalize_volume(self, volume: float, symbol: str) -> float:
        """标准化交易数量（按市场规则取整到最小交易单位的整数倍，浮点安全）"""
        lot_size = self._get_lot_size(symbol)
        if lot_size <= 0:
            return volume  # 支持小数（如加密货币）
        # 【B03 修复】原 (volume // lot_size) * lot_size 有浮点噪声：
        # 100 // 1e-8 = 9999999999 → 成交 99.99999999（每笔留一粒灰尘）；
        # lot=100 时 299.99999999999994 // 100 = 2 → 被截成 200。
        from ..utils.float_validation import round_volume_to_lot
        return round_volume_to_lot(volume, lot_size)

    def _is_t_plus_one(self, symbol: str = None) -> bool:
        """判断当前市场是否T+1

        Args:
            symbol: 证券代码（可选），传入时按具体产品类型判断T+0/T+1
        """
        if self.market_adapter:
            # 优先使用按代码动态判断的方法
            if symbol and hasattr(self.market_adapter, 'is_t_plus_one'):
                return self.market_adapter.is_t_plus_one(symbol)
            if hasattr(self.market_adapter, 't_plus_one'):
                return self.market_adapter.t_plus_one
            if hasattr(self.market_adapter, 'is_t_plus_zero_allowed'):
                return not self.market_adapter.is_t_plus_zero_allowed('')
        market = self.context.get('settings', {}).get('market', 'cn_stock')
        return market == 'cn_stock'

    def _is_cn_future(self):
        """检查当前市场是否为期货（有交割）。优先问 adapter。"""
        if self.market_adapter:
            try:
                return self.market_adapter.has_delivery()
            except Exception:
                pass
        market = self.context.get('settings', {}).get('market', '')
        return market == 'cn_future'

    def _is_crypto_swap(self):
        """检查当前市场是否为加密永续（有资金费率）。优先问 adapter。"""
        if self.market_adapter:
            try:
                return self.market_adapter.has_funding_rate()
            except Exception:
                pass
        market = self.context.get('settings', {}).get('market', '')
        return market == 'global_cryptoswap'

    def _uses_margin(self):
        """检查当前市场是否使用保证金模式（衍生品）。优先问 adapter。"""
        if self.market_adapter:
            try:
                return self.market_adapter.is_derivatives()
            except Exception:
                pass
        return self._is_cn_future() or self._is_crypto_swap()

    def _get_contract_size(self, symbol):
        """获取合约乘数（统一走 adapter；非衍生品 adapter 返回 1.0）。"""
        if self.market_adapter:
            try:
                return self.market_adapter.get_contract_size(symbol)
            except Exception as e:
                Log.logger.warning(f"[乘数] {symbol} 获取合约乘数失败: {e}")
        return 1

    def _get_margin_ratio(self, symbol):
        """获取保证金比例（统一走 adapter；非衍生品 adapter 返回 1.0）。"""
        if self.market_adapter:
            try:
                return self.market_adapter.get_margin_ratio(symbol)
            except Exception:
                pass
        return 1.0

    def _get_futures_contract_value(self, symbol, volume, price):
        """计算合约价值（含乘数）"""
        contract_size = self._get_contract_size(symbol)
        return volume * price * contract_size

    def _get_futures_margin(self, symbol, volume, price):
        """计算保证金"""
        contract_value = self._get_futures_contract_value(symbol, volume, price)
        margin_ratio = self._get_margin_ratio(symbol)
        return contract_value * margin_ratio

    def set_event_center(self, event_center):
        """设置事件中心

        Args:
            event_center: 事件中心实例
        """
        self.event_center = event_center

    def _reject_order_and_release(self, order: Order, reason: str) -> None:
        """撮合环节拒单的统一出口：解冻下单时冻结的资金 → 置 REJECTED → 移出活跃订单。

        【M7-01 全面测试 2026-12-20】此前各拒单分支只改状态并移出 active_orders，
        order._frozen_amount（限价买单 / 保证金开仓单在下单校验时冻结）无人解冻；
        收盘 / 日终的解冻只遍历 active_orders，被移出的拒单漏掉 → cash_available
        永久少一块（复现：冻结 1001.10，拒单后 cash_frozen 仍 1001.10）。
        """
        frozen = getattr(order, '_frozen_amount', 0)
        if frozen > 0:
            self.account.unfreeze_cash(frozen)
            order._frozen_amount = 0
        order.status = OrderStatus.REJECTED
        order.rejected_reason = reason
        self.active_orders.pop(order.order_id, None)

    def validate_order_sync(self, order: Order) -> bool:
        """同步版本的订单验证（供place_order_sync调用）

        包含：资金充足性、交割月检查、持仓充足性、手数/市场规则验证
        """
        # 【M7-05 全面测试 2026-12-20】数量 / 委托价必须是有限正数：NaN 的 `<= 0` 恒假，
        # 曾让 NaN 数量的卖单、NaN 限价的买单被受理为永不成交流单（僵尸清理阈值也命中不了）。
        if not _is_positive_finite_number(order.volume):
            order.rejected_reason = f"订单数量无效({order.volume})"
            return False

        if order.order_type == OrderType.LIMIT and not _is_positive_finite_number(order.price):
            order.rejected_reason = f"委托价无效({order.price})"
            return False

        # 标的合法性：完全无行情数据的标的（代码打错/未上市，如 999999.SZ）
        # 曾被受理后在撮合层「不在市场数据中」静默消亡——策略拿到 order_id
        # 却永无成交/拒单结果（v11b 探针实锤）。下单层直接拒并给理由。
        # 豁免：已有持仓的标的（清仓单不应因数据缺失被拦）；
        #       无 data_center 的场景（单测 fixture/降级模式）不校验。
        if order.symbol not in self.positions and getattr(self, 'data_center', None):
            last_px = self._get_last_price(order.symbol)
            if not last_px or last_px <= 0:
                Log.logger.warning(
                    f"订单被拒绝: {order.symbol} 无行情数据（代码不存在或未上市）")
                order.rejected_reason = "标的无行情数据"
                return False

        # 做空准入：非衍生品市场（现货股票/ETF等）不允许开空/平空。
        # 此前该约束靠"Side 枚举被折叠成 SELL + T+1 拦截"两个 bug 相互抵消意外达成，
        # 属于巧合而非设计；显式拒绝避免折叠修复后做空落入错误的账务分支。
        if order.side in (Side.SHORT_OPEN, Side.SHORT_CLOSE) and not self._uses_margin():
            Log.logger.warning(
                f"订单被拒绝: {order.symbol} {order.side.value} —— 当前市场为非衍生品市场，不支持做空"
            )
            order.rejected_reason = "非衍生品市场不支持做空"
            return False

        # 退市/停牌状态检查
        if hasattr(self, 'data_center') and self.data_center:
            if hasattr(self.data_center, 'is_tradable') and not self.data_center.is_tradable(order.symbol):
                status_info = self.data_center.get_trading_status(order.symbol) if hasattr(self.data_center, 'get_trading_status') else {}
                Log.logger.warning(
                    f"订单被拒绝: {order.symbol} 不可交易, 状态: {status_info.get('status', 'unknown')}, "
                    f"原因: {status_info.get('reason', 'unknown')}"
                )
                return False

        # 期货合约到期检查：拒绝交割月合约的新订单
        if self._is_cn_future() and self.market_adapter and hasattr(self.market_adapter, 'get_delivery_info'):
            try:
                delivery_info = self.market_adapter.get_delivery_info(order.symbol)
                natural_person_ban = delivery_info.get('natural_person_ban', {})
                if natural_person_ban.get('is_banned', False):
                    reason = natural_person_ban.get('reason', '合约已到期')
                    Log.logger.warning(f"订单被拒绝: {order.symbol} {reason}")
                    return False
            except Exception:
                pass

        # 手数验证（仅整数手数的市场，如股票/期货）
        lot_size = self._get_lot_size(order.symbol)
        if lot_size >= 1 and order.side in (Side.BUY, Side.SHORT_OPEN):
            from ..utils.float_validation import is_valid_volume
            if not is_valid_volume(order.volume, lot_size):
                Log.logger.warning(f"订单数量必须是{lot_size}的整数倍: {order.volume}")
                return False

        # 市场规则验证（限价单用委托价, 市价单用最新价, 都做价格规则校验: tick/涨跌停/价格笼子）
        if self.market_adapter and hasattr(self.market_adapter, 'validate_order'):
            try:
                if order.order_type == OrderType.LIMIT and order.price:
                    validation_price = order.price
                else:
                    # 市价单: 用最新价做规则校验(原实现传-1并被validation_price>0跳过, 导致市价单绕过所有价格规则)
                    validation_price = self._get_last_price(order.symbol)
                is_valid, msg = self.market_adapter.validate_order(
                    order.symbol, order.volume,
                    validation_price, order.side.value
                )
                if not is_valid and validation_price > 0:
                    Log.logger.warning(f"市场规则验证失败: {msg}")
                    return False
            except UserFacingError:
                raise   # 【v20 B174】行情文件读不出来：不能再往下算
            except Exception:
                pass

        # 期货/永续合约买入/开空仓：检查保证金充足性并冻结资金
        if self._uses_margin() and order.side in (Side.BUY, Side.SHORT_OPEN):
            if order.order_type == OrderType.LIMIT and order.price:
                estimated_price = order.price
            else:
                estimated_price = self._get_last_price(order.symbol)
                if estimated_price <= 0:
                    return True

            estimated_amount = order.volume * estimated_price
            contract_value = self._get_futures_contract_value(order.symbol, order.volume, estimated_price)
            estimated_commission = self._calculate_commission(contract_value, order.side)
            estimated_tax = self._calculate_tax(estimated_amount, order.side)
            margin = self._get_futures_margin(order.symbol, order.volume, estimated_price)
            total_required = margin + estimated_commission + estimated_tax

            if not self.account.freeze_cash(total_required):
                action = "开空仓" if order.side == Side.SHORT_OPEN else ""
                Log.logger.warning(
                    f"资金不足，{action}订单被拒绝: {order.symbol} {order.side} {order.volume} "
                    f"需要{total_required:.2f}元，可用{self.account.cash_available:.2f}元"
                )
                return False
            order._frozen_amount = total_required

        # 非保证金市场（A股/基金等）：限价买单冻结资金
        # 防止挂多个限价单导致资金超额占用
        elif not self._uses_margin() and order.side == Side.BUY and order.order_type == OrderType.LIMIT:
            estimated_price = order.price if order.price else self._get_last_price(order.symbol)
            if estimated_price and estimated_price > 0:
                estimated_amount = order.volume * estimated_price
                estimated_commission = self._calculate_commission(estimated_amount, order.side, order.symbol)
                estimated_tax = self._calculate_tax(estimated_amount, order.side)
                total_required = estimated_amount + estimated_commission + estimated_tax

                if not self.account.freeze_cash(total_required):
                    Log.logger.warning(
                        f"资金不足，限价买单被拒绝: {order.symbol} BUY {order.volume} "
                        f"需要{total_required:.2f}元，可用{self.account.cash_available:.2f}元"
                    )
                    return False
                order._frozen_amount = total_required

        # 卖出：持仓充足性由place_order_sync中的T+1检查处理，此处不再重复验证
        # 但期货市场无多头持仓时，SELL会转为SHORT_OPEN，需要冻结保证金
        elif order.side == Side.SELL and self._uses_margin():
            position = self.positions.get(order.symbol)
            available_volume = position.available_volume if position else 0
            if available_volume < order.volume:
                # 可能转为开空仓，需要冻结保证金
                if order.order_type == OrderType.LIMIT and order.price:
                    estimated_price = order.price
                else:
                    estimated_price = self._get_last_price(order.symbol)
                    if estimated_price <= 0:
                        return True
                contract_value = self._get_futures_contract_value(order.symbol, order.volume, estimated_price)
                estimated_commission = self._calculate_commission(contract_value, Side.SHORT_OPEN)
                estimated_tax = self._calculate_tax(order.volume * estimated_price, Side.SHORT_OPEN)
                margin = self._get_futures_margin(order.symbol, order.volume, estimated_price)
                total_required = margin + estimated_commission + estimated_tax
                if not self.account.freeze_cash(total_required):
                    Log.logger.warning(
                        f"资金不足，卖出转开空仓订单被拒绝: {order.symbol} SELL {order.volume} "
                        f"需要保证金{total_required:.2f}元，可用{self.account.cash_available:.2f}元"
                    )
                    return False
                order._frozen_amount = total_required

        # 平空仓：检查空头持仓
        elif order.side == Side.SHORT_CLOSE:
            short_key = f"{order.symbol}{SHORT_POSITION_SUFFIX}"
            position = self.positions.get(short_key)
            available_volume = position.available_volume if position else 0
            if available_volume < order.volume:
                Log.logger.warning(
                    f"空头持仓不足，平空订单被拒绝: {order.symbol} 需要{order.volume}，可用{available_volume}"
                )
                return False

        return True

    def handle_order_submission(self, event):
        """处理订单提交事件 - 空操作（订单已在place_order_sync中直接处理）"""
        pass

    def handle_order_cancellation(self, event):
        """处理订单撤销事件 - 空操作（订单已在cancel_order_sync中直接处理）"""
        pass

    def get_account(self) -> Account:
        """获取账户信息"""
        return self.account

    async def get_positions(self, adapter_id: str, symbol: Optional[str] = None, refresh: bool = False) -> List[Position]:
        """获取持仓信息"""
        if symbol:
            return [self.positions[symbol]] if symbol in self.positions else []
        return list(self.positions.values())

    def get_all_positions(self) -> Dict[str, Position]:
        """获取所有持仓 - 同步版本

        Returns:
            Dict[str, Position]: 持仓字典 {symbol: Position}
        """
        return self.positions
        
    async def get_orders(self, adapter_id: str, symbol: Optional[str] = None, 
                        status: Optional[OrderStatus] = None, **kwargs) -> List[Order]:
        """获取订单信息"""
        orders = list(self.orders.values())
        
        if symbol:
            orders = [o for o in orders if o.symbol == symbol]
        if status:
            orders = [o for o in orders if o.status == status]
            
        return orders
        
    async def get_trades(self, adapter_id: str, symbol: Optional[str] = None, **kwargs) -> List[Trade]:
        """获取成交信息"""
        trades = self.trades.copy()
        
        if symbol:
            trades = [t for t in trades if t.symbol == symbol]
            
        return trades
        
    def place_order_sync(self, symbol: str, side, order_type, volume, price=None, **kwargs) -> Optional[str]:
        """同步下单核心：参数归一化 → T+1 检查 → 构造订单(市价固定价) → validate_order_sync → 入列。

        所有策略下单路径（order_buy/sell/short/close_short 与 order_value/order_volume）
        统一经由本方法，保证验证链唯一（做空准入/退市停牌/交割月/涨跌停/资金冻结
        全在 validate_order_sync 生效）。历史上的 async 双轨（place_order/_validate_order，
        验证较弱）已删除，勿再引入并行下单入口。
        """
        try:
            # 字符串到枚举的转换
            # 注意：Side 是 str 子类枚举，isinstance(side, str) 对枚举成员也为 True，
            # 必须排除枚举，否则 SHORT_OPEN/SHORT_CLOSE 会被折叠成 SELL
            # （实测后果：期货平空单被转成 SELL 再触发"无多头转开空"，平空变加空）
            if isinstance(side, str) and not isinstance(side, Side):
                side = Side.BUY if side.upper() == 'BUY' else Side.SELL
            if isinstance(order_type, str):
                if order_type.upper() == 'MARKET':
                    order_type = OrderType.MARKET
                elif order_type.upper() == 'LIMIT':
                    order_type = OrderType.LIMIT
                else:
                    order_type = OrderType.LIMIT  # 默认为限价单

            # 标的合法性（M7-05b）：空串 / 空白 / 非字符串直接拒，不生成永不成交的僵尸单
            if not isinstance(symbol, str) or not symbol.strip():
                bt_time = self.context.get('current_dt')
                time_str = bt_time.strftime('%Y-%m-%d %H:%M:%S') if bt_time else '--'
                Log.logger.warning(f"[{time_str}] 标的不合法({symbol!r})，已拒绝下单")
                return None

            # 订单数量校验（M7-05：类型错误 / NaN / inf 与非正数一样按无效数量拒绝，不走异常分支）
            if not _is_positive_finite_number(volume):
                bt_time = self.context.get('current_dt')
                time_str = bt_time.strftime('%Y-%m-%d %H:%M:%S') if bt_time else '--'
                Log.logger.warning(f"[{time_str}] 订单数量无效({volume})，已拒绝: {symbol}")
                return None

            # 科创板 200 股起买（comprehensive 语义定案 2026-11-01 实现）：
            # 688 开头买入不足 200 股拒单（真实规则：200 股起买、以 1 股为单位
            # 递增——故 get_lot_size 对 688 返回 1 而非 200，250 股合法勿截整；
            # 卖出不受起买量约束）。
            if side == Side.BUY and str(symbol).startswith('688') and volume < 200:
                bt_time = self.context.get('current_dt')
                time_str = bt_time.strftime('%Y-%m-%d %H:%M:%S') if bt_time else '--'
                Log.logger.warning(
                    f"[{time_str}] 科创板 200 股起买: {symbol} 买入{volume}股被拒绝")
                return None

            # T+1检查：仅在T+1市场中，卖出时验证可用持仓是否充足
            if side == Side.SELL and self._is_t_plus_one():
                position = self.positions.get(symbol)
                available_volume = position.available_volume if position else 0
                if available_volume < volume:
                    bt_time = self.context.get('current_dt')
                    time_str = bt_time.strftime('%Y-%m-%d %H:%M:%S') if bt_time else '--'
                    Log.logger.warning(
                        f"[{time_str}] T+1规则拦截: {symbol} 卖出{volume}股被拒绝，"
                        f"可用{available_volume}股(含T+1冻结)"
                    )
                    return None

            # 确定性 order_id：自增计数器（同输入两次回测逐字可复现）。
            # 历史教训：曾用 uuid4 导致同策略两次运行漂移 ±8pp——部分成交随机
            # 比例以 crc32(order_id|bar_time) 为种子，uuid4 使种子每次不同。
            order_id = f"order_{symbol}_{self.order_id_counter:06d}"
            self.order_id_counter += 1

            # 对于市价单，获取并固定当前价格
            market_price = None
            if order_type == OrderType.MARKET:
                current_price = self._get_price_from_datacenter(symbol)
                if current_price and current_price > 0:
                    market_price = current_price
                    Log.logger.debug(f"市价单固定价格: {symbol} = {market_price:.2f}")

            # 创建订单
            order = Order(
                account_id=self.account.account_id,
                symbol=symbol,
                side=side,
                order_type=order_type,
                volume=volume,
                order_id=order_id,
                price=price,
                status=OrderStatus.PENDING_NEW,
                created_time=self.context.get('current_dt', datetime.now()),
                market_price=market_price  # 市价单的固定成交价
            )

            # 订单验证（资金充足性、交割月、持仓充足性等）
            if not self.validate_order_sync(order):
                bt_time = self.context.get('current_dt')
                time_str = bt_time.strftime('%Y-%m-%d %H:%M:%S') if bt_time else '--'
                Log.logger.warning(f"[{time_str}] 订单验证未通过，已拒绝: {symbol} {side.value} {volume}")
                return None

            # 添加到订单列表
            self.orders[order_id] = order
            self.active_orders[order_id] = order  # 同时添加到活跃订单
            order.status = OrderStatus.NEW

            # 格式化价格显示
            price_str = "市价" if price is None else f"{price:.2f}"
            bt_time = self.context.get('current_dt')
            time_str = bt_time.strftime('%Y-%m-%d %H:%M:%S') if bt_time else '--'
            Log.logger.info(f"[{time_str}] 下单成功: {symbol} {side.value} {order_type.value} 数量:{volume} 价格:{price_str} | 活跃订单数: {len(self.active_orders)}")
            return order_id
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            bt_time = self.context.get('current_dt')
            time_str = bt_time.strftime('%Y-%m-%d %H:%M:%S') if bt_time else '--'
            Log.logger.error(f"[{time_str}] 下单失败: {e}")
            return None

    def try_match_orders(self, event):
        """尝试撮合订单（事件驱动接口）

        Args:
            event: TRY_MATCH 事件
        """
        # 如果事件包含 market_data，直接使用
        if hasattr(event, 'market_data') and event.market_data:
            self.try_match_orders_sync(event.market_data)
            return

        # 否则从 DataCenter 动态获取市场数据
        current_time = self.context.get('current_dt', datetime.now())
        freq = self.context.get('settings', {}).get('freq', '1d')

        # 获取所有需要行情的标的
        symbols = set(order.symbol for order in self.active_orders.values()
                     if order.status in [OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED])

        if not symbols:
            return

        # 获取市场数据
        market_data = {}
        # 优先使用 self.data_center，如果没有则尝试使用 event_center.data_center
        data_center = getattr(self, 'data_center', None) or (self.event_center.data_center if self.event_center and hasattr(self.event_center, 'data_center') else None)
        if freq == '1m' and data_center:
            from datetime import timedelta
            start_time = current_time - timedelta(minutes=5)
            end_time = current_time + timedelta(minutes=1)

            try:
                klines_df = data_center.get_klines(
                    codes=list(symbols),
                    freq=freq,
                    start_time=start_time.strftime('%Y-%m-%d %H:%M:%S'),
                    end_time=end_time.strftime('%Y-%m-%d %H:%M:%S'),
                    fields=['close', 'volume']  # 【修复】获取成交量数据
                )
            except UserFacingError:
                raise   # 【v20 B174】行情文件读不出来：不能再往下算
            except Exception as e:
                # 【F2 修复 2026-12-12】撮合行情获取失败不再静默：原裸 `except: pass` →
                # market_data 为空 → 本时点全部活跃订单不撮合且无任何日志（数据层任何
                # 异常——缓存键错/列缺失/路径坏——都表现为「策略零成交且无日志可查」，
                # 与已修的 us 黑洞 #2 同族）。WARNING 含标的/频率/时间窗/异常摘要；
                # 连续 >=3 次升 ERROR（持续异常而非偶发），成功后计数归零。
                self._match_data_fail_streak = getattr(self, '_match_data_fail_streak', 0) + 1
                streak = self._match_data_fail_streak
                msg = (f"[{current_time}] 撮合行情获取失败（连续第 {streak} 次；本时点 "
                       f"{len(self.active_orders)} 笔活跃订单不撮合）: "
                       f"codes={sorted(symbols)[:5]} freq={freq} "
                       f"窗口={start_time.strftime('%Y-%m-%d %H:%M:%S')}~"
                       f"{end_time.strftime('%Y-%m-%d %H:%M:%S')} "
                       f"异常={type(e).__name__}: {e}")
                if streak >= 3:
                    Log.logger.error(msg)
                else:
                    Log.logger.warning(msg)
            else:
                self._match_data_fail_streak = 0
                if getattr(klines_df, 'empty', True):
                    # 无异常但窗口内无行情（非失败）：debug 留痕即可（crypto 无数据时段正常）
                    Log.logger.debug(f"[{current_time}] 撮合行情为空（窗口内无 bar）: "
                                     f"codes={sorted(symbols)[:5]} freq={freq}")
                else:
                    for symbol in symbols:
                        try:
                            symbol_klines = klines_df[klines_df.index.get_level_values('code') == symbol]
                            if not symbol_klines.empty:
                                market_data[symbol] = {
                                    'close': symbol_klines['close'].iloc[-1],
                                    'volume': symbol_klines['volume'].iloc[-1] if 'volume' in symbol_klines.columns else 0
                                }
                        except Exception as _se:
                            # 单标的提取失败不吞掉：其余标的照常撮合，失败标的留 debug 痕迹
                            Log.logger.debug(f"[{current_time}] 撮合行情提取失败 {symbol}: "
                                             f"{type(_se).__name__}: {_se}")

        # 调用同步撮合逻辑
        if market_data:
            self.try_match_orders_sync(market_data)
            
    def _update_account_value(self):
        """更新账户总资产"""
        # 记录更新前的总资产（用于异常检测）
        prev_total_assets = getattr(self.account, 'total_assets', 0)

        # 保证金市场：基于当前持仓重算保证金占用
        # 【A1 盯市修复 2026-10-29】保证金占用按**开仓价（cost_price）定格**，
        # 不随市价重算。原实现用 last_price 重算 margin_used，而现金侧在开仓
        # 时已按开仓价冻结保证金 → 权益 = cash(-open_margin) + margin_used(px)
        # + pnl，浮盈被 (1+margin_ratio) 倍重复计入（v7 探针实锤：差额恒等于
        # margin_ratio×浮盈 - fees，6% 保证金率下逐日精确吻合）。定格后权益
        # 收敛为 C0 - fees + pnl（正确盯市语义）；现实中保证金随结算价调整
        # 是占用口径变化、不改变权益，引擎无该划转机制故以定格自洽。
        if self._uses_margin():
            total_margin = 0.0
            for pos in self.positions.values():
                if pos.volume > 0:
                    price = pos.cost_price if pos.cost_price > 0 else pos.last_price
                    if price > 0:
                        margin_ratio = self._get_margin_ratio(pos.symbol)
                        contract_size = getattr(pos, 'contract_multiplier', 1)
                        total_margin += pos.volume * price * contract_size * margin_ratio
            self.account.margin_used = total_margin

        # 计算持仓市值（区分市场和方向）
        positions_value = 0.0
        if self._uses_margin():
            # 期货/永续合约：所有持仓只计入浮动盈亏
            # 原因：开仓时只扣保证金，未扣全额合约价值
            # 总资产 = 可用现金 + 冻结资金 + 保证金 + 浮动盈亏
            for pos in self.positions.values():
                positions_value += pos.unrealized_pnl
            total_assets = (self.account.cash_available
                            + self.account.cash_frozen
                            + self.account.margin_used
                            + positions_value)
        else:
            # 非期货：多头计入市值（现金已扣全额），空头计入浮动盈亏
            for pos in self.positions.values():
                if hasattr(pos, 'position_side') and pos.position_side == PositionSide.SHORT:
                    positions_value += pos.unrealized_pnl
                else:
                    positions_value += pos.market_value
            total_assets = self.account.cash_available + self.account.cash_frozen + positions_value

        # 打印持仓市值
        Log.logger.debug(f"持仓市值计算: {positions_value:.2f}")

        # 总资产为负数：穿仓场景下合法，保留真实负值
        initial_capital = self.context.get('settings', {}).get('initial_capital', DEFAULT_INITIAL_CASH)
        if total_assets < 0:
            Log.logger.warning(f"总资产为负数({total_assets:.2f})，穿仓亏损"
                             f"现金={self.account.cash_available:.2f}, "
                             f"冻结={self.account.cash_frozen:.2f}, "
                             f"保证金={getattr(self.account, 'margin_used', 0):.2f}, "
                             f"持仓盈亏={positions_value:.2f}")
        elif total_assets < initial_capital * 0.01:  # 小于初始资金的1%
            Log.logger.warning(f"总资产异常低({total_assets:.2f})，请检查！")

        # 异常变化检测：单日总资产变化超过30%时输出详细告警
        if prev_total_assets > 0:
            daily_change_ratio = (total_assets - prev_total_assets) / prev_total_assets
            if abs(daily_change_ratio) > 0.3:
                Log.logger.warning(
                    f"[异常波动] 总资产单日变化 {daily_change_ratio:.2%} "
                    f"({prev_total_assets:.2f} → {total_assets:.2f})，"
                    f"现金={self.account.cash_available:.2f}, "
                    f"冻结={self.account.cash_frozen:.2f}, "
                    f"持仓市值={positions_value:.2f}"
                )
                # 打印每只持仓的详细信息以便排查
                for pos_key, pos in self.positions.items():
                    Log.logger.warning(
                        f"  持仓 {pos_key}: volume={pos.volume}, "
                        f"cost_price={pos.cost_price:.4f}, "
                        f"last_price={getattr(pos, 'last_price', 'N/A')}, "
                        f"market_value={pos.market_value:.2f}"
                    )

        # 更新账户
        self.account.market_value = positions_value
        self.account.total_assets = total_assets
        self.account.timestamp_updated = self.context.get('current_dt', datetime.now())

        # 计算未实现盈亏
        self.account.pnl_unrealized = sum(pos.unrealized_pnl for pos in self.positions.values())

        # 打印更新后的账户信息
        Log.logger.debug(f"账户更新: 总资产={self.account.total_assets:.2f}, 持仓市值={self.account.market_value:.2f}")
        
    def _apply_slippage(self, price: float, side: Side, symbol: str = None) -> float:
        """应用滑点，并对期货价格做tick_size取整"""
        import math as _math
        slip_type = self.context['settings'].get('slip_type', 'pricerelated')
        slip_value = self.context['settings'].get('slip_value', 0.001)

        if slip_type == 'pricerelated':
            if side in (Side.BUY, Side.SHORT_CLOSE):  # 买入和平空仓价格偏高
                result = price * (1 + slip_value)
            else:  # SELL, SHORT_OPEN 价格偏低
                result = price * (1 - slip_value)
        elif slip_type == 'fixed':
            if side in (Side.BUY, Side.SHORT_CLOSE):
                result = price + slip_value
            else:
                result = price - slip_value
        else:
            return price

        # 期货价格按tick_size取整（不利方向取整）
        if symbol:
            tick_size = self._get_tick_size(symbol)
            if tick_size and tick_size > 0:
                if side in (Side.BUY, Side.SHORT_CLOSE):
                    # 买入方向：向上取整（多付）
                    result = _math.ceil(result / tick_size) * tick_size
                else:
                    # 卖出方向：向下取整（少收）
                    result = _math.floor(result / tick_size) * tick_size

        return result

    def _get_tick_size(self, symbol: str) -> float:
        """获取合约的最小变动价位

        仅期货市场有tick_size概念，其他市场返回0（不做取整）。
        """
        if self._is_cn_future():
            try:
                from finhack.trader.backtest.markets.cn_future.future_trading_rules_versions import get_tick_size
                return get_tick_size(symbol)
            except Exception:
                return 0
        return 0

    def _calculate_commission(self, amount: float, side: Side, symbol: str = None,
                              volume: float = None) -> float:
        """计算手续费

        Args:
            amount: 成交金额
            side: 交易方向
            symbol: 交易标的（用于平今/平昨拆分）
            volume: 本次成交数量（平今/平昨拆分需要；缺省则整单按平昨费率）

        Returns:
            float: 手续费金额（不低于 min_commission）

        F9（2026-12-12）平今/平昨按成交量拆分计费：
        - 原 _is_close_today「持仓里任一笔当日买入即整单按平今费率」——分批建仓后部分
          平仓，历史仓位被多算平今费率（股指平今/平昨差 ~10 倍）；
        - 且 T+0 市场（期货/crypto）从不记买入批次，平今判定恒 False（平今费率从未生效）；
        - 平今费率未配置（None/0；conf 与 OrderCost 默认即 0）→ 按平昨费率计。T+0 批次
          台账生效后若仍把 0 当「零费率」，期货/crypto 当日回转会只收最低佣金
          （crypto 最低佣金 0 → 整笔免佣）。显式配置 >0 且 ≠ 平昨费率才启用拆分；
        - 不拆分时保持单次乘法（与历史结果逐位一致——两段相加会引入浮点尾差）。
        """
        settings = self.context['settings']
        if side in (Side.BUY, Side.SHORT_OPEN):
            commission_rate = settings.get('open_commission', 0.0003)
            today_amount = 0.0
        else:
            commission_rate = settings.get('close_commission', 0.0003)
            today_rate = settings.get('close_today_commission', None)
            today_vol = self._close_today_volume(symbol, side, volume) if volume else 0.0
            today_amount = amount * (today_vol / volume) if (
                today_vol > 0 and today_rate and today_rate > 0
                and today_rate != commission_rate) else 0.0

        commission = amount * commission_rate
        if today_amount:
            commission += today_amount * (today_rate - commission_rate)
        min_commission = settings.get('min_commission', 5.0)

        return max(commission, min_commission)

    def _close_today_volume(self, symbol: str, side: Side, volume: float = None) -> float:
        """本次平仓量中属于「当日开仓」（平今）的部分——与卖出时的 FIFO 消费同序。

        Args:
            symbol: 交易标的
            side: 交易方向（SELL / SHORT_CLOSE）
            volume: 本次平仓量；None = 按持仓全平计（兼容旧 _is_close_today 调用）

        Returns:
            float: 平今量（0 = 本次不触及今仓 / 无持仓 / 无批次台账）
        """
        if side not in (Side.SELL, Side.SHORT_CLOSE):
            return 0.0
        current_time = self.context.get('current_dt')
        if not current_time:
            return 0.0

        pos_key = symbol
        if side == Side.SHORT_CLOSE:
            pos_key = f"{symbol}{SHORT_POSITION_SUFFIX}"

        position = self.positions.get(pos_key)
        if position is None:
            return 0.0
        if volume is None:
            volume = position.volume
        if not volume or volume <= 0:
            return 0.0

        if side == Side.SELL and self._is_t_plus_one(symbol):
            # T+1：台账只含当日买入的冻结批次（盘前已把昨日及之前的批次移入 available），
            # 卖出先消耗已解冻份额，超出可用部分才动到今仓——与消费逻辑同序。
            frozen = max(position.volume - position.available_volume, 0.0)
            return float(min(max(volume - position.available_volume, 0.0), volume, frozen))

        # T+0（及空头）：完整批次台账，FIFO 先平旧仓后平今仓
        lots = list(getattr(position, 'buy_dates', None) or [])
        if not lots:
            return 0.0
        today = current_time.date()
        _, closed = _consume_lots_fifo(lots, volume)
        return float(sum(cv for bt, cv in closed if bt.date() == today))

    def _is_close_today(self, symbol: str, side: Side) -> bool:
        """持仓全平是否会触及当日开仓批次（兼容旧调用；按成交量拆分见 _close_today_volume）"""
        return self._close_today_volume(symbol, side, None) > 0

    def _calculate_tax(self, amount: float, side: Side) -> float:
        """计算税费"""
        if side in (Side.BUY, Side.SHORT_OPEN):
            tax_rate = self.context['settings'].get('open_tax', 0.0)
        else:
            tax_rate = self.context['settings'].get('close_tax', 0.001)
            # RAB 实验：versioned 模式下卖出印花税按历史真实税率
            # - A股：2023-08-28 起 0.1% → 0.05%
            # - 港股：2021-08-01 起 0.13% → 0.10%
            if self._rab_rule_mode() == 'versioned':
                _mkt = (self.context.get('settings', {}) or {}).get('market', '')
                t = self.context.get('current_dt')
                if _mkt == 'cn_stock':
                    tax_rate = 0.001 if (t is None or t < datetime(2023, 8, 28)) else 0.0005
                elif _mkt == 'hk_stock':
                    # 【A2 2026-12-20 用户裁决】港股印花税只读 adapter 规则表（单一真源）——引擎里原有
                    # 一份硬编码时间表（2021-08-01 前 0.0013、之后 0.0010）与规则表两处维护；规则表 v2000
                    # 基线修正（A1）后两者一致，去掉第二份。A 股仍保留硬编码（其规则表是否含历史税率未核实）。
                    tax_rate = self._hk_versioned_stamp_rate(t.date() if t is not None else None)

        # 【F10c 2026-12-19】adapter 规则表里印花税之外的费种（hk 交易费/征费/交收费双边、us 监管费仅卖出）
        return amount * tax_rate + self._calculate_regulatory_fees(amount, side)

    def _hk_versioned_stamp_rate(self, query_date) -> float:
        """港股 versioned 模式的卖出印花税率——只读 adapter 规则表（COMMISSION_VERSIONS['stock']），按日期缓存。

        【A2 2026-12-20】每笔卖出多一次规则表查询，按日期缓存后每个交易日只查一次。
        规则表查不到（日期早于首个版本 / 表被改坏 / 缺 stamp_tax_sell 键）时回退 settings.close_tax，
        不抛异常：规则表的问题只影响税率值，不让回测中断。
        """
        cache = getattr(self, '_hk_stamp_rate_cache', None)
        if cache is None:
            cache = self._hk_stamp_rate_cache = {}
        if query_date in cache:
            return cache[query_date]
        rate = None
        if query_date is not None:
            try:
                import finhack.trader.backtest.markets.hk_stock.hk_trading_rules_versions as _hk_rules
                rule = _hk_rules.RuleVersion.get_applicable_rule(_hk_rules.COMMISSION_VERSIONS, 'stock', query_date)
                if rule:
                    rate = rule.get('stamp_tax_sell')
            except Exception as e:
                Log.logger.debug(f"[RULE_VER] 港股印花税规则表查询失败，回退 settings.close_tax: {e}")
        if rate is None:
            rate = self.context['settings'].get('close_tax', 0.001)
        cache[query_date] = rate
        return rate

    def _calculate_regulatory_fees(self, amount: float, side: Side) -> float:
        """adapter 规则表里佣金/印花税之外的费种（hk 交易费/征费/交收费双边、us 卖出 SEC 费/交易活动费）。

        【F13 2026-12-20】实现上移为纯函数 library.market_context.calculate_regulatory_fees——
        backtrader / zipline 宿主共用同一份，保证「费率同源」；口径与上下限见该函数。
        """
        from finhack.library.market_context import calculate_regulatory_fees
        return calculate_regulatory_fees(amount, side in (Side.BUY, Side.SHORT_OPEN), self.context['settings'])

    def _get_last_price(self, symbol: str) -> float:
        """获取最新价格（同步版本）

        Args:
            symbol: 股票代码

        Returns:
            float: 最新价格，获取失败返回0
        """
        try:
            current_time = self.context.get('current_dt')
            if not current_time:
                return 0.0

            # 尝试从data_center获取最新行情。
            # 频率选择：优先当前回测频率——1m 回测里策略下单的代码可能只存在于
            # 1m 数据域（hk 即双代码格式市场：1d=00005.HK 五位 / 1m=0005.HK
            # 四位；硬编码 '1d' 会把合法标的误判"无行情数据"拒单）；
            # 查不到再回退 '1d'（单代码格式市场两者等价，零漂移）。
            if hasattr(self, 'data_center') and self.data_center:
                ctx_freq = self.context.get('settings', {}).get('freq') or '1d'
                freqs = [ctx_freq] if ctx_freq == '1d' else [ctx_freq, '1d']
                for _fq in freqs:
                    try:
                        quote_df = self.data_center.get_quotes([symbol], _fq, current_time)
                    except UserFacingError:
                        raise   # 【v20 B174】行情文件读不出来：不能再往下算
                    except Exception:
                        continue
                    if quote_df is None or quote_df.empty:
                        continue
                    matched = _match_quote_symbols(quote_df, [symbol])
                    if symbol in matched:
                        val = matched[symbol]['close']
                        if isinstance(val, pd.Series):
                            val = float(val.iloc[-1])
                        if val is not None and float(val) > 0:
                            return float(val)

            # 尝试从持仓获取最后价格
            if symbol in self.positions:
                position = self.positions[symbol]
                if hasattr(position, 'last_price') and position.last_price > 0:
                    return float(position.last_price)
                if hasattr(position, 'cost_price') and position.cost_price > 0:
                    return float(position.cost_price)

            return 0.0
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.debug(f"获取{symbol}最新价格失败: {e}")
            return 0.0

    def _get_price_from_datacenter(self, symbol: str) -> float:
        """从数据中心获取股票价格（供backtest_trader使用）

        Args:
            symbol: 股票代码

        Returns:
            float: 最新价格，获取失败返回0
        """
        return self._get_last_price(symbol)

    # ===== RAB 实验：版本化涨跌停校验（regulatory anachronism bias）=====
    # rule_mode: 'anachronistic'=现状（撮合无涨跌停约束，保持既有基线行为）
    #            'versioned'=按回测日期取历史真实规则（如创业板2020-08-24前10%）
    # 来源优先级：settings['rule_mode'] > 环境变量 FINHACK_RULE_MODE > 默认 anachronistic

    def _rab_rule_mode(self) -> str:
        mode = (self.context.get('settings', {}) or {}).get('rule_mode') \
            if isinstance(self.context, dict) else None
        if not mode:
            import os as _os
            mode = _os.environ.get('FINHACK_RULE_MODE', '')
        return mode if mode in ('versioned', 'anachronistic', 'static10') else 'anachronistic'

    def _rab_prev_close(self, symbol: str, query_date) -> Optional[float]:
        """query_date 的前收盘价（上一交易日收盘），带引擎级缓存"""
        cache = getattr(self, '_rab_prev_close_cache', None)
        if cache is None:
            cache = self._rab_prev_close_cache = {}
        key = (symbol, query_date)
        if key in cache:
            return cache[key]
        prev_close = None
        try:
            dc = getattr(self, 'data_center', None) or \
                (self.event_center.data_center if self.event_center and hasattr(self.event_center, 'data_center') else None)
            if dc is not None:
                from datetime import timedelta as _td
                start = (datetime(query_date.year, query_date.month, query_date.day)
                         - _td(days=20)).strftime('%Y-%m-%d')
                end = datetime(query_date.year, query_date.month, query_date.day).strftime('%Y-%m-%d')
                df = dc.get_klines(codes=[symbol], freq='1d', start_time=start, end_time=end)
                if df is not None and not df.empty:
                    sub = df
                    names = getattr(df.index, 'names', None) or []
                    if len(names) > 1 and 'code' in names:
                        try:
                            sub = df.xs(symbol, level='code')
                        except Exception:
                            sub = df
                    sub = sub.sort_index()
                    if 'close' in sub.columns and len(sub['close']) > 0:
                        prev_close = float(sub['close'].iloc[-1])
        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.debug(f"[RULE_VER] 获取前收盘价失败: {symbol} {query_date} {e}")
        cache[key] = prev_close
        return prev_close

    def _rab_check_limit(self, order, current_price: float, current_time) -> bool:
        """版本化涨跌停校验：True=允许撮合，False=拒单（并记录日志/统计）

        ⚠️ 实验卫生设计：prev_close 的 DataCenter 查询**两种模式都执行**（对称），
        仅"涨跌停判断与拒单"受 rule_mode 控制。原因：get_klines 会预热 DataCenter
        缓存、影响后续数据可见性（跨日缓存回填），若只在 versioned 模式查询，
        会引入与规则无关的路径分岔（数据可见性不对称 → 假阳性分化）。

        语义（日线回测，current_price 为当日收盘价）：
        - 买入：当日收盘已达涨停（锁板）→ 拒买
        - 卖出：当日收盘已达跌停（锁板）→ 拒卖
        - 限价买单：委托价高于涨停价 → 废单（超出当日带宽）
        - 限价卖单：委托价低于跌停价 → 废单
        """
        d = current_time.date() if current_time else None
        if d is None:
            return True
        # 市场守卫：涨跌停规则校验仅适用 cn_stock（其他市场如港股无涨跌停，
        # 误用A股计算器会对港股套10%带宽造成错误拒单）
        _mkt = (self.context.get('settings', {}) or {}).get('market', '') if isinstance(self.context, dict) else ''
        if _mkt != 'cn_stock':
            return True
        # 对称查询：两模式均执行（保证 DataCenter 状态同构）
        prev_close = self._rab_prev_close(order.symbol, d)

        _mode = self._rab_rule_mode()
        if _mode == 'anachronistic':
            return True   # anachronistic：只查询不判断（维持基线行为）

        if not prev_close or prev_close <= 0:
            return True   # 前收盘缺失（如新股/数据缺失），不干预

        try:
            from finhack.trader.backtest.markets.cn_stock.cn_stock_calculator import (
                StockPriceCalculator,
            )
            limits = StockPriceCalculator.calculate_limit_prices(order.symbol, prev_close, d)
            if _mode == 'static10':
                # 基线谱系第三形态：全程按 10% 带宽（保守写死参数的主流引擎）。
                # 重算带宽为 floor/ceil(prev_close×(1±0.10))，模拟 backtrader 式静态配置。
                import math as _math
                limits = dict(limits)
                limits['upper_limit'] = _math.floor(prev_close * 1.10 * 100) / 100
                limits['lower_limit'] = _math.ceil(prev_close * 0.90 * 100) / 100
                limits['limit_ratio'] = 0.10
        except Exception as e:
            Log.logger.debug(f"[RULE_VER] 涨跌停价计算失败: {order.symbol} {d} {e}")
            return True
        upper, lower = limits.get('upper_limit'), limits.get('lower_limit')
        ratio = limits.get('limit_ratio')
        if upper is None or lower is None or ratio is None:
            return True   # 新股无涨跌幅窗口等，不干预

        # 统计
        st = getattr(self, '_rab_stats', None)
        if st is None:
            st = self._rab_stats = {'checks': 0, 'rejects': 0, 'ratio_usage': {}, '_day': None}
        st['checks'] += 1
        st['ratio_usage'][str(ratio)] = st['ratio_usage'].get(str(ratio), 0) + 1
        if st['_day'] != d:
            st['_day'] = d
            Log.logger.info(f"[RULE_VER] stats day={d} checks={st['checks']} "
                            f"rejects={st['rejects']} ratio_usage={st['ratio_usage']}")

        # 【M7-04 全面测试 2026-12-20】容差从「相对 0.1%」改为「绝对半个最小变动价位」：
        # 涨跌停价本身已按 tick 精确取整，0.1% 在 10 元以下的个股上 ≥ 1 个 tick，
        # 涨停价下一 tick 的买单 / 跌停价上一 tick 的卖单被当封板误拒（随机 1000 例误拒 97%）。
        # 5e-4 小于任何 A 股 tick（≥ 0.001），仍能吸收 float32 K 线尾差（300 元价位 ~2e-5）。
        tol_abs = 5e-4
        side = order.side
        otype = order.order_type
        time_str = current_time.strftime('%Y-%m-%d') if current_time else str(d)
        rejected = False
        reason = ''
        # 涨停锁板拒买 / 超带宽废单
        if side in (Side.BUY,) and current_price >= upper - tol_abs:
            rejected, reason = True, f"涨停锁板拒买 现价{current_price:.2f}>=涨停{upper:.2f}"
        elif side in (Side.SELL,) and current_price <= lower + tol_abs:
            rejected, reason = True, f"跌停锁板拒卖 现价{current_price:.2f}<=跌停{lower:.2f}"
        elif otype == OrderType.LIMIT and order.price and side in (Side.BUY,) and order.price > upper:
            rejected, reason = True, f"限价超带宽废单 委托{order.price:.2f}>涨停{upper:.2f}"
        elif otype == OrderType.LIMIT and order.price and side in (Side.SELL,) and order.price < lower:
            rejected, reason = True, f"限价低于跌停废单 委托{order.price:.2f}<跌停{lower:.2f}"

        if rejected:
            st['rejects'] += 1
            kind = {'涨停锁板拒买': '涨停锁板拒买', '跌停锁板拒卖': '跌停锁板拒卖'}.get(reason.split()[0], '限价超带宽拒单')
            Log.logger.warning(f"[RULE_VER] {kind}: {order.symbol} {time_str} "
                               f"{reason} 比例{ratio} ({side.value}/{otype.value})")
        return not rejected

    def _log_insufficient_cash(self, time_str, order, message):
        """【走查 B20 2026-12-14】资金不足是预期内拒单（由仓位与价格决定），不是系统错误：ERROR → WARNING，
        同一 bar 内同（标的, 方向）只打一次、其余计数；bar 切换时把上一 bar 的去重计数汇总一条 INFO。
        原来 cn_stock 2024Q1 一次回测 21,258 行日志里大量是这种重复 ERROR。"""
        bar = str(time_str)
        st = getattr(self, '_insufficient_log', None)
        if st is None or st.get('bar') != bar:
            if st and st.get('repeat'):
                Log.logger.info(f"[{st['bar']}] 资金不足拒单：{len(st['seen'])} 种（标的×方向）已逐条记录，"
                                f"另有 {st['repeat']} 次同类拒单未重复记录")
            st = {'bar': bar, 'seen': set(), 'repeat': 0}
            self._insufficient_log = st
        key = (str(getattr(order, 'symbol', None)), str(getattr(order, 'side', None)))
        if key in st['seen']:
            st['repeat'] += 1
            return
        st['seen'].add(key)
        Log.logger.warning(f"[{bar}] {message}")

    def try_match_orders_sync(self, market_data: Dict[str, Dict]):
        """撮合订单 - 同步版本，支持部分成交"""
        matched_orders = []
        partial_orders = []
        current_time = self.context.get('current_dt')
        time_str = current_time.strftime('%Y-%m-%d %H:%M:%S') if current_time else '--:--:--'
        freq = self.context.get('settings', {}).get('freq', '1d')

        # 添加INFO级别日志方便调试
        Log.logger.debug(f"[{time_str}] 开始撮合，共{len(self.active_orders)}个活跃订单，市场数据标的: {list(market_data.keys())[:5]}...")

        if not market_data:
            # 对于24小时市场(crypto等)，无数据时段是正常的，降低日志级别
            market = self.context.get('settings', {}).get('market', '')
            if market in ('global_cryptospot', 'global_cryptoswap'):
                # crypto市场无数据时用debug级别，避免大量重复warning
                Log.logger.debug(f"[{time_str}] 市场数据为空（crypto正常现象），跳过撮合")
            else:
                Log.logger.warning(f"[{time_str}] 市场数据为空，无法撮合")
            return

        Log.logger.debug(f"[{time_str}] 开始撮合，共{len(self.active_orders)}个活跃订单（总订单{len(self.orders)}），市场数据: {list(market_data.keys())}")

        # 使用 active_orders 替代 orders，避免遍历所有历史订单
        for order_id, order in list(self.active_orders.items()):
            # 检查订单状态
            if order.status not in [OrderStatus.NEW, OrderStatus.PARTIALLY_FILLED]:
                continue

            symbol = order.symbol
            Log.logger.debug(f"[{time_str}] 检查订单 {order_id}: {symbol}, 类型: {order.order_type}, 状态: {order.status}, 剩余: {order.remaining_volume}")

            # 延迟撮合(防未来函数): 仅1m生效——当分钟下的单最早下一分钟撮合,
            # 避免用当根1m bar的收盘价撮合当分钟订单。1d不延迟(下单即撮合是1d设计,
            # 1d的未来函数由数据过滤严格<保证, 见 _filter_future_data)。
            if freq == '1m' and getattr(order, 'created_time', None) and current_time:
                time_diff = (current_time - order.created_time).total_seconds() / 60
                if time_diff < 1:
                    Log.logger.debug(f"[{time_str}] 跳过订单 {order_id}: 1m延迟撮合, 已等待 {time_diff:.2f} 分钟")
                    continue

            if symbol not in market_data:
                # 静默黑洞可见性：订单提交后因标的不在行情快照而永挂，
                # 需 WARNING 级别暴露（us_stock tz 数据实测静默丢单根因）。
                # 每订单仅警告一次防刷屏。
                if not getattr(order, '_warned_no_data', False):
                    order._warned_no_data = True
                    Log.logger.warning(
                        f"[{time_str}] 跳过订单 {order_id}: {symbol} 不在市场数据中"
                        f"（可用标的: {list(market_data.keys())[:5]}）")
                continue

            quote = market_data[symbol]
            raw_price, raw_volume = quote.get('close', 0), quote.get('volume', 0)  # 【修复】获取市场成交量
            # 【M7-02/M7-03 全面测试 2026-12-20】坏行情防御：close / volume 先归一成有限浮点数——
            # 此前 NaN/inf 的 `<= 0` 恒假直接放行成交（账户被写成 NaN），字符串 / None 则抛
            # TypeError 冲出撮合。归一后 0 = 价格无效 / 无成交量，走既有跳过分支。
            current_price = _safe_quote_number(raw_price)
            market_volume = _safe_quote_number(raw_volume)
            # 无效价告警每订单只打一次（raw 可能是 pd.NA，不能拿去做 == / in 比较）
            if current_price <= 0 and not getattr(order, '_warned_bad_price', False) \
                    and not (isinstance(raw_price, (int, float)) and raw_price == 0):
                order._warned_bad_price = True
                Log.logger.warning(f"[{time_str}] 行情收盘价无效，跳过撮合: {symbol} close={raw_price!r}")
            Log.logger.debug(f"[{time_str}] 订单 {order_id} 当前价格: {current_price}, 市场成交量: {market_volume}")

            # 【全面测试 2026-12-20】价格必须是有限正数：NaN / inf 与 0 的比较结果是 False，原来能通过这道检查并
            # 以该价格成交，把成交额、手续费、账户现金全写成 NaN（之后整场回测的结果都是 NaN）；None / 非数值直接
            # TypeError。不合法的行情价一律跳过（订单继续挂着），与价格 ≤ 0 同样处理。
            try:
                price_invalid = not (current_price > 0 and current_price == current_price
                                     and current_price != float('inf'))
            except TypeError:
                price_invalid = True
            if price_invalid:
                Log.logger.debug(f"[{time_str}] 跳过订单 {order_id}: 价格无效 {current_price}")
                continue

            # ===== RAB 实验：涨跌停校验（查询两模式对称执行，判断仅 versioned 生效）=====
            if not self._rab_check_limit(order, current_price, current_time):
                self._reject_order_and_release(order, "RULE_VER 涨跌停")
                continue

            # ===== 撮合时刻封板校验（adapter 层，默认生效）=====
            # 下单时的校验用的是当时可见价（收盘守卫生效后盘中为前收），
            # 而成交发生在收盘事件、以当日收盘价撮合——若撮合价已达涨/跌停
            # （封板），按"涨跌停无法买入/卖出"的现实约束拒单。
            # （bugverify v2 实测：跌停日市价卖出曾以下单时校验盲区成交 @跌停价）
            if self.market_adapter and hasattr(self.market_adapter, 'validate_order'):
                try:
                    ok_limit, limit_msg = self.market_adapter.validate_order(
                        symbol, order.volume, current_price, order.side.value)
                    if not ok_limit and current_price > 0:
                        Log.logger.warning(
                            f"[{time_str}] 订单被拒(封板): {symbol} {order.side.value} "
                            f"撮合价{current_price:.2f} —— {limit_msg}")
                        self._reject_order_and_release(order, f"涨跌停封板: {limit_msg}")
                        continue
                except Exception as _e:
                    Log.logger.debug(f"[{time_str}] 封板校验异常 {symbol}: {_e}，放行")

            # 【修复】基于市场成交量的成交限制配置 - 通过adapter获取市场规则
            max_fill_ratio = 0.15  # 单笔成交不超过市场成交量的15%
            min_fill_volume = self._get_min_fill_volume(symbol)
            lot_size = self._get_lot_size(symbol)

            # 计算基于市场成交量的最大可成交数量
            if market_volume > 0:
                max_fill_by_market = max(min_fill_volume, market_volume * max_fill_ratio)
            else:
                # 市场成交量为0时跳过撮合（无成交的K线不应执行订单）
                # volume=NaN 属数据异常（如缓存被窄字段回写污染），warning 便于诊断
                import math as _math
                if _math.isnan(market_volume) if isinstance(market_volume, float) else False:
                    Log.logger.warning(f"[{time_str}] 跳过订单 {order_id}: {symbol} volume=NaN (数据异常)")
                else:
                    Log.logger.debug(f"[{time_str}] 跳过订单 {order_id}: 市场成交量为0")
                continue

            # 判断是否可以成交
            can_fill = False
            fill_price = current_price
            fill_volume = order.remaining_volume  # 默认全部成交

            # 判断是否为日线频率（日线不做随机部分成交）
            is_daily_freq = freq == '1d'

            if order.order_type == OrderType.MARKET:
                if is_daily_freq:
                    # 日线频率：市价单直接全部成交（基于日线收盘价）
                    fill_volume = order.remaining_volume
                    fill_price = self._apply_slippage(current_price, order.side, order.symbol)
                    can_fill = True
                    Log.logger.debug(f"[{time_str}] [撮合] {order_id} {symbol} 日线市价单成交: {fill_volume}股 @{fill_price:.4f}")
                else:
                    # 分钟频率：部分成交逻辑（每次撮合只成交剩余量的部分比例）
                    import random, zlib
                    # 确定性成交比例: 按"订单ID+当前bar时间"用crc32定种子, 保证可复现
                    # (同份输入两次回测结果完全一致), 不用全局random以免结果随机漂移
                    _rng = random.Random(zlib.crc32(f"{order_id}|{current_time.isoformat()}".encode()))
                    # 从配置获取成交比例
                    if order.remaining_volume > self.partial_fill_config['large_order_threshold']:
                        fill_ratio = _rng.uniform(
                            self.partial_fill_config['large_order_min'],
                            self.partial_fill_config['large_order_max']
                        )
                    elif order.remaining_volume > self.partial_fill_config['medium_order_threshold']:
                        fill_ratio = _rng.uniform(
                            self.partial_fill_config['medium_order_min'],
                            self.partial_fill_config['medium_order_max']
                        )
                    else:
                        fill_ratio = _rng.uniform(
                            self.partial_fill_config['small_order_min'],
                            self.partial_fill_config['small_order_max']
                        )  # 小订单更容易全部成交

                    fill_volume = max(min_fill_volume, order.remaining_volume * fill_ratio)
                    # 按市场规则取整
                    fill_volume = self._normalize_volume(fill_volume, symbol)
                    # 不超过剩余量，且不超过市场成交量限制
                    fill_volume = min(fill_volume, order.remaining_volume, max_fill_by_market)

                    can_fill = True
                    fill_price = self._apply_slippage(current_price, order.side, order.symbol)
                    if fill_volume < order.remaining_volume:
                        Log.logger.debug(f"[{time_str}] [撮合] {order_id} {symbol} 市价单部分成交: {order.remaining_volume}->{fill_volume}股 @{fill_price:.4f} (市场成交量限制: {max_fill_by_market})")
                    else:
                        Log.logger.debug(f"[{time_str}] [撮合] {order_id} {symbol} 市价单成交: {fill_volume}股 @{fill_price:.4f}")
            elif order.order_type == OrderType.LIMIT:
                # 限价单需要判断价格
                if order.side == Side.BUY and order.price >= current_price:
                    can_fill = True
                    fill_price = min(order.price, current_price)
                    if is_daily_freq:
                        fill_volume = order.remaining_volume
                    else:
                        fill_volume = min(order.remaining_volume, max_fill_by_market)
                        fill_volume = self._normalize_volume(fill_volume, symbol)
                        fill_volume = max(min_fill_volume, fill_volume)
                    Log.logger.debug(f"[{time_str}] [撮合] {order_id} {symbol} 限价买单可成交: {order.price}>={current_price}, 成交{fill_volume}股")
                elif order.side == Side.SELL and order.price <= current_price:
                    can_fill = True
                    fill_price = max(order.price, current_price)
                    if is_daily_freq:
                        fill_volume = order.remaining_volume
                    else:
                        fill_volume = min(order.remaining_volume, max_fill_by_market)
                        fill_volume = self._normalize_volume(fill_volume, symbol)
                        fill_volume = max(min_fill_volume, fill_volume)
                    Log.logger.debug(f"[{time_str}] [撮合] {order_id} {symbol} 限价卖单可成交: {order.price}<={current_price}, 成交{fill_volume}股")
                # 开空仓限价单：卖方逻辑（价格低于等于限价时成交）
                elif order.side == Side.SHORT_OPEN and order.price >= current_price:
                    can_fill = True
                    fill_price = min(order.price, current_price)
                    if is_daily_freq:
                        fill_volume = order.remaining_volume
                    else:
                        fill_volume = min(order.remaining_volume, max_fill_by_market)
                        fill_volume = self._normalize_volume(fill_volume, symbol)
                        fill_volume = max(min_fill_volume, fill_volume)
                    Log.logger.debug(f"[{time_str}] [撮合] {order_id} {symbol} 限价开空单可成交: {order.price}>={current_price}, 成交{fill_volume}股")
                # 平空仓限价单：买方逻辑（限价=可接受的最高买回价，现价不高于限价时成交，以较优价成交）
                elif order.side == Side.SHORT_CLOSE and order.price >= current_price:
                    can_fill = True
                    fill_price = min(order.price, current_price)
                    if is_daily_freq:
                        fill_volume = order.remaining_volume
                    else:
                        fill_volume = min(order.remaining_volume, max_fill_by_market)
                        fill_volume = self._normalize_volume(fill_volume, symbol)
                        fill_volume = max(min_fill_volume, fill_volume)
                    Log.logger.debug(f"[{time_str}] [撮合] {order_id} {symbol} 限价平空单可成交: {order.price}>={current_price}, 成交{fill_volume}股")
                else:
                    Log.logger.debug(f"[{time_str}] 订单 {order_id} 限价单价格不匹配: {order.price} vs {current_price}")

            if can_fill and fill_volume > 0:
                # 统一标准化成交量（确保符合市场最小交易单位）
                fill_volume = self._normalize_volume(fill_volume, symbol)
                if fill_volume <= 0:
                    # 标准化后不足一手，跳过
                    continue

                # 执行成交
                Log.logger.debug(f"[{time_str}] [撮合] {order_id} {symbol} {order.side} 成交{fill_volume}/{order.volume}股 @{fill_price:.4f}")
                self._execute_trade_sync(order, fill_price, fill_volume)

                # 检查订单状态
                if order.status == OrderStatus.FILLED:
                    matched_orders.append(order_id)
                    Log.logger.debug(f"[{time_str}] [撮合] {order_id} 全部成交 ✓")
                elif order.status == OrderStatus.PARTIALLY_FILLED:
                    partial_orders.append(order_id)
                    Log.logger.debug(f"[{time_str}] [撮合] {order_id} 部分成交 {order.filled_volume}/{order.volume}")
            else:
                Log.logger.debug(f"[{time_str}] 订单 {order_id} 不可成交: can_fill={can_fill}, fill_volume={fill_volume}, current_price={current_price}, order_type={order.order_type}")

        # 从活跃订单中移除已完全成交的订单
        for order_id in matched_orders:
            if order_id in self.active_orders:
                del self.active_orders[order_id]

        # 清理僵尸订单：剩余量极小时强制完成（避免浮点精度导致永远无法完全成交）
        ZOMBIE_THRESHOLD = ZOMBIE_ORDER_THRESHOLD
        zombie_cleaned = []
        for order_id in list(self.active_orders.keys()):
            order = self.active_orders.get(order_id)
            if order and order.remaining_volume < ZOMBIE_THRESHOLD:
                # 将微小剩余量视为全部成交
                if order.remaining_volume > 0:
                    tiny_volume = order.remaining_volume
                    order.filled_volume = order.volume
                    order.status = OrderStatus.FILLED
                    del self.active_orders[order_id]
                    zombie_cleaned.append(order_id)
                    Log.logger.debug(f"[{time_str}] [撮合] 清理僵尸订单 {order_id}: 剩余{tiny_volume:.2e}视为全部成交")

        Log.logger.debug(f"[{time_str}] [撮合] 完成: 全部成交{len(matched_orders)}单, 部分成交{len(partial_orders)}单, 清理僵尸{len(zombie_cleaned)}单, 剩余活跃{len(self.active_orders)}单")

        if matched_orders:
            Log.logger.debug(f"[{time_str}] [撮合] 全部成交: {matched_orders}")
        if partial_orders:
            Log.logger.debug(f"[{time_str}] [撮合] 部分成交: {partial_orders}")
        
    def _execute_trade_sync(self, order: Order, fill_price: float, fill_volume: float = None):
        """执行成交 - 同步版本，支持部分成交

        Args:
            order: 订单对象
            fill_price: 成交价格
            fill_volume: 成交数量，如果为None则使用order.remaining_volume
        """
        try:
            # 确定成交数量
            if fill_volume is None:
                fill_volume = order.remaining_volume

            # 确保不超过剩余量
            fill_volume = min(fill_volume, order.remaining_volume)

            # 获取事件时间
            current_time = self.context.get('current_dt', datetime.now())
            time_str = current_time.strftime('%Y-%m-%d %H:%M:%S')

            # 计算成交金额
            fill_amount = fill_volume * fill_price

            # 【M7-02 全面测试 2026-12-20】成交金额必须有限且为正：极端坏价（如 1e308）× 数量
            # 溢出成 inf，账户随即被 inf−inf 写成 NaN——拒单而不让非有限值进账户。
            import math as _math2
            if not _math2.isfinite(fill_amount) or fill_amount <= 0:
                Log.logger.error(f"[{time_str}] 成交金额无效，拒单: {order.symbol} "
                                 f"{fill_volume}×{fill_price} = {fill_amount!r}")
                self._reject_order_and_release(order, f"成交金额无效({fill_amount!r})")
                return

            # 计算费用（保证金市场需按合约价值计算手续费）
            # 【F9 2026-12-12】传成交数量：平今/平昨按成交量 FIFO 拆分计费
            if self._uses_margin():
                contract_value = self._get_futures_contract_value(order.symbol, fill_volume, fill_price)
                commission = self._calculate_commission(contract_value, order.side, order.symbol,
                                                        volume=fill_volume)
            else:
                commission = self._calculate_commission(fill_amount, order.side, order.symbol,
                                                        volume=fill_volume)
            tax = self._calculate_tax(fill_amount, order.side)
            total_cost = commission + tax

            # 买入订单：检查资金是否充足（防止超额交易）
            if order.side == Side.BUY:
                frozen_amount = getattr(order, '_frozen_amount', 0)
                if self._is_cn_future() or self._is_crypto_swap():
                    margin = self._get_futures_margin(order.symbol, fill_volume, fill_price)
                    total_required = margin + total_cost
                else:
                    total_required = fill_amount + total_cost
                if frozen_amount > 0:
                    # 部分成交：按比例解冻已成交部分，保留剩余冻结
                    fill_ratio = fill_volume / order.volume if order.volume > 0 else 1.0
                    release_amount = frozen_amount * fill_ratio
                    self.account.unfreeze_cash(release_amount)
                    order._frozen_amount = frozen_amount - release_amount
                elif self.account.cash_available < total_required:
                    self._log_insufficient_cash(time_str, order,
                                                f"资金不足，成交被拒绝: {order.symbol} "
                                                f"需要{total_required:.2f}元，可用{self.account.cash_available:.2f}元")
                    order.status = OrderStatus.REJECTED
                    order.rejected_reason = f"资金不足: 需要{total_required:.2f}, 可用{self.account.cash_available:.2f}"
                    if order.order_id in self.active_orders:
                        del self.active_orders[order.order_id]
                    return

            # 卖出订单：检查持仓是否充足
            elif order.side == Side.SELL:
                position = self.positions.get(order.symbol)
                available_volume = position.available_volume if position else 0
                # 解冻SELL订单可能冻结的保证金（非转开空的情况）
                frozen_amount_sell = getattr(order, '_frozen_amount', 0)
                if frozen_amount_sell > 0 and available_volume >= fill_volume:
                    self.account.unfreeze_cash(frozen_amount_sell)
                    order._frozen_amount = 0
                if available_volume < fill_volume:
                    # BUG 3 fix: 期货市场：无多头持仓(total=0)时自动转为开空仓
                    market = self.context.get('settings', {}).get('market', '')
                    total_volume = position.volume if position else 0
                    if self._uses_margin() and total_volume <= POSITION_DUST_THRESHOLD:
                        order.side = Side.SHORT_OPEN
                        margin = self._get_futures_margin(order.symbol, fill_volume, fill_price)
                        total_required = margin + total_cost
                        frozen_amount = getattr(order, '_frozen_amount', 0)
                        if frozen_amount > 0:
                            self.account.unfreeze_cash(frozen_amount)
                            order._frozen_amount = 0
                        elif self.account.cash_available < total_required:
                            self._log_insufficient_cash(time_str, order,
                                                        f"资金不足，开空仓被拒绝: {order.symbol} "
                                                        f"需要保证金{total_required:.2f}元，可用{self.account.cash_available:.2f}元")
                            order.status = OrderStatus.REJECTED
                            order.rejected_reason = f"资金不足: 开空仓需要{total_required:.2f}, 可用{self.account.cash_available:.2f}"
                            if order.order_id in self.active_orders:
                                del self.active_orders[order.order_id]
                            return
                    elif self._uses_margin() and total_volume > POSITION_DUST_THRESHOLD and available_volume <= POSITION_DUST_THRESHOLD:
                        # 有持仓但被冻结，拒绝订单
                        Log.logger.error(f"[{time_str}] 持仓冻结中，卖出被拒绝: {order.symbol} "
                                       f"总持仓{total_volume}，可用{available_volume}")
                        self._reject_order_and_release(
                            order, f"持仓冻结中: 总持仓{total_volume}, 可用{available_volume}")
                        return
                    else:
                        # 期货/合约市场：有可用持仓但不足时，缩减至可用量（部分平仓）
                        if self._uses_margin() and available_volume > POSITION_DUST_THRESHOLD:
                            original_volume = fill_volume
                            fill_volume = available_volume
                            # 重新计算缩减后的成交金额、手续费和税（三者都按实际成交量算——
                            # 审计 v2 §五 P3：此前 fill_amount / tax 仍是缩减前的值，
                            # trade.amount、order.filled_amount、avg_fill_price 虚高，
                            # 且 trade.tax 与实扣 total_cost 口径不一致）
                            fill_amount = fill_volume * fill_price
                            contract_value = self._get_futures_contract_value(order.symbol, fill_volume, fill_price)
                            commission = self._calculate_commission(contract_value, order.side, order.symbol,
                                                                    volume=fill_volume)
                            tax = self._calculate_tax(fill_amount, order.side)
                            total_cost = commission + tax
                            Log.logger.info(f"[{time_str}] 持仓不足，缩减卖出量: {order.symbol} "
                                           f"申请{original_volume}手 → 实际{fill_volume}手")
                        else:
                            Log.logger.error(f"[{time_str}] 持仓不足，成交被拒绝: {order.symbol} "
                                           f"需要{fill_volume}股，可用{available_volume}股")
                            self._reject_order_and_release(
                                order, f"持仓不足: 需要{fill_volume}, 可用{available_volume}")
                            return

            elif order.side == Side.SHORT_OPEN:
                # 【v19b 探针实证修复 2026-11-01】直接下单的 SHORT_OPEN 成交解冻：
                # 下单时 validate 已 freeze_cash(margin+费用)，原 fill handler 只有
                # BUY/SELL 两分支——SHORT_OPEN 掉空不解冻，_update_account_sync 的
                # L1660 段再扣 margin+费用 → 现金双扣。期货 1 手量级潜伏（cash 少一份
                # 保证金、frozen 列残留补偿权益，v12 实测 frozen=2634 残留）；永续大
                # 仓位爆形（cash=-80,674 → 触发账户资金检查主动平仓）。修复=成交时
                # 先解冻（与 BUY 分支同构），结算扣款即单扣。
                frozen_amount_short = getattr(order, '_frozen_amount', 0)
                if frozen_amount_short > 0:
                    self.account.unfreeze_cash(frozen_amount_short)
                    order._frozen_amount = 0

            # 生成成交ID
            trade_id = f"trade_{self.trade_id_counter:06d}"
            self.trade_id_counter += 1

            # 创建成交记录
            trade = Trade(
                account_id=order.account_id,
                symbol=order.symbol,
                order_id=order.order_id,
                trade_id=trade_id,
                side=order.side,
                volume=fill_volume,
                price=fill_price,
                amount=fill_amount,
                commission=commission,
                tax=tax,
                trade_time=current_time
            )

            # 更新订单状态（支持部分成交）
            # 更新累计成交数据
            total_amount = order.filled_amount + fill_amount
            total_volume = order.filled_volume + fill_volume

            # 计算新的平均成交价
            order.avg_fill_price = total_amount / total_volume if total_volume > 0 else 0.0
            order.filled_volume = total_volume
            order.filled_amount = total_amount
            order.updated_time = trade.trade_time

            # 更新订单状态
            if order.filled_volume >= order.volume:
                order.status = OrderStatus.FILLED
                Log.logger.debug(f"[{time_str}] [订单] {order.order_id} 全部成交 ✓ ({order.filled_volume}/{order.volume}股)")
            else:
                order.status = OrderStatus.PARTIALLY_FILLED
                Log.logger.debug(f"[{time_str}] [订单] {order.order_id} 部分成交 ({order.filled_volume}/{order.volume}股)")

            # 从活跃订单中移除已完全成交的订单
            if order.status == OrderStatus.FILLED and order.order_id in self.active_orders:
                del self.active_orders[order.order_id]

            # 添加成交记录
            self.trades.append(trade)

            # 更新持仓和账户
            # 先更新持仓，获取卖出时的成本价（用于准确计算盈亏）
            try:
                sell_cost_price = self._update_position_sync(trade, total_cost)
                Log.logger.debug(f"[调试] _update_position_sync 返回: {sell_cost_price}")
            except Exception as e:
                Log.logger.error(f"[调试] _update_position_sync 失败: {e}")
                import traceback
                Log.logger.error(traceback.format_exc())
                sell_cost_price = 0.0
            # 再更新账户，传入成本价避免持仓删除后获取不到
            try:
                self._update_account_sync(trade, total_cost, sell_cost_price)
            except Exception as e:
                Log.logger.error(f"[调试] _update_account_sync 失败: {e}")
                import traceback
                Log.logger.error(traceback.format_exc())

            # 调试：检查持仓成本价
            if trade.symbol in self.positions:
                pos = self.positions[trade.symbol]
                Log.logger.debug(f"[调试] 持仓更新后 {trade.symbol}: volume={pos.volume}, cost_price={pos.cost_price:.4f}")

            Log.logger.debug(f"[{time_str}] [成交] {trade_id} {order.symbol} {order.side.value} "
                          f"{fill_volume}股@{fill_price:.4f} 费用:{total_cost:.2f} "
                          f"(累计:{order.filled_volume}/{order.volume}股)")

        except Exception as e:
            current_time = self.context.get('current_dt', datetime.now())
            time_str = current_time.strftime('%Y-%m-%d %H:%M:%S')
            Log.logger.error(f"[{time_str}] 执行成交失败: {e}")
            self._reject_order_and_release(order, f"成交执行失败: {str(e)}")
            
    def _update_position_sync(self, trade: Trade, total_cost: float = 0.0) -> float:
        """更新持仓 - 同步版本

        Args:
            trade: 成交记录
            total_cost: 交易费用（手续费+税费），用于准确计算成本价

        Returns:
            float: 卖出/平仓时的成本价（用于盈亏计算），买入时返回0
        """
        symbol = trade.symbol
        sell_cost_price = 0.0  # 用于记录卖出时的成本价

        # ========== 多头方向：BUY / SELL ==========
        if trade.side in (Side.BUY, Side.SELL):
            if symbol not in self.positions:
                # 创建新持仓
                cm = self._get_contract_size(symbol)
                self.positions[symbol] = Position(
                    account_id=trade.account_id,
                    symbol=symbol,
                    position_side=PositionSide.LONG,
                    volume=0,
                    available_volume=0,
                    cost_price=0,
                    market_value=0,
                    unrealized_pnl=0,
                    contract_multiplier=cm,
                )

            position = self.positions[symbol]

            if trade.side == Side.BUY:
                # 买入：增加持仓
                old_volume = position.volume
                old_cost = position.volume * position.cost_price
                if self._uses_margin():
                    # 保证金市场：成本价不含手续费（手续费已从现金扣除）
                    new_cost = trade.volume * trade.price
                else:
                    # 新成本 = 成交金额 + 交易费用（费用分摊到每股）
                    new_cost = trade.volume * trade.price + total_cost

                Log.logger.debug(f"[调试] BUY {symbol}: old_volume={old_volume}, old_cost={old_cost}, "
                               f"trade.volume={trade.volume}, trade.price={trade.price}, total_cost={total_cost}, "
                               f"new_cost={new_cost}")

                position.volume += trade.volume

                # 买入批次台账（F9 2026-12-12）：所有市场都记——平今/平昨拆分计费的依据。
                #   T+1 市场：台账 = 当日买入的冻结批次（盘前解冻时移出，见
                #     BacktestEngine._handle_before_market_sync）；
                #   T+0 市场（期货/crypto/转债）：完整批次台账，卖出 FIFO 消费——
                #     此前 T+0 从不记台账，平今判定恒 False（平今费率从未生效）。
                if not hasattr(position, 'buy_dates'):
                    position.buy_dates = []
                position.buy_dates.append((self.context.get('current_dt'), trade.volume))

                # T+1规则：根据市场adapter和具体代码判断
                if self._is_t_plus_one(symbol):
                    if old_volume == 0:
                        position.available_volume = 0
                else:
                    # 非T+1市场（期货、加密货币），买入立即可用
                    position.available_volume += trade.volume

                # 计算新的加权平均成本价
                if position.volume > 0:
                    position.cost_price = (old_cost + new_cost) / position.volume
                else:
                    position.cost_price = 0

            elif trade.side == Side.SELL:
                # 卖出：减少持仓
                sell_cost_price = position.cost_price

                position.volume -= trade.volume

                # 卖出时同步消费买入批次台账（FIFO），防止 available_volume 损坏
                #   T+1 市场：台账只含当日买入的冻结批次——先消费已解冻(available)的
                #     份额，剩余才从冻结批次里消费；
                #   T+0 市场（期货/crypto/转债）：全仓可用，台账是完整批次记录，
                #     直接 FIFO 消费（先平旧仓后平今仓）。【F9 2026-12-12】此前 T+0
                #     走「先扣 available」分支后 sell_remaining 恒为 0，台账从不消费。
                if hasattr(position, 'buy_dates') and position.buy_dates:
                    if self._is_t_plus_one(symbol):
                        sell_remaining = trade.volume
                        # 先从已解冻(available)的份额中消费
                        if sell_remaining <= position.available_volume:
                            position.available_volume -= sell_remaining
                            sell_remaining = 0
                        else:
                            sell_remaining -= position.available_volume
                            position.available_volume = 0

                        # 剩余从冻结的buy_dates中消费（FIFO）
                        if sell_remaining > 0:
                            position.buy_dates, _ = _consume_lots_fifo(position.buy_dates, sell_remaining)
                    else:
                        position.available_volume -= trade.volume
                        position.buy_dates, _ = _consume_lots_fifo(position.buy_dates, trade.volume)
                else:
                    position.available_volume -= trade.volume

                # 浮点精度修复：持仓量极小时视为清零
                if position.volume < POSITION_DUST_THRESHOLD:
                    Log.logger.debug(f"[浮点清零] {symbol} 残留持仓 {position.volume:.2e} 视为清零")
                    del self.positions[symbol]
                    return sell_cost_price

                # 如果持仓为0，移除持仓记录
                if position.volume <= 0:
                    del self.positions[symbol]
                    return sell_cost_price

            # 更新持仓市值（使用 Position 模型方法，正确处理 contract_multiplier 和多空方向）
            if symbol in self.positions and position.volume > 0:
                position.update_market_price(trade.price)

        # ========== 空头方向：SHORT_OPEN / SHORT_CLOSE ==========
        elif trade.side in (Side.SHORT_OPEN, Side.SHORT_CLOSE):
            short_key = f"{symbol}{SHORT_POSITION_SUFFIX}"

            if short_key not in self.positions:
                self.positions[short_key] = Position(
                    account_id=trade.account_id,
                    symbol=symbol,
                    position_side=PositionSide.SHORT,
                    volume=0,
                    available_volume=0,
                    cost_price=0,
                    market_value=0,
                    unrealized_pnl=0,
                    contract_multiplier=self._get_contract_size(symbol),
                )

            position = self.positions[short_key]

            if trade.side == Side.SHORT_OPEN:
                # 开空：增加空头持仓
                old_volume = position.volume
                old_cost = position.volume * position.cost_price
                new_cost = trade.volume * trade.price

                position.volume += trade.volume
                # 期货/加密货币T+0，立即可用
                position.available_volume += trade.volume
                # 批次台账（F9 2026-12-12）：空头开仓同样记账，平空时 FIFO 拆分平今/平昨
                if not hasattr(position, 'buy_dates'):
                    position.buy_dates = []
                position.buy_dates.append((self.context.get('current_dt'), trade.volume))

                if position.volume > 0:
                    position.cost_price = (old_cost + new_cost) / position.volume

                Log.logger.debug(f"[开空] {symbol}: volume={old_volume}->{position.volume}, cost_price={position.cost_price:.4f}")

            elif trade.side == Side.SHORT_CLOSE:
                # 平空：减少空头持仓
                sell_cost_price = position.cost_price  # 这里是开空均价

                position.volume -= trade.volume
                position.available_volume -= trade.volume
                # 批次台账 FIFO 消费（F9 2026-12-12）
                if getattr(position, 'buy_dates', None):
                    position.buy_dates, _ = _consume_lots_fifo(position.buy_dates, trade.volume)

                Log.logger.debug(f"[平空] {symbol}: volume -> {position.volume}, cost_price={position.cost_price:.4f}")

                # 浮点精度修复：持仓量极小时视为清零
                if position.volume < POSITION_DUST_THRESHOLD:
                    Log.logger.debug(f"[浮点清零] {short_key} 残留持仓 {position.volume:.2e} 视为清零")
                    del self.positions[short_key]
                    return sell_cost_price

                if position.volume <= 0:
                    del self.positions[short_key]
                    return sell_cost_price

            # 更新空头持仓市值和盈亏（使用 Position 模型方法）
            if short_key in self.positions and position.volume > 0:
                position.update_market_price(trade.price)

        return sell_cost_price
        
    def _update_account_sync(self, trade: Trade, total_cost: float, sell_cost_price: float = 0.0):
        """更新账户 - 同步版本

        Args:
            trade: 成交记录
            total_cost: 交易费用（手续费+税费）
            sell_cost_price: 卖出时的成本价（从_update_position_sync返回），用于准确计算已实现盈亏
        """
        if trade.side == Side.BUY:
            if self._uses_margin():
                # 保证金市场（期货/永续）：只扣除保证金+手续费
                margin = self._get_futures_margin(trade.symbol, trade.volume, trade.price)
                self.account.cash_available -= (margin + total_cost)
                self.account.margin_used += margin
            else:
                # 买入：减少现金，增加持仓市值
                self.account.cash_available -= (trade.amount + total_cost)
                self.account.market_value += trade.amount
        elif trade.side == Side.SELL:
            cost_price = sell_cost_price if sell_cost_price > 0 else self._get_cost_price(trade.symbol)
            if self._uses_margin():
                # 保证金市场：释放保证金 + 结算盈亏
                margin_released = self._get_futures_margin(trade.symbol, trade.volume, cost_price)
                contract_size = self._get_contract_size(trade.symbol)
                realized_pnl = (trade.price - cost_price) * trade.volume * contract_size - total_cost
                self.account.cash_available += (margin_released + realized_pnl)
                self.account.margin_used -= margin_released
            else:
                # 卖出：增加现金，减少持仓市值
                self.account.cash_available += (trade.amount - total_cost)
                self.account.market_value -= trade.amount
                realized_pnl = (trade.price - cost_price) * trade.volume - total_cost
            self.account.pnl_realized += realized_pnl
        elif trade.side == Side.SHORT_OPEN:
            if self._uses_margin():
                # 保证金市场：按合约乘数和保证金比例扣除保证金
                margin = self._get_futures_margin(trade.symbol, trade.volume, trade.price)
                self.account.cash_available -= (margin + total_cost)
                self.account.margin_used += margin
            else:
                # 其他市场：全额
                self.account.cash_available -= (trade.amount + total_cost)
                self.account.market_value += trade.amount
        elif trade.side == Side.SHORT_CLOSE:
            cost_price = sell_cost_price if sell_cost_price > 0 else self._get_cost_price(trade.symbol + SHORT_POSITION_SUFFIX)
            if self._uses_margin():
                # 保证金市场：释放保证金 + 结算盈亏
                margin_released = self._get_futures_margin(trade.symbol, trade.volume, cost_price)
                contract_size = self._get_contract_size(trade.symbol)
                realized_pnl = (cost_price - trade.price) * trade.volume * contract_size - total_cost
                self.account.cash_available += (margin_released + realized_pnl)
                self.account.margin_used -= margin_released
            else:
                # 平空：释放资金，计算盈亏
                self.account.cash_available += (trade.amount - total_cost)
                self.account.market_value -= trade.amount
                realized_pnl = (cost_price - trade.price) * trade.volume - total_cost
            self.account.pnl_realized += realized_pnl

        # 更新总资产
        self._update_account_value()
        
    def _get_cost_price(self, symbol: str) -> float:
        """获取持仓成本价"""
        if symbol in self.positions:
            return self.positions[symbol].cost_price
        return 0

    def check_futures_expiry(self):
        """检查期货合约是否到期/进入交割月，自动平仓

        通过市场适配器获取交割信息，在交割月或合约过期时自动平仓。
        仅对 cn_future 市场生效。
        """
        if not self._is_cn_future():
            return
        if not self.market_adapter:
            return
        if not hasattr(self.market_adapter, 'get_delivery_info'):
            return

        current_time = self.context.get('current_dt')
        if not current_time:
            return

        positions_to_close = []
        for pos_key, position in list(self.positions.items()):
            symbol = position.symbol
            try:
                delivery_info = self.market_adapter.get_delivery_info(symbol)
                natural_person_ban = delivery_info.get('natural_person_ban', {})
                is_banned = natural_person_ban.get('is_banned', False)
                reason = natural_person_ban.get('reason', '')

                if is_banned and ('过期' in reason or '交割月' in reason):
                    positions_to_close.append((pos_key, position, reason))
            except Exception as e:
                Log.logger.debug(f"检查合约到期 {symbol}: {e}")

        for pos_key, position, reason in positions_to_close:
            symbol = position.symbol
            volume = position.volume
            last_price = getattr(position, 'last_price', None) or position.cost_price

            if volume <= 0 or last_price <= 0:
                continue

            side = Side.SELL if position.position_side == PositionSide.LONG else Side.SHORT_CLOSE
            side_desc = "卖出" if side == Side.SELL else "平空"

            Log.logger.warning(
                f"[合约到期] {symbol} {reason}，自动{side_desc} {volume}手 @结算价{last_price:.2f}"
            )

            # 创建平仓交易记录并直接执行（绕过撮合，因为合约可能已无市场数据）
            trade = Trade(
                trade_id=f"expiry_{pos_key}_{int(current_time.timestamp())}",
                order_id=f"expiry_order_{pos_key}_{int(current_time.timestamp())}",
                account_id=self.context.get('account', {}).get('account_id', 'default'),
                symbol=symbol,
                side=side,
                volume=volume,
                price=last_price,
                amount=volume * last_price * position.contract_multiplier,
                commission=0,  # 到期平仓不收手续费
                tax=0,
                trade_time=current_time,
            )
            total_cost = 0.0

            # 先更新持仓，记录清仓前的unrealized_pnl
            position.update_market_price(last_price)
            sell_cost_price = self._update_position_sync(trade, total_cost)
            self._update_account_sync(trade, total_cost, sell_cost_price)

            # 确保已删除的持仓不再被后续计算引用
            # 注意：必须用 pos_key 而非 symbol，因为空头持仓的 key 是 "symbol_SHORT"
            if pos_key in self.positions:
                del self.positions[pos_key]

            # 强制重算账户价值，避免残留的unrealized_pnl影响
            self._update_account_value()

            Log.logger.info(
                f"[合约到期] {symbol} 已自动平仓: {volume}手 @ {last_price:.2f}"
            )

    def handle_corporate_action(self, event):
        """处理公司行为事件（分红、送股等）

        具有防重复处理机制，确保同一公司行为不会被重复处理。
        """
        try:
            # 获取公司行为信息（支持属性访问和字典访问）
            if hasattr(event, 'data') and event.data:
                action_type = event.data.get('action_type', '')
                symbol = event.data.get('symbol', '')
            else:
                action_type = getattr(event, 'action_type', '')
                symbol = getattr(event, 'symbol', '')

            if not symbol or not action_type:
                return

            # 获取除权除息日期（用于防重复检查）
            ex_date = None
            if hasattr(event, 'data') and event.data:
                ex_date = event.data.get('ex_date')
            if not ex_date and hasattr(event, 'event_time'):
                ex_date = event.event_time.date() if event.event_time else None

            # 创建唯一键进行防重复检查
            if ex_date:
                action_key = (symbol, str(ex_date), action_type)
                if action_key in self._processed_corporate_actions:
                    Log.logger.debug(f"公司行为已处理，跳过: {symbol} {action_type} {ex_date}")
                    return

            # 【F4 修复 2026-12-12】配股（rights）：回测不处理——视为放弃认购。显式告知，
            # 且不计入防重复集合（原实现落入下方 gate 却无处理分支：既不处理、无日志，
            # 还被标「已处理」）。
            if action_type == 'rights':
                if symbol in self.positions:
                    data = event.data if (hasattr(event, 'data') and event.data) else event
                    ratio = (data.get('rights_ratio', 0) if hasattr(data, 'get')
                             else getattr(data, 'rights_ratio', 0))
                    price = (data.get('rights_price', 0) if hasattr(data, 'get')
                             else getattr(data, 'rights_price', 0))
                    Log.logger.info(
                        f"[公司行为] {symbol} 配股不处理（回测视为放弃认购）: "
                        f"每10股配{float(ratio or 0) * 10:.0f}股 配股价{float(price or 0):.2f} "
                        f"除权除息日{ex_date or '--'}")
                return

            # 处理除权除息（gate 须含 dividend_bonus：混合事件——2026-10-30
            # v17 实锤，内层 elif 分派已补但外层 gate 漏放行曾致静默跳过）
            if action_type in ['dividend', 'bonus', 'split', 'dividend_bonus']:
                if symbol not in self.positions:
                    return

                position = self.positions[symbol]

                # 处理分红
                if action_type == 'dividend':
                    self._handle_dividend(event, position, symbol)

                # 处理送股
                elif action_type == 'bonus':
                    self._handle_bonus(event, position, symbol)

                # 处理拆股
                elif action_type == 'split':
                    self._handle_split(event, position, symbol)

                # 混合事件（现金分红+送转，2026-10-30 v17 探针实锤补齐）：
                # event_center 对 dividend_per_share>0 且 bonus_ratio>0 生成
                # action_type='dividend_bonus' 单事件——此前不匹配任何分支，
                # 整条事件被静默跳过（分红送股双丢失）。顺序：先现金后送转
                # （成本先减派现再按扩股摊薄，与除权参考价算法一致）。
                elif action_type == 'dividend_bonus':
                    self._handle_dividend(event, position, symbol)
                    self._handle_bonus(event, position, symbol)

                # 更新持仓市值（公司行为后需要重新计算）
                # 获取当前价格重新计算市值
                current_price = self._get_last_price(symbol)
                if current_price and current_price > 0:
                    position.market_value = position.volume * current_price
                    position.last_price = current_price
                    position.unrealized_pnl = (current_price - position.cost_price) * position.volume

                # 更新账户总资产
                self._update_account_value()

                # 记录已处理的公司行为
                if ex_date:
                    action_key = (symbol, str(ex_date), action_type)
                    self._processed_corporate_actions.add(action_key)

        except UserFacingError:
            raise   # 【v20 B174】行情文件读不出来：不能再往下算
        except Exception as e:
            Log.logger.error(f"处理公司行为事件失败: {e}")
            import traceback
            traceback.print_exc()

    def _handle_dividend(self, event, position, symbol):
        """处理分红事件（含除息处理）"""
        # 获取数据
        if hasattr(event, 'data') and event.data:
            dividend_per_share = event.data.get('dividend_per_share', 0)
            tax_rate = event.data.get('tax_rate', 0.10)
        else:
            dividend_per_share = getattr(event, 'dividend_per_share', 0)
            tax_rate = getattr(event, 'tax_rate', 0.10)

        # 【R2-03 全面测试第二轮 2026-12-20】分红 / 税率必须是有限数：NaN 的 `<= 0` 恒假，
        # 曾让现金变成 NaN、成本价被 max(0, x−NaN) 清零；inf 则现金变 inf。
        if not _is_finite_number(dividend_per_share) or dividend_per_share <= 0:
            if not (isinstance(dividend_per_share, (int, float)) and dividend_per_share == 0):
                Log.logger.warning(f"[公司行为] {symbol} 分红事件数值无效({dividend_per_share!r})，忽略")
            return
        if not _is_finite_number(tax_rate) or tax_rate < 0 or tax_rate > 1:
            Log.logger.warning(f"[公司行为] {symbol} 分红税率无效({tax_rate!r})，按默认 10% 计")
            tax_rate = 0.10

        dividend_amount = position.volume * dividend_per_share
        after_tax = dividend_amount * (1 - tax_rate)

        # 记录除息前成本
        old_cost_price = position.cost_price

        # 增加现金
        self.account.cash_available += after_tax

        # 除息处理：降低持仓成本价
        # 每股分红导致每股成本降低
        new_cost_price = max(0, old_cost_price - dividend_per_share)
        position.cost_price = new_cost_price

        Log.logger.info(f"[公司行为] {symbol} 分红: 每股{dividend_per_share:.4f}元, "
                       f"税率{tax_rate:.0%}, 实得{after_tax:.2f}元, "
                       f"除息: 成本{old_cost_price:.4f}→{new_cost_price:.4f}")

    def _handle_bonus(self, event, position, symbol):
        """处理送股事件"""
        if hasattr(event, 'data') and event.data:
            bonus_ratio = event.data.get('bonus_ratio', 0)
        else:
            bonus_ratio = getattr(event, 'bonus_ratio', 0)

        # 【R2-03】送股比例必须是有限正数（NaN/inf 的 `<= 0` 恒假，int(volume×NaN) 抛异常被分派器吞掉）
        if not _is_finite_number(bonus_ratio) or bonus_ratio <= 0:
            if not (isinstance(bonus_ratio, (int, float)) and bonus_ratio == 0):
                Log.logger.warning(f"[公司行为] {symbol} 送股比例无效({bonus_ratio!r})，忽略")
            return

        bonus_shares = int(position.volume * bonus_ratio)
        if bonus_shares > 0:
            # 2026-10-30 修复（v17 探针实锤）：去掉 //100 整手截断——A股送股零股
            # 照发照登（10送4 持 100 股到账 104 股，零股 4 股可卖出）。原实现
            # (bonus_shares // 100) * 100 把不足整手的送股全部丢弃（100 股送 4
            # → 0 股入账，v17_bonus 002984.SZ 2024-04-19 实证）。送股路径此前
            # 零测试（coverage P0-4），无既有基线锚定旧行为。
            old_volume = position.volume
            position.volume += bonus_shares
            position.available_volume += bonus_shares

            # 调整成本价（送股后成本降低）
            if position.volume > 0:
                position.cost_price = position.cost_price * old_volume / position.volume

            Log.logger.info(f"[公司行为] {symbol} 送股: 比例{bonus_ratio:.2f}, "
                           f"持仓{old_volume}→{position.volume}股, "
                           f"新成本{position.cost_price:.4f}")

    def _handle_split(self, event, position, symbol):
        """处理拆股事件"""
        if hasattr(event, 'data') and event.data:
            split_ratio = event.data.get('split_ratio', 1)
        else:
            split_ratio = getattr(event, 'split_ratio', 1)

        # 【R2-03】拆股比例必须是有限正数（NaN/inf 抛异常被分派器吞掉，且 `<= 0` 恒假）
        if not _is_finite_number(split_ratio) or split_ratio <= 0 or split_ratio == 1:
            if not (isinstance(split_ratio, (int, float)) and split_ratio in (0, 1)):
                Log.logger.warning(f"[公司行为] {symbol} 拆股比例无效({split_ratio!r})，忽略")
            return

        old_volume = position.volume
        if old_volume <= 0:
            return
        old_available = position.available_volume
        new_volume = int(old_volume * split_ratio)
        if new_volume <= 0:
            return
        actual_ratio = new_volume / old_volume

        position.volume = new_volume
        # 【R2-02 全面测试第二轮 2026-12-20】可用量按同一比例缩放，而不是直接设成新股数——
        # 原实现让当日买入的 T+1 冻结股拆股后立即可卖，且批次台账不缩放，次日盘前解冻
        # 把「原股数」再加一遍（持仓 200、可用 300），能卖出凭空多出的股数。
        position.available_volume = int(round(old_available * actual_ratio))
        position.cost_price = position.cost_price / actual_ratio
        lots = getattr(position, 'buy_dates', None)
        if lots:
            position.buy_dates = [(buy_time, buy_volume * actual_ratio) for buy_time, buy_volume in lots]

        Log.logger.info(f"[公司行为] {symbol} 拆股: 比例{split_ratio:.2f}, "
                       f"持仓{old_volume}→{new_volume}股, "
                       f"新成本{position.cost_price:.4f}")

