# -*- coding: utf-8 -*-
"""unitrader 执行通道层（Mode C）。

接口层兼容验证阶段：实盘通道只定义接口与注册表（未装 SDK/未配凭证时
抛 ChannelNotAvailable，不真实盘）；PaperChannel 为接口的本地模拟实现
（数据回放 + 当日收盘撮合），用于验证「回测策略零改动切换通道」的同构性。

四实盘通道规划（接口已定型，实装待通道 SDK 与账户授权）：
- qmt    A股/基金/可转债（xtquant，miniQMT 客户端）
- ctp    期货（CTP API，TThostFtdc）
- binance crypto 现货/合约（REST + WebSocket）
- ibkr   全球股票/期权（ib_insync / TWS API）
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, List, Optional


class ChannelNotAvailable(RuntimeError):
    """通道 SDK 未安装或未配置凭证（接口层兼容验证阶段的预期行为）。"""


def map_side(side) -> tuple:
    """finhack Side（四值混合编码）→ unitrader (side, position_effect) 正交分解。

    两侧编码差异（2026-10-29 对 /data/code/unitrader 实码比对，详见
    artifacts/unitrader-interface-compat.md）：
      finhack:   BUY/SELL/SHORT_OPEN/SHORT_CLOSE（方向+开平混合一个枚举）
      unitrader: Side(BUY/SELL) × PositionEffect(OPEN/CLOSE/CLOSETODAY/CLOSEYESTERDAY)
    映射四规则（无信息损失；平今 CLOSETODAY/平昨细分由通道层按交易所规则补充，
    如上期所平今免费品种）：
      BUY → (BUY, OPEN)；SELL → (SELL, CLOSE)
      SHORT_OPEN → (SELL, OPEN)；SHORT_CLOSE → (BUY, CLOSE)
    """
    s = str(getattr(side, 'value', side)).upper()
    if s == 'BUY':
        return 'BUY', 'OPEN'
    if s == 'SELL':
        return 'SELL', 'CLOSE'
    if s == 'SHORT_OPEN':
        return 'SELL', 'OPEN'
    if s == 'SHORT_CLOSE':
        return 'BUY', 'CLOSE'
    raise ValueError(f"未知 side: {side!r}（期望 BUY/SELL/SHORT_OPEN/SHORT_CLOSE）")


class ExecutionChannel(ABC):
    """实盘/模拟执行通道接口（六域能力）。

    实盘通道实现本接口后，UnitraderHost 的策略 23-API 面零改动切换
    （对账流水线可对 paper 与实盘通道做成交流 diff——实盘接通后的
    一致性回归手段）。
    """

    name: str = 'base'

    # ---- 连接与订阅 ----
    @abstractmethod
    def connect(self, config: Dict[str, Any]) -> None:
        """建立连接（凭证/地址由平台保险库注入 config，绝不落盘）。"""

    @abstractmethod
    def subscribe_market(self, codes: List[str], freq: str = '1d') -> None:
        """订阅行情（驱动 on_market_data 事件泵）。"""

    # ---- 交易 ----
    @abstractmethod
    def place_order(self, symbol: str, side: str, volume: float,
                    price: Optional[float] = None,
                    order_type: str = 'MARKET',
                    position_effect: Optional[str] = None,
                    client_order_id: Optional[str] = None,
                    **kw) -> Optional[str]:
        """下单，返回通道侧 order_id。

        签名对齐 unitrader BaseAdapter.place_order（2026-10-29 实码比对）：
        - side 接受 finhack 四值（BUY/SELL/SHORT_OPEN/SHORT_CLOSE），
          实现方经 map_side() 归一为 unitrader (side, position_effect)；
        - order_type 显式化（LIMIT/MARKET/BEST_PRICE/FIVE_LEVEL_PRICE，
          与 unitrader OrderType 枚举同名同义；price 给定且未显式指定时
          默认 LIMIT）；
        - position_effect 显式开平仓（None 时由 side 映射推导）；
        - client_order_id 幂等键（透传至 unitrader；None 时通道自生成）。
        """

    @abstractmethod
    def cancel_order(self, order_id: str) -> bool:
        """撤单。"""

    @abstractmethod
    def get_order_status(self, order_id: str) -> Dict[str, Any]:
        """查单（status/volume/filled/avg_price）。"""

    # ---- 账户 ----
    @abstractmethod
    def get_positions(self) -> List[Dict[str, Any]]:
        """持仓列表（symbol/volume/available/cost）。"""

    @abstractmethod
    def get_account(self) -> Dict[str, Any]:
        """资金（cash/available/market_value/total）。"""

    # ---- 事件回调（实现方在事件泵里调用）----
    def on_event(self, kind: str, payload: Dict[str, Any]) -> None:
        """默认空实现；宿主运行期注入回调。"""


class _StubChannel(ExecutionChannel):
    """实盘通道接口占位：接口签名已定型，SDK 未装/凭证未配即抛错。"""

    sdk_hint = ''

    def __init__(self):
        self._cb: Optional[Callable] = None

    def connect(self, config: Dict[str, Any]) -> None:
        raise ChannelNotAvailable(
            f"通道 {self.name} 未实装（{self.sdk_hint}）。"
            "接口层兼容验证请使用 channel=paper。")

    def subscribe_market(self, codes, freq='1d'):
        raise ChannelNotAvailable(f"通道 {self.name} 未实装")

    def place_order(self, symbol, side, volume, price=None, order_type='MARKET',
                    position_effect=None, client_order_id=None, **kw):
        raise ChannelNotAvailable(f"通道 {self.name} 未实装")

    def cancel_order(self, order_id):
        raise ChannelNotAvailable(f"通道 {self.name} 未实装")

    def get_order_status(self, order_id):
        raise ChannelNotAvailable(f"通道 {self.name} 未实装")

    def get_positions(self):
        raise ChannelNotAvailable(f"通道 {self.name} 未实装")

    def get_account(self):
        raise ChannelNotAvailable(f"通道 {self.name} 未实装")


class QmtChannel(_StubChannel):
    name = 'qmt'
    sdk_hint = 'xtquant（miniQMT 客户端）'


class CtpChannel(_StubChannel):
    name = 'ctp'
    sdk_hint = 'CTP API（TThostFtdc 动态库）'


class BinanceChannel(_StubChannel):
    name = 'binance'
    sdk_hint = 'binance-connector / 官方 REST+WS'


class IbkrChannel(_StubChannel):
    name = 'ibkr'
    sdk_hint = 'ib_insync（TWS/IB Gateway）'


# ============================================================
# Paper 通道：接口的本地模拟实现（数据回放 + 当日收盘撮合）
# ============================================================

class PaperChannel(ExecutionChannel):
    """paper 模拟通道——与实盘通道同接口，成交按回放行情模拟。

    撮合语义（对账公共交集口径）：市价单当日收盘价成交、无限量约束、
    零费用、无 T+1（差异进 compare 白名单）。账本本地维护，收ostro
    成交流/权益曲线由宿主回收为 VendorResult。
    """

    name = 'paper'

    def __init__(self, cash: float = 1_000_000.0):
        self.cash = float(cash)
        self.available = float(cash)
        self.market_value = 0.0
        self.positions: Dict[str, Dict[str, Any]] = {}
        self.orders: Dict[str, Dict[str, Any]] = {}
        self.fills: List[Dict[str, Any]] = []
        self._order_seq = 0
        self._cb: Optional[Callable] = None
        self._last_price: Dict[str, float] = {}

    # ---- 连接与订阅（paper：本地即连接）----
    def connect(self, config: Dict[str, Any]) -> None:
        if config.get('cash'):
            self.cash = self.available = float(config['cash'])

    def subscribe_market(self, codes, freq='1d') -> None:
        pass  # 数据由宿主回放推送（on_bar_price）

    # ---- 交易 ----
    def place_order(self, symbol: str, side: str, volume: float,
                    price: Optional[float] = None,
                    order_type: str = 'MARKET',
                    position_effect: Optional[str] = None,
                    client_order_id: Optional[str] = None,
                    **kw) -> Optional[str]:
        # finhack 四值 side → unitrader 正交分解归一（SHORT_OPEN→SELL+OPEN 等）。
        # paper 为股票语义：SHORT_OPEN 归一为 SELL 后走持仓校验（无券拒单），
        # 与「无融券的实盘账户」同语义；期货空仓账本待期货通道实装。
        side_u, pe = map_side(side)
        if position_effect is not None:
            pe = str(getattr(position_effect, 'value', position_effect)).upper()
        ot = str(order_type).upper()
        if ot == 'MARKET' and price is not None:
            ot = 'LIMIT'  # 带价默认限价（与 unitrader 限价单必填 price 对齐）
        vol = abs(float(volume))
        if vol <= 0:
            return None
        px = float(price) if price else self._last_price.get(symbol, 0.0)
        if px <= 0:
            return None  # 无行情快照（与实盘「行情未就绪拒单」同语义）
        self._order_seq += 1
        oid = client_order_id or f"ut-{self._order_seq:06d}"
        if oid in self.orders:
            self._order_seq += 1
            oid = f"ut-{self._order_seq:06d}"  # 幂等键冲突时退自生成（不覆盖既有单）
        cost = px * vol
        # 前端校验：买入需资金、卖出需持仓（与实盘通道一致）
        base = symbol.split('_')[0]
        if side_u == 'BUY' and cost > self.available + 1e-9:
            self.orders[oid] = {'order_id': oid, 'symbol': symbol, 'side': side_u,
                                'volume': vol, 'price': px, 'status': 'REJECTED',
                                'position_effect': pe, 'order_type': ot,
                                'client_order_id': client_order_id,
                                'reason': '资金不足'}
            return oid
        if side_u == 'SELL':
            pos = self.positions.get(base)
            if not pos or pos['available'] < vol - 1e-9:
                self.orders[oid] = {'order_id': oid, 'symbol': symbol, 'side': side_u,
                                    'volume': vol, 'price': px, 'status': 'REJECTED',
                                    'position_effect': pe, 'order_type': ot,
                                    'client_order_id': client_order_id,
                                    'reason': '持仓不足'}
                return oid
        self.orders[oid] = {'order_id': oid, 'symbol': symbol, 'side': side_u,
                            'volume': vol, 'price': px, 'status': 'FILLED',
                            'position_effect': pe, 'order_type': ot,
                            'client_order_id': client_order_id}
        self._settle(oid, symbol, side_u, vol, px)
        return oid

    def cancel_order(self, order_id: str) -> bool:
        o = self.orders.get(order_id)
        if o and o['status'] in ('PENDING', 'NEW'):
            o['status'] = 'CANCELLED'
            return True
        return False

    def get_order_status(self, order_id: str) -> Dict[str, Any]:
        return dict(self.orders.get(order_id) or {'status': 'NOT_FOUND'})

    # ---- 账户 ----
    def get_positions(self) -> List[Dict[str, Any]]:
        return [dict(v, symbol=k) for k, v in self.positions.items() if v['volume'] > 0]

    def get_account(self) -> Dict[str, Any]:
        return {'cash': self.cash, 'available': self.available,
                'market_value': self.market_value,
                'total': self.cash + self.market_value}

    # ---- 回放驱动（宿主调用）----
    def on_bar_price(self, symbol: str, price: float) -> None:
        """宿主回放行情：更新最新价快照 + 持仓市值。"""
        self._last_price[symbol] = float(price)
        base = symbol.split('_')[0]
        pos = self.positions.get(base)
        if pos:
            pos['last_price'] = float(price)
        self._mark()

    def _settle(self, oid: str, symbol: str, side: str, vol: float, px: float) -> None:
        base = symbol.split('_')[0]
        pos = self.positions.setdefault(
            base, {'volume': 0.0, 'available': 0.0, 'cost_price': 0.0, 'last_price': px})
        if side == 'BUY':
            avg = ((pos['cost_price'] * pos['volume'] + px * vol)
                   / (pos['volume'] + vol)) if pos['volume'] + vol else px
            pos['cost_price'] = avg
            pos['volume'] += vol
            pos['available'] += vol
            self.cash -= px * vol
            self.available -= px * vol
        else:
            pos['volume'] -= vol
            pos['available'] -= vol
            self.cash += px * vol
            self.available += px * vol
        self.fills.append({'order_id': oid, 'symbol': base, 'side': side,
                           'price': px, 'volume': vol,
                           'commission': 0.0, 'tax': 0.0})
        self._mark()

    def _mark(self) -> None:
        mv = sum(p['volume'] * p.get('last_price', p['cost_price'])
                 for p in self.positions.values())
        self.market_value = float(mv)


# ============================================================
# unitrader HTTP 通道：直连 unitrader 服务 REST API（方案 B，2026-10-29 实测落地）
# ============================================================

class UnitraderHTTPChannel(ExecutionChannel):
    """直连 unitrader 服务（http://host:port）的实盘/模拟执行通道。

    实测依据（2026-10-29 binance_spot 通道 1 USDT 全流程闭环）：
    - POST /api/v1/orders 下单（请求体 OrderRequest：adapter_id/symbol/side/
      order_type/volume/price/position_effect/client_order_id）
    - POST /api/v1/orders/cancel 撤单；GET /api/v1/accounts/{adapter_id}
      [/positions|/orders|/trades] 查询
    - 已知数据缺口（对接层已处理/绕开）：avg_fill_price 恒 0.0（以 get_trades
      的成交价为准）；错误响应 {error_code:500,...} 结构；NOTIONAL/LOT_SIZE
      过滤器在交易所侧拒单（错误透传）
    - 代理/连接由 unitrader 服务侧负责（binance 链路 socks5h 间歇性 40%
      成功率需服务侧重试 ≥10 次——adapter_retry 配置）
    """

    name = 'http'

    def __init__(self, base_url: str = 'http://localhost:8000',
                 adapter_id: str = '', timeout: float = 15.0):
        import requests
        self._requests = requests
        self.base_url = base_url.rstrip('/')
        self.adapter_id = adapter_id
        self.timeout = timeout
        self._cb: Optional[Callable] = None

    # ---- 连接与订阅 ----
    def connect(self, config: Dict[str, Any]) -> None:
        cfg = config or {}
        self.base_url = cfg.get('base_url', self.base_url).rstrip('/')
        self.adapter_id = cfg.get('adapter_id', self.adapter_id)
        r = self._requests.get(f"{self.base_url}/api/v1/adapters",
                               timeout=self.timeout)
        r.raise_for_status()
        adapters = {a['id']: a for a in r.json().get('adapters', [])}
        info = adapters.get(self.adapter_id)
        if info is None:
            raise ChannelNotAvailable(
                f"适配器 {self.adapter_id!r} 不在 unitrader 服务 "
                f"({self.base_url}) 的已加载列表；可用: {sorted(adapters)}")
        if not info.get('connected'):
            raise ChannelNotAvailable(
                f"适配器 {self.adapter_id} 未连接（connected=false）")

    def subscribe_market(self, codes, freq='1d') -> None:
        pass  # 行情回放走 finhack 数据底座（Mode C：unitrader 只做执行域）

    # ---- 交易 ----
    def place_order(self, symbol: str, side: str, volume: float,
                    price: Optional[float] = None,
                    order_type: str = 'MARKET',
                    position_effect: Optional[str] = None,
                    client_order_id: Optional[str] = None,
                    **kw) -> Optional[str]:
        side_u, pe = map_side(side)
        if position_effect is not None:
            pe = str(getattr(position_effect, 'value', position_effect)).upper()
        ot = str(order_type).upper()
        if ot == 'MARKET' and price is not None:
            ot = 'LIMIT'
        body = {'adapter_id': self.adapter_id, 'symbol': symbol,
                'side': side_u, 'order_type': ot,
                'volume': float(abs(volume))}
        if price is not None:
            body['price'] = float(price)
        if pe:
            body['position_effect'] = pe
        if client_order_id:
            body['client_order_id'] = client_order_id
        r = self._requests.post(f"{self.base_url}/api/v1/orders",
                                json=body, timeout=self.timeout)
        data = r.json() if r.headers.get('content-type', '').startswith('application/json') else {}
        if r.status_code != 200 or data.get('error_code'):
            # 交易所/服务侧错误透传（含 NOTIONAL/LOT_SIZE 过滤器拒单）
            raise RuntimeError(f"[ut-http] 下单失败: {data.get('error_details') or r.text[:200]}")
        oid = data.get('order_id')
        if self._cb:
            self._cb('on_order_update', data)
        return oid

    def cancel_order(self, order_id: str) -> bool:
        r = self._requests.post(f"{self.base_url}/api/v1/orders/cancel",
                                json={'adapter_id': self.adapter_id,
                                      'order_id': order_id},
                                timeout=self.timeout)
        return bool(r.json().get('success'))

    def get_order_status(self, order_id: str) -> Dict[str, Any]:
        """查单。注意：默认读 Redis 缓存（30s 刷新）——新挂单最长 30s 盲窗
        （实测复现：挂单后立即查 NOT_FOUND）；refresh=True 强制回源但会
        走 binance 链路（间歇性 40% 成功率，易超时）。"""
        r = self._requests.get(
            f"{self.base_url}/api/v1/accounts/{self.adapter_id}/orders",
            params={'refresh': 'true', 'limit': 200},
            timeout=self.timeout)
        r.raise_for_status()
        for o in r.json().get('orders', []):
            if str(o.get('order_id')) == str(order_id):
                return {'status': o.get('status'),
                        'volume': o.get('volume'),
                        'filled_volume': o.get('filled_volume'),
                        'avg_fill_price': o.get('avg_fill_price') or 0.0}
        return {'status': 'NOT_FOUND'}

    # ---- 账户 ----
    def get_positions(self) -> List[Dict[str, Any]]:
        r = self._requests.get(
            f"{self.base_url}/api/v1/accounts/{self.adapter_id}/positions",
            timeout=self.timeout)
        r.raise_for_status()
        out = []
        for p in r.json().get('positions', []):
            out.append({'symbol': p.get('symbol'), 'volume': p.get('volume'),
                        'available': p.get('available_volume'),
                        'cost_price': p.get('cost_price'),
                        'position_side': p.get('position_side'),
                        'market_value': p.get('market_value')})
        return out

    def get_account(self) -> Dict[str, Any]:
        r = self._requests.get(
            f"{self.base_url}/api/v1/accounts/{self.adapter_id}",
            timeout=self.timeout)
        r.raise_for_status()
        a = r.json()
        return {'cash': a.get('cash_available'),
                'available': a.get('cash_available'),
                'market_value': a.get('market_value'),
                'total': a.get('total_assets'),
                'currency': a.get('currency')}

    def on_event(self, kind: str, payload: Dict[str, Any]) -> None:
        if self._cb:
            self._cb(kind, payload)


# 通道注册表（--vendor=unitrader channel=<name>）
CHANNELS: Dict[str, type] = {
    'paper': PaperChannel,
    'http': UnitraderHTTPChannel,
    'qmt': QmtChannel,
    'ctp': CtpChannel,
    'binance': BinanceChannel,
    'ibkr': IbkrChannel,
}


def get_channel(name: str, **kw) -> ExecutionChannel:
    cls = CHANNELS.get(name)
    if cls is None:
        raise ValueError(f"未知通道 {name}；可用: {sorted(CHANNELS)}")
    return cls(**kw)
