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

import math
import time
from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, List, Optional


class ChannelNotAvailable(RuntimeError):
    """通道 SDK 未安装或未配置凭证（接口层兼容验证阶段的预期行为）。"""


def _finite_pos(v) -> Optional[float]:
    """有限正数 → float；NaN / inf / 0 / 负数 / 非数值 → None（网关入参守卫共用）。"""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) and f > 0 else None


def _abs_finite_pos(v) -> Optional[float]:
    """|v| 为有限正数 → float；否则 None（沿用既有「负量按绝对值」语义）。"""
    try:
        f = abs(float(v))
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) and f > 0 else None


def _finite_nonneg(v) -> float:
    """有限非负 → float；否则 0.0（成交量：NaN / inf / 负数 / 非数值按无成交处理）。"""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return 0.0
    return f if math.isfinite(f) and f >= 0 else 0.0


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

    # ---- 日/bar 回放钩子（M8：宿主回放泵驱动；默认空实现，实盘通道由
    #      真实行情/时间泵对应调用，策略侧接口不变）----
    def on_clock(self, dt) -> None:
        """宿主时钟推进（调度任务执行前设置，供通道时间戳留痕）。"""

    def on_day_start(self, date) -> None:
        """回放日开始（bar_replay 撮合的日界）。"""

    def on_bar(self, symbol: str, bar_time, open_: float, high: float,
               low: float, close: float, volume: float) -> None:
        """宿主回放单根 bar（bar_replay 撮合驱动；默认退化为最新价快照）。"""

    def on_day_end(self, date) -> None:
        """回放日结束（未成交 DAY 单的日终处理）。"""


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

def paper_chan_cfg(args, cash, match_mode: str) -> dict:
    """paper 通道 connect 配置（纯函数，可测）。

    【fulltest-r2 N-2】原装配写法 float(g(k, d) or d) 把显式 0 静默换成默认：
    open_commission=0 / min_commission=0 / close_tax=0 / vol_ratio=0 全部失效
    （与上一班「cash=0 被换成默认百万」同类）。现在仅 None 取默认；显式值
    （含 0）原样传入，合法性由 PaperChannel.connect 的硬闸判定并清晰报错。
    """
    def num(key, default):
        v = getattr(args, key, None)
        return default if v is None else float(v)
    fees_switch = getattr(args, 'paper_fees', None)
    return {
        'cash': cash, 'match_mode': match_mode,
        'slip_type': getattr(args, 'slip_type', None) or 'pricerelated',
        'slip_value': num('slip_value', 0.001),
        'vol_ratio': num('vol_ratio', 0.15),
        'fees': {
            'enabled': (str(fees_switch).lower() == 'on'
                        if fees_switch is not None else match_mode == 'bar_replay'),
            'commission': num('open_commission', 0.0003),
            'min_commission': num('min_commission', 5.0),
            'stamp_tax': num('close_tax', 0.001),
        },
    }


class PaperChannel(ExecutionChannel):
    """paper 模拟通道——与实盘通道同接口，成交按回放行情模拟。

    撮合模式（connect config: match_mode）：
      legacy     当日已知收盘价立即成交、零费用、无滑点/量比/T+1（接口
                 同构验证语义；对账差异进 compare 白名单）。
      bar_replay M8-3 摩擦暴露：T 日下单 → T+1 起逐 bar 回放撮合；
                 市价单 bar 开盘价成交、限价单按 bar 高低价判定触达；
                 单 bar 量比上限（vol_ratio，默认 0.15 与回测同参）部分成交；
                 撮合时资金/持仓不足按可用量截量（0 则撤单）；日终未成交撤单；
                 滑点/费用与回测同源（slippage.apply_slippage 同公式同参数）。

    三张表留痕（M8-1b）：attach_ledger 后，订单状态迁移/成交在撮合处埋点
    写 orders/fills/snapshots（data/paper/{run_id}/），策略侧接口零改动。
    schema 见 finhack/docs/模拟盘三张表schema.md。
    """

    name = 'paper'

    def __init__(self, cash: float = 1_000_000.0):
        import math
        # 【fulltest 2026-12-20 M-1】构造路径同样硬闸（connect 校验只覆盖 config 注入路径：
        # 修后探针显示 PaperChannel(cash=nan / -5) 仍可把 NaN/负现金带进账本）。
        if isinstance(cash, bool) or not (isinstance(cash, (int, float))
                                          and math.isfinite(cash) and cash > 0):
            raise ValueError(f'paper cash 非法：{cash!r}（须为有限正数）')
        self.cash = float(cash)
        self.available = float(cash)
        self.market_value = 0.0
        self.positions: Dict[str, Dict[str, Any]] = {}
        self.orders: Dict[str, Dict[str, Any]] = {}
        self.fills: List[Dict[str, Any]] = []
        self._order_seq = 0
        self._cb: Optional[Callable] = None
        self._last_price: Dict[str, float] = {}
        # ---- M8：撮合模式与参数（connect 注入）----
        self.match_mode = 'legacy'
        self.slip_type = 'none'
        self.slip_value = 0.0
        self.vol_ratio = 0.15
        self.fees: Dict[str, Any] = {'enabled': False, 'commission': 0.0003,
                                     'min_commission': 5.0, 'stamp_tax': 0.001}
        self.ledger = None            # PaperLedger（attach 后启用留痕）
        self._current_day = None      # bar_replay 日界（date）
        self._clock = None            # 宿主时钟（下单时间戳）

    # ---- 连接与订阅（paper：本地即连接）----
    _MATCH_MODES = ('legacy', 'bar_replay')
    _SLIP_TYPES = ('none', 'pricerelated', 'fixed')

    def connect(self, config: Dict[str, Any]) -> None:
        cfg = config or {}
        import math
        # ---- 配置校验：配置错必须当场报错，不能静默退化（合并整理：m8-owner 的 M-1 硬闸 与 m9-gw 的白名单取并集）----
        # 此前 match_mode 拼错（如 bar_repalys）静默落 legacy（零费用零滑点无 T+1）、slip_type 拼错静默不滑点、
        # vol_ratio=NaN / ≤0 使截量失效或永不成交、cash=NaN 让整本账变 NaN、cash=0 被 `if config.get('cash')` 当缺省忽略（沿用 100 万）。
        # 【合并整理班取舍，待用户裁决】cash：m8 拒绝 cash=0，m9 让显式 cash=0 生效（= 0 购买力）——这里取 m9（忠于用户输入）；
        # vol_ratio 取 m8 的 (0, 1]（成交量占比不可能 >1）；pricerelated 滑点取 m8 的 [0, 1)。
        raw_mode = cfg.get('match_mode', 'legacy')
        mode = str(raw_mode or 'legacy').strip().lower()
        if mode not in self._MATCH_MODES:
            raise ValueError(f"[paper] 未知 match_mode={raw_mode!r}；可用: {list(self._MATCH_MODES)}")
        raw_slip = cfg.get('slip_type', 'pricerelated')
        slip_type = str(raw_slip or 'none').strip().lower()
        if slip_type not in self._SLIP_TYPES:
            raise ValueError(f"[paper] 未知 slip_type={raw_slip!r}；可用: {list(self._SLIP_TYPES)}")
        vol_ratio = _finite_pos(cfg.get('vol_ratio', self.vol_ratio))
        if vol_ratio is None or vol_ratio > 1:
            raise ValueError(f"[paper] vol_ratio 须为有限数且在 (0, 1] 内: {cfg.get('vol_ratio')!r}")
        slip_value = float(cfg.get('slip_value', 0.001))
        if slip_type == 'pricerelated':
            slip_ok = math.isfinite(slip_value) and 0 <= slip_value < 1
        else:  # fixed 等：绝对量，只要求有限且非负
            slip_ok = math.isfinite(slip_value) and slip_value >= 0
        if not slip_ok:
            raise ValueError(f"[paper] slip_value 非法：{slip_value!r}（{slip_type} 下须为有限非负数，pricerelated 另需 <1）")
        cash_f = None
        if cfg.get('cash') is not None:
            try:
                cash_f = float(cfg.get('cash'))
            except (TypeError, ValueError):
                cash_f = None
            if cash_f is None or not math.isfinite(cash_f) or cash_f < 0:
                raise ValueError(f"[paper] cash 须为有限非负数: {cfg.get('cash')!r}")
        # ---- 校验全过才落状态（不留半更新）----
        if cash_f is not None:
            self.cash = self.available = cash_f
        self.match_mode = mode
        self.vol_ratio = vol_ratio
        if mode == 'bar_replay':
            # 滑点/费用与回测同参同源：默认 pricerelated 0.001
            # （= trade_center._apply_slippage 引擎默认），费用默认开启
            # （佣金万3最低5元 + 卖出印花税千1，与 trader.conf 同参）
            self.slip_type = slip_type
            self.slip_value = slip_value
            fees = dict(cfg.get('fees') or {})
            fees_enabled = bool(fees.pop('enabled', True))
            self.fees.update(fees)
            self.fees['enabled'] = fees_enabled
        else:
            # legacy 保持零摩擦语义（可显式开费用，供对账实验）
            self.slip_type, self.slip_value = 'none', 0.0
            fees = dict(cfg.get('fees') or {})
            fees_enabled = bool(fees.pop('enabled', False))
            self.fees.update(fees)
            self.fees['enabled'] = fees_enabled
        # 【fulltest-r2 N-1】费用参数硬闸（上轮 M-1 的同类入口）：负印花税=卖出凭空生钱、NaN 污染账本
        for k_, hi in (('commission', 1.0), ('stamp_tax', 1.0), ('min_commission', None)):
            v_ = self.fees.get(k_)
            v_ = float(v_) if v_ is not None else 0.0
            if not (math.isfinite(v_) and v_ >= 0 and (hi is None or v_ < hi)):
                raise ValueError(f'paper 费用参数非法：{k_}={v_!r}（须为有限非负数，费率另需 <1）')

    def attach_ledger(self, ledger) -> None:
        """挂载三张表账本（UnitraderTrader 装配；策略无感知）。"""
        self.ledger = ledger

    def subscribe_market(self, codes, freq='1d') -> None:
        pass  # 数据由宿主回放推送（on_bar_price / on_bar）

    # ---- 内部工具 ----
    def _now_iso(self) -> str:
        if self._clock is not None:
            try:
                return str(self._clock)
            except Exception:
                pass
        from datetime import datetime
        return datetime.now().isoformat(timespec='seconds')

    def _ledger_order(self, o: Dict[str, Any]) -> None:
        if self.ledger is None:
            return
        sub_day = o.get('submit_day')
        eligible = sub_day  # legacy=下单日可撮合；bar_replay 由 date>submit_day 判定（即次一交易日）
        n = sum(1 for f in self.fills if f.get('order_id') == o.get('order_id'))
        self.ledger.record_order({
            'order_id': o.get('order_id'),
            'client_order_id': o.get('client_order_id'),
            'symbol': o.get('symbol'), 'side': o.get('side'),
            'side_raw': o.get('side_raw'), 'position_effect': o.get('position_effect'),
            'order_type': o.get('order_type'), 'price': o.get('limit_price'),
            'volume': o.get('volume'), 'filled_volume': o.get('filled_volume') or 0.0,
            'avg_fill_price': o.get('avg_fill_price') or 0.0,
            'status': o.get('status'), 'reason': o.get('reason'),
            'ts_submit': o.get('ts_submit'), 'ts_first_fill': o.get('ts_first_fill'),
            'ts_update': o.get('ts_update'), 'eligible_date': eligible,
            'n_fills': n,
        })

    def _fees_of(self, amount: float, side_u: str) -> tuple:
        """费用（与回测同参：佣金双边 min 5 元、印花税卖出千1）。"""
        if not self.fees.get('enabled'):
            return 0.0, 0.0
        comm = max(amount * float(self.fees.get('commission', 0.0003)),
                   float(self.fees.get('min_commission', 5.0)))
        tax = amount * float(self.fees.get('stamp_tax', 0.001)) if side_u == 'SELL' else 0.0
        return round(comm, 2), round(tax, 2)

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
        side_raw = str(getattr(side, 'value', side)).upper()
        side_u, pe = map_side(side)
        if position_effect is not None:
            pe = str(getattr(position_effect, 'value', position_effect)).upper()
        ot = str(order_type).upper()
        if ot == 'MARKET' and price is not None:
            ot = 'LIMIT'  # 带价默认限价（与 unitrader 限价单必填 price 对齐）
        if not isinstance(symbol, str) or not symbol.strip():
            return None   # symbol 须为非空字符串（非字符串此前走到 .split 处才 AttributeError）
        vol = _abs_finite_pos(volume)
        if vol is None:
            return None   # 0 / NaN / inf / 非数值：不下单（NaN 此前会以 FILLED 入账把账本变 NaN）
        if price:
            px = _finite_pos(price)
            if px is None:
                return None   # 非有限 / 非正委托价：不下单（NaN 此前会以 FILLED 入账）
        else:
            px = self._last_price.get(symbol, 0.0)
        ts = self._now_iso()
        sub_day = str(self._current_day) if self._current_day is not None else ts[:10]
        self._order_seq += 1
        oid = client_order_id or f"ut-{self._order_seq:06d}"
        if oid in self.orders:
            self._order_seq += 1
            oid = f"ut-{self._order_seq:06d}"  # 幂等键冲突时退自生成（不覆盖既有单）

        def _order(status: str, reason=None, limit_px=None) -> Dict[str, Any]:
            return {'order_id': oid, 'symbol': symbol, 'side': side_u,
                    'side_raw': side_raw, 'volume': vol, 'limit_price': limit_px,
                    'status': status, 'position_effect': pe, 'order_type': ot,
                    'client_order_id': client_order_id, 'reason': reason,
                    'filled_volume': 0.0, 'avg_fill_price': 0.0,
                    'ts_submit': ts, 'ts_update': ts, 'submit_day': sub_day}

        # 前端校验（与实盘通道一致）：市价单需行情快照估值、限价单需价
        if not (px > 0):   # 含 NaN / inf（畸形行情快照）：无有效价
            # 【fulltest M-2，合并整理保留】显式委托价非法与「无行情快照」分开报原因
            reason = '价格非法' if price else '无行情快照'
            o = _order('REJECTED', reason, limit_px=px if price else None)
            self.orders[oid] = o
            self._ledger_order(o)
            return oid
        base = symbol.split('_')[0]
        if side_u == 'BUY' and px * vol > self.available + 1e-9:
            o = _order('REJECTED', '资金不足', limit_px=float(price) if price else None)
            self.orders[oid] = o
            self._ledger_order(o)
            return oid
        if side_u == 'SELL':
            pos = self.positions.get(base)
            if not pos or pos['available'] < vol - 1e-9:
                o = _order('REJECTED', '持仓不足', limit_px=float(price) if price else None)
                self.orders[oid] = o
                self._ledger_order(o)
                return oid

        if self.match_mode == 'bar_replay':
            # T 日下单 → PENDING，T+1 起逐 bar 撮合（摩擦暴露语义）
            o = _order('PENDING', limit_px=float(price) if price else None)
            self.orders[oid] = o
            self._ledger_order(o)
            return oid

        # legacy：当日已知收盘价立即成交（既有接口同构验证语义）
        o = _order('FILLED', limit_px=float(price) if price else None)
        self.orders[oid] = o
        self._fill_one(o, base, vol, px, ts=None, bar_time=None,
                       assumption='legacy_close_v1', px_raw=px,
                       liquidity_capped=False)
        return oid

    def cancel_order(self, order_id: str) -> bool:
        o = self.orders.get(order_id)
        if o and o['status'] in ('PENDING', 'NEW', 'PARTIALLY_FILLED'):
            o['status'] = 'CANCELLED'
            o['reason'] = o.get('reason') or '策略撤单'
            o['ts_update'] = self._now_iso()
            self._ledger_order(o)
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
    def on_clock(self, dt) -> None:
        self._clock = dt

    def on_bar_price(self, symbol: str, price: float) -> None:
        """宿主回放收盘价（legacy 驱动）：更新快照价 + 持仓市值。"""
        px = _finite_pos(price)
        if px is None:
            return  # 畸形行情帧（NaN / inf / 非正 / 非数值）：不更新快照，不污染账本
        self._last_price[symbol] = px
        base = symbol.split('_')[0]
        pos = self.positions.get(base)
        if pos:
            pos['last_price'] = px
        self._mark()

    def on_day_start(self, date) -> None:
        self._current_day = date

    def on_bar(self, symbol: str, bar_time, open_: float, high: float,
               low: float, close: float, volume: float) -> None:
        """宿主回放单根 bar：更新快照价；bar_replay 下逐单撮合。"""
        import math
        o_, h_, l_, c_ = (_finite_pos(x) for x in (open_, high, low, close))
        if c_ is None or o_ is None or h_ is None or l_ is None:
            return  # 畸形 bar（NaN / inf / 非正 / 非数值）：整帧丢弃，不撮合、不污染账本
        self._last_price[symbol] = c_
        if self._clock is None or (bar_time is not None and str(bar_time) > str(self._clock)):
            self._clock = bar_time  # bar 推进时钟（撮合时间戳用 bar_time）
        # 【fulltest H-1】脏 bar 守卫：任一价格非有限或 ≤0 → 不估值、不撮合（同停牌处理）。
        # 数据层虽有「任一价格 ≤0 即丢」清洗，通道层不应依赖上游（收盘价为 0 会让持仓市值归零）。
        try:
            o_, h_, l_, c_ = (float(open_), float(high), float(low), float(close))
            prices_ok = all(math.isfinite(x) and x > 0 for x in (o_, h_, l_, c_))
        except (TypeError, ValueError):
            prices_ok = False
        if not prices_ok:
            return
        try:
            v_ = float(volume) if volume is not None else 0.0
        except (TypeError, ValueError):
            v_ = 0.0  # 非数值成交量（如 'abc'）→ 当无成交 bar（合并整理修正：m8 的脏 bar 守卫漏了非数值，m9 的对赌当场红）
        if not math.isfinite(v_) or v_ < 0:
            v_ = 0.0  # 成交量非法 → 当无成交 bar（截量闸门不得被 NaN 绕过）
        self._last_price[symbol] = c_
        base = symbol.split('_')[0]
        pos = self.positions.get(base)
        if pos:
            pos['last_price'] = c_
        if self.match_mode == 'bar_replay':
            d = self._current_day
            for oid in list(self.orders.keys()):
                o = self.orders[oid]
                if o['status'] not in ('PENDING', 'PARTIALLY_FILLED'):
                    continue
                if o['symbol'] != symbol:
                    continue
                sub = o.get('submit_day')
                if d is None or (sub and str(d) <= str(sub)):
                    continue  # 当日所下订单，次一交易日方可撮合（防未来函数）
                self._match_against_bar(o, base, bar_time, o_, h_, l_, c_,
                                        _finite_nonneg(volume))
        self._mark()

    def on_day_end(self, date) -> None:
        """日终：bar_replay 下撤销已到撮合期但未成交完的 DAY 单。"""
        if self.match_mode != 'bar_replay':
            return
        for oid in list(self.orders.keys()):
            o = self.orders[oid]
            if o['status'] not in ('PENDING', 'PARTIALLY_FILLED'):
                continue
            sub = o.get('submit_day')
            if sub and str(date) > str(sub):
                o['status'] = 'CANCELLED'
                o['reason'] = '日终未成交'
                o['ts_update'] = self._now_iso()
                self._ledger_order(o)

    # ---- bar_replay 撮合（M8-3a）----
    def _match_against_bar(self, o: Dict[str, Any], base: str, bar_time,
                           open_: float, high: float, low: float,
                           close: float, volume: float) -> None:
        remaining = float(o['volume']) - float(o.get('filled_volume') or 0)
        if remaining <= 1e-9:
            return
        side_u = o['side']
        px_raw = None
        assumption = None
        if volume <= 0:
            return  # 停牌/无成交 bar：挂单继续等（真实摩擦）
        if o['order_type'] == 'MARKET':
            px_raw, assumption = open_, 'bar_open_v1'
        else:
            lim = float(o.get('limit_price') or 0)
            if lim <= 0:
                return
            if side_u == 'BUY':
                if open_ <= lim:
                    px_raw, assumption = open_, 'bar_limit_touch_v1'
                elif low <= lim:
                    px_raw, assumption = lim, 'bar_limit_touch_v1'
            else:  # SELL
                if open_ >= lim:
                    px_raw, assumption = open_, 'bar_limit_touch_v1'
                elif high >= lim:
                    px_raw, assumption = lim, 'bar_limit_touch_v1'
            if px_raw is None:
                return  # 限价未触达，继续挂
        from finhack.trader.unitrader.slippage import apply_slippage
        price = apply_slippage(px_raw, side_u, self.slip_type, self.slip_value)
        # 量比上限（与回测 max_fill_ratio=0.15 同参）
        cap = volume * self.vol_ratio
        if not (cap > 0):
            return  # 量比非正 / 非有限 = 本 bar 无可成交流动性：挂单继续等（零量不得进账本）
        fill_vol = min(remaining, cap)
        liquidity_capped = fill_vol < remaining - 1e-9
        # 撮合时资金/持仓硬约束：按可用量截量，0 则撤单（真实废单摩擦）
        if side_u == 'BUY':
            fill_vol = min(fill_vol, float(self._affordable_volume(price)))
            if fill_vol <= 0:
                o['status'], o['reason'] = 'CANCELLED', '撮合时资金不足'
                o['ts_update'] = self._now_iso()
                self._ledger_order(o)
                return
        else:
            pos = self.positions.get(base)
            avail = float(pos['available']) if pos else 0.0
            if fill_vol > avail:
                fill_vol = avail
                if fill_vol <= 0:
                    o['status'], o['reason'] = 'CANCELLED', '撮合时持仓不足'
                    o['ts_update'] = self._now_iso()
                    self._ledger_order(o)
                    return
        self._fill_one(o, base, fill_vol, price, ts=None, bar_time=bar_time,
                       assumption=assumption, px_raw=px_raw,
                       liquidity_capped=liquidity_capped)

    def _affordable_volume(self, price: float) -> int:
        """可用资金在含费用约束下可买的最大数量（费用不穿透现金）。

        佣金 max(金额×费率, 最低佣金) 使成本非线性——比例收缩迭代收敛
        （每轮至少乘以 avail/need，60 轮内必收敛；股数场景量级小，足够快）。
        """
        if price <= 0:
            return 0
        vol = int(self.available / price)
        for _ in range(60):
            if vol <= 0:
                return 0
            comm, tax = self._fees_of(price * vol, 'BUY')
            need = price * vol + comm + tax
            if need <= self.available + 1e-9:
                return vol
            shrink = max(0.0, self.available) / need
            vol = int(vol * shrink) if shrink > 0 else 0
        return 0

    # ---- 成交执行（legacy/bar_replay 共用；埋点在撮合处）----
    def _fill_one(self, o: Dict[str, Any], base: str, vol: float, px: float,
                  ts=None, bar_time=None, assumption: str = 'legacy_close_v1',
                  px_raw: Optional[float] = None,
                  liquidity_capped: bool = False) -> None:
        from finhack.trader.unitrader.slippage import slip_bps
        if not (math.isfinite(vol) and vol > 0 and math.isfinite(px) and px > 0):
            return  # 防御：零量 / 非有限成交不得入账（此前零量成交会在扣佣后除以零崩溃）
        side_u = o['side']
        commission, tax = self._fees_of(px * vol, side_u)
        pos = self.positions.setdefault(
            base, {'volume': 0.0, 'available': 0.0, 'cost_price': 0.0,
                   'last_price': px})
        if side_u == 'BUY':
            avg = ((pos['cost_price'] * pos['volume'] + px * vol)
                   / (pos['volume'] + vol)) if pos['volume'] + vol else px
            pos['cost_price'] = avg
            pos['volume'] += vol
            pos['available'] += vol
            self.cash -= px * vol + commission + tax
        else:
            pos['volume'] -= vol
            pos['available'] -= vol
            self.cash += px * vol - commission - tax
        self.available = self.cash  # paper 无冻结语义（T+1 差异进对账白名单）
        # ---- 订单状态推进 ----
        o['filled_volume'] = float(o.get('filled_volume') or 0) + vol
        prev_amt = float(o.get('avg_fill_price') or 0) * (o['filled_volume'] - vol)
        o['avg_fill_price'] = round((prev_amt + px * vol) / o['filled_volume'], 6)
        o['status'] = 'FILLED' if o['filled_volume'] >= o['volume'] - 1e-9 \
            else 'PARTIALLY_FILLED'
        o['ts_update'] = ts or (str(bar_time) if bar_time is not None
                                else self._now_iso())
        if not o.get('ts_first_fill'):
            o['ts_first_fill'] = o['ts_update']
        # ---- fills 留痕（含撮合假设标记，M8-3b）----
        n_prev = sum(1 for f in self.fills if f.get('order_id') == o['order_id'])
        fill = {'fill_id': f"{o['order_id']}#{n_prev + 1}",
                'order_id': o['order_id'], 'symbol': base, 'side': side_u,
                'price': round(px, 6), 'volume': vol,
                'commission': commission, 'tax': tax,
                'ts': o['ts_update'],
                'bar_time': str(bar_time) if bar_time is not None else None,
                'px_raw': round(float(px_raw), 6) if px_raw is not None else round(px, 6),
                'slip_bps': round(slip_bps(px_raw if px_raw is not None else px, px), 3),
                'assumption': assumption,
                'liquidity_capped': liquidity_capped,
                'unfilled_remaining': max(0.0, o['volume'] - o['filled_volume'])}
        self.fills.append(fill)
        if self.ledger is not None:
            self.ledger.record_fill(dict(fill))
            self._ledger_order(o)
        self._mark()

    def _mark(self) -> None:
        mv = sum(p['volume'] * p.get('last_price', p['cost_price'])
                 for p in self.positions.values())
        self.market_value = float(mv)


# ============================================================
# unitrader HTTP 通道：直连 unitrader 服务 REST API（方案 B，2026-10-29 实测落地）
# ============================================================

class OrderTimeoutError(RuntimeError):
    """下单读超时（请求可能已这达服务端，成交状态未知）——禁止盲目重发。

    执行器收到后必须走查单对账：按 client_order_id 查 query_by_client_order_id，
    NOT_FOUND 才可安全重发（新幂等键）；FOUND 则纳入后续对账。杜绝「信号已发、
    订单状态未知」的悬空态（M10-T2 失败路径之一）。"""

    def __init__(self, message, client_order_id=None, last_error=None):
        super().__init__(message)
        self.client_order_id = client_order_id
        self.last_error = last_error


class ChannelProtocolError(RuntimeError):
    """unitrader 服务响应不符合接口契约（非法 JSON / 缺键 / 非对象行）。

    读路径遇到畸形响应抛它——而不是 AttributeError/TypeError，更不能退化成
    NOT_FOUND（查单假阴性会让执行器「安全重发」→ 双单）。执行器按「状态不可知」处置。
    """


def _json_object(r) -> Any:
    """响应体按 JSON 解析；非法 JSON 抛 ChannelProtocolError（带状态码与原文片段）。"""
    try:
        return r.json()
    except ValueError as e:
        raise ChannelProtocolError(
            f"[ut-http] 响应体不是合法 JSON（HTTP {getattr(r, 'status_code', '?')}）："
            f"{str(getattr(r, 'text', ''))[:120]!r}") from e


def _dict_rows(payload: Any, key: str) -> tuple:
    """从响应对象取 key 行列表 → (dict 行, 畸形行数)；形状不对抛 ChannelProtocolError。"""
    rows = payload.get(key) if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ChannelProtocolError(
            f"[ut-http] 响应缺 `{key}` 列表：{str(payload)[:120]!r}")
    good = [row for row in rows if isinstance(row, dict)]
    return good, len(rows) - len(good)


class RiskLimitRejected(RuntimeError):
    """unitrader 事前风控拒单（422 + risk_code=RISK_*）—— finhack 侧按码分支处置。"""

    def __init__(self, message, risk_code=None, detail=None):
        super().__init__(message)
        self.risk_code = risk_code
        self.detail = detail or {}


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

    M10-T1 强化（2026-11-04）：
    - 重试策略：连接失败（请求未这达）指数退避重试；读超时【不重试】抛
      OrderTimeoutError（状态未知，盲重发=重复订单风险）；5xx 重试 1 次；
      4xx 不重试（风控 422 解析 risk_code 抛 RiskLimitRejected）。
    - 幂等键：未显式提供 client_order_id 时自动生成
      {idem_prefix}-{YYYYMMDD}-{seq:04d}，可追溯。
    - 本地订单簿 self.orders（client_order_id → 回执）：refresh_orders()
      从服务端回填状态；get_trades() 拉成交；get_risk_config() 拉限额镜像
      （执行器预校验双保险）。
    """

    name = 'http'

    def __init__(self, base_url: str = 'http://localhost:8000',
                 adapter_id: str = '', timeout: float = 15.0,
                 idem_prefix: str = 'fh',
                 connect_retries: int = 3,
                 server5xx_retries: int = 1,
                 orders_limit: int = 1000):
        import requests
        self._requests = requests
        self.base_url = base_url.rstrip('/')
        self.adapter_id = adapter_id
        self.timeout = timeout
        self.idem_prefix = idem_prefix
        self.connect_retries = max(1, int(connect_retries))
        self.server5xx_retries = max(0, int(server5xx_retries))
        # 查单/对账的 limit：unitrader 服务端上限 le=1000（api/http_server.py）。此前写死 200——
        # 当日单量 >200 时第 200 条之后的单查不到（超时对账假阴性 → 重发 = 双单）
        self.orders_limit = max(1, min(int(orders_limit), 1000))
        self._cb: Optional[Callable] = None
        # 本地订单簿（幂等键 → 下单回执；执行器与 host 对账用）
        self.orders: Dict[str, Dict[str, Any]] = {}
        self._idem_seq = 0
        self._idem_day: Optional[str] = None
        self._last_price: Dict[str, float] = {}  # 回放参考价快照
        self.last_orders_bad_rows = 0   # 最近一次订单列表里不可解析的行数（「查无此单」是否可信）

    # ---- 连接与订阅 ----
    def connect(self, config: Dict[str, Any]) -> None:
        cfg = config or {}
        base_url = cfg.get('base_url', self.base_url)
        if not isinstance(base_url, str) or not base_url.strip():
            raise ValueError(f'[ut-http] base_url 须为非空字符串: {base_url!r}')
        self.base_url = base_url.rstrip('/')
        self.adapter_id = cfg.get('adapter_id', self.adapter_id)
        r = self._requests.get(f"{self.base_url}/api/v1/adapters",
                               timeout=self.timeout)
        r.raise_for_status()
        good_rows, _n_bad = _dict_rows(_json_object(r), 'adapters')
        adapters = {a['id']: a for a in good_rows if a.get('id') is not None}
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
    def next_client_order_id(self) -> str:
        """自动幂等键：{prefix}-{YYYYMMDD}-{seq}（跨日重置序号）。"""
        import datetime as _dt
        today = _dt.date.today().strftime('%Y%m%d')
        if self._idem_day != today:
            self._idem_day = today
            self._idem_seq = 0
        self._idem_seq += 1
        return f"{self.idem_prefix}-{today}-{self._idem_seq:04d}"

    def _post_order(self, body: Dict[str, Any]):
        """下单 HTTP 调用（重试/异常分类详见类 docstring）。"""
        import time as _time
        url = f"{self.base_url}/api/v1/orders"
        conn_left = self.connect_retries
        srv5xx_left = self.server5xx_retries
        delay = 1.0
        while True:
            try:
                r = self._requests.post(url, json=body, timeout=self.timeout)
            except self._requests.exceptions.ConnectionError as e:
                # 请求未这达服务端——重发安全
                if conn_left > 0:
                    conn_left -= 1
                    _time.sleep(delay)
                    delay = min(delay * 2, 8.0)
                    continue
                raise ConnectionError(
                    f"[ut-http] 服务不可达（重试 {self.connect_retries} 次后放弃）: "
                    f"{self.base_url}") from e
            except self._requests.exceptions.Timeout as e:
                # 读超时：请求可能已达，状态未知——不重试，交执行器查单对账
                raise OrderTimeoutError(
                    f"[ut-http] 下单读超时（>{self.timeout}s，状态未知，勿盲重发；"
                    f"请按 client_order_id={body.get('client_order_id')} 查单对账）",
                    client_order_id=body.get('client_order_id'), last_error=e)
            if r.status_code >= 500:
                if srv5xx_left > 0:
                    srv5xx_left -= 1
                    _time.sleep(delay)
                    continue
                raise RuntimeError(f"[ut-http] 服务端错误 {r.status_code}: {r.text[:200]}")
            return r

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
        if not isinstance(symbol, str) or not symbol.strip():
            raise ValueError(f'[ut-http] symbol 须为非空字符串: {symbol!r}')
        # 【2026-12-20 全面测试修复】前端校验与 PaperChannel 对齐。此前非正 / 非有限的
        # 数量与价格原样发往服务端：0 数量单、NaN/Infinity 字面量 JSON（被 422 后还
        # 误记成风控拒单）、限价 0 的买单（部分柜台是合法挂单，永久悬挂冻资金）。
        # 【合并整理班取舍，待用户裁决】m9-gw 对「数量/价格非正」抛 ValueError，m10 对齐 PaperChannel 返回 None（本地拒单）——
        # 这里取 m10 的返回 None；非数值 / 非有限仍然抛清晰 ValueError（两家一致）。
        vol = _abs_finite_pos(volume)
        if vol is None:
            try:
                volf = float(abs(volume))
            except (TypeError, ValueError):
                raise ValueError(f'[ut-http] 下单数量必须是有限数，实际 {volume!r}') from None
            if not math.isfinite(volf):
                raise ValueError(f'[ut-http] 下单数量必须是有限数，实际 {volume!r}')
            return None                      # 与 PaperChannel 同款：数量非正不下单
        px = None
        if price is not None:
            px = _finite_pos(price)
            if px is None:
                try:
                    pxf = float(price)
                except (TypeError, ValueError):
                    raise ValueError(f'[ut-http] 下单价格必须是有限数，实际 {price!r}') from None
                if not math.isfinite(pxf):
                    raise ValueError(f'[ut-http] 下单价格必须是有限数，实际 {price!r}')
                return None                  # 非正限价：本地拒单，不发服务端
        coid = client_order_id or self.next_client_order_id()
        body = {'adapter_id': self.adapter_id, 'symbol': symbol,
                'side': side_u, 'order_type': ot,
                'volume': vol, 'client_order_id': coid}
        if px is not None:
            body['price'] = px
        if pe:
            body['position_effect'] = pe
        r = self._post_order(body)
        is_json = r.headers.get('content-type', '').startswith('application/json')
        data = None
        if 200 <= r.status_code < 300:   # 2xx 一律视为已受理（201/204 等同 200；此前只认 200）
            try:
                parsed = r.json() if is_json else {}
                data = parsed if isinstance(parsed, dict) else None
            except ValueError:
                data = None
            if data is None or (not data.get('error_code') and not data.get('order_id')):
                # 请求已被受理（2xx）但回执不可解析 / 缺 order_id：成交状态未知——
                # 与读超时同一处置（按幂等键查单对账，禁止盲重发）。此前抛通用异常或
                # 返回 None，执行器会当成「已结」→ 残量 → 下一轮重复下单。
                raise OrderTimeoutError(
                    f"[ut-http] 下单已受理但回执无效（缺 order_id 或响应不可解析，状态未知；"
                    f"请按 client_order_id={coid} 查单对账）",
                    client_order_id=coid, last_error=None)
        else:
            try:
                parsed = r.json() if is_json else {}
                data = parsed if isinstance(parsed, dict) else {}
            except ValueError:
                data = {}
        if not (200 <= r.status_code < 300) or data.get('error_code'):
            risk_code = data.get('risk_code')
            if risk_code:
                # 事前风控拒单：结构化码透传（执行器按码分支处置）
                raise RiskLimitRejected(
                    f"[ut-http] 风控拒单 {risk_code}: "
                    f"{data.get('error_message') or r.text[:200]}",
                    risk_code=risk_code, detail=data)
            # 交易所/服务侧错误透传（含 NOTIONAL/LOT_SIZE 过滤器拒单）
            # 【2026-12-20 第二轮修复】不带 risk_code 的 422 是请求校验失败，不是风控拒单——
            # 旧逻辑一律抛 RiskLimitRejected(risk_code=None)，执行器把它记进 risk_rejected。
            raise RuntimeError(f"[ut-http] 下单失败（HTTP {r.status_code}）: "
                               f"{data.get('error_details') or data.get('error_message') or r.text[:200]}")
        oid = data.get('order_id')
        import time as _t
        self.orders[coid] = {'client_order_id': coid, 'order_id': oid,
                             'symbol': symbol, 'side': side_u,
                             'volume': float(abs(volume)), 'price': price,
                             'status': data.get('status') or 'SUBMITTED',
                             'order_type': ot, 'ts': _t.time()}
        if self._cb:
            self._cb('on_order_update', data)
        return oid

    def cancel_order(self, order_id: str) -> bool:
        r = self._requests.post(f"{self.base_url}/api/v1/orders/cancel",
                                json={'adapter_id': self.adapter_id,
                                      'order_id': order_id},
                                timeout=self.timeout)
        # 【合并整理修正】撤单响应不是合法 JSON（网关错误页等）= 撤单未获确认：返回 False（m10 的修复，执行器据此记
        # CANCEL_FAILED）；m9 的 _json_object 对此抛 ChannelProtocolError——这里两种修复都保留：解析用 m9 的助手，
        # 非 JSON 的结局按 m10。
        try:
            payload = _json_object(r)
        except ChannelProtocolError:
            return False
        return bool(payload.get('success')) if isinstance(payload, dict) else False

    def get_order_status(self, order_id: str) -> Dict[str, Any]:
        """查单。注意：默认读 Redis 缓存（30s 刷新）——新挂单最长 30s 盲窗
        （实测复现：挂单后立即查 NOT_FOUND）；refresh=True 强制回源但会
        走 binance 链路（间歇性 40% 成功率，易超时）。"""
        r = self._requests.get(
            f"{self.base_url}/api/v1/accounts/{self.adapter_id}/orders",
            params={'refresh': 'true', 'limit': self.orders_limit},
            timeout=self.timeout)
        r.raise_for_status()
        good, n_bad = _dict_rows(_json_object(r), 'orders')
        for o in good:
            if str(o.get('order_id')) == str(order_id):
                return {'status': o.get('status'),
                        'volume': o.get('volume'),
                        'filled_volume': o.get('filled_volume'),
                        'avg_fill_price': o.get('avg_fill_price') or 0.0}
        if n_bad:
            # 目标单可能正是那条畸形行：不能报 NOT_FOUND（执行器会当「已拒」→ 残量 → 重复下单）
            raise ChannelProtocolError(
                f"[ut-http] 订单列表含 {n_bad} 条不可解析行，无法确认 order_id={order_id!r} 不存在")
        return {'status': 'NOT_FOUND'}

    # ---- 账户 ----
    def get_positions(self) -> List[Dict[str, Any]]:
        r = self._requests.get(
            f"{self.base_url}/api/v1/accounts/{self.adapter_id}/positions",
            timeout=self.timeout)
        r.raise_for_status()
        good, n_bad = _dict_rows(_json_object(r), 'positions')
        if n_bad:
            # 持仓行畸形 = 持仓不可知：显式报错（执行器按持仓查询失败处置），不静默丢行
            raise ChannelProtocolError(
                f"[ut-http] 持仓列表含 {n_bad} 条不可解析行，持仓不可知")
        out = []
        for p in good:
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
        a = _json_object(r)
        if not isinstance(a, dict):
            raise ChannelProtocolError(f"[ut-http] 账户响应不是对象：{str(a)[:120]!r}")
        return {'cash': a.get('cash_available'),
                'available': a.get('cash_available'),
                'market_value': a.get('market_value'),
                'total': a.get('total_assets'),
                'currency': a.get('currency')}

    def on_event(self, kind: str, payload: Dict[str, Any]) -> None:
        if self._cb:
            self._cb(kind, payload)

    # ---- M10-T1/T2 新增：订单簿回填与成交拉取（执行器/对账用） ----
    def refresh_orders(self, refresh: bool = False,
                       attempts: int = 3, retry_wait: float = 1.5) -> List[Dict[str, Any]]:
        """拉当日全部订单，回填本地订单簿（order_id 关联）。

        refresh=False 读服务端 Redis 缓存（30s 盲窗，日常刷新用）；
        refresh=True 强制回源——**超时对账必须用它**：盲窗期内 NOT_FOUND 是假阴性。
        强制回源走 binance 链路间歇性不稳（实测 ~40% 成功率易超时），故 refresh
        路径内置 attempts 次退避重试，耗尽才向上抛。
        """
        last_exc: Optional[Exception] = None
        for i in range(max(1, attempts)):
            try:
                params: Dict[str, Any] = {'limit': self.orders_limit}
                if refresh:
                    params['refresh'] = 'true'
                r = self._requests.get(
                    f"{self.base_url}/api/v1/accounts/{self.adapter_id}/orders",
                    params=params, timeout=self.timeout)
                r.raise_for_status()
                break
            except Exception as e:                       # noqa: BLE001 对账路径要稳，逐类退避
                last_exc = e
                if i + 1 < max(1, attempts):
                    time.sleep(retry_wait * (i + 1))
        else:
            raise last_exc if last_exc else RuntimeError('refresh_orders 未知失败')
        out, n_bad = _dict_rows(_json_object(r), 'orders')
        self.last_orders_bad_rows = n_bad   # 调用方据此判断「查无此单」是否可信
        by_oid = {str(o.get('order_id')): o for o in out if o.get('order_id') is not None}
        for rec in self.orders.values():
            srv = by_oid.get(str(rec.get('order_id')))
            if srv:
                rec['status'] = srv.get('status') or rec.get('status')
                rec['filled_volume'] = srv.get('filled_volume')
                rec['avg_fill_price'] = srv.get('avg_fill_price') or 0.0
        return out

    def query_by_client_order_id(self, client_order_id: str) -> Optional[Dict[str, Any]]:
        """按幂等键查服务端订单（OrderTimeoutError 后的查单对账路径）。

        【2026-12-10 修复】此前经 refresh_orders() 走默认缓存读——30s Redis 盲窗内
        NOT_FOUND 是假阴性，叠加 executor 重发换新幂等键 → 真实双单。现强制
        refresh=true 回源（内置退避重试），把盲窗假阴性窗口压到最小。
        """
        for o in self.refresh_orders(refresh=True):
            if str(o.get('client_order_id')) == str(client_order_id):
                return o
        if getattr(self, 'last_orders_bad_rows', 0):
            # 有畸形行时「查无此单」不可信——绝不能让执行器据此安全重发（= 双单）
            raise ChannelProtocolError(
                f"[ut-http] 订单列表含 {self.last_orders_bad_rows} 条不可解析行，"
                f"无法确认 client_order_id={client_order_id!r} 不存在（不重发，人工对账）")
        return None

    def get_trades(self, limit: int = 200) -> List[Dict[str, Any]]:
        """拉当日成交（host 构建 VendorResult.trades_df 用）。"""
        r = self._requests.get(
            f"{self.base_url}/api/v1/accounts/{self.adapter_id}/trades",
            params={'limit': limit}, timeout=self.timeout)
        r.raise_for_status()
        return _dict_rows(_json_object(r), 'trades')[0]

    # 风控限额镜像（finhack 侧预校验双保险，M10-T3 配套）
    def get_risk_config(self) -> Optional[Dict[str, Any]]:
        """拉服务端当前生效限额；服务不可达返回 None（预校验降级跳过）。"""
        try:
            r = self._requests.get(f"{self.base_url}/api/v1/risk/config",
                                   timeout=min(self.timeout, 8.0))
            r.raise_for_status()
            return r.json()
        except Exception:
            return None

    # ---- 回放驱动兼容（宿主 legacy 泵每 bar 调用；HTTP 通道不本地撮合，
    #      仅记录参考价快照供策略/执行器取 limit 参考与行情展示）----
    def on_bar_price(self, symbol: str, price: float) -> None:
        """宿主回放收盘价：记录参考价（市价单估价/三态对账口径）。"""
        self._last_price[str(symbol)] = float(price)

    @property
    def last_prices(self) -> Dict[str, float]:
        return dict(getattr(self, '_last_price', None) or {})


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
