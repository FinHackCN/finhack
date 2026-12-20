# -*- coding: utf-8 -*-
"""目标持仓 diff 执行器（M10-T2）：信号 → 订单映射 + 失败路径状态机。

设计（m10-signal-risk-plan.md）：
- 信号→订单映射用【目标持仓 diff】（而非每信号一单）：给定 target{symbol: 目标股数}
  与通道当前持仓求差，减仓单先发（释放资金/风控额度）再加仓单，天然配合限额与拆单。
- 每单确定性结局状态机（五类失败路径全部收敛，无「信号已发、状态未知」悬空态）：
  1. 服务不可达（连接重试由通道做尽后 ConnectionError）→ 标记 UNREACHABLE，
     中止本轮剩余订单（后续大概率同败），全部残量进 residual_target；
  2. 下单读超时（OrderTimeoutError，状态未知）→ 按幂等键查单对账：
     NOT_FOUND → 安全重发一次（新幂等键，最多 1 次）；FOUND → 按查得状态归档；
     查单也失败 → TIMEOUT_SUSPECT（人工接管点，进报告 errors）；
  3. 事前风控拒单（RiskLimitRejected, risk_code=RISK_*）→ 记 risk_rejected
     并跳过该标的（限额类拒单重试无意义）；finhack 侧另有下单前预校验双保险；
  4. 部分成交（PARTIALLY_FILLED 超时）→ 撤单锁定已成交量，残量进 residual_target
     （下一轮 reconcile 自然收敛，不盲目补发）；
  5. 交易所/适配器拒单（REJECTED/其他 RuntimeError）→ 记 rejected，继续其余订单。
- 卖出受 available（T+1 可用）约束：减仓量 = min(目标减量, available)，
  available 不足时先减可卖部分（熔断减仓复用同一入口，A 股 T+1 天然合规）。

对账接口：report.residual_target 即「下一轮的增量目标」，可序列化落盘；
report.every_order_got_outcome() 为 True 表示每单都有确定终态（联调验收判据）。
"""
from __future__ import annotations

import math
import time
from typing import Any, Callable, Dict, List, Optional

from .channels import (ExecutionChannel, OrderTimeoutError, RiskLimitRejected)

# 订单终态（unitrader OrderStatus 子集）
_TERMINAL = {'FILLED', 'CANCELLED', 'REJECTED', 'EXPIRED', 'NOT_FOUND'}


def _finite_number(v) -> Optional[float]:
    """可转有限 float 的数值 → float；None → 0.0（沿用原 `x or 0.0` 语义）；
    NaN / inf / 非数值 → None（调用方按「不可知」处置，绝不让它走到 int()/比较处崩溃）。"""
    if v is None:
        return 0.0
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


class OrderOutcome:
    """单笔订单的确定性结局。"""

    def __init__(self, symbol: str, side: str, volume: float,
                 client_order_id: str):
        self.symbol = symbol
        self.side = side
        self.volume = volume
        self.client_order_id = client_order_id
        self.outcome = 'PENDING'      # FILLED/PARTIAL/REJECTED/RISK_REJECTED/
        #                               UNREACHABLE/TIMEOUT_SUSPECT/TIMEOUT_REFILLED/
        #                               TIMEOUT_FOUND/CANCELLED/ERROR
        self.filled_volume = 0.0
        self.avg_price: Optional[float] = None
        self.risk_code: Optional[str] = None
        self.order_id: Optional[str] = None
        self.note: str = ''

    def to_dict(self) -> Dict[str, Any]:
        return self.__dict__.copy()


class ReconcileReport:
    """一轮 reconcile 的完整结局（可序列化）。"""

    def __init__(self):
        self.orders: List[OrderOutcome] = []
        self.residual_target: Dict[str, float] = {}   # sym → 未达成差量（含方向）
        self.started_at: Optional[str] = None
        self.finished_at: Optional[str] = None
        self.aborted: Optional[str] = None   # 本轮中止原因（None = 正常执行到底）

    @property
    def filled(self) -> List[OrderOutcome]:
        return [o for o in self.orders if o.outcome == 'FILLED']

    @property
    def risk_rejected(self) -> List[OrderOutcome]:
        return [o for o in self.orders if o.outcome == 'RISK_REJECTED']

    def every_order_got_outcome(self) -> bool:
        """验收判据：无悬空单（TIMEOUT_SUSPECT 也算有结局——人工接管点）。"""
        return all(o.outcome not in ('PENDING',) for o in self.orders)

    def summary(self) -> Dict[str, Any]:
        cnt: Dict[str, int] = {}
        for o in self.orders:
            cnt[o.outcome] = cnt.get(o.outcome, 0) + 1
        return {'n_orders': len(self.orders), 'by_outcome': cnt,
                'residual': dict(self.residual_target),
                'all_settled': self.every_order_got_outcome()}

    def to_dict(self) -> Dict[str, Any]:
        return {'started_at': self.started_at,
                'finished_at': self.finished_at,
                'aborted': self.aborted,
                'orders': [o.to_dict() for o in self.orders],
                'summary': self.summary()}


class ReconcileExecutor:
    """目标持仓 diff 执行器（通道无关：任何 ExecutionChannel 均可注入）。"""

    def __init__(self, channel: ExecutionChannel,
                 settle_timeout: float = 8.0,
                 poll_interval: float = 0.8,
                 lot_size: int = 100,
                 max_orders_per_cycle: int = 20,
                 precheck: bool = True,
                 retry_on_timeout_notfound: bool = True,
                 halt_open: bool = False,
                 log: Callable[[str], None] = print):
        self.channel = channel
        self.settle_timeout = settle_timeout
        self.poll_interval = poll_interval
        self.lot_size = lot_size
        self.max_orders_per_cycle = max_orders_per_cycle
        self.precheck = precheck
        self.retry_on_timeout_notfound = retry_on_timeout_notfound
        self.halt_open = bool(halt_open)   # M10-T5：熔断停止开仓（BUY 一律拒）
        self.log = log
        # 【2026-12-20 全面测试修复】配置错误在构造期报清楚。旧逻辑要等首轮 reconcile
        # 才 ZeroDivisionError；负 poll_interval 更糟——订单已在场、首次轮询未终态时
        # time.sleep 负数 ValueError，执行器带着在场订单崩溃（悬空态）。
        _lot = float(lot_size)
        if not math.isfinite(_lot) or _lot <= 0:
            raise ValueError(
                f'ReconcileExecutor.lot_size 必须是大于 0 的有限数，实际 {lot_size!r}')
        for _name, _val in (('settle_timeout', settle_timeout),
                            ('poll_interval', poll_interval)):
            _v = float(_val)
            if not math.isfinite(_v) or _v < 0:
                raise ValueError(
                    f'ReconcileExecutor.{_name} 必须是非负有限数，实际 {_val!r}')
        # 限额镜像（UnitraderHTTPChannel 提供；其他通道 None → 预校验降级跳过）
        self._risk_mirror: Optional[Dict[str, Any]] = None

    # ------------------------------------------------------------------
    # finhack 侧预校验（双保险：镜像服务端限额，拒单不过网络）
    # ------------------------------------------------------------------
    def _refresh_risk_mirror(self) -> None:
        if not self.precheck:
            return
        getter = getattr(self.channel, 'get_risk_config', None)
        if getter is None:
            return
        try:
            cfg = getter()
            if isinstance(cfg, dict):
                self._risk_mirror = cfg
        except Exception:
            self._risk_mirror = None  # 降级：服务端仍会兜底校验

    def _precheck(self, symbol: str, side_u: str, volume: float,
                  price: Optional[float]) -> Optional[str]:
        """返回拒单原因（None=通过）。仅镜像可判的档（金额/数量）。"""
        m = self._risk_mirror
        if not isinstance(m, dict) or not isinstance(m.get('limits'), dict) or not m['limits']:
            return None
        try:
            lim = dict(m['limits'])
            ov = lim.get('adapters')
            lim.update(ov if isinstance(ov, dict) else {})
            if not lim.get('enabled', True):
                return None
            if lim.get('max_order_volume') is not None and \
                    volume > float(lim['max_order_volume']):
                return 'RISK_ORDER_VOLUME(预校验)'
            if price and lim.get('max_order_notional') is not None and \
                    price * volume > float(lim['max_order_notional']):
                return 'RISK_ORDER_NOTIONAL(预校验)'
        except (TypeError, ValueError) as e:
            # 镜像畸形：预校验只是双保险，降级跳过（服务端仍会兜底校验），不得炸整轮
            self.log(f'[executor] 风控镜像不可解析，预校验降级跳过: {e}')
        return None

    # ------------------------------------------------------------------
    # 单笔订单生命周期
    # ------------------------------------------------------------------
    def _await_terminal(self, oc: OrderOutcome, order_id: str) -> Dict[str, Any]:
        """轮询至终态或超时；返回最后状态 dict。"""
        deadline = time.time() + self.settle_timeout
        last = {'status': 'UNKNOWN'}
        while time.time() < deadline:
            try:
                last = self.channel.get_order_status(order_id) or last
            except Exception as e:
                oc.note = f'查单异常: {e}'
            st = str(last.get('status') or '').upper()
            if st in _TERMINAL or st == 'UNKNOWN':
                if st != 'UNKNOWN':
                    break
            time.sleep(self.poll_interval)
        return last

    def _place_one(self, symbol: str, side: str, volume: float,
                   price: Optional[float]) -> OrderOutcome:
        """下一单并等到确定结局（失败路径状态机核心）。"""
        idem = getattr(self.channel, 'next_client_order_id', None)
        coid = idem() if callable(idem) else f'manual-{time.time()}'
        oc = OrderOutcome(symbol, side, volume, coid)

        # 熔断停止开仓（M10-T5）：BUY/SHORT_OPEN 一律拒（卖出/平仓放行）
        if self.halt_open and str(side).upper() in ('BUY', 'SHORT_OPEN'):
            oc.outcome = 'RISK_REJECTED'
            oc.risk_code = 'HALT_OPEN'
            oc.note = '回撤熔断 halt 生效中（停止开仓）'
            return oc

        try:
            reason = self._precheck(symbol, side, volume, price)
        except Exception as e:                 # 镜像脏数据：降级跳过，服务端仍会兜底校验
            reason = None
            self.log(f'[executor] 预校验不可用（降级，服务端兜底）: {type(e).__name__}: {e}')
        if reason:
            oc.outcome = 'RISK_REJECTED'
            oc.risk_code = reason
            oc.note = 'finhack 预校验拦截（未发单）'
            return oc

        # ---- 第一次下单 ----
        try:
            order_id = self.channel.place_order(
                symbol, side, volume, price=price, order_type='LIMIT'
                if price else 'MARKET', client_order_id=coid)
        except RiskLimitRejected as e:
            oc.outcome = 'RISK_REJECTED'
            oc.risk_code = getattr(e, 'risk_code', None)
            oc.note = str(e)
            return oc
        except OrderTimeoutError as e:
            return self._resolve_timeout(oc, symbol, side, volume, price)
        except ConnectionError as e:
            oc.outcome = 'UNREACHABLE'
            oc.note = str(e)
            return oc
        except Exception as e:                     # 交易所拒单等
            oc.outcome = 'ERROR'
            oc.note = f'{type(e).__name__}: {e}'
            return oc

        oc.order_id = order_id
        last = self._await_terminal(oc, order_id)
        self._classify(oc, last)
        return oc

    def _resolve_timeout(self, oc: OrderOutcome, symbol: str, side: str,
                         volume: float, price: Optional[float]) -> OrderOutcome:
        """读超时对账：查幂等键 → NOT_FOUND 安全重发一次 / FOUND 按状态归档。"""
        query = getattr(self.channel, 'query_by_client_order_id', None)
        found = None
        if callable(query):
            try:
                found = query(oc.client_order_id)
            except Exception as e:
                oc.note = f'查单对账失败: {e}'
        if found is not None and not isinstance(found, dict):
            # 【2026-12-20 第二轮修复】回执不可解析 ≠ 查无此单：订单可能已在场，
            # 不得据此重发（旧逻辑在此 .get 崩溃），交人工接管。
            oc.note = f'查单回执不可解析（{type(found).__name__}），人工接管'
            found = None
        if found is None and callable(query) and not oc.note:
            if not self.retry_on_timeout_notfound:
                oc.outcome = 'TIMEOUT_SUSPECT'
                oc.note = '查无此单且配置不自动重发（人工接管）'
                return oc
            self.log(f'[executor] {symbol} 超时查无此单 → 安全重发一次（新幂等键）')
            try:
                idem = getattr(self.channel, 'next_client_order_id', None)
                coid2 = idem() if callable(idem) else f'manual-{time.time()}'
                order_id2 = self.channel.place_order(
                    symbol, side, volume, price=price,
                    order_type='LIMIT' if price else 'MARKET',
                    client_order_id=coid2)
                oc.client_order_id = coid2
                oc.order_id = order_id2
                last = self._await_terminal(oc, order_id2)
                self._classify(oc, last)
                oc.outcome = ('TIMEOUT_REFILLED_' + oc.outcome
                              if not oc.outcome.endswith('_REFILLED') else oc.outcome)
                return oc
            except Exception as e:
                oc.outcome = 'TIMEOUT_SUSPECT'
                oc.note = f'重发亦失败: {e}'
                return oc
        if found is not None:
            oc.order_id = found.get('order_id')
            oc.outcome = 'TIMEOUT_FOUND'
            self._classify(oc, found)
            return oc
        # 查单能力不可用（非 HTTP 通道）或查单失败——保留真实原因，勿覆盖
        oc.outcome = 'TIMEOUT_SUSPECT'
        if not oc.note:
            oc.note = '通道无查单能力（人工接管）'
        return oc

    def _classify(self, oc: OrderOutcome, last: Dict[str, Any]) -> None:
        if not isinstance(last, dict):
            last = {}   # 通道返回非 dict（畸形回报）：按状态不可知处理
        st = str(last.get('status') or '').upper()
        fv = _finite_number(last.get('filled_volume'))
        px = _finite_number(last.get('avg_fill_price'))
        if fv is None or px is None:
            # 回报字段非数值（畸形帧）：状态不可知——不撤单不归档，人工接管（同 UNKNOWN）
            oc.outcome = 'TIMEOUT_SUSPECT'
            oc.note = (f'回报字段非数值（filled_volume={last.get("filled_volume")!r}，'
                       f'avg_fill_price={last.get("avg_fill_price")!r}），人工接管')
            return
        oc.filled_volume = max(fv, 0.0)
        oc.avg_price = px if px > 0 else None
        if st == 'FILLED':
            oc.outcome = 'FILLED' if oc.outcome != 'TIMEOUT_FOUND' else oc.outcome
            oc.filled_volume = oc.volume
        elif st in ('REJECTED', 'EXPIRED', 'NOT_FOUND'):
            oc.outcome = 'REJECTED' if not oc.outcome == 'TIMEOUT_FOUND' else oc.outcome
        elif st in ('CANCELLED', 'PARTIALLY_FILLED', 'NEW', 'PENDING_NEW',
                    'CANCELLING', 'PENDING'):
            # CANCELLING=unitrader「撤单中」仍在场；PENDING=paper 待撮合——都是在场单，
            # 在场可撤单（已知状态）→ 撤单锁量。撤单失败必须显式结局：
            # 静默按成功归档会让残量继续成交而账实漂移（2026-12-10 修复）。
            cancel_ok = False
            cancel_err = None
            if oc.order_id:
                try:
                    cancel_ok = bool(self.channel.cancel_order(oc.order_id))
                except Exception as e:                     # noqa: BLE001
                    cancel_err = e
            if oc.order_id and not cancel_ok:
                oc.outcome = 'CANCEL_FAILED'
                oc.note = (f'超时撤单失败（残量可能继续成交，人工接管）'
                           f'{"：" + str(cancel_err) if cancel_err else "（通道返回未成功）"}'
                           + (f'，已成交 {oc.filled_volume}/{oc.volume}' if oc.filled_volume > 0 else ''))
                return
            if oc.filled_volume > 0:
                if oc.outcome != 'TIMEOUT_FOUND':
                    oc.outcome = 'PARTIAL'
                oc.note = f'超时撤单，已成交 {oc.filled_volume}/{oc.volume}'
            else:
                if oc.outcome != 'TIMEOUT_FOUND':
                    oc.outcome = 'CANCELLED'
                oc.note = f'超时撤单，零成交（status={st}）'
        elif st in ('UNKNOWN', ''):
            # 状态不可知（查单失败兑底/盲窗）→ 不撤单不归档，人工接管。
            # 旧逻辑把 UNKNOWN 也当在场单撤掉——撤单本身可能失败且结局失真。
            oc.outcome = 'TIMEOUT_SUSPECT'
            oc.note = f'超时时状态不可知（status={st!r}），不撤单，人工接管'
            return
        else:
            if oc.outcome == 'TIMEOUT_FOUND':
                return
            # 词表外的状态（服务端 OTHER / 适配器自定义）：单子可能仍在场——不得当归档终态
            # （会进残量 → 下一轮重复下单）；按「状态不可知」人工接管，且不轻举妄动撤单
            oc.outcome = 'TIMEOUT_SUSPECT'
            oc.note = f'未知订单状态（status={st!r}），不撤单不归档，人工接管'

    # ------------------------------------------------------------------
    # 主入口：目标持仓 diff
    # ------------------------------------------------------------------
    def reconcile(self, target: Dict[str, float],
                  prices: Dict[str, float]) -> ReconcileReport:
        """把通道持仓推向 target（股数）。

        prices：限价单参考价（symbol → price）；缺价的标的用市价单。
        卖单受 available（T+1）约束；减仓先于加仓；单轮订单数上限
        max_orders_per_cycle（超出的差量进 residual，下轮收敛）。
        """
        import datetime as _dt
        rep = ReconcileReport()
        rep.started_at = _dt.datetime.now().isoformat(timespec='seconds')
        prices = prices or {}
        self._refresh_risk_mirror()

        current: Dict[str, Dict[str, float]] = {}
        try:
            for p in self.channel.get_positions() or []:
                sym = str(p.get('symbol'))
                vol = float(p.get('volume') or 0.0)
                avail = float(p.get('available') or 0.0)
                if not (math.isfinite(vol) and math.isfinite(avail)):
                    raise ValueError(
                        f'持仓 {sym} 数量非有限值: volume={vol!r} available={avail!r}')
                current[sym] = {'volume': vol, 'available': avail}
        except Exception as e:
            # 【2026-12-20 全面测试修复】持仓读不到 = 当前状态不可知：中止本轮。
            # 旧逻辑「按空仓处理」会在已有持仓上把目标股数再买一遍、且该卖的不卖
            # （fail-open）。目标持仓 diff 的前提就是「与通道当前持仓求差」。
            rep.aborted = f'持仓查询失败，本轮不下单（{type(e).__name__}: {e}）'
            rep.finished_at = _dt.datetime.now().isoformat(timespec='seconds')
            self.log(f'[executor] {rep.aborted}')
            return rep

        sells: List = []   # (symbol, delta<0)
        buys: List = []    # (symbol, delta>0)
        for sym, tgt in (target or {}).items():
            raw = tgt
            tgt = _finite_number(tgt)
            cur_raw = current.get(sym, {}).get('volume', 0.0)
            cur = _finite_number(cur_raw)
            if tgt is None or cur is None:
                # 信号缺失的典型产物（NaN / inf / 非数值，如停牌股）：跳过并留痕——绝不让它
                # 走到 int() 把整轮 reconcile 炸掉（已发单的对账报告会连残量一起丢失）
                self.log(f'[executor] 目标/持仓量非有限数，跳过 {sym!r}: '
                         f'target={raw!r} volume={cur_raw!r}')
                continue
            delta = tgt - cur
            if abs(delta) < self.lot_size:
                continue
            if delta < 0:
                sells.append((sym, delta))
            else:
                buys.append((sym, delta))

        n_placed = 0
        unreachable = False
        for sym, delta in sells + buys:
            if n_placed >= self.max_orders_per_cycle:
                rep.residual_target[sym] = delta
                continue
            if unreachable:
                rep.residual_target[sym] = delta
                continue
            vol = abs(delta)
            if delta < 0:
                # T+1：只能卖可用部分
                avail = current.get(sym, {}).get('available', 0.0)
                vol = min(vol, avail)
                if vol < self.lot_size:
                    rep.residual_target[sym] = delta  # 全部冻结，留待可用
                    continue
                side = 'SELL'
            else:
                side = 'BUY'
            vol = int(vol // self.lot_size) * self.lot_size
            if vol <= 0:
                continue
            px = _finite_number(prices.get(sym))
            px = px if (px is not None and px > 0) else None   # NaN/inf/负价：退市价单，不发畸形限价
            oc = self._place_one(sym, side, vol, px)
            rep.orders.append(oc)
            n_placed += 1
            self.log(f'[executor] {sym} {side} {vol}@{px} → {oc.outcome}'
                     f'{"(" + str(oc.risk_code) + ")" if oc.risk_code else ""}')
            # 残量：目标差量 - 已成交
            done = oc.filled_volume * (1 if side == 'BUY' else -1)
            resid = delta - done
            if abs(resid) >= self.lot_size:
                rep.residual_target[sym] = resid
            if oc.outcome == 'UNREACHABLE':
                unreachable = True   # 服务不可达：剩余全部留待下轮
        rep.finished_at = _dt.datetime.now().isoformat(timespec='seconds')
        return rep
