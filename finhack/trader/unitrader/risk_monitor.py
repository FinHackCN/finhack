# -*- coding: utf-8 -*-
"""净值监控与回撤三级熔断（M10-T5）。

分级（默认阈值可配）：
  warn   回撤 ≥ 5%   告警（on_warn 回调 + 审计），不动作
  reduce 回撤 ≥ 8%   自动减仓：目标持仓 = 当前 × (1-reduce_ratio)，
                     走 ReconcileExecutor（卖出方向天然受 available/T+1
                     约束——熔断减仓不会制造 A 股 T+1 废单风暴）
  halt   回撤 ≥ 10%  停止开仓：executor 置 guard（BUY 一律拒绝）；
                     flatten=True 时同时全平（紧急撤离，默认关）

峰值语义：running peak（新高上移不回落）；reset() 人工复位（如补仓后）。
状态持久化：state_json 路径给定则落盘（跨进程重启保留峰值/halted）。
"""
from __future__ import annotations

import json
import math
import os
import time
from typing import Any, Callable, Dict, Optional


class DrawdownCircuitBreaker:
    """通道无关熔断器（channel + executor 注入；也可独立对任意权益序列工作）。"""

    DEFAULT_LEVELS = {'warn': 0.05, 'reduce': 0.08, 'halt': 0.10}
    # 阈值比较容差：规格是「回撤 ≥ 阈值」，但 (peak - equity) / peak 在浮点下可能
    # 比数学值小 1 ulp（实测权益恰为峰值的 90% 时 60% 被判成 reduce）。
    _GE_EPS = 1e-12

    def __init__(self, channel=None, executor=None,
                 levels: Optional[Dict[str, float]] = None,
                 reduce_ratio: float = 0.5,
                 flatten_on_halt: bool = False,
                 state_json: Optional[str] = None,
                 on_event: Optional[Callable[[str, Dict], None]] = None,
                 log: Callable[[str], None] = print):
        self.channel = channel
        self.executor = executor
        self.levels = dict(self.DEFAULT_LEVELS)
        self.levels.update(levels or {})
        self.reduce_ratio = float(reduce_ratio)
        self.flatten_on_halt = bool(flatten_on_halt)
        self.state_json = state_json
        self.on_event = on_event
        self.log = log
        self.peak: float = 0.0
        self.halted: bool = False
        self.last_level: str = 'normal'
        self.history = []            # [(ts, equity, drawdown, level)]
        self._load_state()

    # ------------------------------------------------------------------
    def _load_state(self) -> None:
        if self.state_json and os.path.exists(self.state_json):
            try:
                s = json.load(open(self.state_json, encoding='utf-8'))
                peak = float(s.get('peak') or 0)
                # 状态文件里的 NaN / Infinity / 负数峰值会让回撤恒为 NaN → 熔断器永久失效
                self.peak = peak if math.isfinite(peak) and peak >= 0 else 0.0
                self.halted = bool(s.get('halted'))
                self.last_level = s.get('last_level', 'normal')
            except Exception:
                pass
        # 【2026-12-10 修复】重启回填：halted 持久化后 executor.halt_open 也要恢复，
        # 否则进程重启后到下一次 check() 之间「停止开仓」实际失效。
        if self.halted and self.executor is not None:
            self.executor.halt_open = True

    def _save_state(self) -> None:
        if not self.state_json:
            return
        try:
            tmp = self.state_json + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump({'peak': self.peak, 'halted': self.halted,
                           'last_level': self.last_level,
                           'updated': time.strftime('%F %T')}, f)
            os.replace(tmp, self.state_json)
        except Exception as e:
            self.log(f'[breaker] 状态落盘失败: {e}')

    def _emit(self, level: str, info: Dict[str, Any]) -> None:
        info = {'level': level, 'ts': time.strftime('%F %T'), **info}
        self.log(f'[breaker] {info}')
        if self.on_event:
            try:
                self.on_event(level, info)
            except Exception as e:
                self.log(f'[breaker] on_event 回调异常: {e}')

    # ------------------------------------------------------------------
    def classify(self, equity: float) -> Dict[str, Any]:
        """更新峰值并分级（不动作）。"""
        if not math.isfinite(equity):
            # 【2026-12-20 全面测试修复】NaN 是「读数不可用」不是行情：旧逻辑各级比较
            # 全为 False 落到 normal，check() 据此走「回撤修复」解除熔断；inf 则被
            # 记成峰值，此后回撤恒为 NaN，熔断器永久失效。安全语义同下方「权益非正」。
            return {'level': 'unknown', 'drawdown': 0.0,
                    'equity': equity, 'peak': self.peak}
        if equity <= 0:
            # 【2026-12-10 修复】权益非正（现金耗尽/数据异常）不应返回 normal——
            # 旧逻辑会让归零权益走「回撤修复」分支解除熔断。安全语义：
            # 有峰值基准则等价满回撤（halt）；无基准则状态不可知。
            if self.peak > 0:
                return {'level': 'halt', 'drawdown': 1.0,
                        'equity': equity, 'peak': self.peak}
            return {'level': 'unknown', 'drawdown': 0.0,
                    'equity': equity, 'peak': 0.0}
        if equity > self.peak:
            self.peak = equity
        dd = (self.peak - equity) / self.peak if self.peak > 0 else 0.0
        level = 'normal'
        if dd >= self.levels['halt'] - self._GE_EPS:
            level = 'halt'
        elif dd >= self.levels['reduce'] - self._GE_EPS:
            level = 'reduce'
        elif dd >= self.levels['warn'] - self._GE_EPS:
            level = 'warn'
        self.history.append((time.strftime('%F %T'), equity, round(dd, 4), level))
        self.history = self.history[-500:]
        return {'level': level, 'drawdown': round(dd, 4),
                'equity': equity, 'peak': self.peak}

    # ------------------------------------------------------------------
    def check(self, equity: Optional[float] = None) -> Dict[str, Any]:
        """主入口：拉权益（或显式传入）→ 分级 → 执行对应动作。"""
        if equity is None:
            try:
                acct = self.channel.get_account() if self.channel else None
                equity = float((acct or {}).get('total') or 0)
            except Exception as e:
                # 【2026-12-20 第二轮修复】拉权益异常 = 权益不可得（同下方 ≤0 分支）：
                # 状态不变、不落盘，异常不冲出 check()。
                return {'level': 'unknown',
                        'reason': f'权益不可得（{type(e).__name__}: {e}）'}
            if equity <= 0:
                return {'level': 'unknown', 'reason': '权益不可得'}

        st = self.classify(equity)
        if st['level'] == 'unknown':
            # 状态不可知：不迁移 last_level、不动作（尤其不解除熔断）、不落盘
            return st
        level = st['level']
        prev, self.last_level = self.last_level, level

        if level == 'warn' and prev != 'warn':
            self._emit('warn', {**st, 'action': '告警（不动作）'})
        elif level == 'reduce' and prev not in ('reduce', 'halt'):
            self._emit('reduce', {**st, 'action': f'自动减仓 {self.reduce_ratio:.0%}'})
            if not self._do_reduce():
                # 【2026-12-20 第二轮修复】减仓没真正执行（持仓读失败 / 执行器中止 / 异常）
                # 不算完成：回滚锁存，下一次 check 仍在 reduce 区间就重试。旧逻辑把失败
                # 也锁存成「已减仓」，本次回撤内不再减仓。
                self.last_level = prev
        elif level == 'halt':
            if prev != 'halt':
                self._emit('halt', {**st,
                                    'action': '停止开仓' +
                                    ('+全平' if self.flatten_on_halt else '')})
                self._do_halt()
            else:  # 已 halt：保持，仅刷新峰值记录
                pass
        elif level == 'normal' and prev != 'normal':
            self._emit('recover', {**st, 'action': '回撤修复'})
            self._unhalt()
        self._save_state()
        return st

    # ------------------------------------------------------------------
    def _do_reduce(self) -> bool:
        """自动减仓：目标 = 当前 × (1-reduce_ratio)，走执行器（过 T+1/限额）。

        返回 True = 无需动作或已把目标交给执行器；False = 想减仓但没执行成
        （持仓读失败 / 执行器中止 / 异常），调用方据此不锁存、下次 check 重试。
        """
        if not (self.channel and self.executor):
            self._emit('reduce', {'error': 'channel/executor 未注入，跳过减仓'})
            return True      # 告警模式（未注入执行通道）：没有可重试的动作
        try:
            positions = self.channel.get_positions() or []
            prices = getattr(self.channel, 'last_prices', None) or {}
            target = {}
            for p in positions:
                sym = p.get('symbol')
                vol = float(p.get('volume') or 0)
                if sym and vol > 0:
                    keep = int(vol * (1 - self.reduce_ratio))
                    # 减仓不变量：目标 ∈ [0, 当前持仓]。reduce_ratio 配成负数时旧逻辑
                    # 会给出大于持仓的目标（执行器在回撤时加仓）；>1 时给出负目标。
                    target[sym] = min(int(vol), max(0, keep))   # 少于目标的部分被执行器卖出
            rep = self.executor.reconcile(target, prices)
        except Exception as e:
            self._emit('reduce_error', {'error': f'{type(e).__name__}: {e}'})
            return False
        aborted = getattr(rep, 'aborted', None)
        if isinstance(aborted, str) and aborted:
            # 【2026-12-20 第二轮修复】执行器中止（如持仓读失败，本轮一单未下）≠ 减仓完成
            self._emit('reduce_error', {'error': f'执行器中止: {aborted}',
                                        'summary': rep.summary()})
            return False
        self._emit('reduce_done', {'summary': rep.summary(),
                                   'residual': rep.residual_target})
        return True

    def _do_halt(self) -> None:
        self.halted = True
        if self.executor is not None:
            self.executor.halt_open = True     # 执行器拒新开仓（BUY）
        if self.flatten_on_halt and self.channel and self.executor:
            try:
                positions = self.channel.get_positions() or []
                prices = getattr(self.channel, 'last_prices', None) or {}
                self.executor.reconcile({p['symbol']: 0 for p in positions
                                         if p.get('volume')}, prices)
            except Exception as e:
                self._emit('halt_flatten_error', {'error': str(e)})

    def _unhalt(self) -> None:
        self.halted = False
        if self.executor is not None:
            self.executor.halt_open = False

    def reset(self) -> None:
        """人工复位（峰值归零重学；halt 解除）。"""
        self.peak = 0.0
        self.last_level = 'normal'
        self._unhalt()
        self._save_state()
        self._emit('reset', {'action': '人工复位'})
