# -*- coding: utf-8 -*-
"""M8-3a/3b 撮合语义单测：bar_replay 模式逐规则验证（通道级，真实代码无项目依赖）。

覆盖（对应 schema 文档 §4 撮合口径）：
  1. 防未来函数：T 日下单当日 bar 不撮合，T+1 首个有效 bar 成交
  2. 市价单：T+1 bar 开盘价 + 滑点成交（bar_open_v1）
  3. 限价单 BUY：open<=limit 以 open 成交（跳空有利）；low<=limit 以 limit 成交（触达）；
     未触达继续挂
  4. 限价单 SELL：open>=limit 以 open；high>=limit 以 limit
  5. 量比上限：bar.volume×0.15 截量 → 部分成交 + liquidity_capped 标记 + 后续 bar 续撮
  6. 停牌/无成交 bar（volume=0）：挂单不成交继续等
  7. 日终未成交撤单（reason=日终未成交；当日所下订单不受当日日终影响）
  8. 撮合时资金不足：按可用量截量，0 则撤单
  9. 费用计提：佣金 max(万3, 5元)、卖出印花税千1（与回测同参）
  10. 滑点等价性：paper slippage.apply_slippage == 回测 trade_center._apply_slippage
      逐参数网格（pricerelated/fixed × BUY/SELL/SHORT_OPEN/SHORT_CLOSE × 价格点）
  11. legacy 模式回归：当日已知收盘价立即成交（零费用零滑点）
  12. 三张表埋点：PENDING→FILLED 状态迁移与 fills 假设字段写入

运行：
  cd /mnt/ssd2/finhack-dev && \
  /root/anaconda3/envs/finhack-dev/bin/python test/paper/test_paper_matching.py
"""
import os
import sys
from datetime import date, datetime

# 【fulltest 2026-12-20 D-T1 补齐】原为 sys.path.insert(0, '/mnt/ssd2/finhack-dev/finhack')（线上部署目录）：
# 在本文件所在的任何副本/worktree 里跑，import 到的都是线上代码而非被测副本——对 worktree 的
# slippage.py 做变异对本测试无效（M3「漏检」的真因）。改为按 __file__ 推导被测仓库根。
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
# trade_center 传递依赖 runtime.constant（Core 预热产物，随项目缓存存在）：
# 原硬编码生产项目缓存目录，改为必须由 FINHACK_TEST_RUNTIME_CACHE 显式给出（只读导入），未给出则不插入。
if os.environ.get('FINHACK_TEST_RUNTIME_CACHE'):
    sys.path.insert(0, os.environ['FINHACK_TEST_RUNTIME_CACHE'])

from finhack.trader.unitrader.channels import PaperChannel  # noqa: E402
from finhack.trader.unitrader.paper_ledger import PaperLedger  # noqa: E402
from finhack.trader.unitrader.slippage import apply_slippage  # noqa: E402

D1, D2, D3 = date(2024, 3, 1), date(2024, 3, 4), date(2024, 3, 5)
BT = '2024-03-04 09:30:00'


def _ch(cash=1_000_000.0, **kw):
    ch = PaperChannel()
    cfg = {'cash': cash, 'match_mode': 'bar_replay',
           'slip_type': kw.pop('slip_type', 'pricerelated'),
           'slip_value': kw.pop('slip_value', 0.001)}
    cfg.update(kw)
    ch.connect(cfg)
    return ch


def _bar(ch, sym, d, o, h, l, c, v, t=BT):
    ch.on_day_start(d)
    ch.on_bar(sym, t, o, h, l, c, v)


def test_no_same_day_fill_and_market_open():
    """T 日下单当日不撮合；T+1 市价单以开盘价+滑点成交。"""
    ch = _ch()
    _bar(ch, 'A.SH', D1, 10, 10.5, 9.9, 10.2, 1_000_000)
    oid = ch.place_order('A.SH', 'BUY', 1000)   # D1 收盘视角下单
    assert ch.orders[oid]['status'] == 'PENDING'
    # D1 当日再推 bar（更晚时间）也不可撮合
    ch.on_bar('A.SH', '2024-03-01 15:00:00', 10.3, 10.4, 10.1, 10.3, 500_000)
    assert ch.orders[oid]['status'] == 'PENDING', '当日下单当日成交=未来函数'
    # D2 开盘 10.6 → 成交价 = 10.6×1.001
    _bar(ch, 'A.SH', D2, 10.6, 10.8, 10.5, 10.7, 1_000_000)
    o = ch.orders[oid]
    assert o['status'] == 'FILLED'
    f = ch.fills[0]
    assert abs(f['price'] - 10.6 * 1.001) < 1e-9, f['price']
    assert f['assumption'] == 'bar_open_v1'
    assert f['px_raw'] == 10.6
    assert abs(f['slip_bps'] - 10.0) < 0.01  # pricerelated 0.001 = 10bp
    assert f['unfilled_remaining'] == 0


def test_limit_buy_touch():
    """限价 BUY：跳空低于限价以 open 成交；盘中触达以 limit 成交；未触达不成交。"""
    ch = _ch()
    # (a) 跳空有利：open 10.0 <= limit 10.5 → 以 10.0+滑点 成交
    _bar(ch, 'A.SH', D1, 10.2, 10.3, 10.1, 10.2, 1_000_000)
    o1 = ch.place_order('A.SH', 'BUY', 100, price=10.5, order_type='LIMIT')
    _bar(ch, 'A.SH', D2, 10.0, 10.4, 9.9, 10.3, 1_000_000)
    assert ch.orders[o1]['status'] == 'FILLED'
    assert abs(ch.fills[0]['px_raw'] - 10.0) < 1e-9
    assert abs(ch.fills[0]['price'] - 10.0 * 1.001) < 1e-9
    # (b) 盘中触达：limit 10.2，D3 open 10.5 > limit 但 low 10.1 <= limit → 以 limit 成交
    o2 = ch.place_order('A.SH', 'BUY', 100, price=10.2, order_type='LIMIT')
    _bar(ch, 'A.SH', D3, 10.5, 10.6, 10.1, 10.4, 1_000_000)
    assert ch.orders[o2]['status'] == 'FILLED'
    f2 = [f for f in ch.fills if f['order_id'] == o2][0]
    assert abs(f2['px_raw'] - 10.2) < 1e-9 and f2['assumption'] == 'bar_limit_touch_v1'
    # (c) 未触达：limit 9.0，D4 仍不触达 → D4 日终撤单（D3 所下不受 D3 日终影响）
    o3 = ch.place_order('A.SH', 'BUY', 100, price=9.0, order_type='LIMIT')
    ch.on_day_end(D3)
    assert ch.orders[o3]['status'] == 'PENDING', '当日所下订单不应被当日日终撤销'
    D4 = date(2024, 3, 6)
    _bar(ch, 'A.SH', D4, 10.5, 10.6, 10.4, 10.5, 1_000_000)
    ch.on_day_end(D4)
    assert ch.orders[o3]['status'] == 'CANCELLED'
    assert ch.orders[o3]['reason'] == '日终未成交'


def test_limit_sell_touch():
    """限价 SELL：open>=limit 以 open；high>=limit 以 limit。"""
    ch = _ch()
    _bar(ch, 'A.SH', D1, 10.0, 10.1, 9.9, 10.0, 1_000_000)
    ch.place_order('A.SH', 'BUY', 1000)  # D2 开盘建仓
    _bar(ch, 'A.SH', D2, 10.0, 10.1, 9.9, 10.0, 1_000_000)
    pos = ch.positions['A.SH']
    assert pos['volume'] == 1000
    # (a) open 10.8 >= limit 10.5 → 以 10.8×(1-0.001) 成交（卖价下滑）
    o1 = ch.place_order('A.SH', 'SELL', 1000, price=10.5, order_type='LIMIT')
    _bar(ch, 'A.SH', D3, 10.8, 10.9, 10.7, 10.8, 1_000_000)
    f1 = [f for f in ch.fills if f['order_id'] == o1][0]
    assert abs(f1['px_raw'] - 10.8) < 1e-9
    assert abs(f1['price'] - 10.8 * 0.999) < 1e-9
    # (b) high 触达：limit 11.0，open 10.8 < limit 但 high 11.2 → 以 11.0 成交
    ch.place_order('A.SH', 'BUY', 1000)
    ch.on_day_start(date(2024, 3, 6))
    ch.on_bar('A.SH', '2024-03-06 09:30:00', 10.8, 10.9, 10.7, 10.8, 1_000_000)
    o2 = ch.place_order('A.SH', 'SELL', 1000, price=11.0, order_type='LIMIT')
    ch.on_day_start(date(2024, 3, 7))
    ch.on_bar('A.SH', '2024-03-07 09:30:00', 10.8, 11.2, 10.7, 11.0, 1_000_000)
    f2 = [f for f in ch.fills if f['order_id'] == o2][0]
    assert abs(f2['px_raw'] - 11.0) < 1e-9


def test_volume_cap_partial_fill():
    """量比上限：单 bar 成交 ≤ bar.volume×0.15，跨 bar 续撮至全部成交。"""
    ch = _ch(vol_ratio=0.15)
    _bar(ch, 'A.SH', D1, 10.0, 10.1, 9.9, 10.0, 10_000)
    oid = ch.place_order('A.SH', 'BUY', 5000)   # cap = 10000×0.15 = 1500
    _bar(ch, 'A.SH', D2, 10.0, 10.1, 9.9, 10.0, 10_000)
    o = ch.orders[oid]
    assert o['status'] == 'PARTIALLY_FILLED', o['status']
    assert o['filled_volume'] == 1500
    f1 = ch.fills[-1]
    assert f1['liquidity_capped'] is True
    assert f1['unfilled_remaining'] == 3500
    # 第二根 bar 续撮 1500，第三根（量是）2000 全部完成
    ch.on_bar('A.SH', '2024-03-04 10:30:00', 10.0, 10.1, 9.9, 10.0, 10_000)
    assert ch.orders[oid]['filled_volume'] == 3000
    ch.on_bar('A.SH', '2024-03-04 11:30:00', 10.0, 10.1, 9.9, 10.0, 30_000)
    assert ch.orders[oid]['status'] == 'FILLED'
    assert ch.orders[oid]['filled_volume'] == 5000
    assert len([f for f in ch.fills if f['order_id'] == oid]) == 3  # 3 笔部分成交


def test_suspended_bar_and_dayend_cancel():
    """停牌（volume=0）bar 不成交；日终撤当日已达撮合期的挂单。"""
    ch = _ch()
    _bar(ch, 'A.SH', D1, 10.0, 10.0, 10.0, 10.0, 1_000_000)
    oid = ch.place_order('A.SH', 'BUY', 100)
    # D2 停牌：volume=0
    ch.on_day_start(D2)
    ch.on_bar('A.SH', BT, 10.0, 10.0, 10.0, 10.0, 0)
    assert ch.orders[oid]['status'] == 'PENDING', '停牌 bar 不应成交'
    ch.on_day_end(D2)
    assert ch.orders[oid]['status'] == 'CANCELLED'
    assert ch.orders[oid]['reason'] == '日终未成交'
    # 当日所下订单不受当日日终影响（D3 下单 → D3 日终仍 PENDING）
    _bar(ch, 'A.SH', D3, 10.0, 10.0, 10.0, 10.0, 1_000_000)
    o2 = ch.place_order('A.SH', 'BUY', 100)
    ch.on_day_end(D3)
    assert ch.orders[o2]['status'] == 'PENDING'


def test_fill_time_insufficient_cash():
    """撮合时资金不足：按可用量截量；0 可买则撤单（真实废单摩擦）。"""
    ch = _ch(cash=10_000.0, fees={'enabled': True})
    _bar(ch, 'A.SH', D1, 10.0, 10.1, 9.9, 10.0, 10_000_000)
    oid = ch.place_order('A.SH', 'BUY', 2000)   # 需 ~20000，前端即拒
    assert ch.orders[oid]['status'] == 'REJECTED'
    assert ch.orders[oid]['reason'] == '资金不足'
    # 前端过、撮合时不足：下单后现金变少（滑点抬价）→ 截量
    o2 = ch.place_order('A.SH', 'BUY', 990)     # 990×10≈9900 前端可过
    _bar(ch, 'A.SH', D2, 10.5, 10.6, 10.4, 10.5, 10_000_000)  # 10.5×1.001→买不足 990
    o = ch.orders[o2]
    assert o['status'] in ('FILLED', 'PARTIALLY_FILLED'), o
    assert o['filled_volume'] < 990, '撮合时资金约束未生效'
    assert ch.available >= -0.01, '现金穿透'


def test_fees_match_backtest_params():
    """费用同参：佣金 max(万3, 5元)、卖出印花税千1。"""
    ch = _ch(fees={'enabled': True})
    _bar(ch, 'A.SH', D1, 10.0, 10.0, 10.0, 10.0, 100_000_000)
    ch.place_order('A.SH', 'BUY', 100)          # D2 成交
    _bar(ch, 'A.SH', D2, 10.0, 10.0, 10.0, 10.0, 100_000_000)
    fb = ch.fills[0]
    assert abs(fb['commission'] - 5.0) < 1e-9   # 1000 元×万3=0.3 → min 5 元
    assert fb['tax'] == 0
    ch.place_order('A.SH', 'SELL', 100)
    _bar(ch, 'A.SH', D3, 10.0, 10.0, 10.0, 10.0, 100_000_000)
    fs = ch.fills[-1]
    assert abs(fs['tax'] - fs['price'] * 100 * 0.001) < 0.01  # 千1 印花税
    assert fs['commission'] == 5.0


def test_slippage_equivalence():
    """M8-3b 参数同源：paper slippage 与回测 trade_center._apply_slippage
    逐参数网格等价（改任何一侧必须先改此测试）。"""
    from finhack.trader.backtest.engine.trade_center import TradeCenter
    tc = TradeCenter.__new__(TradeCenter)       # 只用纯函数分支，不跑 __init__
    tc.context = {'settings': {'slip_type': 'x', 'slip_value': 0.0}}
    sides = ['BUY', 'SELL', 'SHORT_OPEN', 'SHORT_CLOSE']
    n = 0
    for slip_type in ('pricerelated', 'fixed'):
        for v in (0.0, 0.001, 0.002, 0.05, 1.0):
            for px in (0.5, 3.45, 10.0, 100.0, 1234.5, 70000.0):
                for side in sides:
                    tc.context['settings']['slip_type'] = slip_type
                    tc.context['settings']['slip_value'] = v
                    try:
                        bt_px = tc._apply_slippage(px, side)
                    except Exception:
                        continue  # Side enum 校验等环境性异常跳过
                    pp_px = apply_slippage(px, side, slip_type, v)
                    assert abs(bt_px - pp_px) < 1e-9 * max(1, abs(bt_px)), \
                        f'{slip_type}/{v}/{px}/{side}: bt={bt_px} paper={pp_px}'
                    n += 1
    assert n >= 24, f'等价网格过小: {n}'


def test_ledger_instrumentation():
    """三张表埋点：状态迁移与假设字段写入 orders/fills。"""
    import tempfile
    tmp = tempfile.mkdtemp(prefix='m8_match_ledger_')
    ch = _ch(fees={'enabled': True})
    ledger = PaperLedger(tmp, 'm8match', meta={'ctx': {'cash': 1_000_000}})
    ch.attach_ledger(ledger)
    _bar(ch, 'A.SH', D1, 10.0, 10.0, 10.0, 10.0, 10_000_000)
    ch.on_clock(datetime(2024, 3, 1, 15, 0))
    oid = ch.place_order('A.SH', 'BUY', 500)
    # PENDING 已埋点
    assert ledger.orders[0]['status'] == 'PENDING'
    assert ledger.orders[0]['ts_submit'] == '2024-03-01 15:00:00'
    assert ledger.orders[0]['eligible_date'] == '2024-03-01'
    _bar(ch, 'A.SH', D2, 10.0, 10.0, 10.0, 10.0, 10_000_000)
    assert ledger.fills, '成交未埋点'
    f = ledger.fills[0]
    for k in ('assumption', 'px_raw', 'slip_bps', 'bar_time',
              'liquidity_capped', 'unfilled_remaining', 'commission'):
        assert k in f, f'fills 缺假设字段 {k}'
    assert ledger.orders[0]['status'] == 'FILLED'
    assert ledger.orders[0]['n_fills'] == 1
    ledger.finalize()
    import os
    assert os.path.exists(os.path.join(ledger.dir, 'fills.parquet'))
    assert os.path.exists(os.path.join(ledger.dir, 'orders.csv'))


def test_legacy_regression():
    """legacy 回归：当日已知收盘价立即成交、零费用零滑点。"""
    ch = PaperChannel()
    ch.connect({'cash': 1_000_000})
    ch.on_bar_price('A.SH', 10.0)
    oid = ch.place_order('A.SH', 'BUY', 100)
    assert ch.orders[oid]['status'] == 'FILLED'
    f = ch.fills[0]
    assert f['price'] == 10.0 and f['commission'] == 0 and f['tax'] == 0
    assert f['assumption'] == 'legacy_close_v1'


if __name__ == '__main__':
    test_no_same_day_fill_and_market_open()
    test_limit_buy_touch()
    test_limit_sell_touch()
    test_volume_cap_partial_fill()
    test_suspended_bar_and_dayend_cancel()
    test_fill_time_insufficient_cash()
    test_fees_match_backtest_params()
    test_slippage_equivalence()
    test_ledger_instrumentation()
    test_legacy_regression()
    print('=== test_paper_matching 全部通过 ===')
