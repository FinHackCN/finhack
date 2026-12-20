# -*- coding: utf-8 -*-
"""M8-1d 验收测试：三张表持久化 + 回放。

用真实生产数据（cn_stock 1d parquet，ma_cross 策略，2024-03-01~2024-06-30
约 80 个交易日）跑 paper 模拟，验证：
  1. data/paper/{run_id}/ 三张表 parquet+csv + run_meta.json 齐全，schema 列齐
  2. 连续 ≥5 个交易日快照（实际 ~80 日）
  3. 独立回放（paper_replay）逐日重建 == 快照（现金/持仓/NAV，容差 0.01 元）
  4. 全部成交可回放（回放 fills 计数 == 表行数）
  5. legacy 与 bar_replay 两模式均通过（bar_replay 另见 test_paper_matching）

运行：
  cd /mnt/ssd2/finhack-dev && \
  /root/anaconda3/envs/finhack-dev/bin/python test/paper/test_paper_ledger.py
"""
import glob
import os
import shutil
import sys
from types import SimpleNamespace

# 【fulltest 2026-12-20 D-T1】硬闸：测试项目目录必须显式给出且禁止指向生产目录（线上
# finhack server 的 --project_path 就在 /mnt/ssd2/finhack-dev 下）；被测代码取本文件所在仓库根——
# 原来硬编码线上 editable 安装目录，在 worktree/副本里跑也永远测的是线上代码。
PROJ = os.environ.get('FINHACK_TEST_PROJECT', '')
if not PROJ:
    raise SystemExit('FINHACK_TEST_PROJECT 未设置：拒绝使用默认/生产项目目录'
                     '（请 finhack init 一个临时项目后 export FINHACK_TEST_PROJECT=<临时目录>）')
if os.path.realpath(PROJ).startswith('/mnt/ssd2/finhack-dev'):
    raise SystemExit(f'拒绝：FINHACK_TEST_PROJECT 指向生产目录 {PROJ!r}')
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from finhack.trader.unitrader.paper_ledger import (  # noqa: E402
    FILL_COLUMNS, ORDER_COLUMNS, SNAPSHOT_COLUMNS, list_runs, load_meta,
    load_tables, paper_root)
from finhack.trader.unitrader.paper_replay import (  # noqa: E402
    replay_state, validate_against_snapshots)

TEST_TAG = 'm8test'


def _cleanup():
    for d in glob.glob(os.path.join(paper_root(PROJ), f'{TEST_TAG}_*')):
        shutil.rmtree(d, ignore_errors=True)


def _run_paper(match_mode: str, run_id: str):
    from finhack.trader.unitrader.unitrader_trader import UnitraderTrader
    args = SimpleNamespace(
        market='cn_stock', freq='1d',
        start_time='2024-03-01', end_time='2024-06-30',
        strategy='ma_cross', cash=1_000_000.0, account_type='stock',
        project_path=PROJ, channel='paper', paper_match=match_mode,
        run_id=run_id)
    trader = UnitraderTrader(args)
    res = trader.run()
    return res


def _check_schema_and_files(run_id: str):
    run_dir = os.path.join(paper_root(PROJ), run_id)
    for name, cols in (('orders', ORDER_COLUMNS), ('fills', FILL_COLUMNS),
                       ('snapshots', SNAPSHOT_COLUMNS)):
        for ext in ('parquet', 'csv'):
            p = os.path.join(run_dir, f'{name}.{ext}')
            assert os.path.exists(p), f'缺文件 {p}'
    assert os.path.exists(os.path.join(run_dir, 'run_meta.json')), '缺 run_meta.json'
    tables = load_tables(run_dir)
    for name, cols in (('orders', ORDER_COLUMNS), ('fills', FILL_COLUMNS),
                       ('snapshots', SNAPSHOT_COLUMNS)):
        df = tables[name]
        missing = [c for c in cols if c not in df.columns]
        assert not missing, f'{name} 缺列 {missing}'
    meta = load_meta(run_dir)
    assert meta['run_id'] == run_id
    assert meta['schema_version'] == '1'
    assert meta['ctx']['strategy'] == 'ma_cross'
    return tables, meta


def _check_replay(run_id: str, tables):
    # 1) 逐日独立重放 vs 快照
    run_dir = os.path.join(paper_root(PROJ), run_id)
    rep = validate_against_snapshots(run_dir)
    assert rep['ok'], f'回放校验失败: {rep["failures"][:5]}'
    assert rep['days'] >= 5, f'快照天数不足 5: {rep["days"]}'
    # 2) 全部成交可回放（末日重放 fills 计数 == 表行数）
    fills = tables['fills']
    last_date = str(tables['snapshots']['date'].max())[:10]
    st = replay_state(run_dir, upto_date=last_date)
    assert st['n_fills_applied'] == len(fills), \
        f"回放 fills {st['n_fills_applied']} != 表行数 {len(fills)}"
    # 3) 任选中日重建（M8-1c：任一时点）
    snaps = tables['snapshots']
    acct_days = sorted({str(d)[:10] for d in snaps[snaps['kind'] == 'account']['date']})
    mid_day = acct_days[len(acct_days) // 2]
    st_mid = replay_state(run_dir, upto_date=mid_day)
    day_acct = snaps[(snaps['kind'] == 'account')
                     & (snaps['date'].astype(str).str[:10] == mid_day)].iloc[0]
    assert abs(st_mid['nav'] - float(day_acct['nav'])) <= 0.01, \
        f"{mid_day} 中日重放 nav {st_mid['nav']} != 快照 {day_acct['nav']}"
    # 4) list_runs 可见
    assert any(r['run_id'] == run_id for r in list_runs(PROJ))
    return rep['days']


def test_legacy():
    _cleanup()
    run_id = f'{TEST_TAG}_ledger_legacy'
    _run_paper('legacy', run_id)
    tables, meta = _check_schema_and_files(run_id)
    assert meta['match_mode'] == 'legacy'
    # legacy：策略当期应有成交与订单
    assert len(tables['orders']) > 0, 'legacy 无订单'
    assert len(tables['fills']) > 0, 'legacy 无成交'
    assert set(tables['fills']['assumption']) == {'legacy_close_v1'}
    days = _check_replay(run_id, tables)
    print(f'[PASS] legacy 三张表+回放：orders={len(tables["orders"])} '
          f'fills={len(tables["fills"])} days={days}')


def test_bar_replay_tables():
    run_id = f'{TEST_TAG}_ledger_bar'
    _run_paper('bar_replay', run_id)
    tables, meta = _check_schema_and_files(run_id)
    assert meta['match_mode'] == 'bar_replay'
    assert meta['matching']['slip_type'] == 'pricerelated'
    # bar_replay：成交假设标识 + 费用开启
    if len(tables['fills']):
        assert set(tables['fills']['assumption']) <= {
            'bar_open_v1', 'bar_limit_touch_v1'}
        assert (tables['fills']['commission'] > 0).any(), '费用未计提'
    days = _check_replay(run_id, tables)
    print(f'[PASS] bar_replay 三张表+回放：orders={len(tables["orders"])} '
          f'fills={len(tables["fills"])} days={days}')


if __name__ == '__main__':
    test_legacy()
    test_bar_replay_tables()
    _cleanup()
    print('=== test_paper_ledger 全部通过 ===')
