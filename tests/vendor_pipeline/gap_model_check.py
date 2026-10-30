#!/usr/bin/env python3
"""gap_model_check.py — D5 理论价差后检器 v2：被吸收价差 vs 理论价差的残差榜。

模型（价基准语义白名单的理论形态，v2 按频率分流）：
  1d:  native = T-1 日线收盘 × (1 ± s)（下单时可见价，防未来）
       vendor（bt） = 当根（T 日）日线收盘
  1m:  native = fill_ts 所在根 1m close × (1 ± s)（2026-10-30 精化实证：
       SNDK #5 1468.8524=09:36 根 close×1.001 精确；撮合=下一根事件、
       取价=当根 close+滑点——与 1d「T-1 防未来」不同源，勿混用）
       vendor（bt） = submit_ts 所在根 1m close
  crypto 首日 warmup 边界（模型不适用分列）：crypto 1d 用例窗口首日的
       盘中提交在收盘事件兜底撮合，参考价=当日实时快照族（实测反推散布
       于当日 15:02~18:49 多根 bar，无法唯一定位，亦非 T-1 日线收盘）——
       1d 理论模型前提不成立，分列 model_na 不计残差统计。

残差 = 实测 gap − 理论 gap ≈ 0 → 价差被正确解释；残差大 = 滑点模型/价格数据/
撮合时点错——比白名单粗阈值灵敏一个量级。

输入：cross_matrix/multi_asset 产物目录（json 含 whitelisted_price_diffs[D2 通道]）
      + run__orders_df.json（对齐 ts）+ timebased 数据目录。
用法：python3 gap_model_check.py /tmp/cross_matrix_full_1030 [/tmp/multi_asset_1030 ...]
"""
import json, os, re, glob, sys
from datetime import date, timedelta

R = '/mnt/ssd2/finhack-dev/demo_project/data/market/kline/timebased'

_diff_re = re.compile(
    r'#(\d+)\s+(\S+)\s+(BUY|SELL|CLOSE_LONG|CLOSE_SHORT)[^:]*:\s+native=([\d.]+)\s+vs\s+\S+=([\d.]+)')


def _read_csv_bars(market, freq, ymd, sym):
    p = os.path.join(R, market, freq, ymd, f'{market}_kline_merged.csv')
    if not os.path.exists(p):
        c = glob.glob(os.path.join(R, market, freq, ymd, '*.csv'))
        p = c[0] if c else None
    out = []
    if p:
        for line in open(p):
            q = line.split(',')
            if len(q) >= 6 and q[1] == sym:
                try:
                    out.append((q[0], float(q[5])))
                except ValueError:
                    pass
    return out


def load_closes(market, sym, d0, d1):
    """timebased 1d 日文件 → {date: close}（d0..d1 区间，1d 频率）"""
    out = {}
    d = d0
    while d <= d1:
        for ts, cl in _read_csv_bars(market, '1d', d.strftime('%Y/%m/%d'), sym):
            out[ts[:10]] = cl
        d += timedelta(days=1)
    return out


def bars_1m(market, sym, days):
    """timebased 1m → [(ts, close)] 按日拼接（days=日期串列表，升序）"""
    out = []
    for ymd in days:
        out += _read_csv_bars(market, '1m', ymd, sym)
    return out


def prev_close(closes, dstr):
    ds = sorted(c for c in closes if c < dstr)
    return closes[ds[-1]] if ds else None


def check_matrix(mx_dir):
    j = os.path.join(mx_dir, 'cross_matrix.json')
    j2 = os.path.join(mx_dir, 'multi_asset_matrix.json')
    src = j if os.path.exists(j) else (j2 if os.path.exists(j2) else None)
    if not src:
        return []
    rows = json.load(open(src))
    out = []
    for r in rows:
        cmp_ = r.get('compare') or {}
        wl = cmp_.get('whitelisted_price_diffs') or []
        if not wl:
            continue
        tag = r.get('tag') or f"{r.get('market')}_{r.get('strategy')}_{r.get('freq')}"
        market, freq = r.get('market'), r.get('freq')
        start_day = str(r.get('start'))[:10]
        case_dir = os.path.join(mx_dir, tag)
        if not os.path.isdir(case_dir):
            cands = [d for d in os.listdir(mx_dir)
                     if d.startswith(str(market)) and r.get('strategy', '') in d]
            case_dir = os.path.join(mx_dir, cands[0]) if cands else None
        if not case_dir:
            continue
        op = os.path.join(case_dir, 'run__orders_df.json')
        if not os.path.exists(op):
            continue
        orders = json.load(open(op))
        d0 = date.fromisoformat(start_day) - timedelta(days=10)
        d1 = date.fromisoformat(str(r.get('end'))[:10])
        sym_closes, sym_1m_cache = {}, {}
        for diff in wl:
            m = _diff_re.search(diff)
            if not m:
                continue
            idx, sym, side, px_nat, px_vnd = m.groups()
            px_nat, px_vnd = float(px_nat), float(px_vnd)
            measured = abs(px_vnd - px_nat) / px_nat
            fills = [o for o in orders if (o.get('filled_volume') or 0) > 0]
            o = fills[int(idx)] if int(idx) < len(fills) else None
            if not o:
                continue
            sign = 1 if side in ('BUY', 'CLOSE_SHORT') else -1
            ts = o['submit_ts'][:10]

            # ---- crypto 首日 warmup 边界：1d 模型前提不成立，分列 ----
            if (freq == '1d' and str(market).startswith('global_crypto')
                    and ts == start_day):
                out.append(dict(tag=tag, idx=idx, sym=sym, side=side, ts=ts,
                                measured=round(measured, 4), resid=None,
                                model='warmup_boundary',
                                note='模型不适用: 撮合参考价=当日实时快照族非T-1日线收盘',
                                px_nat=px_nat, px_vnd=px_vnd))
                continue

            # ---- 1m 分钟级模型 ----
            if freq == '1m':
                fill_ts, sub_ts = str(o.get('fill_ts') or ''), str(o.get('submit_ts') or '')
                if not fill_ts or not sub_ts:
                    continue
                days = sorted({sub_ts[:10].replace('-', '/'), fill_ts[:10].replace('-', '/')})
                if sym not in sym_1m_cache:
                    sym_1m_cache[sym] = bars_1m(market, sym, days)
                bs = sym_1m_cache[sym]
                cur_f = [b for b in bs if b[0][:16] <= fill_ts[:16]]
                cur_s = [b for b in bs if b[0][:16] <= sub_ts[:16]]
                if not cur_f or not cur_s:
                    continue
                fill_bar, sub_bar = cur_f[-1], cur_s[-1]
                best = None
                for s in (0.0, 0.001, 0.002):
                    nat_th = fill_bar[1] * (1 + sign * s)
                    theo = abs(sub_bar[1] - nat_th) / nat_th
                    resid = measured - theo
                    if best is None or abs(resid) < abs(best[1]):
                        best = (s, resid, theo)
                out.append(dict(tag=tag, idx=idx, sym=sym, side=side, ts=ts,
                                measured=round(measured, 4), theo=round(best[2], 4),
                                resid=round(best[1], 4), slip=best[0],
                                model='1m_bar',
                                px_nat=px_nat, px_vnd=px_vnd,
                                fill_bar=fill_bar[0][-9:], sub_bar=sub_bar[0][-9:]))
                continue

            # ---- 1d 日线模型（原 v1 逻辑）----
            if sym not in sym_closes:
                try:
                    sym_closes[sym] = load_closes(market, sym, d0, d1)
                except Exception:
                    sym_closes[sym] = {}
            cl = sym_closes[sym]
            pc = prev_close(cl, ts)
            c0 = cl.get(ts)
            if not pc or not c0:
                continue
            best = None
            for s in (0.0, 0.001, 0.002):
                nat_th = pc * (1 + sign * s)
                theo = abs(c0 - nat_th) / nat_th
                resid = measured - theo
                if best is None or abs(resid) < abs(best[1]):
                    best = (s, resid, theo)
            out.append(dict(tag=tag, idx=idx, sym=sym, side=side, ts=ts,
                            measured=round(measured, 4), theo=round(best[2], 4),
                            resid=round(best[1], 4), slip=best[0],
                            model='1d_close',
                            px_nat=px_nat, px_vnd=px_vnd, pc=pc, c0=c0))
    return out


def main():
    dirs = sys.argv[1:]
    all_rows = []
    for d in dirs:
        all_rows += check_matrix(d)
    ok = [r for r in all_rows if r.get('resid') is not None]
    na = [r for r in all_rows if r.get('resid') is None]
    ok.sort(key=lambda r: -abs(r['resid']))
    print(f'D5 理论价差检验 v2: 模型内 {len(ok)} 笔 + 模型外 {len(na)} 笔'
          f'（残差=实测-理论，|残差| 降序）')
    print(f"{'用例':28s} {'#':>2s} {'标的':10s} {'日':10s} {'模型':8s} {'实测':>7s} {'理论':>7s} {'残差':>7s} 滑点")
    for r in ok[:25]:
        print(f"{r['tag'][:28]:28s} {r['idx']:>2s} {r['sym']:10s} {r['ts']:10s} "
              f"{r.get('model','')[:8]:8s} {r['measured']:7.3f} {r.get('theo',0):7.3f} "
              f"{r['resid']:+7.3f} {r.get('slip','-')}")
    if na:
        print(f'\n模型外形态（不计残差统计）:')
        for r in na:
            print(f"  {r['tag'][:28]:28s} {r['idx']:>2s} {r['sym']:10s} {r['ts']} "
                  f"{r['model']}: {r['note']}（实测 {r['measured']:.3f}）")
    n_good = sum(1 for r in ok if abs(r['resid']) <= 0.005)
    print(f'\n模型内 |残差|≤0.5%: {n_good}/{len(ok)}'
          f'（残差大 = 滑点模型/价格数据/撮合时点错——白名单粗阈值抓不到）')
    # 残差榜落盘：就地写第一个输入矩阵目录（产物与来源同处，便于钻取复盘）
    out_p = os.path.join(dirs[0], 'gap_model_residuals.json') if dirs \
        else 'gap_model_residuals.json'
    json.dump(all_rows, open(out_p, 'w'), ensure_ascii=False, indent=1)
    print(f'[out] {out_p}')


if __name__ == '__main__':
    main()
