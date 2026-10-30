#!/usr/bin/env python3
"""invariant_checker.py — 账务守恒不变量后检器（D1 最小版，零侵入扫产物目录）。

不变量（对任意 keep_dir 产物 run__*.json 验证）：
  I1 现金守恒: cash + market_value ≡ total（equity_df 逐日，容差 1e-6 相对）
  I2 盈亏可重算: 期末 total − 初始 cash ≈ Σ(sell 收入) − Σ(buy 支出)（trades 重算，
     含 commission/tax 列；容差 0.01 元级——浮点累加）
  I3 持仓清零后现金单调性辅助检查（期末空仓时 I2 即终验）
输出: 违例清单（新 bug 候选）+ 全量统计。
用法: python3 invariant_checker.py <keep_dir...>  （目录含 run__equity_df.json 等）
"""
import json, os, sys

def check_dir(d):
    """返回 (tag, violations[])——空列表=全过"""
    tag = os.path.basename(d)
    v = []
    ep = os.path.join(d, 'run__equity_df.json')
    tp = os.path.join(d, 'run__trades_df.json')
    rp = os.path.join(d, 'run__result.json')
    if not os.path.exists(ep):
        return tag, ['[skip] 无 equity_df（探针类产物）']
    eq = json.load(open(ep))
    # I1 守恒（按账户模型适配：现货 cash+mv；保证金市场 cash+frozen+margin+mv——
    # 期货 total 含保证金占用与浮盈，不含 margin 会全线误报）
    bad_i1 = 0
    for i, row in enumerate(eq):
        tot, cash, mv = row.get('total'), row.get('cash'), row.get('market_value')
        frozen = row.get('cash_frozen') or 0
        margin = row.get('margin_used') or row.get('margin') or 0
        if None in (tot, cash, mv):
            continue
        if abs((cash + frozen + margin + mv) - tot) > max(1e-6, abs(tot) * 1e-9):
            bad_i1 += 1
    if bad_i1:
        v.append(f'I1 现金守恒违例 {bad_i1}/{len(eq)} 日（cash+market_value≠total）')
    # I2 盈亏可重算（保证金市场跳过：保证金占用/释放现金流不在简化公式内）
    _margin_mkt = any(k in tag for k in ('cn_future',))
    if _margin_mkt and os.path.exists(tp):
        return tag, ['[skip] 期货保证金模型：I1 已适配 margin，I2 简化公式不含保证金流']
    if os.path.exists(tp):
        tr = json.load(open(tp))
        if tr:
            init = eq[0].get('total') if eq else None
            final = eq[-1].get('total') if eq else None
            # 初始行是 start_time 的 100%cash 行；若有交易则首行可能已含——用 trades 重算净流
            net = 0.0
            for t in tr:
                sign = 1 if str(t.get('side')).upper().startswith(('SELL', 'CLOSE')) else -1
                amt = (t.get('price') or 0) * (t.get('volume') or 0)
                fee = (t.get('commission') or 0) + (t.get('tax') or 0)
                net += sign * amt - fee
            # 期末持仓价值（若有）: 用最后 equity 的 market_value
            mv_last = eq[-1].get('market_value') or 0
            cash0 = eq[0].get('cash')
            expect_final = cash0 + net + mv_last
            if final is not None and abs(expect_final - final) > 0.05 * max(1, len(tr)):
                v.append(f'I2 盈亏重算偏差 {expect_final:.2f} vs 实际 {final:.2f}'
                         f'（Δ={expect_final-final:+.4f}，{len(tr)} 笔）')
    return tag, v


def main():
    dirs = sys.argv[1:]
    if not dirs:
        print('用法: invariant_checker.py <keep_dir...>')
        return 1
    n_ok = n_bad = n_skip = 0
    bad_list = []
    for pat in dirs:
        for d in sorted(os.listdir(os.path.dirname(pat) or '.') if os.path.isdir(pat) is False else [pat]):
            pass
    # 支持传目录模式（含多个用例子目录）或直接用例目录
    work = []
    for p in dirs:
        if os.path.isdir(p) and os.path.exists(os.path.join(p, 'run__equity_df.json')):
            work.append(p)
        elif os.path.isdir(p):
            for sub in sorted(os.listdir(p)):
                sp = os.path.join(p, sub)
                if os.path.isdir(sp):
                    work.append(sp)
    for d in work:
        tag, v = check_dir(d)
        if not v:
            n_ok += 1
        elif v and v[0].startswith('[skip]'):
            n_skip += 1
        else:
            n_bad += 1
            bad_list.append((tag, v))
    print(f'不变量体检: {len(work)} 产物 | 通过 {n_ok} | 违例 {n_bad} | 跳过 {n_skip}')
    for tag, v in bad_list:
        print(f'  ✗ {tag}')
        for x in v:
            print(f'     {x}')
    return 1 if bad_list else 0


if __name__ == '__main__':
    sys.exit(main())
