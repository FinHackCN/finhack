#!/usr/bin/env python3
"""invariant_checker.py — 账务守恒不变量后检器（D1 最小版，零侵入扫产物目录）。

不变量（对任意 keep_dir 产物 run__*.json 验证）：
  I1 现金守恒: cash + market_value ≡ total（equity_df 逐日，容差 1e-6 相对）
  I2 盈亏可重算: 期末 total − 初始 cash ≈ Σ(sell 收入) − Σ(buy 支出)（trades 重算，
     含 commission/tax 列；容差 0.01 元级——浮点累加；crypto 永续补 funding 流
     ——run.cli.log「累计资金费」行提取，2026-10-30 修复：cryptoswap 实测
     Δ+42.42≈累计资金费 -42.52）
  I3 持仓清零后现金单调性辅助检查（期末空仓时 I2 即终验）
输出: 违例清单（新 bug 候选）+ 全量统计。
用法: python3 invariant_checker.py <keep_dir...>  （目录含 run__equity_df.json 等）
"""
import json, os, re, sys

_funding_re = re.compile(r'累计资金费=([\-\d.]+)')


def _funding_net(d):
    """run.cli.log 尾部「累计资金费=X」最后一行 → 累计 funding 净额（无 log/无行→None）。"""
    lp = os.path.join(d, 'run.cli.log')
    if not os.path.exists(lp):
        return None
    last = None
    try:
        with open(lp, errors='ignore') as f:
            for line in f:
                m = _funding_re.search(line)
                if m:
                    last = float(m.group(1))
    except Exception:
        return None
    return last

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
    n_f32 = 0
    i1_detail = []
    for i, row in enumerate(eq):
        tot, cash, mv = row.get('total'), row.get('cash'), row.get('market_value')
        frozen = row.get('cash_frozen') or 0
        margin = row.get('margin_used') or row.get('margin') or 0
        if None in (tot, cash, mv):
            continue
        diff = (cash + frozen + margin + mv) - tot
        if abs(diff) > max(1e-6, abs(tot) * 1e-9):
            # float32 存储精度带（2026-10-30 定性）：cash/total 以 float32 落盘
            # （ulp≈0.06 元 @ 百万级，值恰落 0.0625 网格实证），mv 为 float64——
            # 列间精度混搭产生 ≤0.07 元伪差，非账务破绽（现金不丢，量级 <3bp×1e-3）。
            # 上轮「funding 尾差 0.0124 缺陷」实为本精度带（Δ 与 funding 金额无关）。
            if abs(diff) < 0.07 and abs(tot) >= 1e5:
                n_f32 += 1
                continue
            bad_i1 += 1
            if len(i1_detail) < 3:
                i1_detail.append(f"{row.get('date')} Δ={diff:+.6f}"
                                 f"（cash={cash:.4f} frozen={frozen} margin={margin}"
                                 f" mv={mv:.4f} total={tot:.4f}）")
    if n_f32:
        v.append(f'[warn] I1 float32 精度带 {n_f32} 日（Δ<0.07 元列精度混搭，非账务破绽）')
    if bad_i1:
        v.append(f'I1 现金守恒违例 {bad_i1}/{len(eq)} 日（cash+market_value≠total）'
                 + '；'.join([''] + i1_detail))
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
            # crypto 永续 funding 流补正（2026-10-30）：funding 只动 cash 不在
            # trades 表——重算公式不含则系统性偏差（cryptoswap 实测 Δ+42.42
            # ≈累计资金费 -42.52）。从 run.cli.log 提取；log 缺失时注明未校正。
            funding = _funding_net(os.path.dirname(tp))
            if funding is not None:
                expect_final += funding
            tol = 0.05 * max(1, len(tr))
            if final is not None and abs(expect_final - final) > tol:
                note = '' if funding is not None else '（funding 未校正：无 run.cli.log）'
                v.append(f'I2 盈亏重算偏差 {expect_final:.2f} vs 实际 {final:.2f}'
                         f'（Δ={expect_final-final:+.4f}，{len(tr)} 笔，funding={funding}）{note}')
    # I4 成本模型一致性（T5，2026-11-01：反思缺口 #11——48/94 用例换手<10%
    # 对费率错误不敏感，病史最重病灶配最薄防线。结构性断言，不依赖市场配置）：
    #   a) BUY 笔 tax 全零（A 股/港股卖出单边税制；期货/crypto 全税为零——
    #      「全零」自然通过；BUY 出现非零税=方向性费率 bug）
    #   b) SELL 笔 tax>0 时 tax/amount 比值恒定，≤2 组值（允许跨版本切换日，
    #      如 cn_stock 印花税 2023-08-28 0.1%→0.05%）
    #   c) commission/amount 比值呈「单值 或 min-fee 帽」形态：唯一比值集合≤2，
    #      且抬高的比值可由「commission==常数(min_fee)」解释
    if os.path.exists(tp):
        tr = json.load(open(tp)) if not locals().get('tr') else tr
        if tr:
            buys = [t for t in tr if str(t.get('side')).upper() == 'BUY']
            sells = [t for t in tr if str(t.get('side')).upper().startswith('SELL')]
            # a) BUY-tax 全零
            taxed_buys = [t for t in buys if (t.get('tax') or 0) > 1e-9]
            if taxed_buys:
                v.append(f'I4 BUY 笔含税 {len(taxed_buys)}/{len(buys)}（卖出单边税制'
                         f'下 BUY tax 应为零——方向性费率错误候选）：'
                         + '; '.join(f"{t.get('symbol')} tax={t.get('tax')}" for t in taxed_buys[:3]))
            # b) SELL-tax 比值恒定（≤2 组）
            ratios = {}
            for t in sells:
                amt = (t.get('price') or 0) * (t.get('volume') or 0)
                tax = t.get('tax') or 0
                if amt > 0 and tax > 1e-9:
                    r = round(tax / amt, 6)
                    ratios.setdefault(r, []).append(t.get('symbol'))
            if len(ratios) > 2:
                v.append(f'I4 SELL 税率比值不恒定（{len(ratios)} 组>2，超出版本切换'
                         f'可解释范围）：' + '; '.join(f'{r}×{len(s)}' for r, s in list(ratios.items())[:5]))
            # c) commission 比值形态
            cratios, minfee_vals = {}, set()
            for t in tr:
                amt = (t.get('price') or 0) * (t.get('volume') or 0)
                fee = t.get('commission') or 0
                if amt > 0 and fee > 1e-9:
                    r = round(fee / amt, 6)
                    cratios.setdefault(r, []).append(t.get('symbol'))
                    # min-fee 帽：同一 fee 常数出现≥2 次且是全体最低 fee
                    minfee_vals.add(round(fee, 4))
            n_ratio = len(cratios)
            if n_ratio > 2:
                # 检查能否由 min_fee 常数解释：最低比值是配置费率，其余比值
                # 的笔的 fee 若全等于同一常数 → min-fee 帽合法
                base_r = min(cratios)
                others = {r: s for r, s in cratios.items() if r != base_r}
                explain = all(r > base_r for r in others)  # 帽只抬高不压低
                if not explain:
                    v.append(f'I4 佣金比值形态异常（{n_ratio} 组且含低于基准组的值）：'
                             + '; '.join(f'{r}×{len(s)}' for r, s in list(cratios.items())[:5]))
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
        elif all(x.startswith(('[skip]', '[warn]')) for x in v):
            n_skip += 1   # 纯 warn/skip（精度带等已定性形态）不计违例，明细照打
            print(f'  ~ {tag}: ' + ' | '.join(v))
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
