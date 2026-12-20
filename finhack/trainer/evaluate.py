# -*- coding: utf-8 -*-
"""模型评估标准件（M5-F）：一条命令输出任一 model_id 的全套评估。

指标（对标 Qlib 报告件，全部基于 pred 因子实际数据）：
- ic/rank_ic 序列（日均横截面 pearson/spearman）+ 均值/IR/胜率
- IC 衰减：horizons (1,5,10,20) 各自的 rank IC 均值（标签 = close(T+h)/open(T+1)）
- 分组多空：逐日 qcut n_quantiles 分位，各组日均超额 + 多空（Qtop−Q1）日收益序列/年化/夏普
- 换手率：1 − corr(rank_t, rank_{t−1}) 的均值（截面 rank 自相关补）
- 覆盖：非 NaN 截面宽度、日期数、代码数

输出：dict（图数据，webui 直接消费）+ 回写 auto_train.metrics_json（M5-C metrics 列）。
"""
import json

import numpy as np
import pandas as pd

from finhack.library.db import DB
import finhack.library.log as Log
from finhack.factor.default.factorManager import factorManager


def _daily_cs(df, pred_col, ret_col, method, min_codes=10, warn=True):
    """按交易日算截面相关（IC）。【走查 B92 2026-12-14】截面不足 min_codes 只的日子不算 IC——原来静默返回 NaN，
    两三只标的试跑的用户只看到 score(IC)=0.0000 (0 个交易日)，以为模型没训练出来。现在打一次 WARNING 说明：
    模型与 pred 都已生成，只是标的太少算不出 IC。"""
    from scipy.stats import spearmanr
    from scipy.stats import pearsonr
    if method not in ('rank', 'pearson'):     # 【2026-12-20 全面测试 F4】method 拼写错原来静默返回空 Series
        raise ValueError(f"method 只支持 'rank' 或 'pearson'，收到 {method!r}")
    f = spearmanr if method == 'rank' else pearsonr
    skipped = []
    def _one(g):
        g = g.dropna(subset=[pred_col, ret_col])
        if len(g) < min_codes:
            skipped.append((str(g['time'].iloc[0]) if 'time' in g.columns and len(g) else '?', int(len(g))))
            return np.nan
        return f(g[pred_col], g[ret_col])[0]
    out = df.groupby(df['time'])[[pred_col, ret_col]].apply(_one).dropna()
    if warn and skipped and not len(out):
        Log.logger.warning(f"IC 未计：评估区间内每个交易日的截面都不足 {min_codes} 只标的（{len(skipped)} 个交易日，"
                           f"最少 {min(n for _, n in skipped)} 只、最多 {max(n for _, n in skipped)} 只）——"
                           f"模型与预测值已生成，只是标的太少算不出截面相关；换 30 只以上标的再评估即可")
    elif warn and skipped:
        Log.logger.info(f"IC：{len(skipped)} 个交易日截面不足 {min_codes} 只、未计入（计入 {len(out)} 个交易日）")
    return out


def evaluate_model(model_id, market='cn_stock', freq='1d', horizons=(1, 5, 10, 20),
                   n_quantiles=10, update_db=True, start_date=None, end_date=None):
    """评估已入库模型（pred_{model_id} 因子）。返回完整 dict。

    start_date/end_date 可显式指定评估区间（rolling run 的 OOS pred 在 auto_train.end_date
    之前——walk-forward 的 test 段在全期尾部，默认起点会加载为空，需显式传入 OOS 段）。
    默认行为不变：start=auto_train.end_date（单窗语义），end=明天。"""
    from finhack.trainer.recorder import assert_model_id
    assert_model_id(model_id)   # 【2026-12 审查修复】model_id 拼 SQL 前过白名单
    pname = f'pred_{model_id}'
    row = DB.select_to_df(f"SELECT * FROM auto_train WHERE hash='{model_id}'", 'finhack')
    if row is None or row.empty:
        raise ValueError(f'模型 {model_id} 不在 auto_train')
    r = row.iloc[0]
    shift = int(r.get('shift') or 1)
    if start_date is None:
        start_date = str(r.get('end_date') or '20200101')[:8]
    import datetime as _dt
    if end_date is None:
        end_date = (_dt.date.today() + _dt.timedelta(days=1)).strftime('%Y%m%d')
    start_date = str(start_date).replace('-', '')[:8]
    end_date = str(end_date).replace('-', '')[:8]

    # 主 horizon = 模型训练 shift（评估口径与训练目标一致）
    # 【2026-12-10】清理死代码：原 `shift if shift in tuple(horizons) else shift` 两分支相同。
    all_h = sorted(set(tuple(horizons) + (shift,)))

    base = factorManager.loadFactors(market=market, freq=freq,
                                     matrix_list=['open', 'close'] + [pname],
                                     start_date=start_date, end_date=end_date)
    if base is None or base.empty or pname not in base.columns:
        raise ValueError(f'pred 因子 {pname} 无数据（区间 {start_date}~{end_date}）')
    df = base.reset_index()

    out = {'model_id': model_id, 'algorithm': r.get('algorithm'), 'label': r.get('label'),
           'shift': shift, 'market': market, 'freq': freq,
           'start': str(df['time'].min())[:10], 'end': str(df['time'].max())[:10],
           'n_days': int(df['time'].nunique()), 'n_codes': int(df['code'].nunique()),
           'n_rows': int(len(df)), 'horizons': list(all_h)}

    # ---- 主 horizon：IC 序列 / IR / 胜率 ----
    h = shift
    df['ret'] = df.groupby('code', group_keys=False).apply(
        lambda x: x['close'].shift(-h) / x['open'].shift(-1))
    d = df.dropna(subset=[pname, 'ret'])
    ic = _daily_cs(d, pname, 'ret', 'pearson')
    ric = _daily_cs(d, pname, 'ret', 'rank')
    out['ic_mean'] = float(ic.mean()) if len(ic) else None
    out['ic_ir'] = float(ic.mean() / ic.std()) if len(ic) and ic.std() > 0 else None
    out['rank_ic'] = float(ric.mean()) if len(ric) else None
    out['rank_ic_ir'] = float(ric.mean() / ric.std()) if len(ric) and ric.std() > 0 else None
    out['ic_win_rate'] = float((ric > 0).mean()) if len(ric) else None
    out['ic_series'] = [{'time': str(t)[:10], 'ic': float(v), 'rank_ic': float(r)}
                        for t, v, r in zip(ric.index, ic.reindex(ric.index), ric.values)]

    # ---- IC 衰减（各 horizon rank IC）----
    decay = []
    for h_i in all_h:
        df[f'ret_{h_i}'] = df.groupby('code', group_keys=False).apply(
            lambda x, _h=h_i: x['close'].shift(-_h) / x['open'].shift(-1))
        di = df.dropna(subset=[pname, f'ret_{h_i}'])
        ri = _daily_cs(di, pname, f'ret_{h_i}', 'rank')
        decay.append({'horizon': int(h_i),
                      'rank_ic': float(ri.mean()) if len(ri) else None,
                      'n_days': int(len(ri))})
    out['ic_decay'] = decay

    # ---- 分组多空（主 horizon）----
    dd = df.dropna(subset=[pname, 'ret']).copy()
    # 逐日截面 rank → 分位（pct rank × Q 取整，尾部分入最高组）
    dd['r'] = dd.groupby('time')[pname].rank(pct=True)
    dd['q'] = np.minimum((dd['r'] * n_quantiles).apply(np.floor), n_quantiles - 1).astype(int)
    grp = dd.groupby(['time', 'q'])['ret'].mean().reset_index()
    gm = grp.groupby('q')['ret'].mean()
    out['quantile_returns'] = [{'q': int(q) + 1, 'mean_ret': float(v)} for q, v in gm.items()]
    # 多空：Qtop − Q1 日收益序列（等权）；分组不足时（窄截面/短区间）跳过而非崩溃
    pv = grp.pivot(index='time', columns='q', values='ret')
    if n_quantiles - 1 not in pv.columns or 0 not in pv.columns:
        out['long_short_ann'] = None
        out['long_short_sharpe'] = None
        out['long_short_series'] = []
        out['long_short_cum'] = []
        return out
    ls = pv[n_quantiles - 1] - pv[0]
    ls = ls.dropna()
    if len(ls) > 2:
        ann = float(ls.mean() * 252)
        shp = float(ls.mean() / ls.std() * np.sqrt(252)) if ls.std() > 0 else None
        out['long_short_ann'] = ann
        out['long_short_sharpe'] = shp
        out['long_short_series'] = [{'time': str(t)[:10], 'ret': float(v)} for t, v in ls.items()]
        cum = (1 + ls).cumprod()
        out['long_short_cum'] = [{'time': str(t)[:10], 'nav': float(v)} for t, v in cum.items()]

    # ---- 换手率 ----
    ranks = df.dropna(subset=[pname]).copy()
    ranks['rk'] = ranks.groupby('time')[pname].rank(pct=True)
    ranks = ranks.sort_values(['code', 'time'])
    # 截面级：对相邻两日的横截面 rank 求相关（按日对齐 pivot 后逐行）
    pvt = ranks.pivot_table(index='time', columns='code', values='rk')
    cors = []
    for i in range(1, len(pvt)):
        a, b = pvt.iloc[i - 1], pvt.iloc[i]
        m = a.notna() & b.notna()
        if m.sum() >= 10:
            cors.append(np.corrcoef(a[m], b[m])[0, 1])
    out['turnover'] = float(1 - np.nanmean(cors)) if cors else None

    # ---- 回写 metrics（auto_train.metrics_json + train_runs）----
    if update_db:
        metrics = {k: out.get(k) for k in ('ic_mean', 'ic_ir', 'rank_ic', 'rank_ic_ir',
                                           'ic_win_rate', 'long_short_ann', 'long_short_sharpe',
                                           'turnover', 'n_days')}
        try:
            DB.exec("UPDATE auto_train SET metrics_json='%s' WHERE hash='%s'"
                    % (json.dumps(metrics, default=str).replace("'", '"'), model_id), 'finhack')
        except Exception as ex:
            print('metrics 回写降级: ' + str(ex))
    return out


def _selftest():
    """数值正确性自检：构造已知 pred（完全排序已知收益）验证 IC=±1。"""
    days = pd.date_range('2024-01-01', periods=12, freq='D')
    codes = [f'C{i:03d}' for i in range(50)]
    # 完美预测：pred 序 = 收益序
    df = pd.DataFrame([{'time': t, 'code': c, 'p': i, 'r': i}
                       for t in days for i, c in enumerate(codes)])
    ic = _daily_cs(df, 'p', 'r', 'rank')
    assert (ic > 0.999).all(), ic.head()
    # 反向预测
    df2 = pd.DataFrame([{'time': t, 'code': c, 'p': -i, 'r': i}
                        for t in days for i, c in enumerate(codes)])
    ic2 = _daily_cs(df2, 'p', 'r', 'rank')
    assert (ic2 < -0.999).all()
    return True


if __name__ == '__main__':
    import os, sys
    # 【H5 2026-12-14】自测块：在项目目录下运行（python -m finhack.trainer.evaluate …）。原来写死作者机器上的两处路径；
    # 现在 框架源码树 = 本文件上三级目录（finhack/trainer/x.py → 仓库根），项目 = FINHACK_PROJECT_PATH 或当前目录（runtime 模块在 <项目>/data/cache）。
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    sys.path.insert(0, os.path.join(os.environ.get('FINHACK_PROJECT_PATH') or os.getcwd(), 'data', 'cache'))
    _selftest()
    print('evaluate selftest OK')
