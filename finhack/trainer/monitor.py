# -*- coding: utf-8 -*-
"""模型监控与漂移告警（M5-H）。

日度三指标（对 auto_train daily_pred=1 的每个模型）：
- freshness：pred 因子尾行日期（滞后 > max_lag_days 自然日 → 告警）
- coverage：末日截面非 NaN 宽度 / 前一日截面宽度（< min_coverage → 告警）
- drift(KS)：末日 pred 分布 vs 近 lookback 日分布 ks_2samp（stat > ks_alert → 告警）
- lagged_ic：对 shift<=3 的模型，pred(T-1-shift) 截面 rank vs 已实现收益 rank 的
  spearman（方向性监控；连续低于 ic_floor 告警——阈值从宽，防误报）

落库 train_monitor（MySQL）+ data/logs/model_monitor_status.json；
**告警语义：存在任一 ALARM 级 → exit 2**（scheduler 判失败自动飞书，复用既有告警链，
与 daily.py 同哲学——不自建告警通道）。
"""
import json
import os
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

from finhack.library.db import DB
from finhack.factor.default.factorManager import factorManager

ALARM, WARN, OK = 'ALARM', 'WARN', 'OK'


def ensure_monitor_table():
    try:
        DB.exec("""
            CREATE TABLE IF NOT EXISTS train_monitor (
                id INT AUTO_INCREMENT PRIMARY KEY,
                model_id VARCHAR(40), check_date VARCHAR(10),
                freshness VARCHAR(10), lag_days INT, coverage DOUBLE, ks_stat DOUBLE,
                lagged_ic DOUBLE, level VARCHAR(8), detail TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_mon (model_id, check_date)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """, 'finhack')
    except Exception as ex:
        print('monitor 建表降级: ' + str(ex))


def _pred_tail(mid, market, freq, end_date, days=40):
    start = (datetime.strptime(end_date, '%Y%m%d') - timedelta(days=days)).strftime('%Y%m%d')
    pname = f'pred_{mid}'
    df = factorManager.loadFactors(market=market, freq=freq, matrix_list=[pname],
                                   start_date=start, end_date=end_date)
    if df is None or df.empty or pname not in df.columns:
        return None
    return df[[pname]]


def monitor_models(today=None, max_lag_days=3, min_coverage=0.5, ks_alert=0.25,
                   ic_floor=-0.05, lookback_days=20, only_models=None):
    """返回 {'level': ALARM/WARN/OK, 'results': [...]}。"""
    from runtime.constant import DATA_DIR
    today = today or datetime.now().strftime('%Y%m%d')
    from finhack.trainer.recorder import assert_model_ids
    assert_model_ids(only_models)   # 【2026-12 审查修复】model_id 拼 SQL 前过白名单
    from finhack.trainer.trainer import _assert_ymd
    _assert_ymd(today, 'today')   # 【2026-12-20 全面测试 F6】
    ensure_monitor_table()
    where = ''
    if only_models:
        where = ' AND hash IN (' + ','.join(f"'{m}'" for m in only_models) + ')'
    try:
        models = DB.select_to_df(
            f"SELECT hash, algorithm, market, freq, shift FROM auto_train "
            f"WHERE daily_pred=1{where}", 'finhack')
    except Exception:
        models = None
    results = []
    if models is None or models.empty:
        results.append({'level': OK, 'note': '无 daily_pred=1 模型'})
    for _, m in (models.iterrows() if models is not None and not models.empty else []):
        mid = m['hash']
        r = {'model_id': mid, 'level': OK}
        try:
            tail = _pred_tail(mid, m.get('market') or 'cn_stock', m.get('freq') or '1d', today)
            if tail is None:
                r.update(level=ALARM, reason='pred_factor_missing')
            else:
                dates = tail.index.get_level_values('time')
                last_day = dates.max()
                last_str = last_day.strftime('%Y%m%d') if hasattr(last_day, 'strftime') else str(last_day)[:10].replace('-', '')
                lag = (datetime.strptime(today, '%Y%m%d') - datetime.strptime(last_str, '%Y%m%d')).days
                r['freshness'] = last_str
                r['lag_days'] = lag
                # 覆盖率：末日非 NaN / 前一日非 NaN
                d1 = tail[tail.index.get_level_values('time') == last_day].dropna()
                prev = sorted(set(dates))[-2] if len(set(dates)) >= 2 else last_day
                d0 = tail[tail.index.get_level_values('time') == prev].dropna()
                cov = float(len(d1) / len(d0)) if len(d0) else 1.0
                r['coverage'] = round(cov, 4)
                # KS 漂移：末日 pred 分布 vs 近 lookback 日
                from scipy.stats import ks_2samp
                lookback = tail[tail.index.get_level_values('time') >=
                                pd.Timestamp(last_day) - pd.Timedelta(days=lookback_days)]
                hist = lookback_days_values(lookback, last_day)
                if len(d1) >= 50 and len(hist) >= 200:
                    ks = float(ks_2samp(d1.iloc[:, 0].values, hist).statistic)
                    r['ks_stat'] = round(ks, 4)
                # lagged IC：pred(T-1-shift) 对应已实现收益 close(T-1)/close(T-1-shift)-1。
                # 【2026-12 审查修复】原限定 0<shift<=3——但 _lagged_ic 取 dates[-1-shift] 的 pred 对应
                # 已实现收益，对任意 shift 都成立（加载窗口 shift*2+25 自然日足够）；旧限定让主流
                # shift=5/10 的模型永远没有 IC 退化监控（最重要的监控项失明）。
                shift = int(m.get('shift') or 0)
                if shift > 0:
                    try:
                        ic = _lagged_ic(mid, m.get('market') or 'cn_stock',
                                        m.get('freq') or '1d', today, shift)
                        if ic is not None:
                            r['lagged_ic'] = round(ic, 4)
                    except Exception as ex:
                        # 不再裸吞：算不出来要让监控自己可见（数据不齐返回 None 是正常路径，不进这里）
                        r['lagged_ic_error'] = f'{type(ex).__name__}: {str(ex)[:120]}'
                        print(f"[monitor] lagged IC 计算异常 model={mid}: {r['lagged_ic_error']}", flush=True)
                        if r['level'] == OK:
                            r['level'] = WARN; r['reason'] = 'lagged_ic_error'
                # 判级
                if lag > max_lag_days:
                    r['level'] = ALARM; r['reason'] = f'freshness_lag_{lag}d'
                elif cov < min_coverage:
                    r['level'] = ALARM; r['reason'] = f'coverage_{cov:.2f}'
                elif r.get('ks_stat', 0) > ks_alert:
                    r['level'] = WARN; r['reason'] = f"ks_{r['ks_stat']}"
                elif r.get('lagged_ic') is not None and r['lagged_ic'] < ic_floor:
                    r['level'] = WARN; r['reason'] = f"ic_{r['lagged_ic']}"
        except Exception as ex:
            r.update(level=WARN, reason=f'check_error:{str(ex)[:120]}')
        results.append(r)
        # 落库（逐行，失败降级）
        try:
            detail = json.dumps({k: v for k, v in r.items() if k not in ('level',)},
                                ensure_ascii=True, default=str)
            # 【2026-12-10 修复】lag_days=0 被 `or 'NULL'` falsy 误伤落成 NULL——
            # 改为显式 None 判断（lag_days=0 是合法值：特征当日即最新）。
            lag_v = r.get('lag_days')
            lag_sql = 'NULL' if lag_v is None else int(lag_v)
            DB.exec(
                "INSERT INTO train_monitor (model_id, check_date, freshness, lag_days, coverage, "
                "ks_stat, lagged_ic, level, detail) VALUES ('%s','%s','%s',%s,%s,%s,%s,'%s','%s')"
                % (mid, today, r.get('freshness') or '', lag_sql,
                   r.get('coverage') if r.get('coverage') is not None else 'NULL',
                   r.get('ks_stat') if r.get('ks_stat') is not None else 'NULL',
                   r.get('lagged_ic') if r.get('lagged_ic') is not None else 'NULL',
                   r['level'], detail), 'finhack')
        except Exception as ex:
            print(f"[monitor] 落库降级 model={mid}: {ex}", flush=True)

    level = OK
    if any(x.get('level') == ALARM for x in results):
        level = ALARM
    elif any(x.get('level') == WARN for x in results):
        level = WARN
    payload = {'check_date': today, 'level': level,
               'last_run': datetime.now().strftime('%Y-%m-%d %H:%M:%S'), 'results': results}
    try:
        os.makedirs(os.path.join(DATA_DIR, 'logs'), exist_ok=True)
        p = os.path.join(DATA_DIR, 'logs', 'model_monitor_status.json')
        with open(p + '.tmp', 'w') as f:
            json.dump(payload, f, ensure_ascii=False, indent=1, default=str)
        os.replace(p + '.tmp', p)
    except Exception as ex:
        print('monitor 状态写盘降级: ' + str(ex))
    return payload


def lookback_days_values(df, exclude_day):
    """近 lookback 日的 pred 值 pooled（排除末日）。

    【2026-12-10】原函数名 lookout_days 系拼写错误（应为 lookback），改名并保留旧名
    别名一版以防外部引用。
    """
    return df[df.index.get_level_values('time') < pd.Timestamp(exclude_day)].iloc[:, 0].values


# 兼容别名（旧名拼写错误，本仓内已改用新名）
lookout_days = lookback_days_values


def _lagged_ic(mid, market, freq, today, shift):
    """pred(T-1-shift) 截面 vs 已实现收益 close(T-1)/close(T-1-shift)-1 的 spearman。
    只在 T-1 与 T-1-shift 数据齐备时计算（不齐返回 None）。"""
    pname = f'pred_{mid}'
    end = (datetime.strptime(today, '%Y%m%d') - timedelta(days=1)).strftime('%Y%m%d')
    start = (datetime.strptime(today, '%Y%m%d') - timedelta(days=shift * 2 + 25)).strftime('%Y%m%d')
    df = factorManager.loadFactors(market=market, freq=freq, matrix_list=[pname, 'close'],
                                   start_date=start, end_date=end)
    if df is None or df.empty or pname not in df.columns:
        return None
    dates = sorted(set(df.index.get_level_values('time')))
    if len(dates) < shift + 2:
        return None
    t1, t0 = dates[-1], dates[-1 - shift]
    # 【2026-12 审查修复·真实数据实锤】原写法 df[df.index.get_level_values('time') == t0]['close']
    # 布尔筛选后 MultiIndex (time, code) 两层都保留——c0/c1 的索引是 (各自日期, code) 元组，
    # c1 / c0 按索引对齐时两边 time 不同、交集为空 → 全 NaN → 恒走 len(j)<30 返回 None。
    # 即 lagged IC 在真实数据上从未算出来过（单测桩掉本函数时看不出来）。
    # xs(level='time') 取截面后索引只剩 code，对齐正确。
    p0 = df.xs(t0, level='time')[pname].dropna()
    c0 = df.xs(t0, level='time')['close']
    c1 = df.xs(t1, level='time')['close']
    ret = (c1 / c0 - 1).dropna()
    ret.name = 'ret'   # 【2026-12 审查修复】原名沿用 'close'——实为收益，列名误导
    j = pd.concat([p0, ret], axis=1, join='inner').dropna()
    if len(j) < 30:
        return None
    from scipy.stats import spearmanr
    return float(spearmanr(j[pname], j['ret'])[0])


if __name__ == '__main__':
    import os, sys
    # 【H5 2026-12-14】自测块：在项目目录下运行（python -m finhack.trainer.monitor …）。原来写死作者机器上的两处路径；
    # 现在 框架源码树 = 本文件上三级目录（finhack/trainer/x.py → 仓库根），项目 = FINHACK_PROJECT_PATH 或当前目录（runtime 模块在 <项目>/data/cache）。
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    sys.path.insert(0, os.path.join(os.environ.get('FINHACK_PROJECT_PATH') or os.getcwd(), 'data', 'cache'))
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument('--today', default='')
    ap.add_argument('--models', default='')
    a = ap.parse_args()
    p = monitor_models(today=a.today or None,
                       only_models=[x for x in a.models.split(',') if x] or None)
    print(json.dumps({k: v for k, v in p.items() if k != 'results'}, ensure_ascii=False))
    for r in p['results']:
        print(' ', r)
    sys.exit(2 if p['level'] == 'ALARM' else 0)
