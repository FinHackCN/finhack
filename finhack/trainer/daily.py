# -*- coding: utf-8 -*-
"""推理日更链（M5-A）：preds 每日自动生产。

时间语义（与全量 pred() 的 shift(1) 严格一致）：
    T 日凌晨（因子日更完成后）跑：取截至 T-1 收盘的最新因子截面 → 模型 predict →
    写入 pred 因子日期 = T 的行。AITopN 在 T 日 09:35 读到 pred(T) = model(特征(T-1))，
    即"T 日预测供 T 日操作"（原全量链 shift(1) 后第 T 行 = predict(T-1)，等价）。

增量写策略：save_factors 是 per (code,year) 整文件覆盖写 →
    load pred 因子（当年+去年，跨年安全）→ concat 今日行 → 同日 groupby last 去重 →
    save_factors 覆盖写。幂等：同日重跑覆盖同值。

前置校验（A2，任一失败→该模型 skip 并记入状态，全部失败→exit 非 0 由 runner 决定）：
    ① 模型文件存在（lgb_model/ml_*；rolling 模型取 train_windows 最新窗口模型）
    ② 特征新鲜度：特征因子尾行日期 >= 昨交易日（阈值可配）
    ③ 特征截面宽度 >= min_codes（防脏数据/半截数据训练出的当日 pred）

状态：data/logs/preds_daily_status.json（webui /api/models/daily_status 读）。
"""
import json
import os
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

from finhack.library.db import DB
from finhack.factor.default.factorManager import factorManager

STATUS_FILE = None  # runtime.constant.DATA_DIR 初始化


def _status_file():
    global STATUS_FILE
    if STATUS_FILE is None:
        from runtime.constant import DATA_DIR
        STATUS_FILE = os.path.join(DATA_DIR, 'logs', 'preds_daily_status.json')
    return STATUS_FILE


def _resolve_model_file(model_id, algorithm):
    """模型文件定位：单窗=lgb_model_{id}.txt / ml_{algo}_{id}.pkl；rolling=最新窗口模型。"""
    from runtime.constant import DATA_DIR
    if str(algorithm).endswith('_rolling'):
        try:
            wins = DB.select_to_df(
                f"SELECT window_model_id FROM train_windows WHERE run_id IN "
                f"(SELECT run_id FROM train_runs WHERE model_id='{model_id}') "
                f"ORDER BY window_no DESC LIMIT 1", 'finhack')
            if wins is None or wins.empty:
                return None
            wid = str(wins.iloc[0]['window_model_id'])
            base_algo = str(algorithm).replace('_rolling', '')
            if base_algo == 'lightgbm':
                p = os.path.join(DATA_DIR, 'models', f'lgb_model_{wid}.txt')
            else:
                p = os.path.join(DATA_DIR, 'models', f'ml_{base_algo}_{wid}.pkl')
            return p if os.path.exists(p) else None
        except Exception as ex:
            # 【2026-12-10】不再裸吞：DB 故障伪装成 model_file_missing 会静默跳过日更；
            # 打日志后仍返回 None（保持调用方语义），但原因可查。
            print(f'[daily] _resolve_model_file 查询异常 model={model_id}: {ex}', flush=True)
            return None
    if str(algorithm) == 'lgb' or str(algorithm) == 'lightgbm':
        p = os.path.join(DATA_DIR, 'models', f'lgb_model_{model_id}.txt')
    else:
        p = os.path.join(DATA_DIR, 'models', f'ml_{algorithm}_{model_id}.pkl')
    return p if os.path.exists(p) else None


def _latest_feature_date(features, market, freq, lookback_end):
    """特征因子尾行日期探测（抽样第一个特征，loadFactors 最近 10 天）。"""
    start = (datetime.strptime(lookback_end, '%Y%m%d') - timedelta(days=20)).strftime('%Y%m%d')
    df = factorManager.loadFactors(market=market, freq=freq, matrix_list=[features[0]],
                                   start_date=start, end_date=lookback_end)
    if df is None or df.empty:
        return None
    t = df.index.get_level_values('time').max()
    return t.strftime('%Y%m%d') if hasattr(t, 'strftime') else str(t)[:10].replace('-', '')


def _extract_processors(config_json):
    """从 auto_train.config_json 提取训练时 processors 链（无/损坏/空 → None）。

    【2026-12 审查修复】实现上收到 finhack.trainer.processors.extract_processors（与
    Trainer.getPredData 共用，两条推理路径口径一致；保留本名作别名防外部引用断裂）。
    解析失败时降级 None——此时不回放 processors，与旧行为一致（不比错误回放更坏）；日志可见。
    """
    from finhack.trainer.processors import extract_processors
    return extract_processors(config_json)


def _processors_label(procs):
    """processors 链 → 可读串（字符串 spec 原样、dict spec 取 name）。"""
    return ','.join(p if isinstance(p, str) else str((p or {}).get('name', '')) for p in (procs or []))


def pred_daily(only_models=None, market=None, today=None, min_codes=1000,
               lookback_days=35, dry_run=False, min_feature_lag_days=4):
    """日更主入口。

    only_models: 指定 model_id 列表（默认 auto_train WHERE daily_pred=1）
    today: 'YYYYMMDD'（默认今天）——写入的 pred 行日期
    lookback_days: 特征回看窗口（自然日，覆盖节假日）
    min_feature_lag_days: 特征尾行距 today 的最大容忍自然日滞后（跨春节等长假可调大）
    返回 {'ok': n, 'skip': n, 'results': [...], 'status_file': ...}
    """
    from runtime.constant import DATA_DIR
    today = today or datetime.now().strftime('%Y%m%d')
    from finhack.trainer.recorder import assert_model_ids
    assert_model_ids(only_models)   # 【2026-12 审查修复】model_id 拼 SQL 前过白名单
    from finhack.trainer.trainer import _assert_ymd, _assert_ident
    _assert_ymd(today, 'today')          # 【2026-12-20 全面测试 F6】畸形日期不再静默返回空结果
    if market:
        _assert_ident(market, 'market')  # 【2026-12-20 全面测试 F2】market 直接拼进 WHERE，原不过白名单
    where_extra = ''
    if only_models:
        ids = ','.join(f"'{m}'" for m in only_models)
        where_extra = f' AND hash IN ({ids})'
    if market:
        where_extra += f" AND market='{market}'"
    try:
        models = DB.select_to_df(
            f"SELECT hash, features, algorithm, market, freq, shift, config_json FROM auto_train "
            f"WHERE daily_pred=1{where_extra}", 'finhack')
    except Exception as ex:
        models = DB.select_to_df(
            f"SELECT hash, features, algorithm, market, freq, shift, config_json FROM auto_train WHERE 1=1{where_extra}", 'finhack')
        if models is not None and not models.empty:
            models = models[models['hash'].isin(only_models or [])]
    results, n_ok, n_skip = [], 0, 0

    if models is None or models.empty:
        if not dry_run:      # 【2026-12-20 全面测试 F3】dry_run 不改生产状态文件（webui 日更状态卡读它）
            _write_status(today, results, note='无 daily_pred=1 的模型（webui 模型管理页可开启）')
        return {'ok': 0, 'skip': 0, 'results': results, 'status_file': _status_file()}

    lookback_start = (datetime.strptime(today, '%Y%m%d') - timedelta(days=lookback_days)).strftime('%Y%m%d')
    yesterday = (datetime.strptime(today, '%Y%m%d') - timedelta(days=1)).strftime('%Y%m%d')

    for _, m in models.iterrows():
        mid = m['hash']
        feats = [f for f in str(m.get('features') or '').split(',') if f]
        mkt = m.get('market') or 'cn_stock'
        freq = m.get('freq') or '1d'
        algo = m.get('algorithm') or 'lgb'
        st = {'model_id': mid, 'algorithm': algo, 'market': mkt, 'freq': freq}

        # ---- 前置校验 ----
        mf = _resolve_model_file(mid, algo)
        if mf is None:
            st.update(status='skip', reason='model_file_missing')
            results.append(st); n_skip += 1
            continue
        if not feats:
            st.update(status='skip', reason='no_features')
            results.append(st); n_skip += 1
            continue
        fdate = _latest_feature_date(feats, mkt, freq, yesterday)
        if fdate is None:
            st.update(status='skip', reason='feature_empty')
            results.append(st); n_skip += 1
            continue
        lag = (datetime.strptime(today, '%Y%m%d') - datetime.strptime(fdate, '%Y%m%d')).days
        if lag > min_feature_lag_days:
            st.update(status='skip', reason=f'feature_stale({fdate},lag={lag}d)')
            results.append(st); n_skip += 1
            continue

        # ---- 特征加载 + 预测 ----
        try:
            df = factorManager.loadFactors(market=mkt, freq=freq, matrix_list=feats,
                                           start_date=lookback_start, end_date=yesterday)
            if df is None or df.empty:
                raise ValueError('feature_load_empty')
            # 【2026-12-10 修复】对齐训练侧特征口径：
            # 1) 去掉 fillna(0)——训练默认保 NaN（trainer.py P1-B6：LGB 原生缺失方向学习），
            #    推理侧洗 0 会造成同特征两套分布；sklearn 分支 predict 前 fillna(0)
            #    （与 SklearnTrainer.pred 同语义）。
            # 2) 回放训练时的 processors 链（M5-D）——processors 训练的模型若推理不回放，
            #    特征口径漂移，预测质量静默劣化。processors 从 auto_train.config_json 取。
            # 【2026-12 审查修复】a) 回放走 run_processors_panel（MultiIndex 面板入口）——直接把
            # MultiIndex 帧传给 run_processors，cs_mad/cs_ranknorm/ts_zscore 取 df['time'] 列会
            # KeyError（实测报 "['code','time'] not in index"）；b) ts_zscore 是有状态前向型，
            # 日更只加载 lookback_days 天，expanding 统计口径与训练（从 start_date 累计）完全
            # 不同（min_periods=60 不足时全 NaN）——不做短窗回放，skip 并写明原因。
            df = df.groupby(level='code').ffill()
            procs = _extract_processors(m.get('config_json'))
            if procs:
                from finhack.trainer.processors import run_processors_panel, has_stateful_processor
                if has_stateful_processor(procs):
                    st.update(status='skip', reason='ts_zscore_unsupported_daily',
                              processors=_processors_label(procs),
                              note='ts_zscore 为 expanding 有状态处理器，日更短窗回放口径失真；'
                                   '需要日更请改用无状态截面处理器（cs_mad/cs_zscore/cs_ranknorm）重训')
                    results.append(st); n_skip += 1
                    continue
                feat_cols = [c for c in feats if c in df.columns]
                df = run_processors_panel(df, feat_cols, procs)
                st['processors'] = _processors_label(procs)
            last_day = df.index.get_level_values('time').max()
            snap = df[df.index.get_level_values('time') == last_day]
            if len(snap) < min_codes:
                raise ValueError(f'snapshot_too_narrow({len(snap)}<{min_codes})')

            x = snap[feats].select_dtypes(include=[np.number]).replace([np.inf, -np.inf], np.nan)
            base_algo = str(algo).replace('_rolling', '')
            if base_algo in ('lgb', 'lightgbm'):
                from finhack.trainer.lgb_import import import_lightgbm
                lgb = import_lightgbm()                    # 【B136】macOS 缺 libomp 时给做法
                gbm = lgb.Booster(model_file=mf)
                it = getattr(gbm, 'best_iteration', None)
                pred = gbm.predict(x, num_iteration=it) if it else gbm.predict(x)
            else:
                import joblib
                mdl = joblib.load(mf)
                pred = mdl.predict(x.fillna(0))

            # 写入行：today 日期（T 日操作消费 T-1 特征预测）
            codes = snap.index.get_level_values('code')
            new_rows = pd.DataFrame(
                {f'pred_{mid}': np.asarray(pred, dtype=float)},
                index=pd.MultiIndex.from_arrays(
                    [pd.to_datetime([today] * len(codes)), codes], names=['time', 'code']))

            if dry_run:
                st.update(status='dryrun', n_new=len(new_rows), feature_date=str(last_day)[:10])
                results.append(st)
                continue

            # ---- 增量写：load 当年+去年 → concat → 去重 → save ----
            pname = f'pred_{mid}'
            y1, y2 = today[:4], str(int(today[:4]) - 1)
            exist = factorManager.loadFactors(market=mkt, freq=freq, matrix_list=[pname],
                                              start_date=f'{y2}0101', end_date=today)
            if exist is not None and not exist.empty and pname in exist.columns:
                merged = pd.concat([exist[[pname]], new_rows])
                # 同日重复：新值覆盖（groupby level last 保序——new_rows 在后）
                merged = merged[~merged.index.duplicated(keep='last')]
            else:
                merged = new_rows
            # 注意：factorManager.saveFactors 恒返回 df_factors（成败同返回值，不能作 bool 判断
            # ——truth value ambiguous 坑）；直接用 DataInterface.save_factors（返回 bool）
            from finhack.library.data import get_data_interface
            ok = get_data_interface().save_factors(merged, [pname], mkt, freq)
            st.update(status='ok' if ok else 'save_failed', n_new=len(new_rows),
                      feature_date=str(last_day)[:10], pred_date=today)
            if ok:
                n_ok += 1
            else:
                n_skip += 1
        except Exception as ex:
            st.update(status='error', reason=str(ex)[:200])
            n_skip += 1
        results.append(st)

    if not dry_run:          # 【2026-12-20 全面测试 F3】
        _write_status(today, results)
    return {'ok': n_ok, 'skip': n_skip, 'results': results, 'status_file': _status_file()}


def _write_status(today, results, note=''):
    try:
        from runtime.constant import DATA_DIR
        os.makedirs(os.path.join(DATA_DIR, 'logs'), exist_ok=True)
        payload = {'last_run': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                   'pred_date': today, 'ok': sum(1 for r in results if r.get('status') == 'ok'),
                   'skip': sum(1 for r in results if r.get('status') != 'ok'),
                   'note': note, 'results': results}
        tmp = _status_file() + '.tmp'
        with open(tmp, 'w') as f:
            json.dump(payload, f, ensure_ascii=False, indent=1, default=str)
        os.replace(tmp, _status_file())
    except Exception as ex:
        print('status 写盘降级: ' + str(ex))


def get_daily_status():
    try:
        with open(_status_file()) as f:
            return json.load(f)
    except Exception:
        return {'last_run': None, 'results': []}


def _selftest():
    """模型文件定位自检（构造临时文件+fake DB 行不走真库——只测纯逻辑分支）。"""
    from runtime.constant import DATA_DIR
    import tempfile
    d = tempfile.mkdtemp()
    # 单窗 lgb
    p = os.path.join(d, 'lgb_model_abc.txt')
    open(p, 'w').close()
    os.makedirs(os.path.join(DATA_DIR, 'models'), exist_ok=True)
    real = os.path.join(DATA_DIR, 'models', 'lgb_model_selftestm5.txt')
    open(real, 'w').close()
    got = _resolve_model_file('selftestm5', 'lgb')
    assert got == real, got
    os.remove(real)
    assert _resolve_model_file('no_such_model_xx', 'lgb') is None
    return True


if __name__ == '__main__':
    import os, sys
    # 【H5 2026-12-14】自测块：在项目目录下运行（python -m finhack.trainer.daily …）。原来写死作者机器上的两处路径；
    # 现在 框架源码树 = 本文件上三级目录（finhack/trainer/x.py → 仓库根），项目 = FINHACK_PROJECT_PATH 或当前目录（runtime 模块在 <项目>/data/cache）。
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    sys.path.insert(0, os.path.join(os.environ.get('FINHACK_PROJECT_PATH') or os.getcwd(), 'data', 'cache'))
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument('--models', default='')
    ap.add_argument('--market', default='')
    ap.add_argument('--today', default='')
    ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--selftest', action='store_true')
    a = ap.parse_args()
    if a.selftest:
        _selftest()
        print('daily selftest OK')
        sys.exit(0)
    r = pred_daily(only_models=[x for x in a.models.split(',') if x] or None,
                   market=a.market or None, today=a.today or None, dry_run=a.dry_run)
    print(json.dumps({k: v for k, v in r.items() if k != 'results'}, ensure_ascii=False))
    for row in r['results']:
        print(' ', row)
    # 全部 skip/error 时非零退出（scheduler 告警语义）
    sys.exit(0 if (r['ok'] > 0 or not r['results']) else 2)
