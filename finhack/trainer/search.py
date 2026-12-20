# -*- coding: utf-8 -*-
"""超参搜索（M5-G）：optuna TPE，目标 = 验证窗日均 RankIC。

关键效率设计：训练数据**一次加载**（getTrainData 只跑一次），每个 trial 在内存
x_train/y_train/x_valid/y_valid 上直接 fit+predict——不做全量 pred 入库（搜索是
实验行为，产物是"最优超参"而非模型；最优参数由用户/页面一键正式训练入库）。

search space 配置化（param 里 'tune' 键）：
    search_space = {
        'max_depth':    {'type': 'int', 'low': 4, 'high': 10},
        'num_leaves':   {'type': 'int', 'low': 16, 'high': 128},
        'learning_rate':{'type': 'float', 'low': 0.01, 'high': 0.3, 'log': True},
        'n_estimators': {'type': 'int', 'low': 50, 'high': 400},
    }
搜索结果：train_runs(run_type='search') + data/reports/search_{run_id}.json（含全部
trial 与 best_param），webui 对比页可查。
"""
import json
import os
import time

import numpy as np
import pandas as pd

from finhack.trainer import recorder


DEFAULT_SPACE = {
    'max_depth': {'type': 'int', 'low': 3, 'high': 9},
    'num_leaves': {'type': 'int', 'low': 16, 'high': 128},
    'learning_rate': {'type': 'float', 'low': 0.01, 'high': 0.3, 'log': True},
    'n_estimators': {'type': 'int', 'low': 50, 'high': 300},
    'min_child_samples': {'type': 'int', 'low': 5, 'high': 100},
    'feature_fraction': {'type': 'float', 'low': 0.5, 'high': 1.0},
    'bagging_fraction': {'type': 'float', 'low': 0.5, 'high': 1.0},
}


def _sample(trial, space):
    p = {}
    for k, s in (space or DEFAULT_SPACE).items():
        t = s.get('type', 'float')
        if t == 'int':
            p[k] = trial.suggest_int(k, int(s['low']), int(s['high']))
        elif t == 'float':
            if s.get('log'):
                p[k] = trial.suggest_float(k, float(s['low']), float(s['high']), log=True)
            else:
                p[k] = trial.suggest_float(k, float(s['low']), float(s['high']))
        elif t == 'categorical':
            p[k] = trial.suggest_categorical(k, list(s['choices']))
    return p


def _daily_rank_ic(pred, y, times):
    from scipy.stats import spearmanr
    df = pd.DataFrame({'p': pred, 'y': y, 't': times})

    def _one(g):
        g = g.dropna()
        if len(g) < 10:
            return np.nan
        return spearmanr(g['p'], g['y'])[0]
    s = df.groupby('t').apply(_one).dropna()
    return float(s.mean()) if len(s) else float('nan')


def search_hyper(market='cn_stock', freq='1d', start_date='20180101', valid_date='20210101',
                 end_date='20230101', matrix_list=None, vector_list=None, label='abs', shift=10,
                 loss='mse', filter_name='', processors=None, search_space=None,
                 n_trials=30, base_param=None, timeout=1800, model_type='lightgbm',
                 code_list=None, save_report=True):
    """超参搜索主入口（仅支持 lightgbm——sklearn 系参数面小收益低）。
    返回 {'best_param', 'best_value', 'n_trials', 'report'}。"""
    import optuna
    from finhack.trainer.lgb_import import import_lightgbm
    lgb = import_lightgbm()                                # 【B136】macOS 缺 libomp 时给做法
    optuna.logging.set_verbosity(optuna.logging.WARNING)
    from finhack.trainer.lightgbm.lightgbm_trainer import LightgbmTrainer

    base_param = dict(base_param or {})
    cfg = {'market': market, 'freq': freq, 'start_date': start_date, 'valid_date': valid_date,
           'end_date': end_date, 'matrix_list': list(matrix_list or []),
           'vector_list': list(vector_list or []), 'label': label, 'shift': shift,
           'loss': loss, 'processors': processors, 'n_trials': n_trials,
           'search_space': search_space or DEFAULT_SPACE, 'base_param': base_param}
    run_id = recorder.new_run(run_type='search', algorithm='lightgbm', market=market,
                              freq=freq, config=cfg)
    try:
        # ---- 一次性加载（含 processors——与正式训练同口径）----
        # 【2026-12-10 并发约定】tr 共享实例的 ds_a/ds_b 逐 trial 覆写，仅在 optuna 单线程
        # （optimize 未传 n_jobs>1）下安全——若未来开并发搜索，必须改为每 trial 独立实例。
        tr = LightgbmTrainer()
        x_train, y_train, x_valid, y_valid, _df_pred, _dp = tr.getTrainData(
            market=market, freq=freq, start_date=start_date, valid_date=valid_date,
            end_date=end_date, matrix_list=list(matrix_list or []),
            vector_list=list(vector_list or []), label=label, shift=shift,
            filter_name=filter_name, processors=processors, code_list=code_list)
        if x_train is None or x_train.empty:
            raise ValueError('训练数据为空')
        # 【2026-12 审查修复】先留住验证段时间再做逐日 rank IC——原 objective 对全验证集做
        # 「池化 spearman」：把不同交易日的票混在一起排，结果被牛熊日的截面水平差主导
        # （高收益日的票整体靠前），优化的不是「同一天内的排序能力」，与指标名
        # best_valid_rankic 和训练目标（截面选股）不一致，可能选出错误的超参。
        valid_times = x_valid['time'].values if 'time' in x_valid.columns else None
        for c in ('code', 'time'):
            x_train = x_train.drop(c, axis=1, errors='ignore')
            x_valid = x_valid.drop(c, axis=1, errors='ignore')
        x_train = x_train.select_dtypes(include=[np.number])
        x_valid = x_valid.reindex(columns=x_train.columns)
        # feature_pre_filter=False：optuna 逐 trial 改 min_child_samples 时，Dataset 预过滤
        # 会冲突（LightGBMError: Reducing min_data_in_leaf ...）——官方推荐关闭预过滤
        _ds_params = {'feature_pre_filter': False}
        dtr = lgb.Dataset(x_train, y_train, params=_ds_params)
        dva = lgb.Dataset(x_valid, y_valid, params=_ds_params)
        trials_log = []

        def objective(trial):
            tune_p = _sample(trial, search_space)
            full_p = dict(base_param)
            full_p.update(tune_p)
            n_round = int(full_p.pop('n_estimators', 100))
            # 早停键名兼容：WebUI 传 early_stopping，LightGBM 原生叫 early_stopping_rounds
            es = int(full_p.pop('early_stopping', full_p.pop('early_stopping_rounds', 30)))
            params = {'boosting_type': 'gbdt', 'verbose': -1, 'verbosity': -1, 'device': 'cpu'}
            params.update(full_p)
            t0 = time.time()
            if loss == 'ds':
                tr.ds_a = float(full_p.pop('ds_a', tr.DEFAULT_DS_A))
                tr.ds_b = float(full_p.pop('ds_b', tr.DEFAULT_DS_B))
                params['objective'] = tr.custom_obj
                gbm = lgb.train(params, dtr, num_boost_round=n_round, valid_sets=[dva],
                                callbacks=[lgb.early_stopping(es, verbose=0)], feval=tr.custom_eval)
            else:
                obj_map = {'mae': 'l1', 'huber': 'huber', 'quantile': 'quantile'}
                if loss in obj_map:
                    params['objective'] = obj_map[loss]
                gbm = lgb.train(params, dtr, num_boost_round=n_round, valid_sets=[dva],
                                callbacks=[lgb.early_stopping(es, verbose=0)])
            pred = gbm.predict(x_valid, num_iteration=gbm.best_iteration or None)
            # 目标 = 验证窗逐日 rank IC 均值（与 score()/evaluate_model 同口径）；无有效截面日给 -inf
            v = _daily_rank_ic(pred, y_valid.values, valid_times) if valid_times is not None \
                else float('nan')
            if not np.isfinite(v):
                v = float('-inf')
            trials_log.append({'trial': trial.number, 'value': v, 'params': tune_p,
                               'best_iteration': gbm.best_iteration or None,
                               'secs': round(time.time() - t0, 1)})
            return v

        study = optuna.create_study(direction='maximize',
                                    sampler=optuna.samplers.TPESampler(seed=42))
        study.optimize(objective, n_trials=int(n_trials), timeout=int(timeout))
        best = {'value': float(study.best_value), 'param': dict(study.best_params)}
        out = {'run_id': run_id, 'best': best, 'n_trials': len(trials_log), 'trials': trials_log}
        recorder.finish_run(run_id, status='ok', metrics={'best_valid_rankic': best['value'],
                                                          'n_trials': len(trials_log)})
        if save_report:
            from runtime.constant import DATA_DIR
            os.makedirs(f'{DATA_DIR}/reports', exist_ok=True)
            rp = f'{DATA_DIR}/reports/search_{run_id}.json'
            with open(rp, 'w') as f:
                json.dump({'config': cfg, 'best': best, 'trials': trials_log}, f,
                          ensure_ascii=False, indent=1, default=str)
            out['report'] = rp
        return out
    except Exception:
        recorder.finish_run(run_id, status='error')
        raise


if __name__ == '__main__':
    print('search module（入口见 finhack.api.functional.search_hyper / webui）')
