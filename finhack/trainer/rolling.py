# -*- coding: utf-8 -*-
"""滚动训练 walk-forward（M5-B）。

语义（walk-forward 标准滚动窗口）：
    全期 [start, end] 按交易日切成连续窗口，窗 i：
        train = [T_i,               T_i + train_len)           ← 尾部 embargo shift 天
        valid = [T_i + train_len,   T_i + train_len + valid_len) ← 尾部 embargo shift 天
        test  = [T_i + train_len + valid_len, +step)            ← OOS pred 段（不 embargo）
    下一窗 T_{i+1} = T_i + step。各窗 test 段恰好衔接覆盖 [首窗 test 起点, end)。

防泄漏三保证：
    1. 数据准备一次性全期完成（ffill 只向后填、label 用未来价格、一字板剔除）——
       与 getTrainData 完全同语义（复用其内部函数）；
    2. 每窗 train/valid 尾部丢 shift 个交易日（embargo，与 getTrainData._drop_tail_days
       同实现）——label 窗口不越段边界；
    3. test 段只用特征（X），不触碰 label；pred 拼接后统一按 code shift(1)（T 日预测
       供 T+1 操作，与单窗 pred() 同语义）。

产物：
    - 逐窗模型 data/models/lgb_model_{win_md5}.txt（诊断/日更用最新窗）
    - 全期 OOS pred 入库为因子 pred_{run_md5}（AITopN 统一 get_factors 消费）
    - train_runs(run_type='rolling') + train_windows 逐窗记录（M5-C）
    - 报告：data/reports/rolling_{run_md5}.json（逐窗 valid IC + OOS IC + 窗口表）
"""
import hashlib
import json
import os

import numpy as np
import pandas as pd

from runtime.constant import DATA_DIR


def gen_windows(trading_days, train_len, valid_len, step, min_test=1):
    """交易日序列 → 窗口列表 [(train_start, train_end, valid_start, valid_end, test_start, test_end)]。
    trading_days: 排序后的交易日列表（YYYYMMDD 字符串或 Timestamp 均可，字典序=时间序）。"""
    n = len(trading_days)
    windows = []
    i = 0
    while i + train_len + valid_len + min_test <= n:
        ts = trading_days[i]
        ve = trading_days[i + train_len]
        te = trading_days[i + train_len + valid_len]
        tst_end_idx = min(i + train_len + valid_len + step, n)
        windows.append((ts, ve, ve, te, te, trading_days[tst_end_idx - 1]))
        i += step
    return windows


def _drop_tail_days_seg(seg, shift, time_col='time_str'):
    """与 Trainer.getTrainData._drop_tail_days 同语义：段尾丢 shift 个交易日（整截面）。"""
    if seg is None or seg.empty or not shift:
        return seg
    days = sorted(seg[time_col].unique())
    if len(days) > shift:
        return seg[seg[time_col] < days[-shift]]
    return seg


def _daily_rank_ic(df, pred_col='pred', label_col='label', min_n=10):
    """日均横截面 spearman IC（与 trainer.score 同语义）。"""
    from scipy.stats import spearmanr
    def _one(g):
        g = g.dropna(subset=[pred_col, label_col])
        if len(g) < min_n:
            return np.nan
        return spearmanr(g[pred_col], g[label_col])[0]
    if df is None or len(df) == 0 or pred_col not in df or label_col not in df:   # 【2026-12-20 全面测试 F5】None 原来抛 AttributeError
        return pd.Series(dtype=float)
    return df.groupby(df['time'])[[pred_col, label_col]].apply(_one).dropna()


def train_rolling(market='cn_stock', freq='1d', start_date='20200101', end_date='20260101',
                  matrix_list=None, vector_list=None, label='abs', shift=10,
                  train_len=500, valid_len=60, step=60,
                  param=None, loss='ds', processors=None, code_list=None,
                  model_type='lightgbm', replace=False, save_report=True):
    """滚动训练主入口。返回 {'run_id','model_id'(=run_md5),'n_windows','oos_ic',...}。

    model_type: lightgbm / sklearn 系（xgboost/random_forest/...同 SklearnTrainer 算法名）。
    内存策略：一次加载全期数据，切窗复用——4 窗只读一次因子（vs 每窗独立 start_train
    每窗全量重读，分钟级×窗口数不可接受）。
    """
    matrix_list = list(matrix_list or [])
    vector_list = list(vector_list or [])
    param = dict(param or {})
    from finhack.factor.default.factorManager import factorManager
    from finhack.trainer.trainer import Trainer
    from finhack.trainer import recorder
    from finhack.trainer.labels import get_label_fn
    from finhack.trainer.processors import run_processors

    # ---- run 身份（先定，供一切产物命名）----
    cfg = {'market': market, 'freq': freq, 'start_date': start_date, 'end_date': end_date,
           'matrix_list': matrix_list, 'vector_list': vector_list, 'label': label, 'shift': shift,
           'train_len': train_len, 'valid_len': valid_len, 'step': step, 'param': param,
           'loss': loss, 'processors': processors, 'model_type': model_type}
    run_md5 = hashlib.md5(json.dumps(cfg, sort_keys=True, default=str).encode()).hexdigest()

    from finhack.library.db import DB
    has = None
    try:
        has = DB.select_to_df(f"SELECT hash FROM auto_train WHERE hash='{run_md5}'", 'finhack')
    except Exception:
        pass
    if has is not None and not has.empty and not replace:
        print(f"命中已有滚动模型 {run_md5}（传 replace=True 重训）")
        return {'model_id': run_md5, 'run_id': None, 'cached': True}

    run_id = recorder.new_run(run_type='rolling', model_id=run_md5, algorithm=model_type,
                              market=market, freq=freq, config=cfg)
    try:
        # ---- 1. 一次性加载全期数据（与 getTrainData 同链：ffill + processor + label + 一字板）----
        df = factorManager.loadFactors(market=market, freq=freq, code_list=code_list or None,
                                       matrix_list=matrix_list + ['open', 'close', 'high', 'low'],
                                       vector_list=vector_list, start_date=start_date,
                                       end_date=end_date)
        if df is None or df.empty:
            raise ValueError(f'因子数据为空：features={matrix_list + vector_list} 区间 {start_date}~{end_date}')
        df = df.groupby(level='code').ffill().reset_index()
        if processors:
            feat_cols = [c for c in (matrix_list + vector_list) if c in df.columns]
            df = run_processors(df, feat_cols, processors)
        df['label'] = get_label_fn(label)(df, shift, market, freq)
        df = df[df['high'] != df['low']]  # 剔一字板（与 getTrainData 同规则）
        df['time_str'] = df['time'].dt.strftime('%Y%m%d') if pd.api.types.is_datetime64_any_dtype(df['time']) \
            else df['time'].astype(str)
        trading_days = sorted(df['time_str'].unique())
        windows = gen_windows(trading_days, int(train_len), int(valid_len), int(step))
        if not windows:
            raise ValueError(
                f'窗口为空：全期仅 {len(trading_days)} 个交易日，需 ≥ train_len+valid_len+1='
                f'{int(train_len) + int(valid_len) + 1}（缩小 train_len/valid_len 或扩区间）')

        # ---- 2. 模型构造器（lgb / sklearn 同契约）----
        if model_type == 'lightgbm':
            from finhack.trainer.lgb_import import import_lightgbm
            lgb = import_lightgbm()                        # 【B136】macOS 缺 libomp 时给做法
            from finhack.trainer.lightgbm.lightgbm_trainer import LightgbmTrainer
            _lt = LightgbmTrainer()

            def _fit(x_tr, y_tr, x_va, y_va, tag):
                dtr, dva = lgb.Dataset(x_tr, y_tr), lgb.Dataset(x_va, y_va)
                _lt.train(dtr, dva, DATA_DIR, tag, loss, param)
                return lgb.Booster(model_file=f'{DATA_DIR}/models/lgb_model_{tag}.txt')
        else:
            import joblib
            from finhack.trainer.sklearn.sklearn_trainer import SklearnTrainer, _build_model
            model, _tag = _build_model(model_type, param, loss)

            def _fit(x_tr, y_tr, x_va, y_va, tag):
                x_tr2 = x_tr.select_dtypes(include=[np.number]).replace([np.inf, -np.inf], np.nan).fillna(0)
                model.fit(x_tr2, y_tr)
                p = f'{DATA_DIR}/models/ml_{model_type}_{tag}.pkl'
                os.makedirs(os.path.dirname(p), exist_ok=True)
                joblib.dump(model, p)
                return model

        def _predict(m, x):
            if model_type == 'lightgbm':
                it = getattr(m, 'best_iteration', None)
                return m.predict(x, num_iteration=it) if it else m.predict(x)
            x2 = x.select_dtypes(include=[np.number]).replace([np.inf, -np.inf], np.nan).fillna(0)
            return m.predict(x2)

        feat_cols = None
        win_rows, oos_frames = [], []
        for w_no, (ts, t_end, vs, v_end, tst, tst_end) in enumerate(windows):
            seg = df[(df.time_str >= ts) & (df.time_str <= tst_end)]
            tr = _drop_tail_days_seg(seg[(seg.time_str >= ts) & (seg.time_str < t_end)], shift)
            va = _drop_tail_days_seg(seg[(seg.time_str >= vs) & (seg.time_str < v_end)], shift)
            te = seg[(seg.time_str >= tst) & (seg.time_str <= tst_end)]
            tr = tr.replace({'label': [np.inf, -np.inf]}, np.nan).dropna(subset=['label'])
            va = va.replace({'label': [np.inf, -np.inf]}, np.nan).dropna(subset=['label'])
            if tr.empty or va.empty:
                print(f'[w{w_no}] train/valid 为空，跳过')
                continue
            drop = ['label', 'close', 'open', 'time_str', 'high', 'low', 'code', 'time']
            x_tr = tr.drop([c for c in drop if c in tr.columns], axis=1, errors='ignore')
            y_tr = tr['label']
            x_va = va.drop([c for c in drop if c in va.columns], axis=1, errors='ignore')
            y_va = va['label']
            x_te = te.drop([c for c in drop if c in te.columns], axis=1, errors='ignore')
            feat_cols = list(x_tr.columns)

            win_md5 = hashlib.md5(f'{run_md5}|w{w_no}'.encode()).hexdigest()[:32]
            m = _fit(x_tr, y_tr, x_va, y_va, win_md5)

            # valid IC（未 shift 的模型输出 vs 未来收益——模型自身预测力）
            va_out = va[['code', 'time', 'time_str', 'label']].copy()
            va_out['pred'] = _predict(m, x_va.reindex(columns=feat_cols))
            vic = _daily_rank_ic(va_out)
            vic_mean = float(vic.mean()) if len(vic) else float('nan')

            # test 段 OOS pred（shift(1) 语义在拼接后统一做）
            te_out = te[['code', 'time']].copy()
            te_out['raw_pred'] = _predict(m, x_te.reindex(columns=feat_cols))
            oos_frames.append(te_out)

            recorder.record_window(run_id, w_no, str(ts)[:8], str(t_end)[:8], str(vs)[:8],
                                   str(v_end)[:8], str(tst)[:8], str(tst_end)[:8],
                                   win_md5, valid_ic=vic_mean, n_pred=len(te_out))
            win_rows.append({'window': w_no, 'train': f'{ts}~{t_end}', 'test': f'{tst}~{tst_end}',
                             'valid_ic': vic_mean, 'n_pred': len(te_out)})
            print(f'[w{w_no}] train {ts}~{t_end} test {tst}~{tst_end} validIC={vic_mean:.4f} '
                  f'npred={len(te_out)}', flush=True)

        if not oos_frames:
            raise ValueError('所有窗口均无产出（检查数据覆盖/窗口长度）')
        # ---- 3. OOS 拼接 + shift(1) + 入库 ----
        oos = pd.concat(oos_frames, ignore_index=True).sort_values(['time', 'code'])
        oos['pred'] = oos.groupby('code')['raw_pred'].shift(1)
        oos = oos.dropna(subset=['pred'])
        pname = f'pred_{run_md5}'
        pdf = oos.set_index(['time', 'code'])[['pred']].rename(columns={'pred': pname})
        factorManager.saveFactors(pdf, [pname], market, freq)
        # 【2026-12-10】saveFactors 异常时吞错返回原 df（无失败信号）——回读抽验落盘
        # 真实生效；失败则置 run 失败，避免"训练成功但 pred 未入库"的静默半态。
        try:
            _chk = factorManager.loadFactors(market=market, freq=freq, matrix_list=[pname],
                                             start_date=str(pdf.index.get_level_values('time').min())[:10].replace('-', ''),
                                             end_date=str(pdf.index.get_level_values('time').max())[:10].replace('-',''))
            if _chk is None or _chk.empty:
                raise ValueError(f'pred 落盘回读为空: {pname}')
        except Exception as ex:
            recorder.finish_run(run_id, model_id=run_md5, status='save_failed')
            raise RuntimeError(f'rolling pred 落盘验证失败: {ex}') from ex

        # OOS 全期 IC（shift 后 pred vs 未来收益——与 score() 同消费语义）
        base = factorManager.loadFactors(market=market, freq=freq, matrix_list=['open', 'close'],
                                         start_date=str(windows[0][4])[:8], end_date=end_date)
        ev = pdf.join(base[['open', 'close']], how='left')
        ev['label'] = ev.groupby('code', group_keys=False).apply(
            lambda x: x['close'].shift(-shift) / x['open'].shift(-1))
        ev = ev.replace({'label': [np.inf, -np.inf]}, np.nan).dropna(subset=[pname, 'label']).reset_index()
        oos_ic = _daily_rank_ic(ev.rename(columns={pname: 'pred'}))
        oos_ic_mean = float(oos_ic.mean()) if len(oos_ic) else float('nan')

        # ---- 4. 注册进 auto_train（run 级模型，AITopN/webui/daily_pred 消费）----
        # 【2026-12 审查修复】param 列走 _json_sql_safe（SQL 字面量安全、json.loads 无损读回；
        # 原 json.dumps(default=str) 遇含单引号的值会破坏 SQL 字面量）
        from finhack.trainer.recorder import _json_sql_safe
        try:
            DB.exec("DELETE FROM auto_train WHERE hash='%s'" % run_md5, 'finhack')
            DB.exec(
                "INSERT INTO auto_train (start_date, valid_date, end_date, features, label, shift, "
                "param, hash, loss, algorithm, filter, market, freq) VALUES "
                "('%s','%s','%s','%s','%s',%s,'%s','%s','%s','%s','','%s','%s')"
                % (start_date, windows[0][4], end_date, ','.join(matrix_list + vector_list), label,
                   str(shift), _json_sql_safe({'rolling': {'train_len': train_len, 'valid_len': valid_len,
                                                           'step': step, 'base_param': param}}),
                   run_md5, loss, f'{model_type}_rolling', market, freq), 'finhack')
        except Exception as ex:
            print('auto_train 入库降级: ' + str(ex))

        metrics = {'oos_rank_ic': oos_ic_mean, 'n_windows': len(win_rows),
                   'n_oos_days': int(ev['time'].nunique()), 'windows': win_rows}
        recorder.sync_model_row(run_md5, run_id=run_id, config=cfg, code_ver=recorder.code_version(),
                                metrics={'rank_ic': oos_ic_mean, 'n_days': int(ev['time'].nunique())})
        recorder.finish_run(run_id, status='ok', metrics=metrics)
        if save_report:
            os.makedirs(f'{DATA_DIR}/reports', exist_ok=True)
            with open(f'{DATA_DIR}/reports/rolling_{run_md5}.json', 'w') as f:
                json.dump({'run_id': run_id, 'model_id': run_md5, 'config': cfg, 'metrics': metrics},
                          f, ensure_ascii=False, indent=2, default=str)
        return {'model_id': run_md5, 'run_id': run_id, 'cached': False,
                'n_windows': len(win_rows), 'oos_ic': oos_ic_mean,
                'pred_factor': pname, 'report': f'{DATA_DIR}/reports/rolling_{run_md5}.json'}
    except Exception:
        recorder.finish_run(run_id, status='error')
        raise


def _selftest():
    """窗口生成纯函数自检（不触 DB/因子库）：衔接性、embargo 边界、循环推进。"""
    days = [f'2024{i:04d}' for i in range(1, 401)]  # 400 个伪交易日（字典序=时间序）
    ws = gen_windows(days, train_len=100, valid_len=20, step=60)
    assert len(ws) == 5, len(ws)
    # test 段衔接：窗 i 的 test_end 与窗 i+1 的 test_start 关系（step 对齐）
    assert ws[0][4] == days[120] and ws[0][5] == days[179]
    assert ws[1][4] == days[180]
    # 末窗不越界
    assert ws[-1][5] == days[399]
    # 尾部不足 min_test 停止
    ws2 = gen_windows(days[:130], 100, 20, 60)
    assert len(ws2) == 1
    # embargo：段尾丢弃语义
    seg = pd.DataFrame({'time_str': days[:30], 'v': range(30)})
    out = _drop_tail_days_seg(seg, 5)
    assert len(out) == 25 and out['time_str'].max() < days[25]
    return True


if __name__ == '__main__':
    import os, sys
    # 【H5 2026-12-14】自测块：在项目目录下运行（python -m finhack.trainer.rolling …）。原来写死作者机器上的两处路径；
    # 现在 框架源码树 = 本文件上三级目录（finhack/trainer/x.py → 仓库根），项目 = FINHACK_PROJECT_PATH 或当前目录（runtime 模块在 <项目>/data/cache）。
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    sys.path.insert(0, os.path.join(os.environ.get('FINHACK_PROJECT_PATH') or os.getcwd(), 'data', 'cache'))
    _selftest()
    print('rolling selftest OK')
