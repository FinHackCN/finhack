import pandas as pd
import traceback
import hashlib
from finhack.trainer.lgb_import import import_lightgbm    # 【B136】macOS 缺 libomp 时给做法，而不是裸 OSError
lgb = import_lightgbm()
import json
from math import e
import numpy as np
from runtime.constant import *
from finhack.library.db import DB
import os
import runtime.global_var as global_var
from finhack.factor.default.factorManager import factorManager
from finhack.trainer.trainer import Trainer, warn_empty_pred


class LightgbmTrainer(Trainer):

    # LINEX 非对称损失默认参数：L(Δ)=b·(e^{aΔ}−aΔ−1), Δ=ŷ−y
    # a 控制不对称强度（高估方向指数惩罚），b 为整体刻度（不改变最优解，影响有效学习率）
    DEFAULT_DS_A = 1.0
    DEFAULT_DS_B = 100.0
    # 类属性兜底：train() 前访问 self.ds_a/ds_b 也不报错
    ds_a = DEFAULT_DS_A
    ds_b = DEFAULT_DS_B

    def auto(self):
        """自动训练（随机特征子集搜索）：每一轮从因子库随机抽 min_f～max_f 个因子，按相关性（|ρ|≤0.7）去冗余后训练一个模型，
        多进程并行（process=）；累计启动 max_models 个训练后结束，并打一行汇总。
        【2026-12-22 净室走查 B12】原来 `while True` 无限随机训练、永不退出（干净环境实跑 30 分钟不结束、模型一个接一个），
        文档却写「按 trainlist/ 批量训练多组」——trainlist/ 目录没有任何代码读。现在默认 10 个模型后结束；
        max_models=0 保持旧行为（一直跑到手动停止）。"""
        args = global_var.args
        max_processes = max(1, int(getattr(args, 'process', 1) or 1))
        max_models = int(getattr(args, 'max_models', 10) or 0)
        from multiprocessing import Process, Queue
        q = Queue()
        done = {'ok': 0, 'cached': 0, 'fail': 0}
        started, skipped_rounds = 0, 0
        running = []
        market, freq = getattr(args, 'market', 'cn_stock'), getattr(args, 'freq', '1d')
        while True:
            running = [p for p in running if p.is_alive()]
            while True:
                try:
                    done[q.get_nowait()] += 1
                except Exception:  # noqa: BLE001
                    break
            if max_models and started >= max_models and not running:
                break
            want_more = (not max_models) or started < max_models
            if want_more and len(running) < max_processes:
                try:
                    flist = factorManager.list_factors(market=market, freq=freq)
                    import random
                    random.shuffle(flist)
                    n = random.randint(int(args.min_f), int(args.max_f))
                    n = min(n, max(1, len(flist) - 2))
                    factor_list = [flist.pop() for _ in range(n)]
                    df = factorManager.loadFactors(matrix_list=factor_list + ['open', 'close'], market=market, freq=freq)
                    corr = df.corr(numeric_only=True)
                    new_factor_list = []
                    for f in factor_list:
                        if f in ['open', 'close']:
                            continue
                        if all(abs(corr[f][f2]) <= 0.7 for f2 in new_factor_list):
                            new_factor_list.append(f)
                    if not new_factor_list:
                        skipped_rounds += 1
                        if skipped_rounds > 20:
                            print("自动训练：连续 20 轮抽不到可用特征（因子库太小？），结束")
                            break
                        continue
                    p = Process(target=_start_train_wrapper, args=(
                        market, freq, args.start_date, args.valid_date, args.end_date,
                        new_factor_list, [], args.label, int(args.shift),
                        json.loads(args.param) if getattr(args, 'param', '') else {},
                        args.loss, getattr(args, 'filter_name', ''), getattr(args, 'replace', False), q))
                    p.start()
                    running.append(p)
                    started += 1
                    print(f"自动训练：第 {started}/{max_models or '∞'} 个模型启动，特征 {len(new_factor_list)} 个：{new_factor_list[:5]}{'…' if len(new_factor_list) > 5 else ''}", flush=True)
                except Exception as ex:
                    print("auto error: " + str(ex))
                    traceback.print_exc()
                    skipped_rounds += 1
                    if skipped_rounds > 20:
                        break
            else:
                for p in running:
                    p.join(timeout=0.5)
                    if not p.is_alive():
                        break
                if not running and not want_more:
                    break
        for p in running:
            p.join()
        while True:
            try:
                done[q.get_nowait()] += 1
            except Exception:  # noqa: BLE001
                break
        print(f"自动训练结束：启动 {started} 个模型，新训练 {done['ok']}、命中缓存 {done['cached']}、失败 {done['fail']}。"
              f"模型文件在 data/models/，训练记录在 auto_train 表；dashboard「模型管理」页可见。", flush=True)
        return 0 if (done['fail'] == 0 or done['ok'] + done['cached'] > 0) else 1

    def run(self):
        global_var.args = self.args
        args = self.args
        return self.start_train(
            market=getattr(args, 'market', 'cn_stock'),
            freq=getattr(args, 'freq', '1d'),
            start_date=args.start_date, valid_date=args.valid_date, end_date=args.end_date,
            matrix_list=args.matrix_list.split(',') if getattr(args, 'matrix_list', '') else [],
            vector_list=args.vector_list.split(',') if getattr(args, 'vector_list', '') else [],
            label=getattr(args, 'label', 'abs'), shift=int(args.shift),
            param=json.loads(args.param) if getattr(args, 'param', '') else {},
            loss=getattr(args, 'loss', 'ds'), filter_name=getattr(args, 'filter_name', ''),
            replace=getattr(args, 'replace', False))

    def start_train(self, market='cn_stock', freq='1d', start_date='20000101', valid_date="20080101",
                    end_date='20100101', matrix_list=[], vector_list=[], label='abs', shift=10,
                    param={}, loss='ds', filter_name='', replace=False, processors=None, code_list=None):
        """返回 {'model_id': md5, 'cached': bool, 'run_id': str}；异常直接上抛（task 层标 error，前端可见）。
        processors（M5-D）：特征预处理链（如 ['cs_mad','cs_zscore']），见 finhack/trainer/processors.py。"""
        print("start train:loss=%s" % loss)
        # 【2026-12 审查修复】入参日期规范化（剥 '-'）：带横线的日期会让 pred_date 拼接与 time_str 字典序比较出错
        from finhack.trainer.trainer import _norm_date
        start_date, valid_date, end_date = _norm_date(start_date), _norm_date(valid_date), _norm_date(end_date)
        # hash 用 json.dumps(sort_keys) 保证同参数（不同 dict 键序）同 hash
        param_str = json.dumps(param, sort_keys=True) if isinstance(param, dict) else str(param)
        hashstr = f"{market}-{freq}" + start_date + "-" + valid_date + "-" + end_date + "-" + \
                  ",".join(matrix_list) + ",".join(vector_list) + "," + label + "," + str(shift) + \
                  "," + param_str + "," + str(loss) + filter_name
        # processors 仅在非空时追加后缀：旧参数（无 processors）hash 保持不变，
        # 既有 auto_train 缓存命中不受影响；非空时同参数不同 processor = 不同模型。
        proc_str = json.dumps(processors, sort_keys=True, default=str) if processors else ''
        if proc_str:
            hashstr += ",proc:" + proc_str
        # 抽样调试不入正式 hash 语义：code_list 非空时追加（None 保持旧 hash）
        if code_list:
            hashstr += ",cl:%d" % len(set(code_list))
        md5 = hashlib.md5(hashstr.encode('utf-8')).hexdigest()

        # Recorder（M5-C）：每次真实训练开一个 run（命中缓存不开——无新行为）
        from finhack.trainer import recorder
        recorder.ensure_tables()
        run_id = None

        has = DB.select_to_df('select * from auto_train where hash="%s"' % md5, 'finhack')
        if has is not None and not has.empty and not replace:
            print(f"命中已有模型 {md5}（参数未变，跳过训练；需重训传 replace=True）")
            return {'model_id': md5, 'cached': True, 'run_id': None}

        run_cfg = {'market': market, 'freq': freq, 'start_date': start_date, 'valid_date': valid_date,
                   'end_date': end_date, 'matrix_list': matrix_list, 'vector_list': vector_list,
                   'label': label, 'shift': shift, 'param': param, 'loss': loss,
                   'filter_name': filter_name, 'processors': processors, 'algorithm': 'lgb'}
        run_id = recorder.new_run(run_type='single', model_id=md5, algorithm='lgb',
                                  market=market, freq=freq, config=run_cfg)
        try:
            data_train, data_valid, df_pred, data_path = self.getLGBTrainData(
                market=market, freq=freq, start_date=start_date, valid_date=valid_date,
                end_date=end_date, matrix_list=matrix_list, vector_list=vector_list,
                label=label, shift=shift, filter_name=filter_name, processors=processors,
                code_list=code_list)
            if data_train is None:
                # 【2026-12-09 开箱即用修复】原检查只认 None；特征表「有列无行」时会漏过去，
                # 到 lightgbm 里才报一句英文 "Input data must be 2 dimensional and non empty."
                # 【v24 B181 2026-12-17】这是「缺前置数据」不是程序 bug：抛 UserFacingError——命令行打印消息、
                # 退出码 4、不出 traceback（原来是 ValueError：一屏 traceback + 退出码 1，消息埋在最底下）。
                from finhack.library.user_error import UserFacingError
                raise UserFacingError(
                    '训练数据为空：训练/验证区间内没有可用的特征数据。请依次检查：'
                    '① 行情基础字段是否已入库（finhack factor init market=%s freq=%s）；'
                    '② 作为特征的因子是否已计算（finhack factor run）；'
                    '③ start_date/valid_date/end_date 是否落在有数据的区间内。'
                    % (market, freq))

            self.train(data_train, data_valid, data_path, md5, loss, param)
            self.pred(df_pred, data_path, md5, market, freq, save=True)
        except Exception:
            recorder.finish_run(run_id, status='error')
            raise

        features = ','.join(matrix_list + vector_list)
        from finhack.trainer.recorder import _json_sql_safe
        insert_sql = ("INSERT INTO auto_train (start_date, valid_date, end_date, features, label, "
                      "shift, param, hash, loss, algorithm, filter, market, freq) "
                      "VALUES ('%s','%s','%s','%s','%s',%s,'%s','%s','%s','%s','%s','%s','%s')"
                      % (start_date, valid_date, end_date, features, label, str(shift),
                         _json_sql_safe(param), md5, loss, 'lgb', filter_name, market, freq))
        # 【2026-12 审查修复】入库失败不再只 print 后仍标 ok：模型文件在而 auto_train 无记录，
        # 下游 getPredData/pred_daily 找不到模型——run 状态记 degraded 让状态机说真话
        db_ok = True
        try:
            if has is None or has.empty:
                DB.exec(insert_sql, 'finhack')
            else:
                DB.exec("DELETE FROM auto_train WHERE hash='%s'" % md5, 'finhack')
                DB.exec(insert_sql, 'finhack')
        except Exception as ex:
            db_ok = False
            print("auto_train 入库降级（run 标 degraded）: " + str(ex))
        # 【2026-12-22 文档走查】DB 层失败时不抛异常（dbMonitor 咽掉后返回 None），上面的 except 永远不会触发：
        # 全新环境里 MySQL 认证失败，训练照常 rc=0、模型文件在、注册表里却没有这一行，一句提示都没有。
        # 以「查得到这一行」为准。
        db_why = ''
        if db_ok:
            from finhack.library.monitor import last_db_error
            row = DB.select_to_df("SELECT hash FROM auto_train WHERE hash='%s'" % md5, 'finhack')
            if row is None or row.empty:
                db_ok = False
                e = last_db_error()
                db_why = str(e)[:200] if e else 'auto_train 里查不到这一行'
                print("auto_train 入库失败（run 标 degraded）：" + db_why)
        cv = recorder.code_version()
        recorder.sync_model_row(md5, run_id=run_id, config=run_cfg, code_ver=cv)
        self.score(md5, market, freq, shift=shift, end_date=end_date)
        recorder.finish_run(run_id, status='ok' if db_ok else 'degraded')
        out = {'model_id': md5, 'cached': False, 'run_id': run_id}
        if not db_ok:
            out['warning'] = ('模型与预测已生成，但训练记录没有写进 MySQL（%s）：dashboard 的模型管理页看不到这次训练，'
                              '按 model_id 找模型记录的回测 / 日更也会找不到；修好数据库后同参数重跑并加 replace=true 即可补上记录'
                              % (db_why or '见上面的报错'))
            print('【finhack】' + out['warning'])
        return out

    def getLGBTrainData(self, market='cn_stock', freq='1d', start_date='20000101', valid_date="20080101",
                        end_date='20100101', matrix_list=[], vector_list=[], label='abs', shift=10, filter_name='',
                        processors=None, code_list=None):
        x_train, y_train, x_valid, y_valid, df_pred, data_path = self.getTrainData(
            market, freq, start_date, valid_date, end_date, matrix_list, vector_list, label, shift, filter_name,
            processors=processors, code_list=code_list)
        # 【2026-12-09 开箱即用修复】训练集/验证集任一为空（None 或 0 行）都视为无数据，
        # 交给 start_train 抛带指引的中文错误；原来空表会漏到 lightgbm 里报英文错
        if x_train is None or x_valid is None or len(x_train) == 0 or len(x_valid) == 0:
            return None, None, None, None
        for c in ('code', 'time'):
            if c in x_train.columns:
                x_train = x_train.drop(c, axis=1)
            if c in x_valid.columns:
                x_valid = x_valid.drop(c, axis=1)
        data_train = lgb.Dataset(x_train, y_train)
        data_valid = lgb.Dataset(x_valid, y_valid)
        return data_train, data_valid, df_pred, data_path

    def custom_obj(self, y_pred, dataset):
        y_true = dataset.get_label()
        a, b = self.ds_a, self.ds_b
        d = y_pred - y_true
        grad = b * a * (e ** (a * d) - 1)
        hess = b * a * a * e ** (a * d)
        return grad, hess

    def custom_eval(self, y_pred, dataset):
        y_true = dataset.get_label()
        a, b = self.ds_a, self.ds_b
        d = y_pred - y_true
        loss = b * (e ** (a * d) - a * d - 1)
        return "ds", np.mean(loss), False

    def train(self, data_train, data_valid, data_path=DATA_DIR, md5='test', loss="ds", param={}):
        args = global_var.args
        params = {
            'boosting_type': 'gbdt', 'max_depth': 7, 'num_leaves': 64,
            'learning_rate': 0.1, 'feature_fraction': 0.9, 'bagging_fraction': 0.9,
            'bagging_freq': 5, 'verbose': -1, 'verbosity': -1,
            'min_child_samples': 20,
            'device': getattr(args, 'device', 'cpu'),
        }
        params.update(param if isinstance(param, dict) else {})
        # 从 param 提取非 lgb-params 的训练控制参数
        num_boost_round = int(params.pop('n_estimators', 100))
        # 早停键名兼容：WebUI 传 early_stopping，LightGBM 原生叫 early_stopping_rounds
        # （原来只认前者，后者会残留在 params 里传给 lgb.train 报 Unknown parameter）
        early_stopping_rounds = int(params.pop('early_stopping', params.pop('early_stopping_rounds', 30)))
        loss_alpha = params.pop('loss_alpha', 0.9)   # quantile 分位数 / huber delta
        # LINEX(DS) 损失形状参数：a=不对称强度, b=刻度。仅 loss=ds 时生效
        self.ds_a = float(params.pop('ds_a', self.DEFAULT_DS_A))
        self.ds_b = float(params.pop('ds_b', self.DEFAULT_DS_B))
        callbacks = [lgb.early_stopping(early_stopping_rounds, verbose=0), lgb.log_evaluation(period=0)]
        # 损失函数可选：mse(默认L2)/mae(L1)/huber/quantile/ds(非对称，金融收益预测经典)
        if loss == "ds":
            params['objective'] = self.custom_obj
            gbm = lgb.train(params, data_train, num_boost_round=num_boost_round, valid_sets=data_valid,
                            callbacks=callbacks, feval=self.custom_eval)
        else:
            obj_map = {'mae': 'l1', 'huber': 'huber', 'quantile': 'quantile'}
            if loss in obj_map:
                params['objective'] = obj_map[loss]
                if loss == 'huber':
                    params['alpha'] = loss_alpha      # huber 的 delta
                elif loss == 'quantile':
                    params['alpha'] = loss_alpha      # 分位数（0.5=中位数）
            gbm = lgb.train(params, data_train, num_boost_round=num_boost_round, valid_sets=data_valid,
                            callbacks=callbacks)
        model_file = data_path + '/models/lgb_model_' + md5 + '.txt'
        os.makedirs(os.path.dirname(model_file), exist_ok=True)
        gbm.save_model(model_file)
        print('Saved model: ' + model_file)

    def pred(self, df_pred, data_path=DATA_DIR, md5='test', market='cn_stock', freq='1d', save=False):
        if df_pred is None or df_pred.empty:
            if save:
                warn_empty_pred(market, freq, '预测段里一行数据都没有')
            return pd.DataFrame()
        df = df_pred.copy()
        if 'label' in df.columns:
            df = df.drop('label', axis=1)
        for c in ('close', 'open'):
            if c in df.columns:
                df = df.drop(c, axis=1)
        gbm = lgb.Booster(model_file=data_path + '/models/lgb_model_' + md5 + '.txt')
        meta = df[['code', 'time']].copy()
        x = df.drop(['code', 'time', 'time_str', 'label'], axis=1, errors='ignore')
        x = x.select_dtypes(include=[np.number])
        meta['pred'] = gbm.predict(x, num_iteration=gbm.best_iteration)
        # T 日预测用于 T+1 操作：按 code shift(1)
        meta = meta.sort_values(['time', 'code'])
        meta['pred'] = meta.groupby('code')['pred'].shift(1)
        meta = meta.dropna(subset=['pred'])
        if save and not meta.empty:
            os.makedirs(data_path + '/preds', exist_ok=True)
            meta.to_pickle(data_path + '/preds/lgb_model_' + md5 + '_pred.pkl')
            # 入库为因子 pred_<md5>（回测 get_factors 读取，统一走 DataInterface）
            pname = f'pred_{md5}'
            pdf = meta.set_index(['time', 'code'])[['pred']].rename(columns={'pred': pname})
            factorManager.saveFactors(pdf, [pname], market, freq)
            print(f"pred 入库为因子: {pname} ({len(pdf)} 行)")
        elif save:
            warn_empty_pred(market, freq, '预测段的预测值全部为空')
        return meta

    def score(self, md5='test', market='cn_stock', freq='1d', shift=None, end_date=None):
        """模型 score = pred 与未来 shift 日收益的秩相关（IC）。
        日期窗口对齐 pred 因子实际区间 [end_date, end_date+3y]（原不传日期走默认 2020 导致几乎恒空）。
        shift / end_date：库里没有这个模型时（入库失败）用本次训练的参数照样评分——评分只需要预测值与行情，不该依赖库。"""
        pred_file = DATA_DIR + '/preds/lgb_model_' + md5 + '_pred.pkl'
        # 【2026-12 审查修复】md5 拼 SQL 前过白名单；非法 id（如自测用的 'test'）打印后返回 False，不抛
        from finhack.trainer.recorder import assert_model_id
        try:
            assert_model_id(md5)
        except ValueError as _e:
            print(f'score 跳过：{_e}')
            return False
        if not os.path.exists(pred_file):
            print(pred_file + " not found!")
            return False
        df_preded = pd.read_pickle(pred_file).set_index(['time', 'code'])
        model = DB.select_to_df('select * from auto_train where hash="' + md5 + '"', 'finhack')
        if model is None or model.empty:
            if shift is None or end_date is None:
                return False
            print(f"score: auto_train 里没有 {md5}（训练记录未入库？）——按本次训练的 shift={shift} / end_date={end_date} 评分")
        else:
            shift = int(model.iloc[0]['shift'])
            end_date = str(model.iloc[0]['end_date'] or '')
        s_date = end_date if len(end_date) == 8 else '20200101'
        e_year = int(s_date[:4]) + 3
        e_date = str(e_year) + s_date[4:]
        base = factorManager.loadFactors(matrix_list=['open', 'close'], market=market, freq=freq,
                                        start_date=s_date, end_date=e_date)
        if base is None or base.empty:
            print("score: open/close 加载为空（区间 %s~%s）" % (s_date, e_date))
            return False
        df = df_preded.join(base[['open', 'close']], how='left')
        df['label'] = df.groupby('code', group_keys=False).apply(
            lambda x: x['close'].shift(-shift) / x['open'].shift(-1))
        df = df.replace({'label': [np.inf, -np.inf]}, np.nan).dropna(subset=['pred', 'label'])
        if df.empty:
            return False
        # IC：每日横截面 spearman(pred, fwd_ret) 的均值 —— 语义为预测能力，天然在 [-1,1]
        from scipy.stats import spearmanr
        def _daily_ic(g):
            if len(g) < 10:
                return np.nan
            return spearmanr(g['pred'], g['label'])[0]
        ic = df.groupby(level='time').apply(_daily_ic).dropna()
        score = float(ic.mean()) if len(ic) else 0.0
        try:
            DB.exec("UPDATE auto_train SET score=%s WHERE hash='%s'" % (round(score, 6), md5), 'finhack')
            print(f"score(IC)={score:.4f} ({len(ic)} 个交易日)")
        except Exception as ex:
            print("score 入库降级: " + str(ex))
        os.remove(pred_file)
        return score


def _start_train_wrapper(market, freq, start_date, valid_date, end_date, matrix_list, vector_list,
                         label, shift, param, loss, filter_name, replace, result_q=None):
    """auto 的子进程：训练一个模型，结果（ok / cached / fail）放进 result_q 供父进程汇总。"""
    try:
        r = LightgbmTrainer().start_train(
            market=market, freq=freq, start_date=start_date, valid_date=valid_date, end_date=end_date,
            matrix_list=matrix_list, vector_list=vector_list, label=label, shift=shift,
            param=param, loss=loss, filter_name=filter_name, replace=replace)
        if result_q is not None:
            result_q.put('cached' if (isinstance(r, dict) and r.get('cached')) else 'ok')
    except Exception as ex:
        print(f"train wrapper error: {ex}")
        traceback.print_exc()
        if result_q is not None:
            result_q.put('fail')
