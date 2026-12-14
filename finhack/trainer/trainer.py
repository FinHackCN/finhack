import pandas as pd
from finhack.factor.default.factorManager import factorManager
from math import e
import traceback
import os
import importlib
import sys
from runtime.constant import *
from finhack.library.db import DB
import finhack.library.log as Log
import numpy as np
from datetime import datetime


def warn_empty_pred(market, freq, why):
    """模型训练成功、但预测段产不出 pred 时的提示（LightgbmTrainer / SklearnTrainer 共用）。

    【2026-12-12 开箱即用修复】预测段是 [end_date, end_date+3 年]（end_date 是验证集终点）。
    新用户按直觉把 end_date 设成「数据的最后一天」，预测段就落在没有数据的地方：模型照常保存、
    命令退出码 0，只在 stdout 冒一句 "…_pred.pkl not found!"，很容易当成训练成功。
    这里把原因和处理办法一次说清楚，写 stderr。"""
    import runtime.global_var as global_var
    end_date = str(getattr(getattr(global_var, 'args', None), 'end_date', '') or '')
    end_date = end_date.replace('-', '')[:8]
    until = ''
    if len(end_date) == 8 and end_date.isdigit():
        until = '%04d%s' % (int(end_date[:4]) + 3, end_date[4:])
    window = '[%s, %s)' % (end_date, until) if until else '[end_date, end_date+3 年)'
    print("【finhack】警告：模型已训练并保存，但%s，没有生成预测（pred）与 score。\n"
          "预测段是 %s（%s/%s）——end_date 是训练+验证的终点，预测从它之后开始。\n"
          "处理办法（任选其一）：\n"
          "  1) 需要预测到哪天，就把基础字段和特征因子算到哪天：\n"
          "     finhack factor init market=%s freq=%s start_date=<起> end_date=<预测终点>\n"
          "     finhack factor run  market=%s freq=%s task_list=<清单> start_date=<起> end_date=<预测终点>\n"
          "  2) 只想要某个日期之前的预测：把 trainer 的 end_date 提前到那个日期之前。\n"
          "训练/验证/预测三段的划分见 finhack -h 的 trainer 一节。"
          % (why, window, market, freq, market, freq, market, freq),
          file=sys.stderr, flush=True)


class Trainer:
    """训练器基类：提供训练/预测数据准备。market-aware，索引 (time, code)。"""

    def __init__(self, args=None):
        # BaseLoader 以 klass(args) 实例化（base_loader.py:58），随后又会覆盖 self.args，
        # 这里接收并保存，保证 CLI/Loader 两条路径都能实例化
        self.args = args

    @staticmethod
    def getPredData(market, freq, model_id, start_date, end_date, norm=False):
        """按 model_id 从 auto_train 表取特征列表，loadFactors 加载预测数据。"""
        model_info = DB.select_to_df(f"SELECT * FROM `auto_train` WHERE `hash`='{model_id}'", 'finhack')
        if model_info is None or model_info.empty:
            print("model error:", model_id)
            return pd.DataFrame()
        row = model_info.iloc[0]
        # auto_train.features 列存 "f1,f2,..."（= matrix_list + vector_list 合并）
        features = [f for f in str(row.get('features', '')).split(',') if f]
        df = factorManager.loadFactors(market=market, freq=freq, matrix_list=features,
                                        start_date=start_date, end_date=end_date)
        if df is None or df.empty:
            return pd.DataFrame()
        # ffill 按 code 分组（跨股票 ffill 会用别只股票的值填充，污染特征）
        df = df.groupby(level='code').ffill().fillna(0)
        if norm and features:
            g = df.groupby('time')[features]
            df[features] = (df[features] - g.transform('min')) / (g.transform('max') - g.transform('min'))
        return df

    @staticmethod
    def pred_segment_barren_ratio(df, features, end_date):
        """预测段（end_date 之后）的原始特征里「整行都缺」的占比。返回 (占比, 预测段行数)；没有预测段 / 没有特征列返回 None。
        【走查 B15 2026-12-14】预测段的因子没算（如 2026 年 alpha 不存在）时，原始特征整行 NaN，ffill 会把训练期末的值
        一路填到底——预测值全年常数（BTCUSDT 2026 年 std=0），原来没有任何告警就入库、计入 IC。"""
        cols = [c for c in (features or []) if c in df.columns]
        if not cols or not isinstance(df.index, pd.MultiIndex) or 'time' not in df.index.names:
            return None
        days = pd.Index(df.index.get_level_values('time')).map(lambda x: pd.Timestamp(x).strftime('%Y%m%d'))
        mask = np.asarray(days > str(end_date))
        if not mask.any():
            return None
        sub = df.loc[mask, cols]
        all_nan = sub.isna().all(axis=1)
        return float(all_nan.mean()), int(mask.sum())

    def getTrainData(self, market='cn_stock', freq='1d', start_date='20000101', valid_date="20080101",
                     end_date='20100101', matrix_list=[], vector_list=[], label='abs', shift=10,
                     filter_name='', dropna=False, norm=False, pred_date="", fill_zero=False,
                     processors=None, code_list=None):
        data_path = DATA_DIR
        if pred_date == "":
            end_year = int(end_date[:4]) + 3
            pred_date = str(end_year) + end_date[4:]
        df = factorManager.loadFactors(market=market, freq=freq, code_list=code_list or None,
                                        matrix_list=matrix_list + ['open', 'close', 'high', 'low'],
                                        vector_list=vector_list, start_date=start_date, end_date=pred_date)
        if df is None or df.empty:
            return None, None, None, None, pd.DataFrame(), data_path
        # 【走查 B15】预测段原始特征大面缺失 → ffill 会产生「冻结预测」，先告警（不改变数据，只让人知道）
        try:
            barren = self.pred_segment_barren_ratio(df, matrix_list + vector_list, end_date)
        except Exception as _e:                                   # 统计失败不影响训练
            barren = None
        if barren and barren[0] > 0.5:
            Log.logger.warning(f"预测段（{end_date} 之后，{barren[1]} 行）有 {barren[0]:.0%} 的行原始特征整行缺失——"
                               f"ffill 将产生冻结预测（用训练期末的值一路填到底，预测值近似常数）；多半是这段的因子还没算"
                               f"（finhack factor run task_list=… end_date=… 先把预测段的因子算出来）")
        # ffill 按 code 分组：某股票的 NaN 不能被另一只股票的值填充（原 reset_index+sort_values('time').ffill() 跨股票污染）
        # 【P1-B6】缺失默认保留 NaN：原 fillna(0) 会把"上市前/停牌/因子缺失"洗成中性值 0，
        # LightGBM 原生支持 NaN 缺失方向学习；SklearnTrainer.train()/pred() 内部已有
        # inf→NaN→0 兜底，不受影响。需要旧行为传 fill_zero=True。
        df = df.groupby(level='code').ffill().reset_index()
        if fill_zero:
            df = df.fillna(0)

        # 过滤器（项目级 strategies/filters.py）
        if filter_name != '':
            try:
                filters_module = importlib.import_module('strategies.filters')
                func_filter = getattr(filters_module.filters, filter_name)
                df = func_filter(df)
            except Exception as e:
                print(f"filter {filter_name} 加载失败(跳过): {e}")

        # 特征预处理链（M5-D）：全部为无状态截面型/前向型处理器，对整帧一次性执行——
        # train/valid/pred 三段变换口径天然一致（逐日截面独立或仅用历史），无时点泄漏。
        # 放在标签构造前：标签用原始价格计算不受影响。
        if processors:
            from finhack.trainer.processors import run_processors
            feat_cols = [c for c in (matrix_list + vector_list) if c in df.columns]
            df = run_processors(df, feat_cols, processors)

        # 标签 Y（M5-E 标签注册表：'abs'/'mv' 为原内置语义迁出，新标签免改框架）
        from finhack.trainer.labels import get_label_fn
        df['label'] = get_label_fn(label)(df, shift, market, freq)

        df = df[df['high'] != df['low']]  # 剔除一字板
        if 'high' not in matrix_list and 'high' in df.columns:
            df = df.drop('high', axis=1)
        if 'low' not in matrix_list and 'low' in df.columns:
            df = df.drop('low', axis=1)

        # 时间切分（train/valid/pred）
        df['time_str'] = df['time'].dt.strftime('%Y%m%d') if pd.api.types.is_datetime64_any_dtype(df['time']) else df['time'].astype(str)
        df_train = df[(df.time_str >= start_date) & (df.time_str < valid_date)]
        df_valid = df[(df.time_str >= valid_date) & (df.time_str < end_date)]
        df_pred = df[df.time_str >= end_date]

        # embargo：train/valid 段末尾丢弃 shift 个交易日——label(T)=close(T+shift)/open(T+1)
        # 的窗口越过段边界用到下一段价格，造成信息泄漏（train 尾部标签看得到 valid，valid 尾部看得到 pred）。
        # 【P1-B5 修正】原 iloc[:-shift] 按"明细行"切：df 是 (time,code) 混排明细，shift=10 只删
        # 10 行(不足 1 个交易日截面)，防泄漏实质失效；改为按唯一交易日丢尾部 shift 天(整截面丢弃)。
        if shift:
            def _drop_tail_days(seg):
                if seg is None or seg.empty:
                    return seg
                if pd.api.types.is_datetime64_any_dtype(seg['time']):
                    _days = sorted(pd.Series(seg['time'].dt.normalize().unique()))
                else:
                    _days = sorted(seg['time_str'].unique())  # YYYYMMDD 字符串同样字典有序
                if len(_days) > shift:
                    _cut = _days[-shift]
                    _keep_col = 'time' if pd.api.types.is_datetime64_any_dtype(seg['time']) else 'time_str'
                    return seg[seg[_keep_col] < _cut]
                return seg
            df_train = _drop_tail_days(df_train)
            df_valid = _drop_tail_days(df_valid)

        # label 清洗：NaN（尾部 shift 行）/ inf（open 被 fillna(0)）不进训练集
        df_train = df_train.replace({'label': [np.inf, -np.inf]}, np.nan).dropna(subset=['label'])
        df_valid = df_valid.replace({'label': [np.inf, -np.inf]}, np.nan).dropna(subset=['label'])

        if dropna:
            df_train = df_train.replace([np.inf, -np.inf], np.nan).dropna()
            df_valid = df_valid.replace([np.inf, -np.inf], np.nan).dropna()
        if norm and matrix_list:
            g = df_valid.groupby('time')[matrix_list]
            df_valid[matrix_list] = (df_valid[matrix_list] - g.transform('min')) / (g.transform('max') - g.transform('min'))

        def split_xy(d):
            y = d['label']
            x = d.drop(['label', 'close', 'open', 'time_str'], axis=1, errors='ignore')
            return x, y

        x_train, y_train = split_xy(df_train)
        x_valid, y_valid = split_xy(df_valid)
        return x_train, y_train, x_valid, y_valid, df_pred, data_path
