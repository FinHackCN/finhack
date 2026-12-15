# -*- coding: utf-8 -*-
"""
因子分析器（重写版，market-aware）。

与旧版 /data/ssd2/finhack 的差异：
  - 取数：factorManager.loadFactors(matrix_list, code_list, market, freq) → 索引 (time, code)
  - 字段：ts_code/trade_date → time/code（全链路统一，无双轨）
  - 股票池：stock_pool 用 DataInterface + 财务因子（去 tushare SQL）
  - 行业：alphalens 按 MarketContext.industry_mode(market) 分发（cn_stock 用 AStock，其余跳过）
  - 存储：MySQL 兼容（factors_analysis 表，hash 去重）+ 不可达时降级 parquet
  - market 参数贯穿，支持 cn_stock/hk_stock/us_stock/global_cryptospot/cn_future

数学逻辑（ICIR/rank_ICIR/Sharpe/收益构造）从旧版照搬，仅字段名适配。
"""
import os
import math
import hashlib
import traceback
import numpy as np
import pandas as pd
import warnings

warnings.simplefilter(action='ignore', category=FutureWarning)
warnings.simplefilter(action='ignore', category=RuntimeWarning)
warnings.simplefilter(action='ignore', category=UserWarning)

from finhack.library.db import DB
from finhack.factor.default.factorManager import factorManager
from finhack.library.market_context import industry_mode
from runtime.constant import *
import finhack.library.log as Log


# ===================== Testing 检查项默认 cutoff（factor_detail 用，前端可覆盖） =====================
# val=PASS 门槛，warn=WARNING 门槛；op 比较方向。返回 factor_detail 时原样透传给前端齿轮面板。
DEFAULT_CUTOFFS = {
    'ic_abs':        {'op': '>=', 'val': 0.02, 'warn': 0.02},   # |IC| 因子-收益相关性强度
    'ir':            {'op': '>=', 'val': 0.50, 'warn': 0.30},   # IC 稳定性
    'sharpe':        {'op': '>=', 'val': 1.00, 'warn': 0.50},   # 分位分层夏普
    'coverage':      {'op': '>=', 'val': 0.80, 'warn': 0.50},   # 非空因子值占比
    'turnover_low':  {'op': '>=', 'val': 0.10, 'warn': 0.10},   # rank 自相关下限（信号别太翻转）
    'turnover_high': {'op': '<=', 'val': 0.70, 'warn': 0.85},   # rank 自相关上限（别太粘滞）
    'win_rate':      {'op': '>=', 'val': 0.52, 'warn': 0.50},   # IC 同向占比
    'monotonicity':  {'op': '>=', 'val': 0.70, 'warn': 0.40},   # 分位净值单调
    'ic_autocorr':   {'op': '>=', 'val': 0.00, 'warn': -0.10},  # lag-1 IC 自相关（方向稳）
}


def _eval_one(value, cutoff_meta):
    """单值 vs 单边 cutoff（>= 或 <=）→ 'pass'/'warning'/'fail'。"""
    op = cutoff_meta.get('op', '>=')
    val, warn = cutoff_meta['val'], cutoff_meta['warn']
    def _ge(x, t):
        return x >= t if op == '>=' else x <= t
    if _ge(value, val):
        return 'pass'
    if _ge(value, warn):
        return 'warning'
    return 'fail'


# ===================== MySQL 兼容（不可达自动降级） =====================

def _db_select(sql, conn='finhack'):
    try:
        return DB.select_to_df(sql, conn)
    except Exception as e:
        Log.logger.debug(f"DB select 降级({conn}): {e}")
        return pd.DataFrame()


def _db_exec(sql, conn='finhack'):
    try:
        DB.exec(sql, conn)
        return True
    except Exception as e:
        Log.logger.warning(f"DB exec 降级({conn})，结果未入库: {e}")
        return False


def _analysis_parquet_path(market):
    d = os.path.join(DATA_DIR, 'factors', 'analysis', market)
    os.makedirs(d, exist_ok=True)
    return d


class factorAnalyzer():

    # ===================== 股票池 =====================
    @staticmethod
    def stock_pool(market='cn_stock', max_num=300):
        """按 pe/pb/ps/total_mv 三分位分层抽样构造股票池。
        多市场：该市场无财务因子时降级为前 max_num 只。"""
        from finhack.library.data import get_data_interface
        sl = get_data_interface().get_stock_list(market=market, use_cache=False)
        if sl is None or sl.empty:
            return []
        codes_all = sl['code'].tolist()

        try:
            df = factorManager.loadFactors(
                matrix_list=['pe', 'pb', 'ps', 'total_mv'],
                market=market, freq='1d',
                start_date='20180101', end_date='20251231')
            if df is None or df.empty:
                return codes_all[:max_num]
            df = df.reset_index().sort_values('time').groupby('code').tail(1)
            df = df.dropna(subset=['pe', 'pb', 'ps', 'total_mv'])
            if df.empty:
                return codes_all[:max_num]
        except Exception as e:
            Log.logger.warning(f"stock_pool 取财务因子失败，降级前{max_num}只: {e}")
            return codes_all[:max_num]

        agg = ['pe', 'pb', 'ps', 'total_mv']
        for c in agg:
            df[c] = pd.to_numeric(df[c], errors='coerce')
        df = df.dropna(subset=agg)

        selected = []
        pool = df.copy()
        while len(selected) < max_num and not pool.empty:
            for col in agg:
                if pool.empty or len(selected) >= max_num:
                    break
                q = pool[col].quantile([1 / 3, 2 / 3]).values
                for lo, hi in [(None, q[0]), (q[0], q[1]), (q[1], None)]:
                    if lo is None:
                        seg = pool[pool[col] <= hi]
                    elif hi is None:
                        seg = pool[pool[col] > lo]
                    else:
                        seg = pool[(pool[col] > lo) & (pool[col] <= hi)]
                    if seg.empty:
                        continue
                    take = max(1, (max_num - len(selected)) // (3 * len(agg) * 4))
                    picks = seg.sort_values(by=col).head(take)['code'].tolist()
                    selected += picks
                    pool = pool[~pool['code'].isin(picks)]
                    if len(selected) >= max_num:
                        break

        selected = list(dict.fromkeys(selected))[:max_num]
        return selected if selected else codes_all[:max_num]

    # ===================== 主分析 =====================
    @staticmethod
    def analys(factor_name, df=pd.DataFrame(), days=[1, 2, 3, 5, 8, 13, 21],
               source='mining', start_date='20100101', end_date='20200101',
               formula="", replace=False, table='factors_analysis', ignore_error=False,
               code_list=[], market='cn_stock', freq='1d'):
        # 分析引擎为日频口径（IC/IR/Sharpe/forward return 全按"天"算）。
        # 1m 数据进 analys 会被 groupby(code,date).first() 降采样到日，结果等同 1d 而非分钟级，
        # 入库会把口径错误的记录写进 factors_analysis（freq 字段标 1m，实际是日频口径）→ 误导。
        # 【P1-B14】改为日频口径白名单：原 `if freq == '1m'` 精确匹配，5m/15m/60m/1h 会
        # 溜进来被 groupby(code,date).first() 降采样，再以错误的 freq 标签写库。
        if freq not in ('1d', '1w'):
            Log.logger.warning(f'analys: {factor_name} freq={freq} 不支持分析（引擎日频口径，'
                               f'分钟/小时级会被降采样造成口径错误），跳过入库')
            return False
        try:
            hashstr = f"{factor_name}-{days}-{source}-{market}-{freq}-{start_date}:{end_date}#{formula}"
            md5 = hashlib.md5(hashstr.encode('utf-8')).hexdigest()

            if table:
                # 【B146】框架表缺失（自建 MySQL 没导表结构）时先按 database/finhack_structure.sql 补建，再查重 / 写入
                from finhack.library.schema import ensure_structure_tables
                ensure_structure_tables(only=[table])
            has = _db_select(f"select * from {table} where hash='{md5}'", 'finhack') if table else pd.DataFrame()
            if (has is not None) and (not has.empty) and (not replace):
                return True

            if df is None or df.empty:
                df = factorManager.loadFactors(
                    matrix_list=['close', 'open', factor_name],
                    code_list=code_list, market=market, freq=freq,
                    start_date=start_date, end_date=end_date)
            if df is None or df.empty:
                Log.logger.warning(f"analys: {factor_name} 数据为空")
                return False

            lvl0 = df.index.names[0]
            t_col, c_col = ('time', 'code') if lvl0 == 'time' else ('trade_date', 'ts_code')

            df = df.reset_index()
            df[t_col] = pd.to_datetime(df[t_col]).dt.normalize()
            # 时间戳归一到日期：TA-Lib 指标存盘用 00:00、OHLCV 用 09:30，拼接后同 code 同日会
            # 落在两行（指标行 close 空 / OHLCV 行因子空）→ dropna 全空；按 code×日 first() 合并。
            # 同时把 1m/分钟级降采样到日（每 code 每日首个非空）。
            df = df.groupby([c_col, t_col]).first().reset_index()
            if start_date != '':
                df = df[df[t_col] >= pd.to_datetime(start_date)]
            if end_date != '':
                df = df[df[t_col] < pd.to_datetime(end_date)]
            if code_list:
                df = df[df[c_col].isin(code_list)]
            df = df.set_index([t_col, c_col])

            df = df.replace([np.inf, -np.inf], np.nan)
            # 价格非正值（采集源脏数据，如 cn_future 个别合约 open=0）→ NaN：
            # 否则 shift(-1) 跨行取到后 forward return=inf，Sharpe 分位净值溢出 → score=nan 不入库
            for _pc in ('open', 'close'):
                if _pc in df.columns:
                    df[_pc] = df[_pc].where(df[_pc] > 0)
            # 【M4-2】覆盖度口径捕获（清洗前：dropna 后 notna 恒 True→恒 1，不可用）
            _cov_total = len(df)
            _cov_valid = int(df[factor_name].notna().sum()) if _cov_total else 0
            df = df.dropna(subset=[factor_name, 'close', 'open'])

            desc = df[factor_name].describe()
            if 'mean' in desc and desc.get('mean') == desc.get('max'):
                if factor_name != 'alpha' and table:
                    _db_exec(f"update finhack.factors_list set check_type=14, status='acvivate' where factor_name='{factor_name}'", 'finhack')
                return False

            IC_list, IR_list, Sharpe_list = [], [], []
            # 【P1-B4 断洞守卫】gap1 = 相邻行日历日间隔；> _GAP_TOL_DAYS 视为断洞(退市/断供/
            # 长停牌，如 hk 2025-06~2026-01 断供 16 个月)。洞落在 [T+1, T+day] 窗口内时，
            # shift 会跨洞取值——"1 天前瞻收益"实为数月收益(hk 断洞日实测 13.9%)，整体置 NaN。
            # 容忍度 15 天 > A 股春节最长 ~11 天日历间隔，不误伤；crypto 7x24 无长洞天然不受影响。
            _GAP_TOL_DAYS = 15

            for day in days:
                def _fwd_ret(g, _day=day):
                    # ret[T]=close[T+day]/open[T+1]，持有期 [T, T+day]。_hole[i]=True 表示
                    # 行 i 是洞左端(行 i→i+1 日历间隔 >15 天)。ret[T] 失效 ⇔ 洞左端落在
                    # [T, T+day-1] 内(含 T 自身——T 本身贴着洞，持有期跨洞)。
                    ret = g['close'].shift(-_day) / g['open'].shift(-1)
                    try:
                        _gt = pd.Series(g.index.get_level_values(t_col))
                        _gap1 = (_gt.shift(-1) - _gt).dt.days
                        _hole = (_gap1 > _GAP_TOL_DAYS).fillna(False)
                        _hole.index = g.index
                        _bad = pd.Series(False, index=g.index)
                        for _k in range(0, _day):
                            _bad |= _hole.shift(-_k).fillna(False)
                        ret[_bad] = np.nan
                    except Exception:
                        pass
                    return ret
                df['return'] = df.groupby(c_col, group_keys=False).apply(_fwd_ret)
                # return 层再清一次 inf（前视窗口跨行取脏 open 的残留）
                df['return'] = df['return'].replace([np.inf, -np.inf], np.nan)
                df_tmp = df.dropna(subset=['return']).copy()
                if df_tmp.empty:
                    continue
                Sharpe_list.append(factorAnalyzer.Sharpe(df_tmp, factor_name=factor_name, t_col=t_col))
                IC, IR = factorAnalyzer.ICIR(df_tmp, factor_name, t_col=t_col, c_col=c_col, period=120)
                IC_list.append(IC)
                IR_list.append(IR)
                del df_tmp

            if not IC_list:
                return False
            IC = np.sum(IC_list) / len(IC_list)
            IR = np.sum(IR_list) / len(IR_list)
            max_sharpe = np.max(Sharpe_list) if Sharpe_list else 0
            score = abs(IC) * 10 + (abs(IR) if not pd.isna(IR) else 0) + abs(max_sharpe)

            # 【M4-2】评价四件套补全：换手（lag-1 rank 自相关口径，与 factor_detail
            # 同源）+ 覆盖度（清洗前非缺失占比——dropna 后算会恒为 1，必须在清洗前口径）
            try:
                coverage = float(_cov_valid / _cov_total) if _cov_total else 0.0
            except Exception:
                coverage = 0.0
            try:
                turnover = float(factorAnalyzer._turnover(df, factor_name, t_col=t_col, c_col=c_col))
            except Exception:
                turnover = 0.0

            msg = (f"factor_name:{factor_name},IC={IC},IR={IR},Sharpe={max_sharpe},score={score},"
                   f"coverage={coverage:.4f},turnover={turnover:.4f}")
            Log.logger.info((formula + "\n" + msg) if formula else msg)

            if pd.isna(score):
                return False

            row = {'factor_name': factor_name, 'days': str(days), 'source': source,
                   'start_date': start_date, 'end_date': end_date, 'formula': formula,
                   'IC': str(IC), 'IR': str(IR), 'Sharpe': str(max_sharpe), 'score': str(score), 'hash': md5,
                   'market': market, 'freq': freq,
                   'coverage': str(round(coverage, 6)), 'turnover': str(round(turnover, 6))}
            if table:
                # 【M4-2】列存在性幂等保障（SHOW COLUMNS 先查，避免每日跑批 ALTER 重复列 ERROR 刷屏）
                try:
                    # 【B153 2026-12-15】SQL 不再写死库名 `finhack`：表名不带库前缀，按 db.conf 里该连接的 db 解析（原 `finhack`.`表` 在 db≠finhack 的项目里把记录写进了别的库）
                    _cols_df = _db_select(f"SHOW COLUMNS FROM `{table}`", 'finhack')
                    _cols = set(_cols_df['Field']) if _cols_df is not None and not _cols_df.empty else set()
                except Exception:
                    _cols = {'coverage', 'turnover'}   # 查失败时不再 ALTER（保守：两列均已在本轮确认存在）
                for _col, _ddl in (('coverage', "`coverage` DOUBLE DEFAULT NULL COMMENT '非缺失占比[M4-2]'"),
                                   ('turnover', "`turnover` DOUBLE DEFAULT NULL COMMENT 'lag-1 rank自相关[M4-2]'")):
                    if _col not in _cols:
                        _db_exec(f"ALTER TABLE `{table}` ADD COLUMN {_ddl}", 'finhack')
                # nan→NULL 归一：MySQL 不认 Python nan 字面量（Unknown column 'nan'——
                # 既有 bug：IR=nan 因子 INSERT 必败走 parquet fallback）
                def _num(x):
                    try:
                        return 'NULL' if pd.isna(x) else str(x)
                    except (TypeError, ValueError):
                        return str(x)
                if (has is not None) and (not has.empty) and replace:
                    _db_exec(f"DELETE FROM `{table}` WHERE `hash`='{md5}'", 'finhack')
                insert_sql = (
                    f"INSERT INTO `{table}`(`factor_name`,`days`,`source`,`start_date`,"
                    f"`end_date`,`formula`,`IC`,`IR`,`Sharpe`,`score`,`hash`,`market`,`freq`,"
                    f"`coverage`,`turnover`) VALUES ("
                    f"'{row['factor_name']}','{row['days']}','{row['source']}','{row['start_date']}',"
                    f"'{row['end_date']}','{row['formula']}',{_num(IC)},{_num(IR)},{_num(max_sharpe)},"
                    f"{_num(score)},'{row['hash']}','{row['market']}','{row['freq']}',"
                    f"{_num(coverage)},{_num(turnover)})")
                ok = _db_exec(insert_sql, 'finhack')
                if not ok:
                    pd.DataFrame([row]).to_parquet(
                        os.path.join(_analysis_parquet_path(market), f"{factor_name}_{md5}.parquet"))

            # 【M4-2】尾部追加 coverage/turnover（factorMining 消费 r[4]=score 不变，向后兼容）
            return factor_name, IC, IR, max_sharpe, score, coverage, turnover

        except Exception as e:
            if not ignore_error:
                Log.logger.info(f"{factor_name} error: {e}\n{traceback.format_exc()}")
            return False

    # ===================== IC/IR（Pearson） =====================
    @staticmethod
    def ICIR(df, factor_name, period=120, t_col='time', c_col='code'):
        IC_all = []
        df_reset = df.reset_index()
        df_reset[t_col] = pd.to_datetime(df_reset[t_col])
        grouped = df_reset.groupby(pd.Grouper(key=t_col, freq=f'{period}D'))
        for name, group in grouped:
            sub = group.dropna(subset=[factor_name, 'return'])
            if len(sub) < 2:
                continue
            corr = sub[factor_name].corr(sub['return'])
            if not math.isnan(corr) and not math.isinf(corr):
                IC_all.append(corr)
        if not IC_all:
            return 0, 0
        IC = np.mean(IC_all)
        IC_std = np.std(IC_all, ddof=1)
        IR = IC / IC_std if IC_std != 0 else 0
        return IC, IR

    # ===================== rank IC/IR（Spearman） =====================
    @staticmethod
    def rank_ICIR(df, factor_name, period=120, t_col='time', c_col='code'):
        rank_IC_all = []
        df_reset = df.reset_index()
        df_reset[t_col] = pd.to_datetime(df_reset[t_col])
        grouped = df_reset.groupby(pd.Grouper(key=t_col, freq=f'{period}D'))
        for name, group in grouped:
            sub = group.dropna(subset=[factor_name, 'return'])
            if len(sub) < 2:
                continue
            corr = sub[factor_name].rank(method='average').corr(sub['return'].rank(method='average'))
            if not math.isnan(corr) and not math.isinf(corr):
                rank_IC_all.append(corr)
        if not rank_IC_all:
            return 0, 0
        rank_IC = np.mean(rank_IC_all)
        rank_IC_std = np.std(rank_IC_all, ddof=1)
        rank_IR = rank_IC / rank_IC_std if rank_IC_std != 0 else 0
        return rank_IC, rank_IR

    # ===================== 分位数夏普 =====================
    @staticmethod
    def Sharpe(df, factor_name, n=10, t_col='time'):
        df['alpha_std'] = df.groupby(t_col)[factor_name].transform(
            lambda x: (x - x.mean()) / x.std() if x.std() != 0 else 0)

        def quantile_cut(group, n):
            try:
                res, bins = pd.qcut(group, q=n, retbins=True, duplicates='drop')
                labels = range(1, len(bins))
                return pd.cut(group, bins=bins, labels=labels, include_lowest=True)
            except Exception:
                return pd.Series([None] * len(group), index=group.index)

        df['alpha_quantile'] = df.groupby(t_col)['alpha_std'].transform(lambda x: quantile_cut(x, n))
        df = df.dropna(subset=['alpha_quantile', 'return'])

        grouped = df.groupby([t_col, 'alpha_quantile'])
        quantile_perf = {}
        for q in df['alpha_quantile'].unique():
            mean_df = grouped['return'].mean().fillna(1)
            returns = mean_df.loc[pd.IndexSlice[:, q]].tolist()
            if not returns:
                continue
            excess = [x - 1 for x in returns]
            sd = np.std(excess)
            quantile_perf[q] = {
                'net_value': np.cumprod(returns)[-1],
                'sharpe_ratio': (np.mean(excess) / sd) if sd != 0 else 0,
            }
        if not quantile_perf:
            return 0
        total_nv = sum(v['net_value'] for v in quantile_perf.values())
        if total_nv == 0:
            return 0
        return sum((v['net_value'] / total_nv) * v['sharpe_ratio'] for v in quantile_perf.values())

    # ===================== 深度因子分析（dashboard 用，WorldQuant 风） =====================
    @staticmethod
    def factor_detail(factor_name, market='cn_stock', freq='1d', start_date='20200101', end_date='20210101',
                      code_list=None, n_quantiles=10, days=(1, 2, 3, 5, 8, 13, 21), os_ratio=0.20):
        """返回深度因子分析 dict（IC 时序/衰减/分位分层/多空/分布）。
        additive：不依赖 analys/Sharpe/ICIR 的返回，直接复用其数学，老函数零改动。"""
        try:
            df = factorManager.loadFactors(
                matrix_list=['close', 'open', factor_name], code_list=code_list,
                market=market, freq=freq, start_date=start_date, end_date=end_date)
            if df is None or df.empty:
                return {'error': f'{factor_name} 数据为空'}
            lvl0 = df.index.names[0]
            t_col, c_col = ('time', 'code') if lvl0 == 'time' else ('trade_date', 'ts_code')
            df = df.reset_index()
            df[t_col] = pd.to_datetime(df[t_col]).dt.normalize()
            # 时间戳归一到日期：TA-Lib 指标存盘 00:00、OHLCV 09:30，拼接后同 code 同日两行
            # （因子行 close 空 / OHLCV 行因子空）→ dropna 全空；按 code×日 first() 合并。
            df = df.groupby([c_col, t_col]).first().reset_index()
            if start_date:
                df = df[df[t_col] >= pd.to_datetime(start_date)]
            if end_date:
                df = df[df[t_col] < pd.to_datetime(end_date)]
            if code_list:
                df = df[df[c_col].isin(code_list)]
            df = df.set_index([t_col, c_col])
            # 价格非正值（采集源脏数据 open=0）→ NaN，防 forward return=inf 溢出（同 analys）
            for _pc in ('open', 'close'):
                if _pc in df.columns:
                    df[_pc] = df[_pc].where(df[_pc] > 0)
            df = df.replace([np.inf, -np.inf], np.nan).dropna(subset=[factor_name, 'close', 'open'])
            if df.empty:
                return {'error': f'{factor_name} 清洗后为空'}
            if df[factor_name].nunique() <= 1:
                return {'error': f'{factor_name} 为常量因子（无方差，无法分析）'}

            days_t = tuple(days) if days else (1, 2, 3, 5, 8, 13, 21)
            main_day = days_t[len(days_t) // 2]                    # 中位 horizon 做 IC 时序/分层
            df['return'] = df.groupby(c_col)['close'].shift(-main_day) / df.groupby(c_col)['open'].shift(-1)
            df['return'] = df['return'].replace([np.inf, -np.inf], np.nan)
            dfr = df.dropna(subset=['return']).copy()
            if dfr.empty:
                return {'error': 'forward return 全 NaN'}

            # ---- IC 时序（每日横截面 Pearson IC）----
            ic_series = factorAnalyzer._ic_series(dfr, factor_name, t_col=t_col)
            ICs = [x['ic'] for x in ic_series]
            IC = float(np.mean(ICs)) if ICs else 0.0
            IC_std = float(np.std(ICs, ddof=1)) if len(ICs) > 1 else 0.0
            IR = float(IC / IC_std) if IC_std else 0.0

            # ---- 分位分层净值 ----
            qcurves = factorAnalyzer._quantile_curves(dfr, factor_name, t_col=t_col, n=n_quantiles)
            qsharpes = [q['sharpe'] for q in qcurves]
            max_sharpe = float(max(qsharpes)) if qsharpes else 0.0
            score = abs(IC) * 10 + (abs(IR) if not pd.isna(IR) else 0) + abs(max_sharpe)

            # ---- IC 衰减（各 horizon 的日均 IC）----
            ic_decay = factorAnalyzer._ic_decay(df, factor_name, t_col=t_col, c_col=c_col, days=days_t)

            # ---- 多空（top - bottom 分位）----
            long_short = None
            if len(qcurves) >= 2:
                top = max(qcurves, key=lambda q: q['q'])
                bot = min(qcurves, key=lambda q: q['q'])
                if top['daily'] and bot['daily']:
                    ls = [a - b for a, b in zip(top['daily'], bot['daily'])]
                    nv = float(np.prod([1 + x for x in ls]) - 1) if ls else 0.0
                    ls_dates = (top.get('dates') or [])[:len(ls)]
                    long_short = {'daily': ls, 'nv': nv, 'dates': ls_dates}

            # ---- 分布直方图 ----
            vals = dfr[factor_name].dropna()
            distribution = []
            if len(vals) > 1:
                try:
                    hist, edges = np.histogram(vals, bins=30)
                    distribution = [{'bin': f'{edges[i]:.3g}~{edges[i+1]:.3g}', 'count': int(hist[i])}
                                    for i in range(len(hist))]
                except Exception:
                    pass

            desc = dfr[factor_name].describe()
            total_rows = len(df)
            coverage = float(dfr[factor_name].notna().sum() / total_rows) if total_rows else 0.0

            # ---- WorldQuant 式扩展指标 ----
            turnover = factorAnalyzer._turnover(dfr, factor_name, t_col=t_col, c_col=c_col)
            ic_autocorr = factorAnalyzer._ic_autocorr(ICs)
            ic_autocorr_lags = factorAnalyzer._ic_autocorr_lags(ICs)
            win_rate = float(sum(1 for x in ICs if x > 0) / len(ICs)) if ICs else 0.0
            monotonicity = factorAnalyzer._monotonicity(qcurves)
            yearly = factorAnalyzer._yearly(ic_series, long_short)
            ls_daily = (long_short or {}).get('daily') or []
            if long_short and ls_daily:
                ls_ann = (1 + long_short['nv']) ** (252.0 / max(len(ls_daily), 1)) - 1
                fitness = max_sharpe * math.sqrt(max(abs(ls_ann), 0.0) / max(turnover, 0.01))
            else:
                ls_ann = None
                fitness = 0.0
            fitness = float(min(fitness, 100.0))

            # ---- Testing 检查（默认 cutoff，前端可覆盖重算）----
            raw_metrics = {
                'IC': IC, 'IR': IR, 'Sharpe': max_sharpe, 'coverage': coverage,
                'turnover': turnover, 'win_rate': win_rate,
                'monotonicity': monotonicity, 'ic_autocorr': ic_autocorr,
            }
            _tlo, _thi = DEFAULT_CUTOFFS['turnover_low'], DEFAULT_CUTOFFS['turnover_high']
            _t_status = ('pass' if _tlo['val'] <= turnover <= _thi['val']
                         else ('warning' if _tlo['warn'] <= turnover <= _thi['warn'] else 'fail'))
            checks = [
                {'key': 'ic_abs', 'name': 'IC 绝对值', 'value': round(abs(IC), 5),
                 'cutoff': DEFAULT_CUTOFFS['ic_abs']['val'], 'direction': '≥', 'desc': '因子-收益相关性强度',
                 'status': _eval_one(abs(IC), DEFAULT_CUTOFFS['ic_abs'])},
                {'key': 'ir', 'name': 'IR', 'value': round(IR, 4),
                 'cutoff': DEFAULT_CUTOFFS['ir']['val'], 'direction': '≥', 'desc': 'IC 稳定性',
                 'status': _eval_one(IR, DEFAULT_CUTOFFS['ir'])},
                {'key': 'sharpe', 'name': 'Sharpe', 'value': round(max_sharpe, 4),
                 'cutoff': DEFAULT_CUTOFFS['sharpe']['val'], 'direction': '≥', 'desc': '分位分层夏普',
                 'status': _eval_one(max_sharpe, DEFAULT_CUTOFFS['sharpe'])},
                {'key': 'coverage', 'name': '覆盖度', 'value': round(coverage, 4),
                 'cutoff': DEFAULT_CUTOFFS['coverage']['val'], 'direction': '≥', 'desc': '非空因子值占比',
                 'status': _eval_one(coverage, DEFAULT_CUTOFFS['coverage'])},
                {'key': 'turnover', 'name': '换手率(rank 自相关)', 'value': round(turnover, 4),
                 'cutoff': f"[{_tlo['val']}, {_thi['val']}]", 'direction': '∈',
                 'desc': '信号稳定性（过低=噪声/过高=粘滞）', 'status': _t_status},
                {'key': 'win_rate', 'name': 'IC 方向一致性', 'value': round(win_rate, 4),
                 'cutoff': DEFAULT_CUTOFFS['win_rate']['val'], 'direction': '≥', 'desc': 'IC 同向占比',
                 'status': _eval_one(win_rate, DEFAULT_CUTOFFS['win_rate'])},
                {'key': 'monotonicity', 'name': '单调性', 'value': round(monotonicity, 4),
                 'cutoff': DEFAULT_CUTOFFS['monotonicity']['val'], 'direction': '≥', 'desc': '分位净值单调',
                 'status': _eval_one(monotonicity, DEFAULT_CUTOFFS['monotonicity'])},
                {'key': 'ic_autocorr', 'name': 'IC 自相关', 'value': round(ic_autocorr, 4),
                 'cutoff': DEFAULT_CUTOFFS['ic_autocorr']['val'], 'direction': '≥', 'desc': 'IC 时序稳定性（lag-1）',
                 'status': _eval_one(ic_autocorr, DEFAULT_CUTOFFS['ic_autocorr'])},
            ]

            def _f(v):
                try:
                    return float(v) if pd.notna(v) else 0.0
                except Exception:
                    return 0.0

            # ---- OS（样本外）子窗口指标（末尾 os_ratio 比例的交易日）----
            os_block = None
            os_boundary_date = None
            try:
                _all_dates = sorted({x['date'] for x in ic_series})
                if _all_dates and 0 < os_ratio < 1 and len(_all_dates) >= 30:
                    _k = int(len(_all_dates) * (1 - os_ratio))
                    _os_start = _all_dates[max(_k, 1)]            # 边界日期（含）
                    os_block = factorAnalyzer._os_block(
                        ic_series, long_short, dfr, factor_name,
                        t_col=t_col, c_col=c_col, os_start=_os_start)
                    if os_block is not None:
                        os_boundary_date = _os_start
            except Exception:
                pass

            return {
                'name': factor_name, 'market': market, 'freq': freq,
                'start_date': start_date, 'end_date': end_date, 'main_day': int(main_day),
                'summary': {
                    'IC': IC, 'IR': IR, 'Sharpe': max_sharpe, 'score': float(score),
                    'coverage': coverage,
                    'mean': _f(desc.get('mean', 0)), 'std': _f(desc.get('std', 0)),
                    'min': _f(desc.get('min', 0)), 'max': _f(desc.get('max', 0)),
                    'skew': _f(dfr[factor_name].skew()) if hasattr(dfr[factor_name], 'skew') else 0.0,
                    'count': int(desc.get('count', 0)),
                },
                'ic_series': ic_series,           # [{date, ic}]
                'ic_decay': ic_decay,             # [{days, ic}]
                'quantile_returns': qcurves,      # [{q, nv, sharpe, daily, dates}]
                'long_short': long_short,         # {daily, nv, dates}
                'distribution': distribution,     # [{bin, count}]
                # ---- WorldQuant 式扩展 ----
                'turnover': turnover,
                'ic_autocorr': ic_autocorr,
                'ic_autocorr_lags': ic_autocorr_lags,
                'win_rate': win_rate,
                'monotonicity': monotonicity,
                'fitness': fitness,
                'yearly': yearly,
                'checks': checks,
                'raw_metrics': raw_metrics,
                'default_cutoffs': {k: dict(v) for k, v in DEFAULT_CUTOFFS.items()},
                # ---- OS（样本外） ----
                'os': os_block,                          # 可能 None（样本不足）
                'os_boundary_date': os_boundary_date,    # 前端主图 markLine 用
                'os_ratio': os_ratio,
            }
        except Exception as e:
            Log.logger.warning(f"factor_detail {factor_name} error: {e}\n{traceback.format_exc()}")
            return {'error': str(e)}

    @staticmethod
    def _ic_series(df, factor_name, t_col='time'):
        """每日横截面 Pearson IC → [{date, ic}]。"""
        out = []
        d = df.reset_index()
        d[t_col] = pd.to_datetime(d[t_col])
        for date, group in d.groupby(t_col):
            sub = group.dropna(subset=[factor_name, 'return'])
            if len(sub) < 5:
                continue
            c = sub[factor_name].corr(sub['return'])
            if pd.isna(c) or np.isinf(c):
                continue
            out.append({'date': pd.Timestamp(date).strftime('%Y-%m-%d'), 'ic': float(c)})
        return out

    @staticmethod
    def _ic_decay(df, factor_name, t_col='time', c_col='code', days=(1, 2, 3, 5, 8, 13, 21)):
        """各 forward horizon 的日均横截面 IC → [{days, ic}]。"""
        out = []
        base = df.copy()
        for day in days:
            base['ret_d'] = base.groupby(c_col)['close'].shift(-day) / base.groupby(c_col)['open'].shift(-1)
            tmp = base.dropna(subset=['ret_d']).reset_index()
            if tmp.empty:
                out.append({'days': int(day), 'ic': 0.0})
                continue
            ics = []
            for _, g in tmp.groupby(t_col):
                s = g.dropna(subset=[factor_name, 'ret_d'])
                if len(s) < 5:
                    continue
                c = s[factor_name].corr(s['ret_d'])
                if not pd.isna(c) and not np.isinf(c):
                    ics.append(c)
            out.append({'days': int(day), 'ic': float(np.mean(ics)) if ics else 0.0})
        return out

    @staticmethod
    def _quantile_curves(df, factor_name, t_col='time', n=10):
        """逐分位日收益序列 + 累积净值（复用 Sharpe 的 qcut 逻辑）→ [{q, nv, sharpe, daily}]。
        daily=日收益率(decimal)，nv=cumprod(1+daily)-1。"""
        d = df.copy()
        d['alpha_std'] = d.groupby(t_col)[factor_name].transform(
            lambda x: (x - x.mean()) / x.std() if x.std() != 0 else 0)

        def _qcut(g, n):
            try:
                _, bins = pd.qcut(g, q=n, retbins=True, duplicates='drop')
                return pd.cut(g, bins=bins, labels=range(1, len(bins)), include_lowest=True)
            except Exception:
                return pd.Series([None] * len(g), index=g.index)

        d['q'] = d.groupby(t_col)['alpha_std'].transform(lambda x: _qcut(x, n))
        d = d.dropna(subset=['q', 'return'])
        out = []
        for q in sorted(d['q'].unique()):
            g = d[d['q'] == q].groupby(t_col)['return'].mean().sort_index()
            if g.empty:
                continue
            rets = [float(x) - 1 for x in g.tolist()]            # ratio → decimal
            dates = [pd.Timestamp(x).strftime('%Y-%m-%d') for x in g.index]
            sd = float(np.std(rets, ddof=1)) if len(rets) > 1 else 0.0
            out.append({
                'q': int(q),
                'nv': float(np.prod([1 + r for r in rets]) - 1),
                'sharpe': float(np.mean(rets) / sd) if sd else 0.0,
                'daily': rets,
                'dates': dates,
            })
        return out

    # ===================== WorldQuant 式扩展指标（turnover/自相关/年度/单调/检查） =====================

    @staticmethod
    def _turnover(df, factor_name, t_col='time', c_col='code'):
        """换手率代理 = 日均 lag-1 rank 自相关（cross-section）。
        值越高=信号越稳（少换仓）；越低=日翻转（噪声/滑点吃掉）。
        常量因子/单日 → 0.0。"""
        try:
            d = df.reset_index() if not isinstance(df.index, pd.MultiIndex) else df.reset_index()
            d[t_col] = pd.to_datetime(d[t_col])
            d = d.dropna(subset=[factor_name])
            if d[t_col].nunique() < 2:
                return 0.0
            d['_rank'] = d.groupby(t_col)[factor_name].rank(method='average')
            piv = d.pivot_table(index=t_col, columns=c_col, values='_rank')
            prev = piv.shift(1)
            corr = piv.corrwith(prev, axis=1).dropna()
            return float(corr.mean()) if len(corr) else 0.0
        except Exception:
            return 0.0

    @staticmethod
    def _ic_autocorr(ic_values, lag=1):
        """IC 序列 lag-N 自相关。样本不足返 0.0。"""
        if len(ic_values) < lag + 2:
            return 0.0
        try:
            return float(pd.Series(ic_values).autocorr(lag=lag))
        except Exception:
            return 0.0

    @staticmethod
    def _ic_autocorr_lags(ic_values, max_lag=10):
        """IC 各 lag(1..max_lag) 自相关 → [{lag, ac}]，供前端 mini bar。"""
        out = []
        for k in range(1, max_lag + 1):
            out.append({'lag': k, 'ac': factorAnalyzer._ic_autocorr(ic_values, lag=k)})
        return out

    @staticmethod
    def _yearly(ic_series, long_short):
        """按日历年聚合 → [{year, IC, IR, Sharpe, ls_return, drawdown, win_rate, count}]。
        ic_series: [{date:'YYYY-MM-DD', ic}]；long_short: {daily:[decimal], dates:[...]} 或 None。"""
        if not ic_series:
            return []
        ic_df = pd.DataFrame(ic_series)
        ic_df['year'] = ic_df['date'].str[:4]
        ls_map = None
        if long_short and long_short.get('dates') and long_short.get('daily'):
            ls_df = pd.DataFrame({'date': long_short['dates'], 'r': long_short['daily']})
            ls_df['year'] = ls_df['date'].str[:4]
            ls_map = {y: g['r'].tolist() for y, g in ls_df.groupby('year')}
        out = []
        for year, g in ic_df.groupby('year'):
            ics = [float(x) for x in g['ic'].tolist() if pd.notna(x)]
            IC_mean = float(np.mean(ics)) if ics else 0.0
            IC_std = float(np.std(ics, ddof=1)) if len(ics) > 1 else 0.0
            IR = float(IC_mean / IC_std) if IC_std else 0.0
            win_rate = float(sum(1 for x in ics if x > 0) / len(ics)) if ics else 0.0
            ls_y = (ls_map or {}).get(year, [])
            ls_return = float(np.prod([1 + x for x in ls_y]) - 1) if ls_y else 0.0
            if ls_y:
                eq = np.cumprod([1 + x for x in ls_y])
                peak = np.maximum.accumulate(eq)
                drawdown = float((eq / peak - 1).min())
            else:
                drawdown = 0.0
            sd = float(np.std(ls_y, ddof=1)) if len(ls_y) > 1 else 0.0
            sharpe_y = float(np.mean(ls_y) / sd) if sd and ls_y else 0.0
            out.append({
                'year': str(year), 'IC': IC_mean, 'IR': IR, 'Sharpe': sharpe_y,
                'ls_return': ls_return, 'drawdown': drawdown,
                'win_rate': win_rate, 'count': len(ics),
            })
        return sorted(out, key=lambda x: x['year'])

    @staticmethod
    def _os_block(ic_series, long_short, dfr, factor_name, t_col='time', c_col='code', os_start=None):
        """OS（样本外）子窗口指标：在 >= os_start 的交易日上重算 IC/多空/换手/年度。
        纯切片 + 一次 _turnover 重算（rank pivot，几十毫秒），不重跑 factor_detail 主管线。
        IC 样本不足（<30）→ 返回 None，调用方据此禁用 OS 视图。"""
        if not ic_series or not os_start:
            return None
        ic_os = [x for x in ic_series if x['date'] >= os_start]
        ICs_os = [x['ic'] for x in ic_os]
        if len(ICs_os) < 30:
            return None
        IC_os = float(np.mean(ICs_os))
        IC_std_os = float(np.std(ICs_os, ddof=1)) if len(ICs_os) > 1 else 0.0
        IR_os = float(IC_os / IC_std_os) if IC_std_os else 0.0
        win_rate_os = float(sum(1 for x in ICs_os if x > 0) / len(ICs_os))
        ic_autocorr_os = factorAnalyzer._ic_autocorr(ICs_os)

        # ---- OS 多空（切 long_short.daily/dates）----
        ls_os_dict = None
        ls_return_os = sharpe_os = drawdown_os = 0.0
        ls_daily_os = []
        if long_short and long_short.get('dates') and long_short.get('daily'):
            zipped = [(d, r) for d, r in zip(long_short['dates'], long_short['daily']) if d >= os_start]
            if zipped:
                ls_dates_os = [d for d, _ in zipped]
                ls_daily_os = [r for _, r in zipped]
                ls_os_dict = {'daily': ls_daily_os, 'dates': ls_dates_os}
                ls_return_os = float(np.prod([1 + x for x in ls_daily_os]) - 1)
                sd = float(np.std(ls_daily_os, ddof=1)) if len(ls_daily_os) > 1 else 0.0
                sharpe_os = float(np.mean(ls_daily_os) / sd) if sd else 0.0
                eq = np.cumprod([1 + x for x in ls_daily_os])
                peak = np.maximum.accumulate(eq)
                drawdown_os = float((eq / peak - 1).min())

        # ---- OS 换手（切 dfr 重算 rank 自相关）----
        turnover_os = 0.0
        try:
            os_ts = pd.Timestamp(os_start)
            dfr_os = dfr[dfr.index.get_level_values(t_col) >= os_ts]
            if len(dfr_os) and dfr_os.index.get_level_values(t_col).nunique() >= 2:
                turnover_os = factorAnalyzer._turnover(dfr_os, factor_name, t_col=t_col, c_col=c_col)
        except Exception:
            pass

        # ---- OS fitness（用 OS 多空 Sharpe + OS 年化 + OS 换手）----
        fitness_os = 0.0
        if ls_os_dict and sharpe_os and ls_daily_os:
            ls_ann_os = (1 + ls_return_os) ** (252.0 / max(len(ls_daily_os), 1)) - 1
            fitness_os = sharpe_os * math.sqrt(max(abs(ls_ann_os), 0.0) / max(turnover_os, 0.01))
        fitness_os = float(min(fitness_os, 100.0))

        yearly_os = factorAnalyzer._yearly(ic_os, ls_os_dict)
        return {
            'start_date': os_start,
            'IC': IC_os, 'IR': IR_os, 'Sharpe': sharpe_os,
            'ls_return': ls_return_os, 'drawdown': drawdown_os,
            'turnover': turnover_os, 'fitness': fitness_os,
            'win_rate': win_rate_os, 'ic_autocorr': ic_autocorr_os,
            'yearly': yearly_os, 'count': len(ICs_os),
        }

    @staticmethod
    def _monotonicity(qcurves):
        """分位净值单调性 = Spearman(q, nv)。接近 1=干净单调分层；接近 0=无序。"""
        if len(qcurves) < 2:
            return 0.0
        qs = [q['q'] for q in qcurves]
        nvs = [q['nv'] for q in qcurves]
        try:
            from scipy.stats import spearmanr
            r, _ = spearmanr(qs, nvs)
            return float(r) if not pd.isna(r) else 0.0
        except Exception:
            def _rank(xs):
                order = sorted(range(len(xs)), key=lambda i: xs[i])
                rk = [0] * len(xs)
                for i, idx in enumerate(order):
                    rk[idx] = i + 1
                return rk
            rq, rv = _rank(qs), _rank(nvs)
            mq, mv = np.mean(rq), np.mean(rv)
            num = sum((rq[i] - mq) * (rv[i] - mv) for i in range(len(rq)))
            den = (math.sqrt(sum((x - mq) ** 2 for x in rq)) * math.sqrt(sum((x - mv) ** 2 for x in rv)))
            return float(num / den) if den else 0.0

    @staticmethod
    def ic_series_for(factor_name, market='cn_stock', freq='1d', start_date='20200101',
                      end_date='20210101', code_list=None, main_day=8):
        """薄封装：加载 close/open/factor → 复用 factor_detail 的清洗 → 返回 IC 时序 [{date, ic}]。
        /factor_corr 用它对每个因子单独算 IC 序列，避免重跑整个 factor_detail。"""
        try:
            df = factorManager.loadFactors(
                matrix_list=['close', 'open', factor_name], code_list=code_list,
                market=market, freq=freq, start_date=start_date, end_date=end_date)
            if df is None or df.empty:
                return []
            lvl0 = df.index.names[0]
            t_col, c_col = ('time', 'code') if lvl0 == 'time' else ('trade_date', 'ts_code')
            df = df.reset_index()
            df[t_col] = pd.to_datetime(df[t_col]).dt.normalize()
            df = df.groupby([c_col, t_col]).first().reset_index()
            if start_date:
                df = df[df[t_col] >= pd.to_datetime(start_date)]
            if end_date:
                df = df[df[t_col] < pd.to_datetime(end_date)]
            if code_list:
                df = df[df[c_col].isin(code_list)]
            df = df.set_index([t_col, c_col])
            df = df.replace([np.inf, -np.inf], np.nan).dropna(subset=[factor_name, 'close', 'open'])
            if df.empty:
                return []
            df['return'] = df.groupby(c_col)['close'].shift(-main_day) / df.groupby(c_col)['open'].shift(-1)
            dfr = df.dropna(subset=['return'])
            if dfr.empty:
                return []
            return factorAnalyzer._ic_series(dfr, factor_name, t_col=t_col)
        except Exception as e:
            Log.logger.warning(f"ic_series_for {factor_name} error: {e}")
            return []

    # ===================== alphalens 全景（行业按市场分发） =====================
    @staticmethod
    def alphalens(factor_name='alpha', df=pd.DataFrame(), market='cn_stock', freq='1d',
                  code_list=[], notebook=False, start_date=None, end_date=None):
        """alphalens 全景。start_date / end_date（YYYYMMDD）只用于「没传 df、自己加载」的分支，
        【B147 2026-12-15】原来不收日期 → 全量加载；None = 不限（原行为）。"""
        try:
            import alphalens as al
            from alphalens.utils import get_clean_factor_and_forward_returns, MaxLossExceededError
        except Exception as e:
            Log.logger.warning(f"alphalens 未安装，跳过: {e}")
            return

        load_kw = dict(start_date=start_date, end_date=end_date) if (start_date or end_date) else {}
        if df is None or df.empty:
            df = factorManager.loadFactors(
                matrix_list=['close', factor_name], code_list=code_list,
                market=market, freq=freq, **load_kw)
        else:
            base = factorManager.loadFactors(matrix_list=['close'], code_list=code_list,
                                             market=market, freq=freq, **load_kw)
            base[factor_name] = df
            df = base
        if df is None or df.empty:
            Log.logger.warning("alphalens: 数据为空")
            return

        df = df.reset_index()
        t_col, c_col = ('time', 'code') if 'time' in df.columns else ('trade_date', 'ts_code')
        df[t_col] = pd.to_datetime(df[t_col])
        # 【B147 2026-12-15】与 analys() 同口径：时间戳归一到「日」并去掉时区，同 code 同日按 first() 合并——
        # TA-Lib 指标存盘用 00:00、OHLCV 用 09:30（带时区），不归一的话价格表的日期与因子表的日期对不上，
        # alphalens 分箱阶段会丢掉几乎全部样本（实测 2023～2025 的 alpha101_001：binning 丢 97.7% → MaxLossExceededError）。
        _t = df[t_col]
        if getattr(_t.dt, 'tz', None) is not None:
            df[t_col] = _t.dt.tz_localize(None).dt.normalize()
        else:
            df[t_col] = _t.dt.normalize()
        df = df.groupby([c_col, t_col], as_index=False).first()

        groupby = None
        if industry_mode(market) == 'astock':
            try:
                from finhack.market.astock.astock import AStock
                from scipy.stats import zscore
                ind = AStock.getStockIndustry()
                df['industry'] = df[c_col].map(ind).fillna('其他')
                df[factor_name] = df.groupby([t_col, 'industry'])[factor_name].transform(
                    lambda x: zscore(x) if len(x) > 1 else x)
            except Exception as e:
                Log.logger.warning(f"行业中性化跳过({market}): {e}")
                df.drop(columns=['industry'], errors='ignore', inplace=True)

        df = df.dropna(subset=[factor_name]).set_index([t_col, c_col])
        prices = df['close'].unstack()
        factor = df[factor_name]
        if 'industry' in df.columns:
            groupby = df['industry']                      # 与 factor 同一 MultiIndex（alphalens 要求对齐）

        kwargs = dict(factor=factor, prices=prices, periods=(1, 5, 10))
        if groupby is not None:
            kwargs['groupby'] = groupby
        # 【B147 2026-12-15】样本大量丢弃（区间里没数据 / 因子值整段相同 / 价格缺失）时 alphalens 抛
        # MaxLossExceededError——原来一路冒到命令行变成整条 traceback + 退出码 1。改为说明原因后返回 False；
        # 前面的 IC / IR / Sharpe 已经算完入库，不受影响。
        try:
            factor_data = get_clean_factor_and_forward_returns(**kwargs)
        except MaxLossExceededError as e:
            # 常见诱因：排名类因子（rank(...) − 0.5 这类）每天大量取值并列，pd.qcut 报「Bin edges must be unique」，
            # alphalens 把这一天的分箱整段置 NaN（实测 alpha101_001 每日并列约 95% → 分箱阶段丢 97.7%）。
            # 等宽分箱（pd.cut）不怕并列：先降级重试一次，分箱口径与默认的等频分箱不同，日志里写明。
            tie_ratio = float((1 - factor.groupby(level=0).nunique() / factor.groupby(level=0).size()).mean())
            fallback_kw = dict(kwargs)
            fallback_kw.pop('quantiles', None)
            fallback_kw.update(quantiles=None, bins=5)
            try:
                factor_data = get_clean_factor_and_forward_returns(**fallback_kw)
                Log.logger.warning(
                    f"alphalens 全景({factor_name}) 默认等频分箱失败（{e}）：因子每日并列取值约 {tie_ratio:.0%}，"
                    f"已改用等宽 5 档分箱重试成功——分档口径与等频分箱不同，解读分层收益时注意。")
                print(f"alphalens 全景：等频分箱失败（{e}）——因子每日并列取值约 {tie_ratio:.0%}，已改用等宽 5 档分箱。")
            except MaxLossExceededError as e2:
                Log.logger.warning(
                    f"alphalens 全景跳过({factor_name}): {e2} "
                    f"——区间 {start_date or '不限'}~{end_date or '不限'} 内可用的 (因子值, 价格) 样本太少："
                    f"检查 start_date/end_date 是否落在有数据的年份、因子是否整段为 NaN 或常数。IC/IR/Sharpe 不受影响。")
                print(f"alphalens 全景跳过：{e2}\n（区间 {start_date or '不限'}~{end_date or '不限'} 内可用样本太少；"
                      f"IC / IR / Sharpe 已算完，不受影响）")
                return False

        mean_return_by_qt, _ = al.performance.mean_return_by_quantile(factor_data)
        ic_by_day = al.performance.factor_information_coefficient(factor_data)
        autocorrelation = al.performance.factor_rank_autocorrelation(factor_data)
        mean_monthly_ic = al.performance.mean_information_coefficient(factor_data, by_time='M')

        if notebook:
            al.tears.create_full_tear_sheet(factor_data, long_short=True, group_neutral=False, by_group=False)
        else:
            print("\nmean_return_by_qt\n", mean_return_by_qt)
            print("\nic_by_day\n", ic_by_day.head())
            print("\nautocorrelation\n", autocorrelation.head())
            print("\nmean_monthly_ic\n", mean_monthly_ic.head())
