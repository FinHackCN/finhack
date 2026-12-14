import talib as ta

from finhack.factor.default.nodeRegistry import factor_node
import numpy as np


def _n(p, i, default):
    """指标名里的第 i 个参数转成整数（EMA_90_0 → p=['EMA', '90']）；没给或不是整数就用默认值。"""
    try:
        return int(p[i])
    except (IndexError, ValueError, TypeError):
        return default


def _f(p, i, default):
    """同 _n，浮点版（SAR 的 acceleration / maximum 这类参数）。"""
    try:
        return float(p[i])
    except (IndexError, ValueError, TypeError):
        return default


@factor_node(family='BBANDS', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['UPPER', 'MIDDLE', 'LOWER'],
             lookback=lambda p: 270)
def BBANDS(df,p):
            
        #print(p)
        df['UPPER'], df['MIDDLE'], df['LOWER'] = ta.BBANDS(df['close'], timeperiod=_n(p, 1, 90), nbdevup=2, nbdevdn=2, matype=0)
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='DEMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['DEMA'],
             lookback=lambda p: 6 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 6（两重 EMA），引擎据此把加载起点再往前挪；原来写死 270 根不够
def DEMA(df,p):
        df['DEMA']=ta.DEMA(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='EMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['EMA'],
             lookback=lambda p: 4 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 4（单层 EMA 每根衰减 2/(n+1)），引擎据此把加载起点再往前挪；原来写死 270 根不够
def EMA(df,p):
        df['EMA'] =ta.EMA(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='HTTRENDLINE', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['HTTRENDLINE'],
             lookback=None)
def HT_TRENDLINE(df,p):
        df['HTTRENDLINE'] = ta.HT_TRENDLINE(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MA'],
             lookback=lambda p: 270)
def MA(df,p):
        df['MA']=ta.MA(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MAMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MAMA', 'FAMA'],
             lookback=None)
def MAMA(df,p):
        df['MAMA'], df['FAMA'] = ta.MAMA(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MIDPOINT', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MIDPOINT'],
             lookback=lambda p: 270)
def MIDPOINT(df,p):
        df['MIDPOINT']  = ta.MIDPOINT(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MIDPRICE', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['MIDPRICE'],
             lookback=lambda p: 270)
def MIDPRICE(df,p):
        df['MIDPRICE']  = ta.MIDPRICE(df['high'], df['low'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SAR', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['SAR'],
             lookback=lambda p: 270)
def SAR(df,p):
        df['SAR']=ta.SAR(df['high'], df['low'], acceleration=_f(p, 1, 0), maximum=_f(p, 2, 0))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SAREXT', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['SAREXT'],
             lookback=lambda p: 270)
def SAREXT(df,p):
        df['SAREXT']=ta.SAREXT(df['high'], df['low'], _f(p, 1, 0), _f(p, 2, 0), _f(p, 3, 0))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['SMA'],
             lookback=lambda p: 270)
def SMA(df,p):
        df['SMA']=ta.SMA(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='T3', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['T3'],
             lookback=lambda p: 8 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 8（六重 EMA 级联），引擎据此把加载起点再往前挪；原来写死 270 根不够
def T3(df,p):
        df['T3'] =ta.T3(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TEMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TEMA'],
             lookback=lambda p: 7 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 7（三重 EMA），引擎据此把加载起点再往前挪；原来写死 270 根不够
def TEMA(df,p):
        df['TEMA']=ta.TEMA(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TRIMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TRIMA'],
             lookback=lambda p: 270)
def TRIMA(df,p):
        df['TRIMA'] =ta.TRIMA(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='WMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['WMA'],
             lookback=lambda p: 270)
def WMA(df,p):
        df['WMA']=ta.WMA(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ADX', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['ADX'],
             lookback=lambda p: 12 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 12（DX 再做一层 Wilder 平滑，级联），引擎据此把加载起点再往前挪；原来写死 270 根不够
def ADX(df,p):
        df['ADX']=ta.ADX(df['high'], df['low'], df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ADXR', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['ADXR'],
             lookback=lambda p: 12 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 12（ADX 的再平均），引擎据此把加载起点再往前挪；原来写死 270 根不够
def ADXR(df,p):
        df['ADXR']=ta.ADXR(df['high'], df['low'], df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='APO', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['APO'],
             lookback=lambda p: 270)
def APO(df,p):
        # matype 显式写成 0（SMA）：TA-Lib 0.8 起库默认值从 SMA 变成了 EMA，不写的话换个库版本这条指标就换了算法；
        # 名字里第四个参数可以指定别的（APO_30_90_1_0 = EMA），不写就是 0，与 0.6.x 的结果一致
        df['APO']=ta.APO(df['close'], _n(p, 1, 30), _n(p, 2, 90), matype=_n(p, 3, 0))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='AROON', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['AROONDOWN', 'ARRONUP'],  # 源码列名 ARRONUP 系历史 typo，名单已按 typo 收录，保持兼容
             lookback=lambda p: 270)
def AROON(df,p):
        df['AROONDOWN'], df['ARRONUP'] = ta.AROON(df['high'], df['low'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='AROONOSC', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['AROONOSC'],
             lookback=lambda p: 270)
def AROONOSC(df,p):
        df['AROONOSC']     = ta.AROONOSC(df['high'], df['low'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='BOP', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'open'], outputs=lambda p: ['BOP'],
             lookback=None)
def BOP(df,p):
        df['BOP']=ta.BOP(df['open'], df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='CCI', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['CCI'],
             lookback=lambda p: 270)
def CCI(df,p):
        df['CCI']=ta.CCI(df['high'], df['low'], df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='CMO', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['CMO'],
             lookback=lambda p: 270)
def CMO(df,p):
        df['CMO']=ta.CMO(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='DX', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['DX'],
             lookback=lambda p: 10 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 10（由平滑后的 ±DI 算出，级联残差按 x·e^-x 衰减），引擎据此把加载起点再往前挪；原来写死 270 根不够
def DX(df,p):
        df['DX'] =ta.DX(df['high'], df['low'], df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MACD', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MACD', 'MACDSIGNAL', 'MACDHIST'],
             lookback=lambda p: 270)
def MACD(df,p):
        df['MACD'], df['MACDSIGNAL'], df['MACDHIST'] = ta.MACD(df['close'], fastperiod=_n(p, 1, 12), slowperiod=_n(p, 2, 26), signalperiod=_n(p, 3, 9))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MACDEXT', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MACDX', 'MACDSIGNALX', 'MACDHISTX'],
             lookback=lambda p: 270)
def MACDEXT(df,p):
        df['MACDX'], df['MACDSIGNALX'], df['MACDHISTX'] = ta.MACDEXT(df['close'], fastperiod=_n(p, 1, 12), slowperiod=_n(p, 2, 26), signalperiod=_n(p, 3, 9))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MACDFIX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MACDFIX', 'MACDSIGNALFIX', 'MACDHISTFIX'],
             lookback=lambda p: 270)
def MACDFIX(df,p):
        df['MACDFIX'], df['MACDSIGNALFIX'], df['MACDHISTFIX'] = ta.MACDFIX(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

# 【B115 2026-12-15】MFI「平盘日不计资金流」的容差。
# TA-Lib 用 ΔTP 严格比较判平盘（0.8.4 只带 1.8e-14 的相对阈值，吸收浮点乘法噪声）：A 股原始价 2 位小数时精确平盘
# 占 0.83% 的 bar；但前复权价是 4 位小数舍入，舍入噪声（|ΔTP| ≤ 1e-4）会把近一半的平盘日变成方向随机的整根资金流——
# 20 只真实股票 ×k=0.80891 舍入后 MFI(14) 与原始价最大差 33.6。规则（work/mfi/diag_tick.py 的数值实验）：
#   1) 精度保护：三个价格相邻差的最小非零值 tick_est ≈ 1 个价位×复权比例，TP 的真实最小变动 ≈ tick_est/3；
#      它不比容差大（≤ 1.5×容差，即前复权价不到原始价的 ~5%）时真实变动与舍入噪声重叠——4 位精度不够，
#      不做容差、仍调 TA-Lib，并告警一次（这是数据精度的局限，容差救不了）；
#   2) 容差不会改判任何一天（{|ΔTP| ≤ 1.2e-4} 与 TA-Lib 的平盘集合相同）→ 仍调 TA-Lib，结果逐位相同；
#   3) 会改判（舍入打破了平盘）→ 手写 MFI，平盘 = |ΔTP| ≤ 1.2e-4（4 位舍入下 ΔTP 的误差上界 1e-4 × 1.2）。
# 真实的 1 个价位变动 ΔTP = 0.0033×k，k ≥ 0.04 时 ≥ 1.3e-4 > 容差，不会被当成平盘。
MFI_FLAT_TOL = 1.2e-4
_MFI_LOWPREC_WARNED = False


def _mfi_flat_mask(h, l, c, tol=MFI_FLAT_TOL):
    tp = (h + l + c) / 3.0
    d = np.diff(tp, prepend=np.inf)
    return np.isfinite(d) & (np.abs(d) <= tol)


def _mfi_ta_mask(h, l, c):
    """TA-Lib 0.8.4 的平盘集合：|ΔTP|/TP ≤ 1.78e-14（实测，取中间值 2e-14）。"""
    tp = (h + l + c) / 3.0
    d = np.diff(tp, prepend=np.inf)
    return np.isfinite(d) & (np.abs(d) <= 2e-14 * np.abs(tp))


def _mfi_low_precision(h, l, c, tol=MFI_FLAT_TOL):
    mv = []
    for x in (h, l, c):
        d = np.abs(np.diff(x))
        d = d[np.isfinite(d) & (d > 1e-9)]
        if d.size:
            mv.append(float(d.min()))
    return (min(mv) / 3.0 <= 1.5 * tol) if mv else False


def _mfi_hand(h, l, c, v, n, flat):
    """教科书 MFI，平盘日按 flat 掩码不计流（窗口求和口径同 TA-Lib：Σ负=0 且 Σ正>0 → 100，两者都 0 → 0）。"""
    tp = (h + l + c) / 3.0
    rf = tp * v
    d = np.diff(tp, prepend=np.inf)
    d = np.where(flat, 0.0, d)
    pos = np.where(d > 0, rf, 0.0)
    neg = np.where(d < 0, rf, 0.0)
    out = np.full(len(tp), np.nan)
    if len(tp) <= n:
        return out
    cs_p = np.concatenate([[0.0], np.cumsum(pos)])
    cs_n = np.concatenate([[0.0], np.cumsum(neg)])
    sp = cs_p[n + 1:] - cs_p[1:-n]        # 第 i 个输出 = 下标 i-n+1..i 的和 → 对应 TA-Lib 的输出下标 n..
    sn = cs_n[n + 1:] - cs_n[1:-n]
    val = np.where(sn > 0, 100.0 - 100.0 / (1.0 + sp / np.where(sn > 0, sn, 1.0)),
                   np.where(sp > 0, 100.0, 0.0))
    out[n:] = val
    return out


def _mfi_tolerant(h, l, c, v, n):
    """见 MFI_FLAT_TOL 处的说明。返回与 ta.MFI 同形状的 ndarray。"""
    global _MFI_LOWPREC_WARNED
    h, l, c, v = (np.asarray(x, dtype=float) for x in (h, l, c, v))
    if _mfi_low_precision(h, l, c):
        if not _MFI_LOWPREC_WARNED:
            _MFI_LOWPREC_WARNED = True
            print('[MFI] 价格的最小变动不到容差的 1.5 倍（前复权价不到原始价的 ~5%）：4 位小数已分不清 1 个价位的变动与舍入噪声，'
                  'MFI 平盘日按 TA-Lib 严格比较计算、不加容差——这类标的的 MFI 对舍入敏感，入库时建议保留更多小数位')
        return np.asarray(ta.MFI(h, l, c, v, n), dtype=float)
    flat = _mfi_flat_mask(h, l, c)
    if np.array_equal(flat, _mfi_ta_mask(h, l, c)):
        return np.asarray(ta.MFI(h, l, c, v, n), dtype=float)      # 容差不会改判任何一天：仍用 TA-Lib，逐位相同
    return _mfi_hand(h, l, c, v, n, flat)


@factor_node(family='MFI', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'volume'], outputs=lambda p: ['MFI'],
             lookback=lambda p: 270)
def MFI(df,p):
        df['MFI']=_mfi_tolerant(df['high'], df['low'], df['close'], df['volume'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MINUSDI', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['MINUSDI'],
             lookback=lambda p: 8 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 8（单层 Wilder 平滑），引擎据此把加载起点再往前挪；原来写死 270 根不够
def MINUS_DI(df,p):
        df['MINUSDI']     = ta.MINUS_DI(df['high'], df['low'], df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MINUSDM', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['MINUSDM'],
             lookback=lambda p: 270)
def MINUS_DM(df,p):
        df['MINUSDM']     = ta.MINUS_DM(df['high'], df['low'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MOM', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MOM'],
             lookback=lambda p: 270)
def MOM(df,p):
        df['MOM']=ta.MOM(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='PLUSDI', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['PLUSDI'],
             lookback=lambda p: 8 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 8（单层 Wilder 平滑），引擎据此把加载起点再往前挪；原来写死 270 根不够
def PLUS_DI(df,p):
        df['PLUSDI']      = ta.PLUS_DI(df['high'], df['low'], df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='PLUSDM', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['PLUSDM'],
             lookback=lambda p: 270)
def PLUS_DM(df,p):
        df['PLUSDM']      = ta.PLUS_DM(df['high'], df['low'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='PPO', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['PPO'],
             lookback=lambda p: 270)
def PPO(df,p):
        # matype 显式写成 0（SMA），理由同 APO：TA-Lib 0.8 起库默认值是 EMA
        df['PPO']=ta.PPO(df['close'], _n(p, 1, 30), _n(p, 2, 90), matype=_n(p, 3, 0))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ROC', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['ROC'],
             lookback=lambda p: 270)
def ROC(df,p):
        df['ROC']=ta.ROC(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ROCR', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['ROCR'],
             lookback=lambda p: 270)
def ROCR(df,p):
        df['ROCR']=ta.ROCR(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ROCR100', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['ROCR100'],
             lookback=lambda p: 270)
def ROCR100(df,p):
        df['ROCR100']      = ta.ROCR100(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='RSI', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['RSI'],
             lookback=lambda p: 8 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 8（单层 Wilder 平滑），引擎据此把加载起点再往前挪；原来写死 270 根不够
def RSI(df,p):
        df['RSI']=ta.RSI(df['close'],_n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='STOCH', kind='ts',
             inputs=lambda p: ['high', 'low', 'close'], outputs=lambda p: ['SLOWK', 'SLOWD'],
             lookback=lambda p: 270)
def STOCH(df,p):
        df['SLOWK'], df['SLOWD'] = ta.STOCH(df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='STOCHF', kind='ts',
             inputs=lambda p: ['high', 'low', 'close'], outputs=lambda p: ['FASTK', 'FASTD'],
             lookback=lambda p: 270)
def STOCHF(df,p):
        df['FASTK'], df['FASTD'] = ta.STOCHF(df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='STOCHRSI', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['FASTKRSI', 'FASTDRSI'],
             lookback=lambda p: 8 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 8（先 RSI（Wilder）再做窗口），引擎据此把加载起点再往前挪；原来写死 270 根不够
def STOCHRSI(df,p):
        df['FASTKRSI'], df['FASTDRSI'] = ta.STOCHRSI(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TRIX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TRIX'],
             lookback=lambda p: 10 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 10（三重 EMA 的变化率，数值小、相对差放大），引擎据此把加载起点再往前挪；原来写死 270 根不够
def TRIX(df,p):
        df['TRIX']=ta.TRIX(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ULTOSC', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['ULTOSC'],
             lookback=None)
def ULTOSC(df,p):
        df['ULTOSC']=ta.ULTOSC(df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='WILLR', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['WILLR'],
             lookback=lambda p: 270)
def WILLR(df,p):
        df['WILLR'] =ta.WILLR(df['high'], df['low'], df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='AD', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'volume'], outputs=lambda p: ['AD'],
             lookback=None)
def AD(df,p):
        df['AD'] =ta.AD(df['high'], df['low'], df['close'], df['volume'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ADOSC', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'volume'], outputs=lambda p: ['ADOSC'],
             lookback=None)
def ADOSC(df,p):
        df['ADOSC'] =ta.ADOSC(df['high'], df['low'], df['close'], df['volume'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='OBV', kind='ts',
             inputs=lambda p: ['close', 'volume'], outputs=lambda p: ['OBV'],
             lookback=None)
def OBV(df,p):
        df['OBV']=ta.OBV(df['close'], df['volume'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ATR', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['ATR'],
             lookback=lambda p: 8 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 8（单层 Wilder 平滑），引擎据此把加载起点再往前挪；原来写死 270 根不够
def ATR(df,p):
        df['ATR']=ta.ATR(df['high'], df['low'], df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='NATR', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['NATR'],
             lookback=lambda p: 8 * _n(p, 1, 90))   # 【B58】递归类指标：预热 = 周期 × 8（ATR 的归一化），引擎据此把加载起点再往前挪；原来写死 270 根不够
def NATR(df,p):
        df['NATR']=ta.NATR(df['high'], df['low'], df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TRANGE', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['TRANGE'],
             lookback=None)
def TRANGE(df,p):
        df['TRANGE']=ta.TRANGE(df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='AVGPRICE', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'open'], outputs=lambda p: ['AVGPRICE'],
             lookback=None)
def AVGPRICE(df,p):
        df['AVGPRICE']     = ta.AVGPRICE(df['open'], df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MEDPRICE', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['MEDPRICE'],
             lookback=None)
def MEDPRICE(df,p):
        df['MEDPRICE']     = ta.MEDPRICE(df['high'], df['low'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TYPPRICE', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['TYPPRICE'],
             lookback=None)
def TYPPRICE(df,p):
        df['TYPPRICE']     = ta.TYPPRICE(df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='WCLPRICE', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['WCLPRICE'],
             lookback=None)
def WCLPRICE(df,p):
        df['WCLPRICE']     = ta.WCLPRICE(df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='HTDCPERIOD', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['HTDCPERIOD'],
             lookback=None)
def HT_DCPERIOD(df,p):
        df['HTDCPERIOD']  = ta.HT_DCPERIOD(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='HTDCPHASE', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['HTDCPHASE'],
             lookback=None)
def HT_DCPHASE(df,p):
        df['HTDCPHASE']   = ta.HT_DCPHASE(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='HT_PHASOR', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['INPHASE', 'QUADRATURE'],
             lookback=None)
def HT_PHASOR(df,p):
        df['INPHASE'], df['QUADRATURE'] = ta.HT_PHASOR(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='HT_SINE', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['SINE', 'LEADSINE'],
             lookback=None)
def HT_SINE(df,p):
        df['SINE'] , df['LEADSINE'] = ta.HT_SINE(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='HTTRENDMODE', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['HTTRENDMODE'],
             lookback=None)
def HT_TRENDMODE(df,p):
        df['HTTRENDMODE'] = ta.HT_TRENDMODE(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='BETA', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['BETA'],
             lookback=lambda p: 270)
def BETA(df,p):
        df['BETA']=ta.BETA(df['high'], df['low'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='CORREL', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['CORREL'],
             lookback=lambda p: 270)
def CORREL(df,p):
        df['CORREL']=ta.CORREL(df['high'], df['low'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LINEARREG', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LINEARREG'],
             lookback=lambda p: 270)
def LINEARREG(df,p):
        df['LINEARREG']    = ta.LINEARREG(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LINEARREGANGLE', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LINEARREGANGLE'],
             lookback=lambda p: 270)
def LINEARREG_ANGLE(df,p):
        df['LINEARREGANGLE'] = ta.LINEARREG_ANGLE(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LINEARREGINTERCEPT', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LINEARREGINTERCEPT'],
             lookback=lambda p: 270)
def LINEARREG_INTERCEPT(df,p):
        df['LINEARREGINTERCEPT'] = ta.LINEARREG_INTERCEPT(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LINEARREGSLOPE', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LINEARREGSLOPE'],
             lookback=lambda p: 270)
def LINEARREG_SLOPE(df,p):
        df['LINEARREGSLOPE'] = ta.LINEARREG_SLOPE(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='STDDEV', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['STDDEV'],
             lookback=lambda p: 270)
def STDDEV(df,p):
        #print(p)
        df['STDDEV']=ta.STDDEV(df['close'], _n(p, 1, 90), 1)
        
        #print(df)
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TSF', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TSF'],
             lookback=lambda p: 270)
def TSF(df,p):
        df['TSF']=ta.TSF(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='VAR', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['VAR'],
             lookback=lambda p: 270)
def VAR(df,p):
        df['VAR']=ta.VAR(df['close'], _n(p, 1, 90), 1)
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ACOS', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['ACOS'],
             lookback=None)
def ACOS(df,p):
        df['ACOS']=ta.ACOS(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ASIN', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['ASIN'],
             lookback=None)
def ASIN(df,p):
        df['ASIN']=ta.ASIN(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ATAN', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['ATAN'],
             lookback=None)
def ATAN(df,p):
        df['ATAN']=ta.ATAN(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='CEIL', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['CEIL'],
             lookback=None)
def CEIL(df,p):
        df['CEIL']=ta.CEIL(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='COS', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['COS'],
             lookback=None)
def COS(df,p):
        df['COS']=ta.COS(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='COSH', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['COSH'],
             lookback=None)
def COSH(df,p):
        df['COSH']=ta.COSH(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='EXP', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['EXP'],
             lookback=None)
def EXP(df,p):
        df['EXP']=ta.EXP(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='FLOOR', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['FLOOR'],
             lookback=None)
def FLOOR(df,p):
        df['FLOOR'] =ta.FLOOR(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LN', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LN'],
             lookback=None)
def LN(df,p):
        df['LN'] =ta.LN(df['close'])  # Log
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LOG10', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LOG10'],
             lookback=None)
def LOG10(df,p):
        df['LOG10'] =ta.LOG10(df['close'])  # Log
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SIN', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['SIN'],
             lookback=None)
def SIN(df,p):
        df['SIN']=ta.SIN(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SINH', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['SINH'],
             lookback=None)
def SINH(df,p):
        df['SINH']=ta.SINH(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SQRT', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['SQRT'],
             lookback=None)
def SQRT(df,p):
        df['SQRT']=ta.SQRT(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TAN', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TAN'],
             lookback=None)
def TAN(df,p):
        df['TAN']=ta.TAN(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TANH', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TANH'],
             lookback=None)
def TANH(df,p):
        df['TANH']=ta.TANH(df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ADD', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['ADD'],
             lookback=None)
def ADD(df,p):
        df['ADD']=ta.ADD(df['high'], df['low'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='DIV', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['DIV'],
             lookback=None)
def DIV(df,p):
        df['DIV']=ta.DIV(df['high'], df['low'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MAX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MAX'],
             lookback=lambda p: 270)
def MAX(df,p):
        df['MAX']=ta.MAX(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MAXINDEX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MAXINDEX'],
             lookback=lambda p: _n(p, 1, 90))   # 输出是「窗口内的位置下标」，加载起点一变值就跟着变：按真实热身（周期-1）声明，不触发额外预热
def MAXINDEX(df,p):
        df['MAXINDEX']     = ta.MAXINDEX(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MIN', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MIN'],
             lookback=lambda p: 270)
def MIN(df,p):
        df['MIN']=ta.MIN(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MININDEX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MININDEX'],
             lookback=lambda p: _n(p, 1, 90))   # 输出是「窗口内的位置下标」，加载起点一变值就跟着变：按真实热身（周期-1）声明，不触发额外预热
def MININDEX(df,p):
        df['MININDEX']     = ta.MININDEX(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MINMAXINDEX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MINIDX', 'MAXIDX'],
             lookback=lambda p: _n(p, 1, 90))   # 输出是「窗口内的位置下标」，加载起点一变值就跟着变：按真实热身（周期-1）声明，不触发额外预热
def MINMAXINDEX(df,p):
        df['MINIDX'], df['MAXIDX'] = ta.MINMAXINDEX(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MULT', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['MULT'],
             lookback=None)
def MULT(df,p):
        df['MULT']=ta.MULT(df['high'], df['low'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SUB', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['SUB'],
             lookback=None)
def SUB(df,p):
        df['SUB']=ta.SUB(df['high'], df['low'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SUM', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['SUM'],
             lookback=lambda p: 270)
def SUM(df,p):
        df['SUM']=ta.SUM(df['close'], _n(p, 1, 90))
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df






@factor_node(family='2CROWS', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'open'], outputs=lambda p: ['2CROWS', '3BLACKCROWS', '3INSIDE', '3LINESTRIKE', '3OUTSIDE', '3STARSINSOUTH', '3WHITESOLDIERS', 'ABANDONEDBABY', 'ADVANCEBLOCK', 'BELTHOLD', 'BREAKAWAY', 'CLOSINGMARUBOZU', 'CONCEALBABYSWALL', 'COUNTERATTACK', 'DARKCLOUDCOVER', 'DOJI', 'DOJISTAR', 'DRAGONFLYDOJI', 'ENGULFING', 'EVENINGDOJISTAR', 'EVENINGSTAR', 'GAPSIDESIDEWHITE', 'GRAVESTONEDOJI', 'HAMMER', 'HANGINGMAN', 'HARAMI', 'HARAMICROSS', 'HIGHWAVE', 'HIKKAKE', 'HIKKAKEMOD', 'HOMINGPIGEON', 'IDENTICAL3CROWS', 'INNECK', 'INVERTEDHAMMER', 'KICKING', 'KICKINGBYLENGTH', 'LADDERBOTTOM', 'LONGLEGGEDDOJI', 'LONGLINE', 'MARUBOZU', 'MATCHINGLOW', 'MATHOLD', 'MORNINGDOJISTAR', 'MORNINGSTAR', 'ONNECK', 'PIERCING', 'RICKSHAWMAN', 'RISEFALL3METHODS', 'SEPARATINGLINES', 'SHOOTINGSTAR', 'SHORTLINE', 'SPINNINGTOP', 'STALLEDPATTERN', 'STICKSANDWICH', 'TAKURI', 'TASUKIGAP', 'THRUSTING', 'TRISTAR', 'UNIQUE3RIVER', 'UPSIDEGAP2CROWS', 'XSIDEGAP3METHODS'],
             lookback=None)
def kline(df,p):
        df['2CROWS'] = ta.CDL2CROWS(df['open'], df['high'], df['low'], df['close'])
        df['3BLACKCROWS'] = ta.CDL3BLACKCROWS(df['open'], df['high'], df['low'], df['close'])
        df['3INSIDE'] = ta.CDL3INSIDE(df['open'], df['high'], df['low'], df['close'])
        df['3LINESTRIKE'] = ta.CDL3LINESTRIKE(df['open'], df['high'], df['low'], df['close'])
        df['3OUTSIDE'] = ta.CDL3OUTSIDE(df['open'], df['high'], df['low'], df['close'])
        df['3STARSINSOUTH'] = ta.CDL3STARSINSOUTH(df['open'], df['high'], df['low'], df['close'])
        df['3WHITESOLDIERS'] = ta.CDL3WHITESOLDIERS(df['open'], df['high'], df['low'], df['close'])
        df['ABANDONEDBABY'] = ta.CDLABANDONEDBABY(df['open'], df['high'], df['low'], df['close'])
        df['ADVANCEBLOCK'] = ta.CDLADVANCEBLOCK(df['open'], df['high'], df['low'], df['close'])
        df['BELTHOLD'] = ta.CDLBELTHOLD(df['open'], df['high'], df['low'], df['close'])
        df['BREAKAWAY'] = ta.CDLBREAKAWAY(df['open'], df['high'], df['low'], df['close'])
        df['CLOSINGMARUBOZU'] = ta.CDLCLOSINGMARUBOZU(df['open'], df['high'], df['low'], df['close'])
        df['CONCEALBABYSWALL'] = ta.CDLCONCEALBABYSWALL(df['open'], df['high'], df['low'], df['close'])
        df['COUNTERATTACK'] = ta.CDLCOUNTERATTACK(df['open'], df['high'], df['low'], df['close'])
        df['DARKCLOUDCOVER'] = ta.CDLDARKCLOUDCOVER(df['open'], df['high'], df['low'], df['close'])
        df['DOJI'] = ta.CDLDOJI(df['open'], df['high'], df['low'], df['close'])
        df['DOJISTAR'] = ta.CDLDOJISTAR(df['open'], df['high'], df['low'], df['close'])
        df['DRAGONFLYDOJI'] = ta.CDLDRAGONFLYDOJI(df['open'], df['high'], df['low'], df['close'])
        df['ENGULFING'] = ta.CDLENGULFING(df['open'], df['high'], df['low'], df['close'])
        df['DOJISTAR'] = ta.CDLDOJISTAR(df['open'], df['high'], df['low'], df['close'])
        df['EVENINGSTAR'] = ta.CDLEVENINGSTAR(df['open'], df['high'], df['low'], df['close'])
        df['GAPSIDESIDEWHITE'] = ta.CDLGAPSIDESIDEWHITE(df['open'], df['high'], df['low'], df['close'])
        df['GRAVESTONEDOJI'] = ta.CDLGRAVESTONEDOJI(df['open'], df['high'], df['low'], df['close'])
        df['HAMMER'] = ta.CDLHAMMER(df['open'], df['high'], df['low'], df['close'])
        df['HANGINGMAN'] = ta.CDLHANGINGMAN(df['open'], df['high'], df['low'], df['close'])
        df['HARAMI'] = ta.CDLHARAMI(df['open'], df['high'], df['low'], df['close'])
        df['HARAMICROSS'] = ta.CDLHARAMICROSS(df['open'], df['high'], df['low'], df['close'])
        df['HIGHWAVE'] = ta.CDLHIGHWAVE(df['open'], df['high'], df['low'], df['close'])
        df['HIKKAKE'] = ta.CDLHIKKAKE(df['open'], df['high'], df['low'], df['close'])
        df['HIKKAKEMOD'] = ta.CDLHIKKAKEMOD(df['open'], df['high'], df['low'], df['close'])
        df['HOMINGPIGEON'] = ta.CDLHOMINGPIGEON(df['open'], df['high'], df['low'], df['close'])
        df['IDENTICAL3CROWS'] = ta.CDLIDENTICAL3CROWS(df['open'], df['high'], df['low'], df['close'])
        df['INNECK'] = ta.CDLINNECK(df['open'], df['high'], df['low'], df['close'])
        df['INVERTEDHAMMER'] = ta.CDLINVERTEDHAMMER(df['open'], df['high'], df['low'], df['close'])
        df['KICKING'] = ta.CDLKICKING(df['open'], df['high'], df['low'], df['close'])
        df['KICKINGBYLENGTH'] = ta.CDLKICKINGBYLENGTH(df['open'], df['high'], df['low'], df['close'])
        df['LADDERBOTTOM'] = ta.CDLLADDERBOTTOM(df['open'], df['high'], df['low'], df['close'])
        df['LONGLEGGEDDOJI'] = ta.CDLLONGLEGGEDDOJI(df['open'], df['high'], df['low'], df['close'])
        df['LONGLINE'] = ta.CDLLONGLINE(df['open'], df['high'], df['low'], df['close'])
        df['MARUBOZU'] = ta.CDLMARUBOZU(df['open'], df['high'], df['low'], df['close'])
        df['MATCHINGLOW'] = ta.CDLMATCHINGLOW(df['open'], df['high'], df['low'], df['close'])
        df['MATHOLD'] = ta.CDLMATHOLD(df['open'], df['high'], df['low'], df['close'])
        df['MORNINGDOJISTAR'] = ta.CDLMORNINGDOJISTAR(df['open'], df['high'], df['low'], df['close'])
        df['MORNINGSTAR'] = ta.CDLMORNINGSTAR(df['open'], df['high'], df['low'], df['close'])
        df['ONNECK'] = ta.CDLONNECK(df['open'], df['high'], df['low'], df['close'])
        df['PIERCING'] = ta.CDLPIERCING(df['open'], df['high'], df['low'], df['close'])
        df['RICKSHAWMAN'] = ta.CDLRICKSHAWMAN(df['open'], df['high'], df['low'], df['close'])
        df['RISEFALL3METHODS'] = ta.CDLRISEFALL3METHODS(df['open'], df['high'], df['low'], df['close'])
        df['SEPARATINGLINES'] = ta.CDLSEPARATINGLINES(df['open'], df['high'], df['low'], df['close'])
        df['SHOOTINGSTAR'] = ta.CDLSHOOTINGSTAR(df['open'], df['high'], df['low'], df['close'])
        df['SHORTLINE'] = ta.CDLSHORTLINE(df['open'], df['high'], df['low'], df['close'])
        df['SPINNINGTOP'] = ta.CDLSPINNINGTOP(df['open'], df['high'], df['low'], df['close'])
        df['STALLEDPATTERN'] = ta.CDLSTALLEDPATTERN(df['open'], df['high'], df['low'], df['close'])
        df['STICKSANDWICH'] = ta.CDLSTICKSANDWICH(df['open'], df['high'], df['low'], df['close'])
        df['TAKURI'] = ta.CDLTAKURI(df['open'], df['high'], df['low'], df['close'])
        df['TASUKIGAP'] = ta.CDLTASUKIGAP(df['open'], df['high'], df['low'], df['close'])
        df['THRUSTING'] = ta.CDLTHRUSTING(df['open'], df['high'], df['low'], df['close'])
        df['TRISTAR'] = ta.CDLTRISTAR(df['open'], df['high'], df['low'], df['close'])
        df['UNIQUE3RIVER'] = ta.CDLUNIQUE3RIVER(df['open'], df['high'], df['low'], df['close'])
        df['UPSIDEGAP2CROWS'] = ta.CDLUPSIDEGAP2CROWS(df['open'], df['high'], df['low'], df['close'])
        df['XSIDEGAP3METHODS'] = ta.CDLXSIDEGAP3METHODS(df['open'], df['high'], df['low'], df['close']) 
        df['EVENINGDOJISTAR']=ta.CDLEVENINGDOJISTAR(df['open'], df['high'], df['low'], df['close']) 
        return df



