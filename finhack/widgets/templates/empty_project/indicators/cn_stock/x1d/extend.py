# -*- coding: utf-8 -*-
"""extend 指标族：PPSR 支撑阻力 / EMO(Ease of Movement) 等。

2026-11-01 P0-0.3 现代化重写（上古 pandas API 尸体清理）：
- pd.ewma / pd.rolling_sum / pd.rolling_mean（pandas 0.23 前已删除）→ ewm()/rolling() 等价链
- df.get_value（pandas 1.0 删除）→ iloc 位置访问（Vortex 重写，兼容任意索引）
- .ix（1.0 删除）→ .iloc
- df['Volume'] 大写列名 → volume（引擎喂数列为小写）
- STO 同名定义两次（后者 SMA 版遮蔽前者 EMA 版）→ 只保留生效的 SMA 版
- EOM 函数 len(p) 参数 bug：原 `if len(p)==2: p[1]=10` 会把显式传入的窗口覆盖为 10、
  且单参调用（EMO_0 → p=['EMO']）直接 IndexError → 改为缺省补 10
- 产出列名全部保持不变（EMO/PPSR/PPR1-3/PPS1-3/...），名单与已入库 pkl 兼容
本文件为 indicators/_common/x1d 与 indicators/cn_stock/x1d 两份副本的统一内容（Phase 1
注册表落地时再去重合一）。
"""
import pandas as pd
import numpy as np
import traceback

from finhack.factor.default.nodeRegistry import factor_node


def _params(p, defaults):
    """参数守卫：p[1:] 与 defaults 逐位对齐（p[0]=指标族名占位，恒跳过——引擎约定），
    缺省位补 defaults 默认值（ts_talib 的 len(p)<=2 守卫泛化，冒烟实测 p[0] 必须跳过）。"""
    args = list(p[1:]) + [None] * len(defaults)
    out = []
    for i, d in enumerate(defaults):
        a = args[i] if i < len(args) and args[i] not in (None, '') else d
        try:
            a = int(a)          # 名单参数来自指标名 split，恒为字符串——数值窗口统一转 int
        except (TypeError, ValueError):
            pass
        out.append(a)
    return out


def _p1(p, default):
    """单参守卫：p[1] 缺省用 default。"""
    return int(p[1]) if len(p) > 1 and p[1] not in (None, '') else default


# Pivot Points, Supports and Resistances
@factor_node(family='PPSR', kind='ts',
             inputs=lambda p: ['high', 'low', 'close'],
             outputs=lambda p: ['PPSR', 'PPR1', 'PPS1', 'PPR2', 'PPS2', 'PPR3', 'PPS3'],
             lookback=lambda p: 1)
def PPSR(df, p):
    try:
        PP = pd.Series((df['high'] + df['low'] + df['close']) / 3)
        R1 = pd.Series(2 * PP - df['low'])
        S1 = pd.Series(2 * PP - df['high'])
        R2 = pd.Series(PP + df['high'] - df['low'])
        S2 = pd.Series(PP - df['high'] + df['low'])
        R3 = pd.Series(df['high'] + 2 * (PP - df['low']))
        S3 = pd.Series(df['low'] - 2 * (df['high'] - PP))
        psr = {'PP': PP, 'R1': R1, 'S1': S1, 'R2': R2, 'S2': S2, 'R3': R3, 'S3': S3}
        PSR = pd.DataFrame(psr)

        if PSR.empty:
            return df
        overlap_cols = df.columns.intersection(PSR.columns)
        df = df.drop(columns=overlap_cols)
        df = df.join(PSR)
        df['PPSR'] = df.PP
        df['PPR1'] = df.R1
        df['PPS1'] = df.S1
        df['PPR2'] = df.R2
        df['PPS2'] = df.S2
        df['PPR3'] = df.R3
        df['PPS3'] = df.S3
        return df
    except Exception as e:
        print(f"[extend.PPSR] error: {e}; columns={list(df.columns)}")
        traceback.print_exc()
        return df


# Stochastic oscillator %K
# ---- join 族（2026-11-01 入库改造：列名规范去空格/斜杠/%，签名统一 (df,p)，赋值式产出） ----

@factor_node(family='SOK', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['SOK', 'SOD'],
             lookback=lambda p: 3 * _p1(p, 14))
def STO(df, p):
    nK, nD, nS = _params(p, [14, 3, 1])
    SOk = (df['close'] - df['low'].rolling(nK).min()) / (df['high'].rolling(nK).max() - df['low'].rolling(nK).min())
    SOd = SOk.rolling(window=nD, center=False).mean()
    df['SOK'] = SOk.rolling(window=nS, center=False).mean()
    df['SOD'] = SOd.rolling(window=nS, center=False).mean()
    return df


@factor_node(family='MassIndex', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['MassIndex'],
             lookback=lambda p: 9 + 9 + 25)
def MassI(df, p):
    Range = df['high'] - df['low']
    EX1 = Range.ewm(span=9, min_periods=8).mean()
    EX2 = EX1.ewm(span=9, min_periods=8).mean()
    Mass = EX1 / EX2
    df['MassIndex'] = Mass.rolling(25).sum()
    return df


@factor_node(family='Vortex', kind='ts',
             inputs=lambda p: ['high', 'low', 'close'], outputs=lambda p: ['Vortex'],
             lookback=lambda p: _p1(p, 14))
def Vortex(df, p):
    n = _p1(p, 14)
    high = df['high'].reset_index(drop=True)
    low = df['low'].reset_index(drop=True)
    close = df['close'].reset_index(drop=True)
    m = len(df)
    TR, VM = [0.0], [0.0]
    for i in range(m - 1):
        TR.append(max(high.iloc[i + 1], close.iloc[i]) - min(low.iloc[i + 1], close.iloc[i]))
        VM.append(abs(high.iloc[i + 1] - low.iloc[i]) - abs(low.iloc[i + 1] - high.iloc[i]))
    VI = pd.Series(VM).rolling(n).sum() / pd.Series(TR).rolling(n).sum()
    VI.index = df.index
    df['Vortex'] = VI
    return df


@factor_node(family='KST', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['KST'],
             lookback=lambda p: 30 * 4)
def KST(df, p):
    r1, r2, r3, r4, n1, n2, n3, n4 = _params(p, [10, 15, 20, 30, 10, 10, 10, 15])
    c = df['close']
    ROC1 = c.diff(r1 - 1) / c.shift(r1 - 1)
    ROC2 = c.diff(r2 - 1) / c.shift(r2 - 1)
    ROC3 = c.diff(r3 - 1) / c.shift(r3 - 1)
    ROC4 = c.diff(r4 - 1) / c.shift(r4 - 1)
    df['KST'] = (ROC1.rolling(n1).sum() + ROC2.rolling(n2).sum() * 2 +
                 ROC3.rolling(n3).sum() * 3 + ROC4.rolling(n4).sum() * 4)
    return df


@factor_node(family='TSI', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TSI'],
             lookback=lambda p: _p1(p, 25) * 3)
def TSI(df, p):
    r, s = _params(p, [25, 13])
    M = pd.Series(df['close'].diff(1))
    aM = abs(M)
    EMA1 = M.ewm(span=r, min_periods=r - 1).mean()
    aEMA1 = aM.ewm(span=r, min_periods=r - 1).mean()
    EMA2 = EMA1.ewm(span=s, min_periods=s - 1).mean()
    aEMA2 = aEMA1.ewm(span=s, min_periods=s - 1).mean()
    df['TSI'] = EMA2 / aEMA2
    return df


@factor_node(family='AccDist', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'volume'], outputs=lambda p: ['AccDist'],
             lookback=lambda p: _p1(p, 10))
def ACCDIST(df, p):
    n = _p1(p, 10)
    ad = (2 * df['close'] - df['high'] - df['low']) / (df['high'] - df['low']) * df['volume']
    df['AccDist'] = ad.diff(n - 1) / ad.shift(n - 1)
    return df


@factor_node(family='Force', kind='ts',
             inputs=lambda p: ['close', 'volume'], outputs=lambda p: ['Force'],
             lookback=lambda p: _p1(p, 10))
def FORCE(df, p):
    n = _p1(p, 10)
    df['Force'] = df['close'].diff(n) * df['volume'].diff(n)
    return df


@factor_node(family='Copp', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['Copp'],
             lookback=lambda p: int(_p1(p, 10) * 14 / 10))
def COPP(df, p):
    n = _p1(p, 10)
    ROC1 = df['close'].diff(int(n * 11 / 10) - 1) / df['close'].shift(int(n * 11 / 10) - 1)
    ROC2 = df['close'].diff(int(n * 14 / 10) - 1) / df['close'].shift(int(n * 14 / 10) - 1)
    df['Copp'] = (ROC1 + ROC2).ewm(span=n, min_periods=n).mean()
    return df


@factor_node(family='KelCh', kind='ts',
             inputs=lambda p: ['high', 'low', 'close'],
             outputs=lambda p: ['KelChM', 'KelChU', 'KelChD'],
             lookback=lambda p: _p1(p, 10))
def KELCH(df, p):
    n = _p1(p, 10)
    df['KelChM'] = ((df['high'] + df['low'] + df['close']) / 3).rolling(n).mean()
    df['KelChU'] = ((4 * df['high'] - 2 * df['low'] + df['close']) / 3).rolling(n).mean()
    df['KelChD'] = ((-2 * df['high'] + 4 * df['low'] + df['close']) / 3).rolling(n).mean()
    return df


# Ease of Movement（产出列名沿用历史 'EMO'——名单 EMO_0 与已入库 pkl 兼容，勿改）
@factor_node(family='EMO', kind='ts',
             inputs=lambda p: ['high', 'low', 'volume'], outputs=lambda p: ['EMO'],
             lookback=lambda p: (int(p[1]) if len(p) > 1 else 10) + 1)
def EOM(df, p):
    if len(p) < 2:
        p = [p[0], 10]  # 缺省窗口 10（原代码 len(p)==2 时覆盖窗口为 10 系笔误，单参则 IndexError）
    EoM = (df['high'].diff(1) + df['low'].diff(1)) * (df['high'] - df['low']) / (2 * df['volume'])
    Eom_ma = pd.Series(EoM.rolling(p[1]).mean(), name='EoM_' + str(p[1]))
    df['EMO'] = Eom_ma
    return df


# Donchian Channel
@factor_node(family='DONCH', kind='ts', note='签名(low,high,n)非引擎可直接调用，登记备将来适配',
             inputs=lambda p: ['low', 'high'], outputs=lambda p: ['DONCH_L', 'DONCH_H'],
             lookback=lambda p: int(p[1]) if len(p) > 1 else 20)
def DONCH(low, high, timeperiod: int = 20):
    if len(high) != len(low):
        return [], []
    dc_low = []
    dc_high = []
    for i in range(0, len(high)):
        if i < timeperiod - 1:
            dc_low.append(np.nan)
            dc_high.append(np.nan)
        else:
            # 原 .ix[a:b] 为标签切片含端点（窗口 20 根含当前 bar）——iloc 为位置切片不含端点，
            # 故右端 +1 保持原语义（首个有效值在第 19 个下标，预热 19 位）
            min_list = low.iloc[i - (timeperiod - 1): i + 1]
            max_list = high.iloc[i - (timeperiod - 1): i + 1]
            if len(min_list) == 0 or len(max_list) == 0:
                dc_low.append(np.nan)
                dc_high.append(np.nan)
            else:
                dc_low.append(min(min_list))
                dc_high.append(max(max_list))
    return dc_low, dc_high
