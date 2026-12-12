import talib as ta

from finhack.factor.default.nodeRegistry import factor_node
import numpy as np


@factor_node(family='BBANDS', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['UPPER', 'MIDDLE', 'LOWER'],
             lookback=lambda p: 270)
def BBANDS(df,p):
        if len(p)<=2:
            p=[p,90]
            
        #print(p)
        df['UPPER'], df['MIDDLE'], df['LOWER'] = ta.BBANDS(df['close'], timeperiod=p[1], nbdevup=2, nbdevdn=2, matype=0)
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='DEMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['DEMA'],
             lookback=lambda p: 270)
def DEMA(df,p):
        if len(p)<=2:
            p=[p,90]
        df['DEMA']=ta.DEMA(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='EMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['EMA'],
             lookback=lambda p: 270)
def EMA(df,p):
        if len(p)<=2:
            p=[p,90]
        df['EMA'] =ta.EMA(df['close'], p[1])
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
        if len(p)<=2:
            p=[p,90]
        df['MA']=ta.MA(df['close'], p[1])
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
        if len(p)<=2:
            p=[p,90]
        df['MIDPOINT']  = ta.MIDPOINT(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MIDPRICE', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['MIDPRICE'],
             lookback=lambda p: 270)
def MIDPRICE(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MIDPRICE']  = ta.MIDPRICE(df['high'], df['low'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SAR', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['SAR'],
             lookback=lambda p: 270)
def SAR(df,p):
        if len(p)<=2:
            p=[p,0,0]
        df['SAR']=ta.SAR(df['high'], df['low'], acceleration=p[1], maximum=p[2])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SAREXT', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['SAREXT'],
             lookback=lambda p: 270)
def SAREXT(df,p):
        if len(p)<=2:
            p=[p,0,0,0]
        df['SAREXT']=ta.SAREXT(df['high'], df['low'], p[1], p[2], p[3])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='SMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['SMA'],
             lookback=lambda p: 270)
def SMA(df,p):
        if len(p)<=2:
            p=[p,90]
        df['SMA']=ta.SMA(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='T3', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['T3'],
             lookback=lambda p: 270)
def T3(df,p):
        if len(p)<=2:
            p=[p,90]
        df['T3'] =ta.T3(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TEMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TEMA'],
             lookback=lambda p: 270)
def TEMA(df,p):
        if len(p)<=2:
            p=[p,90]
        df['TEMA']=ta.TEMA(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TRIMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TRIMA'],
             lookback=lambda p: 270)
def TRIMA(df,p):
        if len(p)<=2:
            p=[p,90]
        df['TRIMA'] =ta.TRIMA(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='WMA', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['WMA'],
             lookback=lambda p: 270)
def WMA(df,p):
        if len(p)<=2:
            p=[p,90]
        df['WMA']=ta.WMA(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ADX', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['ADX'],
             lookback=lambda p: 270)
def ADX(df,p):
        if len(p)<=2:
            p=[p,90]
        df['ADX']=ta.ADX(df['high'], df['low'], df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ADXR', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['ADXR'],
             lookback=lambda p: 270)
def ADXR(df,p):
        if len(p)<=2:
            p=[p,90]
        df['ADXR']=ta.ADXR(df['high'], df['low'], df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='APO', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['APO'],
             lookback=lambda p: 270)
def APO(df,p):
        if len(p)<=2:
            p=[p,30,90]
        df['APO']=ta.APO(df['close'], p[1], p[2])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='AROON', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['AROONDOWN', 'ARRONUP'],  # 源码列名 ARRONUP 系历史 typo，名单已按 typo 收录，保持兼容
             lookback=lambda p: 270)
def AROON(df,p):
        if len(p)<=2:
            p=[p,90]
        df['AROONDOWN'], df['ARRONUP'] = ta.AROON(df['high'], df['low'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='AROONOSC', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['AROONOSC'],
             lookback=lambda p: 270)
def AROONOSC(df,p):
        if len(p)<=2:
            p=[p,90]
        df['AROONOSC']     = ta.AROONOSC(df['high'], df['low'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='BOP', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'open'], outputs=lambda p: ['BOP'],
             lookback=None)
def BOP(df,p):
        if len(p)<=2:
            p=[p,90]
        df['BOP']=ta.BOP(df['open'], df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='CCI', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['CCI'],
             lookback=lambda p: 270)
def CCI(df,p):
        if len(p)<=2:
            p=[p,90]
        df['CCI']=ta.CCI(df['high'], df['low'], df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='CMO', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['CMO'],
             lookback=lambda p: 270)
def CMO(df,p):
        if len(p)<=2:
            p=[p,90]
        df['CMO']=ta.CMO(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='DX', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['DX'],
             lookback=lambda p: 270)
def DX(df,p):
        if len(p)<=2:
            p=[p,90]
        df['DX'] =ta.DX(df['high'], df['low'], df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MACD', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MACD', 'MACDSIGNAL', 'MACDHIST'],
             lookback=lambda p: 270)
def MACD(df,p):
        if len(p)<=2:
            p=[p,12,26,9]
        df['MACD'], df['MACDSIGNAL'], df['MACDHIST'] = ta.MACD(df['close'], fastperiod=p[1], slowperiod=p[2], signalperiod=p[3])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MACDEXT', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MACDX', 'MACDSIGNALX', 'MACDHISTX'],
             lookback=lambda p: 270)
def MACDEXT(df,p):
        if len(p)<=2:
            p=[p,12,26,9]
        df['MACDX'], df['MACDSIGNALX'], df['MACDHISTX'] = ta.MACDEXT(df['close'], fastperiod=p[1], slowperiod=p[2], signalperiod=p[3])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MACDFIX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MACDFIX', 'MACDSIGNALFIX', 'MACDHISTFIX'],
             lookback=lambda p: 270)
def MACDFIX(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MACDFIX'], df['MACDSIGNALFIX'], df['MACDHISTFIX'] = ta.MACDFIX(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MFI', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'volume'], outputs=lambda p: ['MFI'],
             lookback=lambda p: 270)
def MFI(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MFI']=ta.MFI(df['high'], df['low'], df['close'], df['volume'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MINUSDI', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['MINUSDI'],
             lookback=lambda p: 270)
def MINUS_DI(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MINUSDI']     = ta.MINUS_DI(df['high'], df['low'], df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MINUSDM', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['MINUSDM'],
             lookback=lambda p: 270)
def MINUS_DM(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MINUSDM']     = ta.MINUS_DM(df['high'], df['low'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MOM', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MOM'],
             lookback=lambda p: 270)
def MOM(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MOM']=ta.MOM(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='PLUSDI', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['PLUSDI'],
             lookback=lambda p: 270)
def PLUS_DI(df,p):
        if len(p)<=2:
            p=[p,90]
        df['PLUSDI']      = ta.PLUS_DI(df['high'], df['low'], df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='PLUSDM', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['PLUSDM'],
             lookback=lambda p: 270)
def PLUS_DM(df,p):
        if len(p)<=2:
            p=[p,90]
        df['PLUSDM']      = ta.PLUS_DM(df['high'], df['low'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='PPO', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['PPO'],
             lookback=lambda p: 270)
def PPO(df,p):
        if len(p)<=2:
            p=[p,30,90]
        df['PPO']=ta.PPO(df['close'], p[1], p[2])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ROC', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['ROC'],
             lookback=lambda p: 270)
def ROC(df,p):
        if len(p)<=2:
            p=[p,90]
        df['ROC']=ta.ROC(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ROCR', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['ROCR'],
             lookback=lambda p: 270)
def ROCR(df,p):
        if len(p)<=2:
            p=[p,90]
        df['ROCR']=ta.ROCR(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ROCR100', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['ROCR100'],
             lookback=lambda p: 270)
def ROCR100(df,p):
        if len(p)<=2:
            p=[p,90]
        df['ROCR100']      = ta.ROCR100(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='RSI', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['RSI'],
             lookback=lambda p: 270)
def RSI(df,p):
        if len(p)<=2:
            p=[p,90]
        df['RSI']=ta.RSI(df['close'],p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='STOCH', kind='ts',
             inputs=lambda p: ['high', 'low', 'close'], outputs=lambda p: ['SLOWK', 'SLOWD'],
             lookback=lambda p: 270)
def STOCH(df,p):
        if len(p)<=2:
            p=[p,90]
        df['SLOWK'], df['SLOWD'] = ta.STOCH(df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='STOCHF', kind='ts',
             inputs=lambda p: ['high', 'low', 'close'], outputs=lambda p: ['FASTK', 'FASTD'],
             lookback=lambda p: 270)
def STOCHF(df,p):
        if len(p)<=2:
            p=[p,90]
        df['FASTK'], df['FASTD'] = ta.STOCHF(df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='STOCHRSI', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['FASTKRSI', 'FASTDRSI'],
             lookback=lambda p: 270)
def STOCHRSI(df,p):
        if len(p)<=2:
            p=[p,90]
        df['FASTKRSI'], df['FASTDRSI'] = ta.STOCHRSI(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TRIX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TRIX'],
             lookback=lambda p: 270)
def TRIX(df,p):
        if len(p)<=2:
            p=[p,90]
        df['TRIX']=ta.TRIX(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ULTOSC', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['ULTOSC'],
             lookback=None)
def ULTOSC(df,p):
        if len(p)<=2:
            p=[p,90]
        df['ULTOSC']=ta.ULTOSC(df['high'], df['low'], df['close'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='WILLR', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['WILLR'],
             lookback=lambda p: 270)
def WILLR(df,p):
        if len(p)<=2:
            p=[p,90]
        df['WILLR'] =ta.WILLR(df['high'], df['low'], df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='AD', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'volume'], outputs=lambda p: ['AD'],
             lookback=None)
def AD(df,p):
        if len(p)<=2:
            p=[p,90]
        df['AD'] =ta.AD(df['high'], df['low'], df['close'], df['volume'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ADOSC', kind='ts',
             inputs=lambda p: ['close', 'high', 'low', 'volume'], outputs=lambda p: ['ADOSC'],
             lookback=None)
def ADOSC(df,p):
        if len(p)<=2:
            p=[p,90]
        df['ADOSC'] =ta.ADOSC(df['high'], df['low'], df['close'], df['volume'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='OBV', kind='ts',
             inputs=lambda p: ['close', 'volume'], outputs=lambda p: ['OBV'],
             lookback=None)
def OBV(df,p):
        if len(p)<=2:
            p=[p,90]
        df['OBV']=ta.OBV(df['close'], df['volume'])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='ATR', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['ATR'],
             lookback=lambda p: 270)
def ATR(df,p):
        if len(p)<=2:
            p=[p,90]
        df['ATR']=ta.ATR(df['high'], df['low'], df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='NATR', kind='ts',
             inputs=lambda p: ['close', 'high', 'low'], outputs=lambda p: ['NATR'],
             lookback=lambda p: 270)
def NATR(df,p):
        if len(p)<=2:
            p=[p,90]
        df['NATR']=ta.NATR(df['high'], df['low'], df['close'], p[1])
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
        if len(p)<=2:
            p=[p,90]
        df['BETA']=ta.BETA(df['high'], df['low'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='CORREL', kind='ts',
             inputs=lambda p: ['high', 'low'], outputs=lambda p: ['CORREL'],
             lookback=lambda p: 270)
def CORREL(df,p):
        if len(p)<=2:
            p=[p,90]
        df['CORREL']=ta.CORREL(df['high'], df['low'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LINEARREG', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LINEARREG'],
             lookback=lambda p: 270)
def LINEARREG(df,p):
        if len(p)<=2:
            p=[p,90]
        df['LINEARREG']    = ta.LINEARREG(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LINEARREGANGLE', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LINEARREGANGLE'],
             lookback=lambda p: 270)
def LINEARREG_ANGLE(df,p):
        if len(p)<=2:
            p=[p,90]
        df['LINEARREGANGLE'] = ta.LINEARREG_ANGLE(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LINEARREGINTERCEPT', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LINEARREGINTERCEPT'],
             lookback=lambda p: 270)
def LINEARREG_INTERCEPT(df,p):
        if len(p)<=2:
            p=[p,90]
        df['LINEARREGINTERCEPT'] = ta.LINEARREG_INTERCEPT(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='LINEARREGSLOPE', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['LINEARREGSLOPE'],
             lookback=lambda p: 270)
def LINEARREG_SLOPE(df,p):
        if len(p)<=2:
            p=[p,90]
        df['LINEARREGSLOPE'] = ta.LINEARREG_SLOPE(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='STDDEV', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['STDDEV'],
             lookback=lambda p: 270)
def STDDEV(df,p):
        #print(p)
        if len(p)<=2:
            p=[p,90]
        df['STDDEV']=ta.STDDEV(df['close'], p[1], 1)
        
        #print(df)
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='TSF', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['TSF'],
             lookback=lambda p: 270)
def TSF(df,p):
        if len(p)<=2:
            p=[p,90]
        df['TSF']=ta.TSF(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='VAR', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['VAR'],
             lookback=lambda p: 270)
def VAR(df,p):
        if len(p)<=2:
            p=[p,90]
        df['VAR']=ta.VAR(df['close'], p[1], 1)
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
        if len(p)<=2:
            p=[p,90]
        df['MAX']=ta.MAX(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MAXINDEX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MAXINDEX'],
             lookback=lambda p: 270)
def MAXINDEX(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MAXINDEX']     = ta.MAXINDEX(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MIN', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MIN'],
             lookback=lambda p: 270)
def MIN(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MIN']=ta.MIN(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MININDEX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MININDEX'],
             lookback=lambda p: 270)
def MININDEX(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MININDEX']     = ta.MININDEX(df['close'], p[1])
        df = df.replace([np.inf, -np.inf], np.nan) 
        return df

@factor_node(family='MINMAXINDEX', kind='ts',
             inputs=lambda p: ['close'], outputs=lambda p: ['MINIDX', 'MAXIDX'],
             lookback=lambda p: 270)
def MINMAXINDEX(df,p):
        if len(p)<=2:
            p=[p,90]
        df['MINIDX'], df['MAXIDX'] = ta.MINMAXINDEX(df['close'], p[1])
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
        if len(p)<=2:
            p=[p,90]
        df['SUM']=ta.SUM(df['close'], p[1])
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



