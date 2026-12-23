from finhack.library.config import Config
from finhack.library.db import DB
from finhack.market.astock.astock import AStock
import time
import hashlib
import pandas as pd
import os
import re
import datetime
import warnings
import numpy as np
from functools import lru_cache
from importlib import import_module
from pandarallel import pandarallel
import finhack.library.log as Log
from finhack.factor.default.factorManager import factorManager
from finhack.factor.default.alphaEngine import alphaEngine
# 【2026-12-22 净室走查 B9】indicatorCompute 已在 12 月初重构为 indicatorEngine（批量接口），这个顶层 import 让整个模块
# 在任何环境都 import 失败——/api/indicator_precheck 因此恒为「预检不可用」（生产同样）。只有 checkIndicatorsType
# 真正用到它，改为用到时再取（见 _indicator_compute）；checkIndicatorsChange 本身只依赖 factorManager。
from concurrent.futures import ThreadPoolExecutor,ProcessPoolExecutor, wait, ALL_COMPLETED
from runtime.constant import *
warnings.simplefilter(action='ignore', category=pd.errors.PerformanceWarning)

class preCheck():

    @staticmethod
    def _indicator_compute():
        """按单股重算做类型校验要用的旧接口；模块已下线时给出人话，而不是 import 整个 preCheck 就崩。"""
        import importlib
        try:
            return importlib.import_module('finhack.factor.default.indicatorCompute')   # 按模块名导入：不存在时是 ModuleNotFoundError
        except ModuleNotFoundError as e:
            raise ModuleNotFoundError(
                '单股重算校验用的 finhack.factor.default.indicatorCompute 已在 2026-12 重构中移到 indicatorEngine（只保留批量接口），'
                'preCheck.checkIndicatorsType 暂不可用；指标函数变动检测（checkIndicatorsChange）不受影响') from e
    
    @staticmethod
    def _db_ready():
        """框架库（db.conf [finhack]）现在能不能用：探一条 select 1；配置缺失 / 连不上 / 抛异常都算不可用。"""
        try:
            return DB.select_to_df('select 1', 'finhack') is not None
        except Exception:  # noqa: BLE001
            return False

    @staticmethod
    def _db_exec(sql):
        """执行写 SQL：成功返回 True，出错 / 拿不到写锁返回 None。
        【2026-12-23 修 B9 自己引入的回归】原来写的是 `return DB.exec(sql, 'finhack')`——DB.exec 按设计恒返回 None
        （成功、出错、锁超时在返回值上分不出来），于是 checkIndicatorsChange 里「返回 None 就当写失败」的判断
        在每次真正写入时都成立：变了 / 新增的指标写进了 factors_list，却一个都不报（生产实测：写 23 行、接口回空清单）。
        改用带成败的 DB.exec_ok。"""
        try:
            return True if DB.exec_ok(sql, 'finhack') else None
        except Exception:  # noqa: BLE001
            return None

    @staticmethod
    def _db_query(sql):
        try:
            return DB.select_to_df(sql, 'finhack')
        except Exception:  # noqa: BLE001
            return None

    @staticmethod
    def _sql_str(value):
        """SQL 字符串字面量，写成各库都认的形式：单引号写成两个，换行原样保留。
        【2026-12-23】原来是 MySQL 的 `\\'`、`\\n` 转义——SQLite 不认反斜杠转义，而指标代码里到处是 df['xxx'] 的单引号，
        框架库用 sqlite 时 INSERT 全是语法错误。MySQL 默认模式下两种写法存进去的值相同。"""
        return "'" + str(value).replace("'", "''") + "'"

    @staticmethod
    def _exact_factor_row(cols, factor_name):
        """按因子名精确取一行（区分大小写），返回只含 cols 的 DataFrame；库里没有就是空表，查询失败返回 None。
        【2026-12-23】原来写的是 `where BINARY factor_name="x"`：BINARY 是 MySQL 的运算符，SQLite 上是语法错误——
        框架库用 sqlite 时预检在第一个因子处就当成「库不可用」，一行都不写。改成各库都认的等值查询，再在 Python 里
        按原名精确筛（MySQL 默认排序规则不区分大小写，查 'DOJI' 会连带查到 'doji'）。"""
        df = preCheck._db_query('select factor_name, %s from factors_list where factor_name=%s'
                                % (', '.join(cols), preCheck._sql_str(factor_name)))
        if df is None:
            return None
        if df.empty or 'factor_name' not in df.columns:        # 适配器对 0 行结果不带回列名：统一成带列名的空表
            return pd.DataFrame(columns=list(cols))
        hit = df[df['factor_name'] == factor_name]
        return hit[list(cols)].reset_index(drop=True)

    def beforeCheck():
        DB.exec('update finhack.factors_list set status="checking"','finhack')
        pass
    
    def afterCheck():
        DB.exec('update finhack.factors_list set status="deleted" where status="checking"','finhack')  
        pass
    
    #检查全部因子有效性
    def checkAllFactors():
        print("checkAllFactors---Start---")
        preCheck.beforeCheck()
        check_list=preCheck.checkIndicatorsChange()
        
        if len(check_list)>0:
            preCheck.checkIndicatorsType(check_list)
        preCheck.checkAlphas()
        preCheck.afterCheck()    
        print("checkAllFactors--End---")
        return check_list
    



    
    def checkIndicatorsChange():
        """指标函数变动检测（dashboard 指标管理页保存前调用）：把指标库里的函数文本做个 md5，与 factors_list 里
        上次记录比对，返回「变了 / 新增 / 还没复核」的因子名清单。只报告，不改指标文件。
        【2026-12-22 净室走查 B9】① 文件遍历改为 factorManager.iter_indicator_files()（指标库按市场 / 频率分目录后，
        原来 os.listdir 一跑就 IsADirectoryError）；② SQL 去掉写死的库名（B153 同一规则）；③ 框架库连不上时给出
        一句说明并返回空清单，不抛。"""
        from finhack.library.schema import ensure_structure_tables
        ensure_structure_tables(only=['factors_list'])          # 【B146】自建 MySQL 没导表结构时先补建，下面的查重 / 写入才不会 1146
        print("检测因子函数变动---Start---")
        check_list=[]
        try:
            all_factors = factorManager.getIndicatorsList()
        except Exception as e:  # noqa: BLE001
            print(f"检测因子函数变动---失败：读指标库出错：{e}")
            return []
        # 框架库不可用就别往下走了：下面每个命中都要写 / 查一次库，连不上时几百次重试要跑好分钟级
        if not preCheck._db_ready():
            print("检测因子函数变动---框架库（db.conf [finhack]）不可用，本次不做变动检测（见上面的数据库错误）")
            return []
        db_ok = True
        for factor_name in all_factors:
            find=False
            factor=factor_name.split('_')
            factor_filed=factor[0]
            return_fileds=[]
            for indicators, filepath in factorManager.iter_indicator_files():
                if find:
                    continue
                function_name=''
                code=''
                return_fileds=[]
                with open(filepath) as filecontent:
                    for line in filecontent:
                        #提取当前函数名
                        if('def ' in line):
                            function_name=line.split('def ')
                            function_name=function_name[1]
                            function_name=function_name.split('(')
                            function_name=function_name[0]
                            function_name=function_name.strip()
                            code=line
                        else:
                            code=code+"\n"+line

                        left=line.split('=')
                        left=left[0]

                        pattern = re.compile(r"df\[\'([A-Za-z0-9_\-]*?)\'\]")   # 查找数字
                        flist = pattern.findall(left)
                        return_fileds=return_fileds+flist

                        if("df['"+factor_filed+"_") in left or ("df['"+factor_filed+"']") in left:
                            find=True
                            preCheck._db_exec('update factors_list set status="acvivate" where factor_name=%s' % preCheck._sql_str(factor_name))   # 旧状态字段，拼写沿用（factorAnalyzer 同）
                        if 'return ' in  line:
                            if find:
                                old_md5=preCheck._exact_factor_row(['md5'], factor_name)
                                if old_md5 is None:
                                    db_ok = False
                                    break
                                now=time.strftime('%Y-%m-%d %H:%M:%S',time.localtime(time.time()))
                                hashstr="%s%s%s%s%s" % (factor_name,indicators,function_name,code,",".join(return_fileds))
                                md5=hashlib.md5(hashstr.encode(encoding='utf-8')).hexdigest()
                                if old_md5.empty:
                                    insertsql="INSERT INTO `factors_list`(`factor_name`, `indicators`, `func_name`, `code`, `return_fileds`, `md5`) \
                                        VALUES (%s, %s, %s, %s, %s, %s)" % tuple(
                                        preCheck._sql_str(v) for v in (factor_name, indicators, function_name, code, ",".join(return_fileds), md5))
                                    if preCheck._db_exec(insertsql) is None:
                                        db_ok = False
                                    else:
                                        check_list.append(factor_name)
                                elif old_md5.md5.tolist()[0]!=md5:
                                    updatesql="update factors_list set indicators=%s,func_name=%s,code=%s,return_fileds=%s,md5=%s,check_type=0,updated_at=%s,status='acvivate' \
                                        where factor_name=%s" % tuple(
                                        preCheck._sql_str(v) for v in (indicators, function_name, code, ",".join(return_fileds), md5, now, factor_name))
                                    if preCheck._db_exec(updatesql) is None:
                                        db_ok = False
                                    else:
                                        check_list.append(factor_name)
                                break
        if not db_ok:
            print("检测因子函数变动---框架库（db.conf [finhack]）不可用，变动记录没有写入；见上面的数据库错误")
            return check_list
        uncheck=preCheck._db_query("select factor_name from factors_list where factor_name not like 'alpha%'  and check_type=0")
        if uncheck is None:
            uncheck = []
        print("检测因子函数变动---End---")

        try:                                   # 第二次调用时 factors_list 里已有记录：uncheck 是 DataFrame，不能直接 not
            uncheck_names = [] if (uncheck is None or uncheck.empty) else uncheck['factor_name'].tolist()
        except Exception:  # noqa: BLE001
            uncheck_names = []
        # 【2026-12-23】一个因子只报一次：刚新增 / 变化的行 check_type 就是 0，会同时出现在「未复核」里——
        # 原来首调把每个新因子报两遍（361 个新因子返回 722 项）。
        out, seen = [], set()
        for n in check_list + uncheck_names:
            if n not in seen:
                seen.add(n)
                out.append(n)
        return out


    #检查计算类型
    def checkIndicatorsType(check_list):
        if check_list==[]:
            return True
        indicatorCompute = preCheck._indicator_compute()
        ts_code='000001.sz'
        print('检查指标计算类型---Start---')
        print("check_list:"+str(check_list))
        df_all=AStock.getStockDailyPriceByCode(ts_code,where='',startdate='20150619',enddate='20200805',fq='hfq')

        
        #print(df_all)
        
        
        
        
        df_250=AStock.getStockDailyPriceByCode(ts_code,where='',startdate='20180619',enddate='20200805',fq='hfq')
        df_250e=df_250.copy()
        
 
       
        daterange=df_250e['trade_date'].tolist()        

        
        #四种计算类型，直接计算全部，逐日计算全部，直接计算250日数据，逐日计算250日数据
        #首先比对直接计算250日数据和逐日计算250日数据，匹配【直接】还是【逐日】类型
        #然后比对直接计算全部数据，和直接计算250日数据，匹配是【全部】还是【250】类型
        
        
        factors250e=None
        factors250=None
        factorsAll=None
        factorsAlle=None

 
        
        e250=[]
        n=0
        for date in daterange:

            df_tmp=df_250e[(df_250e.trade_date>=daterange[0]) & (df_250e.trade_date<=date)].copy()
            factor_tmp=indicatorCompute.computeListByStock(ts_code=ts_code,df_price=df_tmp,check=True,factor_list=check_list,pure=False,save=False,db='tushare')
            if 'None' in str(type(factor_tmp)) or len(factor_tmp)==0:
                continue
            # print(factor_tmp)
            # print(1111111)
            #pd.set_option('display.max_columns',1000) 
            e250.append(factor_tmp.tail(1))
            n=n+1
            
 
 
       
        #exit()
 
        factors250e=pd.concat(e250,ignore_index=False)
        #factors250e = factors250e.drop(labels='index', axis=1)
        factors250e=factors250e.tail(250)
        factors250e=factors250e.reset_index(drop=True) 
        factors250e=factors250e.fillna(0)
        #print(factors250e)
        
        #  print(df_250)
        #  print()
       
        factors250=indicatorCompute.computeListByStock(ts_code,list_name='all',df_price=df_250,check=True,factor_list=check_list,pure=False,save=False,db='tushare')
        factors250=factors250.tail(len(factors250e))
        #factors250=factors250.drop(labels='index', axis=1)
        factors250=factors250.reset_index(drop=True) 
        factors250=factors250.fillna(0)
        #print(factors250)
        
        factorsAll=indicatorCompute.computeListByStock(ts_code,list_name='all',df_price=df_all,check=True,factor_list=check_list,pure=False,save=False,db='tushare')
        factorsAll=factorsAll.tail(len(factors250e))
        #factorsAll=factorsAll.drop(labels='index', axis=1)
        factorsAll=factorsAll.reset_index(drop=True) 
        factorsAll=factorsAll.fillna(0)
        #print(factorsAll)


        for factor in factorsAll.columns.tolist():
            ftype=""
            factor_name=factor.split('_')[0]
            if factors250[factor].tolist()==factors250e[factor].tolist():
                ftype='d' #direct
            else:
                ftype='e' #each
            if factors250[factor].tolist()==factors250e[factor].tolist():
                ftype=ftype+'s' #small
            else:
                ftype=ftype+'a' #all
                
            
            
            desc=factorsAll[factor].describe()
            if factorsAll[factor].isnull().all():
                ftype=ftype+'2' 
            elif 'unique' in desc.keys():
                if  desc['unique']==1:
                    ftype=ftype+'5'   
                else:
                    ftype=ftype+'1'
            elif desc['max']==desc['min']:
                if desc['max']==0:
                    ftype=ftype+'4' 
                else:
                    ftype=ftype+'6'
            else:
                ftype=ftype+'1'  
            ftype=ftype.replace("ds","1")
            ftype=ftype.replace("da","2")
            ftype=ftype.replace("es","3")
            ftype=ftype.replace("ea","4")
            print("------{%s,%s}-----" % (ftype,factor_name))
            updatesql="update finhack.factors_list set check_type=%s,status='acvivate' where factor_name='%s'"  % (ftype,factor_name)
            DB.exec(updatesql,'finhack')   
                
 
        print('检查指标计算类型---End---')
        pass
    
    
    def checkConflict():
        pass
    
    
    
    
    
    #check_type=compute_type+error_type
    #compute_type ds=1,da=2,es=3,ea=4
    #error_type ok=1,nan=2,inf=3,0=4,false=5
    def getFactorCheckType(factor_name, indicators, func_name, code, return_fileds):
        from finhack.library.schema import ensure_structure_tables
        ensure_structure_tables(only=['factors_list'])          # 【B146】
        old_md5=preCheck._exact_factor_row(['md5'], factor_name)
        if old_md5 is None:            # 查不到库：没法判断新旧，按「没记录」处理不了，直接当需要复核
            return 0
        now=time.strftime('%Y-%m-%d %H:%M:%S',time.localtime(time.time()))
        hashstr="%s%s%s%s%s" % (factor_name,indicators,func_name,code,",".join(return_fileds))
        md5=hashlib.md5(hashstr.encode(encoding='utf-8')).hexdigest()
        #新增
        if old_md5.empty:
            insertsql="INSERT INTO `factors_list`(`factor_name`, `indicators`, `func_name`, `code`, `return_fileds`, `md5`) \
            VALUES ('%s', '%s', '%s', '%s', '%s', '%s')"  % (factor_name,indicators,func_name,code.replace("'" , "\\'").replace("\n" , "\\n"),",".join(return_fileds),md5)
            print(insertsql)
            DB.exec(insertsql,'finhack')
            compute_type=0
            return 0
        #变化
        elif old_md5.md5.tolist()[0]!=md5:
            updatesql="update finhack.factors_list set indicators='%s',func_name='%s',code='%s',return_fileds='%s',md5='%s',updated_at='%s',check_type=0,status='acvivate' \
                where factor_name='%s'"  % (indicators,func_name,code.replace("'" , "\\'").replace("\n" , "\\n"),",".join(return_fileds),md5,now,factor_name)
            DB.exec(updatesql,'finhack')
            print(factor_name+md5)     
            compute_type=0
            return 0
        #不变
        else:
            check_type=preCheck._exact_factor_row(['check_type'], factor_name)
        DB.exec('update finhack.factors_list set status="acvivate" where factor_name="%s"' % (factor_name),'finhack')   
        return check_type['check_type'].tolist()[0]
            
        
 

    
    
    #检测某个alpha是否有效
    def checkAlpha(listname,alphaname,alpha):
        try:
            #
            ftype=preCheck.getFactorCheckType(factor_name=alphaname, indicators=listname, func_name=alphaname, code=alpha, return_fileds=[alphaname])
            if int(ftype)<10 or int(ftype)==77:
                print("checking "+alphaname)
                check_stock=['000001.SZ','000002.SZ','000004.SZ','000005.SZ','000006.SZ','000007.SZ','000008.SZ','000009.SZ','000010.SZ','000011.SZ']

                col_list=alphaEngine.get_col_list(alpha)
                # price_all=AStock.getStockDailyPrice(check_stock,where='',startdate='20150619',enddate='20200805',fq='hfq')
                # price_all=price_all.set_index(['ts_code','trade_date'])
                price_all=factorManager.getFactors(factor_list=col_list)
                price_all=price_all.reset_index() 
                #以前这里检测的是alpha101和alpha191，全是olhc数据，直接用price即可，现在改成自定义alpha，就必须读取原始数据了，速度会慢
               
                # print(price_all)
                price_all = price_all[price_all['ts_code'].isin(check_stock)]
                price_250=price_all[price_all['trade_date']>='20180619']
                price_250=price_250[price_250['trade_date']<='20200805']
                price_all=price_all.set_index(['ts_code','trade_date'])
                price_250a=price_250.set_index(['ts_code','trade_date'])
                factorsAll=alphaEngine.calc(formula=alpha,df=price_all,name=alphaname,check=True)
                if factorsAll.empty:
                    ftype=77
                elif not '000001.SZ' in factorsAll.index:
                    ftype=78
                else:
                    factorsAll=factorsAll.loc['000001.SZ']
                    factorsAll=factorsAll.tail(250)
                    factorsAll=factorsAll.reset_index(drop=True) 
                    factorsAll=factorsAll.fillna(0)                
                    factors250=alphaEngine.calc(alpha,price_250a,alphaname,True)
                    factors250=factors250.loc['000001.SZ']
                    factors250=factors250.reset_index(drop=True) 
                    factors250=factors250.tail(250)
                    factors250=factors250.fillna(0)
                    daterange=price_250a.loc['000001.SZ'].index.tolist()
                    e250=[]
                    for date in daterange:
                        #print(date+"-"+alphaname)
                        df_tmp=price_250[(price_250.trade_date>=daterange[0]) & (price_250.trade_date<=date)].copy()
                        df_tmp=df_tmp.set_index(['ts_code','trade_date'])
                        factor_tmp=alphaEngine.calc(alpha,df_tmp,alphaname,True)
                        
                        if not '000001.SZ' in factor_tmp.index:
                            #print(factor_tmp)
                            #exit()
                            pass
                        else:
                            factor_tmp=factor_tmp.loc['000001.SZ']
                            e250.append(factor_tmp.tail(1))
                    if(e250==[]):
                        print('----------------------')
                        pass
                    #print(alphaname+' status:1--------------')
                    factors250e=pd.concat(e250,ignore_index=False)
                    factors250e=factors250e.tail(250)
                    factors250e=factors250e.reset_index(drop=True) 
                    factors250e=factors250e.fillna(0)
                    if factors250.tolist()==factors250e.tolist():
                        ftype='d' #direct
                    else:
                        ftype='e' #each
                    if factors250.tolist()==factors250e.tolist():
                        ftype=ftype+'s' #small
                    else:
                        ftype=ftype+'a' #all
                        
                    
                    #print(alphaname+' status:2--------------')
                    desc=factorsAll.describe()
                    if factorsAll.isnull().all():
                        ftype=ftype+'2'  #第二位为2，全是null     
                    elif 'unique' in desc.keys():
                        if  desc['unique']==1:
                            ftype=ftype+'5'   #第二位为5，全是一个值    
                        else:
                            ftype=ftype+'1' #第二位为1，正常
                    elif desc['max']==desc['min']:
                        if desc['max']==0:
                            ftype=ftype+'4' #第二位为4，全是0   
                        else:
                            ftype=ftype+'6' #第二位为4，全是一个值
                    else:
                        ftype=ftype+'1'  #第二位为1，正常
                    #print(alphaname+' status:3--------------')
                    ftype=ftype.replace("ds","1") #可以直接计算df250
                    ftype=ftype.replace("da","2") #需要直接计算dfall
                    ftype=ftype.replace("es","3") #需要逐行计算df250
                    ftype=ftype.replace("ea","4") #需要逐行计算dfall
                print("------{%s,%s}-----" % (ftype,alphaname))
                updatesql="update finhack.factors_list set check_type=%s,status='acvivate' where factor_name='%s'"  % (ftype,alphaname)
                DB.exec(updatesql,'finhack')   
            if ftype==41:
                pass
        except Exception as e:
            print("precheck %s error: %s",(alpha,str(e)))
 

            
                
                
                
                
    def checkAlphas():
        print('checkAlphas')
        alphalists=factorManager.getAlphaLists()
        for listname in alphalists:
            alphas=factorManager.getAlphaList(listname)
            i=0
            tasklist=[]
            with ProcessPoolExecutor(max_workers=24) as pool:
                for alpha in alphas:
                    i=i+1
                    if str(alpha).strip().startswith('#'):     # 【走查 B64】注释行不是公式；行号照物理行数
                        continue
                    alphaname=listname+'_'+str(i).zfill(3)
                    
                    #print(alphaname+":"+alpha)
                    #preCheck.checkAlpha(listname=listname,alphaname=alphaname,alpha=alpha)
                    task=pool.submit(preCheck.checkAlpha,listname,alphaname,alpha)
                    tasklist.append(task)
            wait(tasklist, return_when=ALL_COMPLETED)
            print('---------------')
                
 