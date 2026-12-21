import sys
import time
import datetime
import traceback
import pandas as pd

from finhack.library.db import DB
from finhack.library.alert import alert
from finhack.library.monitor import tsMonitor
from finhack.collector.tushare.helper import tsSHelper
import finhack.library.log as Log

class tsFuntures:
    @tsMonitor
    def fut_basic(pro,db):
        table='futures_basic'
        #DB.truncate_table(table,db)
        DB.exec("drop table if exists "+table+"_tmp",db)
        # 不需要获取engine对象，直接使用db连接名
        # engine = DB.get_db_engine(db)
        exchange_list=['CFFEX','DCE','CZCE','SHFE','NE']
        for e in exchange_list:
            data=pro.fut_basic(exchange=e)
            # 预处理数据，确保股票代码等字段为字符串类型
            for col in data.columns:
                if col in ['ts_code', 'symbol', 'code', 'ann_date', 'end_date', 'trade_date', 'pre_date', 'actual_date'] or \
                   'code' in col.lower() or 'symbol' in col.lower() or 'date' in col.lower():
                    data[col] = data[col].astype(str)
            #data.to_sql(table+"_tmp", engine, index=False, if_exists='append', chunksize=5000)
            DB.safe_to_sql(data, table+"_tmp", db, index=False, if_exists='append', chunksize=5000)
        
        if not tsSHelper.replaceTable(table, db):
            return False

    @tsMonitor    
    def trade_cal(pro,db):
        table='futures_trade_cal'
        #DB.truncate_table(table,db)
        DB.exec("drop table if exists "+table+"_tmp",db)
        # 不需要获取engine对象，直接使用db连接名
        # engine = DB.get_db_engine(db)
        exchange_list=['CFFEX','DCE','CZCE','SHFE','NE']
        for e in exchange_list:
            data=pro.trade_cal(exchange=e)
            # 预处理数据，确保日期字段为字符串类型
            for col in data.columns:
                if col in ['ts_code', 'symbol', 'code', 'ann_date', 'end_date', 'trade_date', 'pre_date', 'actual_date', 'cal_date'] or \
                   'code' in col.lower() or 'symbol' in col.lower() or 'date' in col.lower():
                    data[col] = data[col].astype(str)
            #data.to_sql(table+"_tmp", engine, index=False, if_exists='append', chunksize=5000)
            DB.safe_to_sql(data, table+"_tmp", db, index=False, if_exists='append', chunksize=5000)
        
        if not tsSHelper.replaceTable(table, db):
            return False

    @tsMonitor
    def fut_daily(pro, db, target_date=None):
        """期货日线。target_date（YYYYMMDD）= 只补这一天（collector fix 用），不动其它日期；见 tsSHelper.replaceTradeDateData。"""
        if target_date is not None:
            return tsSHelper.replaceTradeDateData(pro, 'fut_daily', 'futures_daily', db, target_date)
        table='futures_daily'
        tsSHelper.getDataWithLastDate(pro,'fut_daily','futures_daily',db)
        
    @tsMonitor 
    def fut_holding(pro,db):
        """每日成交持仓排名。文档单次上限 2000 行，按 trade_date 一天取不全（2026-12-21 实测正好 4000 行 = 136 合约，
        库里每天也正好 4000 → 截断）→ 按交易所分批（接口 exchange 参数），其余与 getDataWithLastDate 同语义：从库里最大日
        起（该日先删）逐日追加；日/小时配额用完就停，下次续传。"""
        table='futures_holding'
        lastdate = tsSHelper.getLastDateAndDelete(table, 'trade_date', ts_code='', db=db)
        cur = datetime.datetime.strptime(lastdate, "%Y%m%d")
        end = datetime.datetime.now()
        n_rows = 0
        while cur <= end:
            day = cur.strftime("%Y%m%d")
            stop = False
            for e in ('CFFEX', 'SHFE', 'DCE', 'CZCE', 'INE', 'GFEX'):
                df, why = tsSHelper.fetchTradeDateData(pro, 'fut_holding', day, exchange=e)
                if df is None:
                    if tsSHelper.rate_limit_kind(why) in ("day", "hour"):
                        Log.logger.warning(f"fut_holding: {why.split('。')[0][:80]}，{day} 起停止（下次续传）")
                        stop = True
                        break
                    continue
                if not df.empty:
                    DB.safe_to_sql(df, table, db, index=False, if_exists='append', chunksize=5000)
                    n_rows += len(df)
                time.sleep(0.15)
            if stop:
                break
            cur += datetime.timedelta(days=1)
        Log.logger.info(f"fut_holding 完成: 自 {lastdate} 起写入 {n_rows} 行（按交易所分批）")
        return True
        
