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

class tsAStockMarket:
    @tsMonitor
    def margin(pro,db):
        tsSHelper.getDataWithLastDate(pro,'margin','astock_market_margin',db)
    
    @tsMonitor
    def margin_detail(pro,db):
        tsSHelper.getDataWithLastDate(pro,'margin_detail','astock_market_margin_detail',db)
    
    # @tsMonitor
    # def top10_holders(pro,db):
    #     pass
    
    # @tsMonitor
    # def top10_floatholders(pro,db):
    #     pass
    
    @tsMonitor
    def top_list(pro,db):
        tsSHelper.getDataWithLastDate(pro,'top_list','astock_market_top_list',db)
    
    @tsMonitor
    def top_inst(pro,db):
        tsSHelper.getDataWithLastDate(pro,'top_inst','astock_market_top_inst',db)
    
    @tsMonitor
    def pledge_stat(pro,db):
        tsSHelper.getDataWithLastDate(pro,'pledge_stat','astock_market_pledge_stat',db,'end_date')
 
    
    @tsMonitor
    def pledge_detail(pro,db):
        tsSHelper.getDataWithCodeAndClear(pro,'pledge_detail','astock_market_pledge_detail',db)

    
    @tsMonitor
    def repurchase(pro,db):
        tsSHelper.getDataWithLastDate(pro,'repurchase','astock_market_repurchase',db,'ann_date')
 
    
    @tsMonitor
    def concept(pro,db):
        """概念板块清单。tushare Pro 没有 pro.concept（「请指定正确的接口名」，老表 879 行自 2023 年起再没更新过）。
        改用 dc_index（概念板块，按交易日快照；2026-12-21 实测 5000 积分账号可调，576 个板块/日）写进同一张表：
        老表没有 trade_date 列 → 第一次用最新交易日的快照整表替换（allow_shrink），之后按日增量。无权限时整表跳过并说明。"""
        api, table = 'dc_index', 'astock_market_concept'
        try:
            cols = [str(c) for c in DB.select_to_df(f'SELECT * FROM {table} LIMIT 1', db).columns]
        except Exception:
            cols = []
        if 'trade_date' not in cols:
            day = tsSHelper.latestTradeDate(db)
            data, why = tsSHelper.callApi(pro, api, idx_type='概念板块', trade_date=day)
            if data is None:
                Log.logger.warning(f"{api}: 取概念板块快照失败，{table} 不动（{str(why)[:80]}）")
                return False
            return bool(tsSHelper.replaceWithData(api, table, db, data, min_records=10, allow_shrink=True))
        return bool(tsSHelper.getDataWithLastDateCapped(pro, api, table, db, cap=5000, extra={'idx_type': '概念板块'}))

    @tsMonitor
    def concept_detail(pro,db):
        """概念板块成分（dc_member）：单次 8000 行上限、全市场一天 ~3 万行取不全 → 按板块逐个取（~576 次/日）。
        只维护最新交易日的成分：先删该日旧行再追加（幂等）。"""
        api, table = 'dc_member', 'astock_market_concept_detail'
        day = tsSHelper.latestTradeDate(db)
        idx, why = tsSHelper.callApi(pro, 'dc_index', idx_type='概念板块', trade_date=day)
        if idx is None or idx.empty:
            Log.logger.warning(f"concept_detail: 取不到 {day} 的概念板块清单，跳过（{str(why)[:80]}）")
            return False
        if DB.table_exists(table, db) and not tsSHelper.deleteStrictly(f"DELETE FROM {table} WHERE trade_date='{day}'", db, what=f"concept_detail {day}"):
            return False
        n = 0
        for code in idx['ts_code'].astype(str).tolist():
            df, why = tsSHelper.callApi(pro, api, retries=2, ts_code=code, trade_date=day)
            if df is None:
                if tsSHelper.rate_limit_kind(why) in ("day", "hour"):
                    Log.logger.warning(f"concept_detail: {str(why)[:80]}，已写 {n} 行，其余留给下次")
                    break
                continue
            if not df.empty:
                DB.safe_to_sql(df, table, db, index=False, if_exists='append', chunksize=5000)
                n += len(df)
            time.sleep(0.12)
        Log.logger.info(f"concept_detail: {day} 写入 {n} 行（{len(idx)} 个板块）")
        return True
    
    @tsMonitor
    def share_float(pro,db):
        tsSHelper.getDataWithLastDate(pro,'share_float','astock_market_share_float',db,'ann_date')
    
    @tsMonitor
    def block_trade(pro,db):
        tsSHelper.getDataWithLastDate(pro=pro, api='block_trade', table='astock_market_block_trade', db=db, filed='trade_date', ts_code='')
    
    @tsMonitor
    def stk_holdernumber(pro,db):
        tsSHelper.getDataWithLastDate(pro=pro, api='stk_holdernumber', table='astock_market_stk_holdernumber', db=db, filed='ann_date', ts_code='')
    
    # @tsMonitor
    # def stk_surv(pro,db):
    #     pass
    
    @tsMonitor
    def stk_holdertrade(pro,db):
        tsSHelper.getDataWithLastDate(pro=pro, api='stk_holdertrade', table='astock_market_stk_holdertrade', db=db, filed='ann_date', ts_code='')
    
    # @tsMonitor
    # def broker_recommend(pro,db):
    #     pass
    
 