import re
import sys
import time
import datetime
import traceback
import pandas as pd
import os
import sqlite3
import gc

from finhack.library.db import DB
from finhack.library.alert import alert
from finhack.library.monitor import tsMonitor
from finhack.library.config import Config
import finhack.library.log as Log

class tsSHelper:
    """
    Tushare数据库辅助类
    使用DB类提供的统一数据库接口，支持DuckDB和MySQL
    """
    
    @staticmethod
    def is_permanent_error(e):
        """是否为永久性错误(接口名错 / token 无权限 / 参数错)。这类错误重试再多次也不会成功,
        应立即放弃整表, 不要走 10×重试 把流程拖成几小时。覆盖 tushare 的几种常见永久错误措辞。"""
        msg = str(e)
        return any(k in msg for k in [
            "请指定正确的接口名",   # 接口名错或 token 无此接口
            "您没有接口",           # 您没有接口(xxx)访问权限
            "没有接口",             # 通用"没有接口"
            "访问权限",             # ...访问权限
            "没有权限",             # 通用无权限
            "权限的具体详情",       # 权限不足提示的尾巴
        ])

    @staticmethod
    def rate_limit_kind(e) -> str:
        """限流类别 'day' / 'hour' / 'minute' / ''。统一走 finhack.library.user_error.rate_limit_kind——
        tushare 2026 起措辞是「频率超限(500次/分钟)」「(5次/天)」，原来各处只认「每分钟最多访问」等旧词，
        对不上就被当未知异常 10×15 秒重试（2026-12-21 全面核查，生产日志 890 条 ERROR 的主因之一）。"""
        from finhack.library.user_error import rate_limit_kind
        return rate_limit_kind(e)

    @staticmethod
    def is_no_data_error(e):
        """是否为"该项无数据"错误(如某只股票无筹码分布/财报)。与 is_permanent_error 区别:
        这不是整表问题, 而是"单个标的没数据" —— 应跳过这一项继续下一项, 而不是放弃整表、也不该重试。"""
        msg = str(e)
        return any(k in msg for k in ["指定数据不存在", "数据不存在", "无数据"])

    @staticmethod
    def check_database_directory(db_name):
        """
        检查数据库目录是否存在并且有写权限，如果不存在则创建
        
        Args:
            db_name: 数据库配置名称
            
        Returns:
            bool: 目录可用返回True，否则返回False
        """
        try:
            # 获取数据库配置
            db_config = Config.get_config('db', db_name)
            
            # 检查是否为SQLite数据库
            if db_config.get('type', '').lower() != 'sqlite':
                return True  # 不是SQLite数据库，不需要检查目录
            
            # 获取数据库文件路径
            db_path = db_config.get('path', '')
            if not db_path:
                Log.logger.warning(f"SQLite数据库 {db_name} 配置中未指定path参数")
                return False
            
            # 如果是相对路径，使用项目数据目录作为基础路径
            if not os.path.isabs(db_path):
                from runtime.constant import BASE_DIR
                abs_db_path = os.path.abspath(os.path.join(BASE_DIR, db_path))
                Log.logger.info(f"数据库 {db_name} 相对路径: {db_path}")
                Log.logger.info(f"转换为绝对路径: {abs_db_path}")
                db_path = abs_db_path
            
            # 获取数据库目录
            db_dir = os.path.dirname(db_path)
            Log.logger.info(f"数据库 {db_name} 目录: {db_dir}")
            
            # 检查目录是否存在
            if not os.path.exists(db_dir):
                Log.logger.warning(f"数据库目录不存在，创建目录: {db_dir}")
                os.makedirs(db_dir, exist_ok=True)
            
            # 检查目录是否有写权限
            if not os.access(db_dir, os.W_OK):
                Log.logger.error(f"数据库目录没有写权限: {db_dir}")
                return False
            
            Log.logger.info(f"数据库目录检查通过: {db_dir}")
            return True
        except Exception as e:
            Log.logger.error(f"检查数据库目录时出错: {str(e)}")
            return False
    
    def getAllAStockIndex(pro=None, db='default'):
        sql='select * from astock_index_basic'
        data=DB.select_to_df(sql, db)
        return data
    
    def getAllAStock(fromDB=True, pro=None, db='default'):
        if fromDB:
            sql='select * from astock_basic'
            data=DB.select_to_df(sql, db)
             
        else:
            all_stock=[]
            data = pro.stock_basic(exchange='', list_status='L', fields='ts_code,symbol,name,area,industry,fullname,enname,cnspell,market,exchange,curr_type,list_status,list_date,delist_date,is_hs')
            all_stock.append(data)
            data = pro.stock_basic(exchange='', list_status='D', fields='ts_code,symbol,name,area,industry,fullname,enname,cnspell,market,exchange,curr_type,list_status,list_date,delist_date,is_hs')
            all_stock.append(data)
            data = pro.stock_basic(exchange='', list_status='P', fields='ts_code,symbol,name,area,industry,fullname,enname,cnspell,market,exchange,curr_type,list_status,list_date,delist_date,is_hs')
            all_stock.append(data)
            data=pd.concat(all_stock, axis=0, ignore_index=True)
        return data
  
  
    def setIndex(table, db='default'):
        """
        为表创建索引
        在创建索引前检查字段是否存在，不存在则跳过
        
        Args:
            table: 表名
            db: 数据库连接名
        """
        try:
            # 获取数据库适配器
            adapter = DB.get_adapter(db)
            if not adapter:
                Log.logger.error(f"无法获取数据库适配器，跳过为表 {table} 创建索引")
                return
                
            # 判断数据库类型
            db_type = "unknown"
            if hasattr(adapter, '__class__') and hasattr(adapter.__class__, '__name__'):
                adapter_name = adapter.__class__.__name__.lower()
                Log.logger.debug(f"适配器类名: {adapter_name}")
                if 'mysql' in adapter_name:
                    db_type = "mysql"
                elif 'sqlite' in adapter_name:
                    db_type = "sqlite"
                elif 'duckdb' in adapter_name:
                    db_type = "duckdb"
            
            # 通过配置文件检查直接获取的更精确
            try:
                from finhack.library.config import Config
                db_config = Config.get_config(db)
                if db_config and 'type' in db_config:
                    if db_config['type'].lower() == 'mysql':
                        db_type = "mysql"
                    elif db_config['type'].lower() == 'sqlite':
                        db_type = "sqlite"
                    elif db_config['type'].lower() == 'duckdb':
                        db_type = "duckdb"
                    
                    #Log.logger.debug(f"从配置中确定数据库类型: {db_type}")
            except Exception as config_error:
                Log.logger.warning(f"从配置获取数据库类型失败: {str(config_error)}")
                
            # 额外检查连接字符串
            try:
                if hasattr(adapter, 'get_engine'):
                    engine = adapter.get_engine()
                    if hasattr(engine, 'url'):
                        url_str = str(engine.url)
                        #Log.logger.debug(f"数据库URL: {url_str}")
                        if 'mysql' in url_str.lower():
                            db_type = "mysql"
                        elif 'sqlite' in url_str.lower():
                            db_type = "sqlite"
            except Exception as engine_error:
                Log.logger.warning(f"从引擎URL获取数据库类型失败: {str(engine_error)}")
                
            Log.logger.info(f"数据库类型识别结果: {db_type}")
                
            # 获取表结构，检查字段是否存在
            try:
                # 获取表的字段列表
                fields = []
                if hasattr(adapter, 'get_table_columns'):
                    # 如果适配器有获取列的方法
                    fields = adapter.get_table_columns(table)
                else:
                    # 否则尝试通过查询获取
                    try:
                        # MySQL查询
                        result = DB.select_to_list(f"SHOW COLUMNS FROM {table}", db)
                        if result:
                            fields = [row['Field'] for row in result]
                    except:
                        try:
                            # SQLite查询
                            result = DB.select_to_list(f"PRAGMA table_info({table})", db)
                            if result:
                                fields = [row['name'] for row in result]
                        except Exception as e:
                            Log.logger.error(f"获取表 {table} 结构失败: {str(e)}")
                            return
                
                if not fields:
                    Log.logger.warning(f"无法获取表 {table} 的字段信息，跳过创建索引")
                    return
                
                # 要创建索引的字段列表
                index_fields = ['ts_code', 'end_date', 'trade_date']
                
                # 为存在的字段创建索引
                for field in index_fields:
                    if field in fields:
                        try:
                            # 根据数据库类型使用不同的索引语法
                            Log.logger.info(f"为表 {table} 创建索引: {field} (数据库类型: {db_type})")
                            if db_type == "mysql":
                                # MySQL需要为TEXT/BLOB类型指定长度
                                index_sql = f"CREATE INDEX idx_{table}_{field} ON {table} ({field}(32))"
                                Log.logger.debug(f"执行MySQL索引SQL: {index_sql}")
                                adapter.exec_sql(index_sql)
                            else:
                                # SQLite和其他数据库使用通用语法
                                index_sql = f"CREATE INDEX idx_{table}_{field} ON {table} ({field})"
                                Log.logger.debug(f"执行通用索引SQL: {index_sql}")
                                adapter.exec_sql(index_sql)
                        except Exception as e:
                            # 索引可能已存在，不影响程序继续执行
                            Log.logger.warning(f"为表 {table} 创建索引 {field} 时出错: {str(e)}")
                    else:
                        Log.logger.info(f"表 {table} 中不存在字段 {field}，跳过创建索引")
            except Exception as e:
                Log.logger.error(f"检查表 {table} 结构时出错: {str(e)}")
        except Exception as e:
            Log.logger.error(f"为表 {table} 创建索引时出错: {str(e)}")
            Log.logger.error(traceback.format_exc())
  
    @staticmethod
    def replaceTable(table, db='default') -> bool:
        """整表替换的统一入口：把 {table}_tmp 换成 {table}，成功后建索引并返回 True。

        【v20 B175 2026-12-16】原来各处写 `table_to_use = DB.replace_table(table, table + "_tmp", db)`，再
        `setIndex(table_to_use)`：替换失败时 DB.replace_table 返回的是临时表名，索引建在临时表上、日志照写
        「成功保存到表 …」，正式表还是旧数据。失败现在由 DB.replace_table 登记、采集结束时汇总
        （finhack collector run 退出码 3）；这里只保证「失败了就不说成功、不往临时表上建索引」。
        """
        table_to_use = DB.replace_table(table, f"{table}_tmp", db)
        if table_to_use != table:
            Log.logger.error(f"表 {table} 没有更新（整表替换失败，库里仍是上一次的数据；新数据留在 {table}_tmp）")
            return False
        tsSHelper.setIndex(table, db)
        return True

    def getAllFund(db='default'):
        sql='select * from fund_basic'
        data=DB.select_to_df(sql, db)
        return data      
       
    # 重新获取数据
    def getDataAndReplace(pro, api, table, db, min_records=100, params=None, allow_shrink=False):
        """
        获取数据并替换表（带数据校验保护）

        Args:
            pro: Tushare API客户端
            api: API名称
            table: 表名
            db: 数据库连接名
            min_records: 最小记录数阈值，低于此值不替换（防止空数据覆盖；小表按表传，如 fx_obasic 69 行传 10）
            params: 传给接口的关键字参数（None = 无参调用）
            allow_shrink: True 时不做「新数据量少于原表 50% 就拒绝替换」的保护——只给明确知道原表是错的数据、
                          要用接口真值一次性纠正的场景用（如 fund_company 库里 15,279 行垃圾 vs 真值 215 行）

        Returns:
            bool: 操作成功返回True，否则返回False
        """
        data = None  # 提前声明，确保在finally中可访问

        try:
            # 首先检查数据库目录是否可用
            if not tsSHelper.check_database_directory(db):
                Log.logger.error(f"{api}: 数据库目录检查失败，无法继续操作")
                return False

            # 检查数据库连接是否正常
            adapter = DB.get_adapter(db)
            if not adapter:
                Log.logger.error(f"{api}: 无法获取数据库适配器")
                return False

            # 获取原表记录数（用于数据校验）
            old_count = 0
            try:
                if adapter.table_exists(table):
                    result = DB.select_to_list(f"SELECT COUNT(*) as cnt FROM {table}", db)
                    old_count = result[0]['cnt'] if result else 0
                    Log.logger.info(f"{api}: 原表 {table} 有 {old_count} 条记录")
            except Exception as count_error:
                Log.logger.warning(f"{api}: 无法获取原表记录数: {str(count_error)}")

            # 删除临时表(如果存在)
            Log.logger.info(f"{api}: 正在删除临时表 {table}_tmp...")
            try:
                DB.exec(f"DROP TABLE IF EXISTS {table}_tmp", db)
            except Exception as drop_error:
                Log.logger.warning(f"{api}: 删除临时表失败: {str(drop_error)}")
                # 尝试继续执行，可能是临时表不存在

            # 调用API获取数据
            Log.logger.info(f"{api}: 正在调用Tushare API获取数据...")
            f = getattr(pro, api)

            try:
                data = f(**(params or {}))

                # 检查数据是否为空
                if data is None or data.empty:
                    Log.logger.warning(f"{api}: 未获取到任何数据，保留原表不变")
                    return False

                # 数据校验：检查记录数是否合理
                new_count = len(data)
                Log.logger.info(f"{api}: 获取到 {new_count} 条记录")

                # 如果原表有数据，且新数据量远少于原数据（少于50%），发出警告并拒绝替换
                if old_count > 0 and new_count < old_count * 0.5 and not allow_shrink:
                    Log.logger.warning(f"{api}: 新数据量({new_count})远少于原数据量({old_count})，可能数据不完整，保留原表不变")
                    return False

                # 如果新数据量少于最小阈值，发出警告
                if new_count < min_records:
                    Log.logger.warning(f"{api}: 新数据量({new_count})少于最小阈值({min_records})，可能数据不完整，保留原表不变")
                    return False

                # 预处理数据，确保关键字段为字符串类型
                Log.logger.info(f"{api}: 正在处理{len(data)}条数据...")
                for col in data.columns:
                    if col in ['ts_code', 'symbol', 'code', 'ann_date', 'end_date', 'trade_date', 'pre_date', 'actual_date'] or \
                       'code' in col.lower() or 'symbol' in col.lower() or 'date' in col.lower():
                        data[col] = data[col].fillna('').astype(str)

                # 写入临时表
                Log.logger.info(f"{api}: 正在将数据写入临时表 {table}_tmp...")
                DB.safe_to_sql(data, f"{table}_tmp", db, index=False, if_exists='replace', chunksize=5000)

                # 检查临时表是否创建成功
                if not DB.table_exists(f"{table}_tmp", db):
                    Log.logger.error(f"{api}: 临时表 {table}_tmp 创建失败")
                    return False

                # 使用统一的replace_table方法替换表
                if not tsSHelper.replaceTable(table, db):
                    return False

                Log.logger.info(f"{api}: 数据同步完成，共{len(data)}条记录")
                return True
            except Exception as api_error:
                if tsSHelper.is_permanent_error(api_error):
                    # 永久错误(接口名错/token无权限/参数错): 重试/重调都没用, 整表立即放弃, 不重试不刷屏
                    Log.logger.error(f"{api}: 接口名错误或无权限, 整表跳过(不重试): {str(api_error).split('。')[0][:80]}")
                    return False
                if tsSHelper.rate_limit_kind(api_error) in ("day", "hour"):
                    Log.logger.warning(f"{api}: 触发访问限制。\n{str(api_error)}")
                    return False
                elif tsSHelper.rate_limit_kind(api_error) == "minute":
                    Log.logger.warning(f"{api}: 触发限流，等待重试。\n{str(api_error)}")
                    time.sleep(15)
                    # 重试一次
                    Log.logger.info(f"{api}: 正在重试获取数据...")
                    data = f(**(params or {}))
                    if data is None or data.empty:
                        Log.logger.warning(f"{api}: 重试后仍未获取到任何数据，保留原表不变")
                        return False

                    # 数据校验
                    new_count = len(data)
                    if old_count > 0 and new_count < old_count * 0.5 and not allow_shrink:
                        Log.logger.warning(f"{api}: 重试后新数据量({new_count})远少于原数据量({old_count})，保留原表不变")
                        return False

                    # 预处理数据
                    Log.logger.info(f"{api}: 正在处理{len(data)}条数据...")
                    for col in data.columns:
                        if col in ['ts_code', 'symbol', 'code', 'ann_date', 'end_date', 'trade_date', 'pre_date', 'actual_date'] or \
                           'code' in col.lower() or 'symbol' in col.lower() or 'date' in col.lower():
                            data[col] = data[col].fillna('').astype(str)

                    # 写入临时表
                    Log.logger.info(f"{api}: 正在将数据写入临时表 {table}_tmp...")
                    DB.safe_to_sql(data, f"{table}_tmp", db, index=False, if_exists='replace', chunksize=5000)

                    # 检查临时表是否创建成功
                    if not DB.table_exists(f"{table}_tmp", db):
                        Log.logger.error(f"{api}: 临时表 {table}_tmp 创建失败")
                        return False

                    # 替换表
                    if not tsSHelper.replaceTable(table, db):
                        return False

                    Log.logger.info(f"{api}: 数据同步完成，共{len(data)}条记录")
                    return True
                else:
                    Log.logger.error(f"{api}: 调用API失败: {str(api_error)}")
                    Log.logger.error(traceback.format_exc())
                    return False
        except Exception as e:
            Log.logger.error(f"{api}: 处理数据过程中出错: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False
        finally:
            # 显式释放DataFrame内存
            if data is not None:
                del data
            # 强制垃圾回收，避免内存泄漏
            gc.collect()
    
    
    # 根据最后日期获取数据
    def getDataWithLastDate(pro, api, table, db, filed='trade_date', ts_code='', extra=None):
        lastdate = tsSHelper.getLastDateAndDelete(table=table, filed=filed, ts_code=ts_code, db=db)
        begin = datetime.datetime.strptime(lastdate, "%Y%m%d")
        end = datetime.datetime.now()
        i=0
        while i<(end - begin).days+1:
            day = begin + datetime.timedelta(days=i)
            day=day.strftime("%Y%m%d")
            f = getattr(pro, api)
            try_times=0
            while True:
                try:
                    df=pd.DataFrame()
                    if(ts_code==''):
                        if filed=='trade_date':
                            df=f(trade_date=day, **(extra or {}))
                        elif filed=='ann_date':
                            df=f(ann_date=day)
                        elif filed=='end_date':
                            df=f(end_date=day)
                        elif filed=='date':
                            df=f(date=day)
                        elif filed=='nav_date':
                            df=f(nav_date=day)
                        elif filed=='cal_date':
                            df=f(cal_date=day)
                        else:
                            alert.send(api, '函数异常', filed+"未处理")
                    else:
                        if filed=='trade_date':
                            df=f(trade_date=day, ts_code=ts_code, **(extra or {}))
                        elif filed=='ann_date':
                            df=f(ann_date=day, ts_code=ts_code)
                        elif filed=='end_date':
                            df=f(end_date=day, ts_code=ts_code)  
                        elif filed=='date':
                            df=f(date=day, ts_code=ts_code)  
                        elif filed=='nav_date':
                            df=f(nav_date=day, ts_code=ts_code)
                        elif filed=='cal_date':
                            df=f(cal_date=day)
                        else:
                            alert.send(api, '函数异常', filed+"未处理")
                    
                    if(not df.empty):
                        # 使用DB类的to_sql方法
                        # 【2026-12-21 全面核查 T1】原来走 DB.to_sql，绕过 safe_to_sql 的补列：接口新增列
                        # （us_tycr 的 m4 / us_tbr 的 w17_bd）后每天「has no column named」写入失败，表停更 10 个月
                        DB.safe_to_sql(df, table, db, index=False, if_exists='append', chunksize=5000)
                    break
                except Exception as e:
                    if tsSHelper.is_permanent_error(e):
                        # 永久错误(接口名错/token无权限): 立即放弃整表, 不走 10×重试
                        Log.logger.error(api+": 接口名错误或无权限, 整表跳过(不重试): "+str(e).split('。')[0][:80])
                        return
                    if tsSHelper.rate_limit_kind(e) == "minute":
                        Log.logger.warning(api+":触发限流，等待重试。\n"+str(e))
                        time.sleep(15)
                        continue
                    
                    if tsSHelper.rate_limit_kind(e) in ("day", "hour"):
                        Log.logger.warning(api+":今日权限用完。\n"+str(e))
                        return
                         
                   
                    elif "您没有访问该接口的权限" in str(e):
                        Log.logger.warning(api+":没有访问该接口的权限。\n"+str(e))
                        return
                    
                    else:
                        if try_times<10:
                            try_times=try_times+1
                            Log.logger.error(api+":函数异常，等待重试。\n"+str(e))
                            time.sleep(15)
                            continue
                        else:                        
                            info = traceback.format_exc()
                            alert.send(api, '函数异常', str(info))
                            
                            Log.logger.error(api+"\n"+info)
                            return

            i=i+1        
            
    
    def getDataWithCodeAndClear(pro, api, table, db):
        # 安全地删除临时表（如果存在）
        try:
            adapter = DB.get_adapter(db)
            if adapter.table_exists(f"{table}_tmp"):
                DB.exec(f"DROP TABLE IF EXISTS {table}_tmp", db)
                Log.logger.debug(f"已删除临时表 {table}_tmp")
        except Exception as e:
            Log.logger.warning(f"删除临时表 {table}_tmp 时出错: {str(e)}")
        data = tsSHelper.getAllAStock(True, pro, db)
        stock_list = data['ts_code'].tolist()
        f = getattr(pro, api)
        for code in stock_list:
            try_times=0
            while True:
                try:
                    df = f(ts_code=code)
                    # 使用DB类的to_sql方法
                    DB.safe_to_sql(df, f"{table}_tmp", db, index=False, if_exists='append', chunksize=5000)
                    break
                except Exception as e:
                    if tsSHelper.is_permanent_error(e):
                        # 永久错误(接口名错/token无权限): 立即放弃整表, 不走 10×重试
                        Log.logger.error(api+": 接口名错误或无权限, 整表跳过(不重试): "+str(e).split('。')[0][:80])
                        return
                    if tsSHelper.rate_limit_kind(e) == "minute":
                        Log.logger.warning(api+":触发限流，等待重试。\n"+str(e))
                        time.sleep(15)
                        continue
                    
                    if tsSHelper.rate_limit_kind(e) in ("day", "hour"):
                        Log.logger.warning(api+":今日权限用完。\n"+str(e))
                        return
                   
                    elif "您没有访问该接口的权限" in str(e):
                        Log.logger.warning(api+":没有访问该接口的权限。\n"+str(e))
                        return
                    
                    else:
                        if try_times<10:
                            try_times=try_times+1
                            Log.logger.error(api+":函数异常，等待重试。\n"+str(e))
                            time.sleep(15)
                            continue
                        else:                            
                            info = traceback.format_exc()
                            alert.send(api, '函数异常', str(info))
                            Log.logger.error(str(info))
                            return
     
        if not tsSHelper.replaceTable(table, db):
            return False

    # 查一下最后的数据是哪天
    def getLastDateAndDelete(table, filed, ts_code="", db='default'):
        """
        获取表中特定字段的最大日期，并删除该日期对应的数据
        
        Args:
            table: 表名
            filed: 日期字段名
            ts_code: 指定的股票代码，为空则查询所有记录
            db: 数据库连接名
            
        Returns:
            str: 格式为YYYYMMDD的最大日期，如果出错则返回默认日期
        """
        # 检查表是否存在
        try:
            adapter = DB.get_adapter(db)
            table_exists = adapter.table_exists(table)
            
            if not table_exists:
                Log.logger.warning(f"表 {table} 不存在，返回默认日期")
                
                # 尝试清理相关的checkpoint文件
                try:
                    from finhack.collector.tushare.astockprice import tsAStockPrice
                    # 提取API名称（通常是表名中astock_price_之后的部分）
                    if table.startswith('astock_price_'):
                        api = table[len('astock_price_'):]
                        # 重置checkpoint
                        tsAStockPrice.reset_checkpoint(api, table)
                except Exception as cp_error:
                    Log.logger.warning(f"清理checkpoint时出错: {str(cp_error)}")
                
                return '20000104'  # 如果表不存在，返回2000年1月4日(A股最早可获取的数据日期)
            
            # 获取最后日期，使用兼容SQLite的语法
            try:
                if ts_code == "":
                    sql = f"SELECT MAX({filed}) as max_date FROM {table}"
                else:
                    sql = f"SELECT MAX({filed}) as max_date FROM {table} WHERE ts_code='{ts_code}'"
                    
                result = DB.select_to_list(sql, db)
                # 【v19 R4 2026-12-16】select_to_list 出错时不抛异常、只返回 []（dbMonitor 把异常咽掉了）：原来把它
                # 当成「空表」返回 20000104，下面「查询出错绝不退回 2000」的保护（bug 3）成了死代码——日期列名写错 /
                # 查询出错就从 2000-01-04 全量重抓。现在先看这次调用有没有被咽掉的异常，有就按「查询出错」走兜底。
                from finhack.library.monitor import last_db_error
                _swallowed = last_db_error()
                if _swallowed is not None:
                    raise RuntimeError(f"查询被数据库适配器咽掉: {_swallowed}")
                
                if not result or result[0].get('max_date') is None or result[0].get('max_date') == '':
                    return '20000104'  # 如果没有数据，返回2000年1月4日(A股最早可获取的数据日期)
                
                max_date = result[0]['max_date']
                
                # 删除最后一天的数据（为了避免不完整）。【走查 B85 2026-12-14】删除要真的执行（等一会再试）；
                # 仍删不掉不影响返回值——调用方的采集循环到这一天时还会按日先删再写，删不掉就不写、检查点不前移。
                if ts_code == "":
                    deleted = tsSHelper.deleteStrictly(f"DELETE FROM {table} WHERE {filed}='{max_date}'", db,
                                                      what=f"{table} 最后一天 {max_date}", retries=2, wait_seconds=10)
                else:
                    deleted = tsSHelper.deleteStrictly(f"DELETE FROM {table} WHERE {filed}='{max_date}' AND ts_code='{ts_code}'",
                                                      db, what=f"{table} {ts_code} 最后一天 {max_date}", retries=2, wait_seconds=10)
                if deleted:
                    Log.logger.debug(f"已从表 {table} 删除日期为 {max_date} 的数据")
                else:
                    Log.logger.warning(f"无法删除表 {table} 中日期为 {max_date} 的数据：留给采集循环到这一天时先删再写")
                    
                return max_date
            except Exception as query_error:
                # 【bug 3 修复】查询出错绝不静默退回 20000104 —— 那会触发从 2000 年全量重抓(石器时代)。
                # 先去掉 ts_code 过滤重查全表 MAX(原错误多来自 ts_code 过滤或瞬态 DB 锁);
                # 重查到日期就从真实最大日续传; 仍失败则回退近 7 天 + CRITICAL 告警,
                # 宁可少抓几天, 也绝不从 2000 重抓 26 年。注: 表不存在/真空表(合法从零)走上面 548/560 仍返回 20000104。
                Log.logger.error(f"查询表 {table} 最大日期出错(ts_code={ts_code}): {query_error}; 尝试无 ts_code 重查全表 MAX")
                try:
                    r2 = DB.select_to_list(f"SELECT MAX({filed}) as max_date FROM {table}", db)
                    if r2 and r2[0].get('max_date'):
                        md = str(r2[0]['max_date'])
                        Log.logger.warning(f"重查成功: 表 {table} 真实最大日={md}, 从此续传(不再退回 2000)")
                        return md
                except Exception as e2:
                    Log.logger.error(f"无 ts_code 重查仍失败: {e2}")
                from datetime import datetime as _dt, timedelta as _td
                _fb = (_dt.now() - _td(days=7)).strftime('%Y%m%d')
                Log.logger.critical(f"⚠️ 表 {table} 连续查询失败, 兜底回退近7天({_fb})而非2000; 请检查 DB/锁")
                return _fb
        except Exception as e:
            # 外层兜底同理: 不退回 20000104(会触发全量重抓)
            from datetime import datetime as _dt, timedelta as _td
            _fb = (_dt.now() - _td(days=7)).strftime('%Y%m%d')
            Log.logger.critical(f"⚠️ 处理表 {table} 最后日期异常: {e}; 兜底回退近7天({_fb})而非2000, 请检查")
            return _fb


    @staticmethod
    def deleteStrictly(sql, db='default', what='', retries=3, wait_seconds=30, sleep=None):
        """「先删、再写」用的删除：必须真的删掉了才算成功（【走查 B79 2026-12-13】）。

        DB.delete 拿不到写入锁（等 5 分钟）或执行异常时，默认只记一条 ERROR 就返回——采集循环
        原来不检查结果，照常打印「已删除」并把这一天追加进去，表里就是同一天两份
        （2026-10-28 的 A 股日线：11,140 行 = 5,570 × 2）。锁被别的线程占住是常有的事
        （留存日志里 119 次，多在开跑后 5～10 分钟），所以这里等一会再试；
        几次都没删掉就返回 False——调用方必须停止这一天的写入，不能带着旧数据追加。

        Returns:
            True：删除已执行；False：连续 retries 次都没执行
        """
        return DB.delete_strictly(sql, db, what=what, retries=retries, wait_seconds=wait_seconds, sleep=sleep)

    @staticmethod
    def fetchTradeDateData(pro, api, day, retries=3, wait_seconds=15, **extra):
        """按交易日取一次数据：pro.{api}(trade_date=day)。返回 (df, reason)，不抛异常。

        给单日期修复（tsSHelper.replaceTradeDateData）用。为什么不让异常冒出去：采集方法挂着 @tsMonitor，
        它把一切异常都当「未知异常」重试 10 次、每次等 15 秒；这里把「取数」自己的重试做完、有上限
        （限流 / 其它异常各最多 retries 次），调用方拿到 (None, 原因) 再按自己的节奏决定重试还是停。

        extra 会原样传给接口（如 exchange=）：按日取不全、要按交易所分批的接口用（fut_holding，单次上限 2000）。

        Returns:
            (DataFrame, '')：取到了（可能是空表 = 那一天确实没数据）
            (None, 原因)：没取到。当天额度用完 / 没有接口权限这类重试也无意义的，不重试直接返回
        """
        f = getattr(pro, api, None)
        if f is None:
            return None, f'数据源没有接口 {api}'
        for attempt in range(retries + 1):
            try:
                return f(trade_date=day, **extra), ''
            except Exception as e:  # noqa: BLE001
                msg = str(e)
                if tsSHelper.is_permanent_error(e) or tsSHelper.rate_limit_kind(e) in ("day", "hour"):
                    Log.logger.warning(f"{api}: 重试也无意义，放弃取 {day} 的数据: {msg.split('。')[0][:80]}")
                    return None, msg
                if attempt >= retries:
                    Log.logger.error(f"{api}: 取 {day} 的数据重试 {retries} 次仍失败: {msg[:120]}")
                    return None, msg
                Log.logger.warning(f"{api}: 取 {day} 的数据出错，等 {wait_seconds} 秒重试 ({attempt + 1}/{retries}): {msg[:120]}")
                time.sleep(wait_seconds)
        return None, 'unreachable'

    @staticmethod
    def callApi(pro, api, retries=3, wait_seconds=15, **params):
        """调一次 pro.{api}(**params) 并做与 fetchTradeDateData 相同的重试/放弃判定。返回 (df, '') 或 (None, 原因)。
        给要分多次取再合并的接口用（index_basic 按 market / category 分批：单次 8000 行上限，无参一次取不全）。"""
        f = getattr(pro, api, None)
        if f is None:
            return None, f'数据源没有接口 {api}'
        for attempt in range(retries + 1):
            try:
                return f(**params), ''
            except Exception as e:  # noqa: BLE001
                msg = str(e)
                if tsSHelper.is_permanent_error(e) or tsSHelper.rate_limit_kind(e) in ("day", "hour"):
                    Log.logger.warning(f"{api}: 重试也无意义，放弃: {msg.split('。')[0][:80]}")
                    return None, msg
                if tsSHelper.rate_limit_kind(e) == "minute":
                    wait = max(wait_seconds, 60)
                else:
                    wait = wait_seconds
                if attempt >= retries:
                    Log.logger.error(f"{api}: 重试 {retries} 次仍失败: {msg[:120]}")
                    return None, msg
                Log.logger.warning(f"{api}: 调用出错，等 {wait} 秒重试 ({attempt + 1}/{retries}): {msg[:120]}")
                time.sleep(wait)
        return None, 'unreachable'

    @staticmethod
    def replaceWithData(api, table, db, data, min_records=100, allow_shrink=False):
        """把已经取好的 DataFrame 按 getDataAndReplace 的后半段落库：与原表行数比对（少于 50% 或低于 min_records 不换）、
        日期类列转字符串、写 _tmp 表、整表替换。allow_shrink=True 跳过「新 < 旧 50%」保护（原表已知是错数据时用）。返回 bool。"""
        data = data.copy()
        try:
            adapter = DB.get_adapter(db)
            if not adapter:
                Log.logger.error(f"{api}: 无法获取数据库适配器")
                return False
            old_count = 0
            try:
                if adapter.table_exists(table):
                    result = DB.select_to_list(f"SELECT COUNT(*) as cnt FROM {table}", db)
                    old_count = result[0]['cnt'] if result else 0
            except Exception as count_error:
                Log.logger.warning(f"{api}: 无法获取原表记录数: {str(count_error)}")
            if data is None or data.empty:
                Log.logger.warning(f"{api}: 未获取到任何数据，保留原表不变")
                return False
            new_count = len(data)
            if old_count > 0 and new_count < old_count * 0.5 and not allow_shrink:
                Log.logger.warning(f"{api}: 新数据量({new_count})远少于原数据量({old_count})，可能数据不完整，保留原表不变")
                return False
            if new_count < min_records:
                Log.logger.warning(f"{api}: 新数据量({new_count})少于最小阈值({min_records})，可能数据不完整，保留原表不变")
                return False
            for col in data.columns:
                if col in ['ts_code', 'symbol', 'code', 'ann_date', 'end_date', 'trade_date', 'pre_date', 'actual_date'] or \
                   'code' in col.lower() or 'symbol' in col.lower() or 'date' in col.lower():
                    data[col] = data[col].fillna('').astype(str)
            try:
                DB.exec(f"DROP TABLE IF EXISTS {table}_tmp", db)
            except Exception as drop_error:
                Log.logger.warning(f"{api}: 删除临时表失败: {str(drop_error)}")
            DB.safe_to_sql(data, f"{table}_tmp", db, index=False, if_exists='replace', chunksize=5000)
            if not DB.table_exists(f"{table}_tmp", db):
                Log.logger.error(f"{api}: 临时表 {table}_tmp 创建失败")
                return False
            if not tsSHelper.replaceTable(table, db):
                return False
            Log.logger.info(f"{api}: 数据同步完成，共{new_count}条记录")
            return True
        except Exception as e:
            Log.logger.error(f"{api}: 处理数据过程中出错: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    @staticmethod
    def latestTradeDate(db='default', fallback_days=1):
        """库里 astock_index_daily 的最大交易日（YYYYMMDD 字符串）；取不到就用 fallback_days 天前。"""
        try:
            r = DB.select_to_list("SELECT MAX(trade_date) AS d FROM astock_index_daily", db)
            if r and r[0].get('d'):
                return str(r[0]['d'])
        except Exception as e:
            Log.logger.warning(f"latestTradeDate 查询失败: {e}")
        return (datetime.datetime.now() - datetime.timedelta(days=fallback_days)).strftime('%Y%m%d')

    @staticmethod
    def fetchMissingCodes(pro, api, df, day, codes, label=None, sleep=0.12):
        """按日取撞了单次行数上限时，把清单里当天没出现的代码逐个补齐：pro.{api}(ts_code=code, trade_date=day)。
        返回补齐后的 DataFrame（含原 df，按 (ts_code, trade_date) 去重）。日/小时配额用完就停（返回已补的部分，日志说明）；
        分钟级限流由 callApi 退避。（2026-12-21 核查：index_daily 单日上限 10000 → 库里每天正好 10000 行、
        1756 个指数缺当日行情；index_weekly 上限 1000 同理）"""
        import pandas as pd
        if df is None or df.empty or not codes:
            return df
        have = set(df['ts_code'].astype(str))
        missing = [c for c in dict.fromkeys(map(str, codes)) if c not in have]
        if not missing:
            return df
        label = label or f'{api} {day}'
        Log.logger.info(f"{label}: 按日取 {len(df)} 行撞上限，清单里还有 {len(missing)} 个代码没有当日数据，逐个补")
        parts, got = [df], 0
        for i, code in enumerate(missing, 1):
            d, why = tsSHelper.callApi(pro, api, retries=2, ts_code=code, trade_date=day)
            if d is None:
                if tsSHelper.rate_limit_kind(why) in ("day", "hour"):
                    Log.logger.warning(f"{label}: {str(why).split('。')[0][:80]}，已补 {got}/{len(missing)} 个代码，其余留给下次")
                    break
                continue
            if not d.empty:
                if 'trade_date' in d.columns and str(d['trade_date'].iloc[0])[:8].replace('-', '') != day:
                    continue
                parts.append(d)
                got += 1
            if sleep:
                time.sleep(sleep)
            if i % 500 == 0:
                Log.logger.info(f"{label}: 补缺进度 {i}/{len(missing)}")
        out = pd.concat(parts, ignore_index=True)
        if 'ts_code' in out.columns and 'trade_date' in out.columns:
            out = out.drop_duplicates(subset=['ts_code', 'trade_date'], keep='first')
        Log.logger.info(f"{label}: 补缺后 {len(out)} 行（按日 {len(df)} + 补 {len(out) - len(df)}）")
        return out

    @staticmethod
    def getDataWithLastDateCapped(pro, api, table, db, cap, codes=None, codes_sql=None, extra=None, filed='trade_date'):
        """按日增量 + 撞上限补缺。与 getDataWithLastDate 同语义（从库里最大日起、该日先删、逐日追加），区别是某天取回的
        行数 ≥ cap（单次上限）时，用清单（codes 或 codes_sql 查出的 ts_code）把缺的代码逐个补齐再写。
        日/小时配额用完即停（下次续传）。codes_sql 例："SELECT ts_code FROM astock_index_basic"。"""
        lastdate = tsSHelper.getLastDateAndDelete(table=table, filed=filed, ts_code='', db=db)
        cur = datetime.datetime.strptime(lastdate, "%Y%m%d")
        end = datetime.datetime.now()
        n = 0
        while cur <= end:
            day = cur.strftime("%Y%m%d")
            df, why = tsSHelper.fetchTradeDateData(pro, api, day, **(extra or {}))
            if df is None:
                if tsSHelper.rate_limit_kind(why) in ("day", "hour"):
                    Log.logger.warning(f"{api}: {str(why).split('。')[0][:80]}，{day} 起停止（下次续传）")
                    break
                cur += datetime.timedelta(days=1)
                continue
            if not df.empty:
                if len(df) >= cap:
                    if codes is None and codes_sql:
                        try:
                            codes = [r['ts_code'] for r in DB.select_to_list(codes_sql, db)]
                        except Exception as e:
                            Log.logger.warning(f"{api}: 取代码清单失败({e})，{day} 只写按日取到的 {len(df)} 行")
                    if codes:
                        df = tsSHelper.fetchMissingCodes(pro, api, df, day, codes, label=f"{api} {day}")
                DB.safe_to_sql(df, table, db, index=False, if_exists='append', chunksize=5000)
                n += len(df)
            cur += datetime.timedelta(days=1)
            time.sleep(0.12)
        Log.logger.info(f"{api}: 完成，自 {lastdate} 起写入 {n} 行")
        return True

    @staticmethod
    def replaceTradeDateData(pro, api, table, db, target_date):
        """单日期修复：取 target_date 这一天的全部数据，删掉库里这一天的旧数据（必须真的删掉），写入，再回读核对行数。

        只动这一天。不查全表最大日期、不删别的日子——对照 getDataWithLastDate / getLastDateAndDelete：那是
        「从最新日往后」的增量采集，拿来补中间缺的某一天，只会把最新交易日删掉重抓，要补的那天补不到
        （【M3-11 2026-12-19】astock_index_daily 缺 7 个交易日，collector fix 重试 7×3 次 = 最新日被删重抓 21 遍）。

        Args:
            pro: tushare 接口对象
            api: 接口名（pro 上的方法名），按 trade_date=一天 返回当天全部代码
            table: 库表名
            db: 连接名
            target_date: YYYYMMDD

        Returns:
            True：这一天已写入，且库里这一天的行数 == 数据源给的行数
            False：没写。原因见日志——日期格式不对 / 数据源这一天没数据或取数失败 / 数据源返回了别的日期 /
                  旧数据没删掉 / 写入后行数不等
        """
        try:
            datetime.datetime.strptime(str(target_date), '%Y%m%d')
        except (TypeError, ValueError):
            # 日期会被拼进 DELETE / SELECT：不是合法的 YYYYMMDD 就什么都不做
            Log.logger.error(f"{api}: 单日期修复的日期不对（要 YYYYMMDD）: {target_date!r}，{table} 没有改动")
            return False
        day = str(target_date)
        df, _why = tsSHelper.fetchTradeDateData(pro, api, day)
        if df is None:
            return False
        if df.empty:
            Log.logger.warning(f"{api}: 数据源在 {day} 没有数据，{table} 这一天不写")
            return False
        if 'trade_date' in df.columns:
            got = set(df['trade_date'].astype(str).str.replace('-', '', regex=False).str[:8])
            if got != {day}:
                # 数据源无视 trade_date 返回了别的日子：写进去就是「按 day 取数、落库却是别的日子」
                Log.logger.error(f"{api}: 按 {day} 取数却返回了别的日期 {sorted(got)[:3]}，拒绝写入 {table}")
                return False
        if {'ts_code', 'trade_date'} <= set(df.columns):
            df = df.drop_duplicates(subset=['ts_code', 'trade_date'], keep='first')
        # 先删再写，幂等——删除没执行就不写（否则同一天两份；见 tsSHelper.deleteStrictly）
        if not tsSHelper.deleteStrictly(f"DELETE FROM {table} WHERE trade_date='{day}'", db,
                                        what=f"{api} 单日期修复 {day}"):
            Log.logger.error(f"{api}: {table} {day} 的旧数据没删掉，这一天的数据不写入")
            return False
        DB.safe_to_sql(df, table, db, index=False, if_exists='append', chunksize=5000)
        got = DB.select_to_list(f"SELECT COUNT(*) AS c FROM {table} WHERE trade_date='{day}'", db)
        n = int(got[0]['c']) if got else -1
        if n != len(df):
            Log.logger.error(f"{api}: {table} {day} 写入后行数不对（数据源 {len(df)} 行 / 库里 {n} 行），按失败处理")
            return False
        Log.logger.info(f"{api}: 单日期修复完成，{table} {day} 写入 {n} 行")
        return True


    @staticmethod
    def reconcileByCode(pro, api, table, db, codes, since=None, apply=False, sleep=0.5, batch=500):
        """按代码对账（【走查 B72 2026-12-13】）：逐个代码取数据源「现在」的整段数据，与表里同 (ts_code, trade_date) 的行比。

        为什么要它：按日接口的采集（astockprice.getPrice / getDataWithLastDate）只从库里最大日期往后追加——
        数据源事后重述历史（生产库北交所 920 代码的复权因子被整段重写，表里 2025-09-19 起一半新一半旧）、
        中间断采（缺 87 个交易日），采集器都发现不了也不会补。这里提供「按代码回查」这条路。

        Args:
            pro:    tushare 的 pro 对象；api: 接口名（按 ts_code 取，如 adj_factor）
            table:  库里的表名（须有 ts_code / trade_date 两列，其余列当值列）；db: 连接名
            codes:  要对账的代码；since: YYYYMMDD，只比 / 只改这一天及之后的行（不给 = 从头）
            apply:  False 只报告；True 对有差异的代码「删 since 之后的行 → 追加数据源 since 之后的行」
                    （since 之前的行不动——数据源已不返回的早期历史留在库里），做完再对账一遍
            sleep:  两次接口调用之间的秒数；batch: 取库里行时每批多少个代码

        Returns:
            dict：codes / checked / calls（接口调用次数）/ empty（数据源已不返回）/ failed（取数失败，含原因）/
                  value_diff（同一天取值不同）/ only_src（库里缺日期）/ only_db（库里有、数据源已不返回的日期）/
                  changed（前三类之并集）；apply 时另有 rows_delete / rows_insert /
                  after_apply_still_changed（改完后仍有差异 / 取不到的代码，应为空）。

        注意：改库不是数据库事务——中途失败时重跑同一条命令即可（幂等）。表名 / 接口名只接受字母、数字、下划线。"""
        import re as _re
        import numpy as np
        for name, v in (('table', table), ('api', api)):
            if not _re.match(r'^[A-Za-z_][A-Za-z0-9_]*$', str(v)):
                raise ValueError(f'{name} 只能是字母、数字、下划线：{v!r}')
        # 取列名用 LIMIT 1 而不是 WHERE 1=0：框架的 SQLite 适配器把结果转成「字典列表」再建表，0 行时没有列名
        # ——生产的采集库就是 SQLite（12-13 端到端验证时踩到）；表为空就明确报错，不猜列
        cols = [str(c) for c in DB.select_to_df(f'SELECT * FROM {table} LIMIT 1', db).columns]
        if not cols:
            raise ValueError(f'表 {table} 读不到列（表不存在或为空）')
        if 'ts_code' not in cols or 'trade_date' not in cols:
            raise ValueError(f'表 {table} 要有 ts_code / trade_date 两列，实际 {cols}')
        value_cols = [c for c in cols if c not in ('ts_code', 'trade_date')]
        since = str(since) if since else '00000000'
        f = getattr(pro, api)
        codes = [str(c) for c in codes]
        res = {'table': table, 'api': api, 'since': since, 'codes': len(codes), 'checked': 0, 'calls': 0, 'empty': [], 'failed': {},
               'value_diff': [], 'only_src': [], 'only_db': [], 'changed': []}
        src = {}
        for code in codes:
            res['calls'] += 1
            try:
                df = f(ts_code=code)
            except Exception as e:  # noqa: BLE001 —— 取不到的代码不动，记下来
                res['failed'][code] = f'{type(e).__name__}: {str(e)[:80]}'
                continue
            if df is None or len(df) == 0:
                res['empty'].append(code)
                continue
            df = df.copy()
            df['ts_code'] = df['ts_code'].astype(str).str.strip()
            df['trade_date'] = df['trade_date'].astype(str).str.replace('-', '', regex=False).str.strip()
            keep = [c for c in ['ts_code', 'trade_date'] + value_cols if c in df.columns]
            df = df[keep].drop_duplicates(['ts_code', 'trade_date'], keep='last')
            df = df[df['ts_code'] == code]                 # 接口偶尔把别的代码也带回来
            src[code] = df.reset_index(drop=True)
            if sleep:
                time.sleep(sleep)

        parts = []
        for i in range(0, len(codes), batch):
            part = codes[i:i + batch]
            parts.append(DB.select_to_df(f"SELECT * FROM {table} WHERE ts_code IN ({','.join(repr(c) for c in part)})", db))
        ours = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=cols)
        if len(ours):
            ours['ts_code'] = ours['ts_code'].astype(str).str.strip()
            ours['trade_date'] = ours['trade_date'].astype(str).str.replace('-', '', regex=False).str.strip()
            ours = ours.drop_duplicates(['ts_code', 'trade_date'], keep='last')
            ours = ours[ours['trade_date'] >= since].reset_index(drop=True)
        res['checked'] = len(src)

        def _same(a, b):
            """两列值是否相同：能当数比的按数值比（相对误差 1e-9；一个空一个不空算不同，同为空算相同），其余按字符串比。"""
            a2, b2 = pd.to_numeric(a, errors='coerce'), pd.to_numeric(b, errors='coerce')
            num = a2.notna() | b2.notna()
            ok = True
            if num.any():
                ok = bool(np.isclose(a2[num].to_numpy(dtype=float), b2[num].to_numpy(dtype=float), rtol=1e-9, atol=0.0).all())
            rest = ~num
            if rest.any():
                ok = ok and bool((a[rest].astype(str).to_numpy() == b[rest].astype(str).to_numpy()).all())
            return ok

        for code, s in src.items():
            s = s[s['trade_date'] >= since].set_index('trade_date')
            o = ours[ours['ts_code'] == code].set_index('trade_date')
            both = s.index.intersection(o.index)
            diff = False
            for c in value_cols:
                if c in s.columns and c in o.columns and len(both) and not _same(s.loc[both, c], o.loc[both, c]):
                    diff = True
            add, drop = len(s.index.difference(o.index)), len(o.index.difference(s.index))
            if diff:
                res['value_diff'].append(code)
            if add:
                res['only_src'].append(code)
            if drop:
                res['only_db'].append(code)
            if diff or add or drop:
                res['changed'].append(code)
        res['changed'] = sorted(res['changed'])
        if not apply:
            return res

        res['rows_delete'] = res['rows_insert'] = 0
        for code in res['changed']:
            # 【走查 B79】删除 / 写入都要确认真做了：DB.delete 拿不到锁、DB.safe_to_sql 出异常时都只记日志，
            # 原来照常往下走——删除没执行就把新行追加进去，同一个 (ts_code, trade_date) 就有两份
            if not tsSHelper.deleteStrictly(f"DELETE FROM {table} WHERE ts_code={code!r} AND trade_date >= {since!r}",
                                            db, what=f'reconcile {table} {code}'):
                res['failed'][code] = '旧数据没删掉，这个代码没有改'
                continue
            rows = src[code]
            rows = rows[rows['trade_date'] >= since][[c for c in cols if c in rows.columns]]
            res['rows_delete'] += int((ours['ts_code'] == code).sum())
            res['rows_insert'] += len(rows)
            if len(rows):
                if DB.safe_to_sql(rows, table, db, index=False, if_exists='append', chunksize=5000) == 0:
                    res['failed'][code] = '新数据没有写入（拿不到写入锁或写入异常），这个代码现在只有 since 之前的行'
                    res['rows_insert'] -= len(rows)
        again = tsSHelper.reconcileByCode(pro, api, table, db, res['changed'], since=since, apply=False, sleep=sleep)
        res['calls'] += again['calls']
        res['after_apply_still_changed'] = sorted(set(again['changed']) | set(again['failed']) | set(again['empty']))
        return res
