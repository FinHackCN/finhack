import os
import re
import pandas as pd
import sqlite3
import time
from sqlalchemy import create_engine, text
from typing import List, Dict, Any, Optional, Tuple

import finhack.library.log as Log
from finhack.library.db_adpter.base import DbAdapter
from finhack.library.monitor import dbMonitor, note_swallowed_error, clear_db_error


class SQLiteAdapter(DbAdapter):
    """SQLite数据库适配器实现，增强并发支持"""
    
    # 高性能模式配置
    HIGH_PERFORMANCE_MODE = True  # 启用高性能多线程模式
    
    def __init__(self, config):
        """
        初始化SQLite适配器
        
        Args:
            config: 数据库配置
        """
        self.config = config
        
        self.db_path = config.get('path', ':memory:')
        
        # 高性能模式下的优化配置
        if self.HIGH_PERFORMANCE_MODE:
            # 设置连接超时和重试参数 - 为多线程优化，确保类型转换
            self.timeout = float(config.get('timeout', 120.0))  # 进一步增加连接超时时间(秒)
            self.max_retries = int(config.get('max_retries', 5))  # 增加重试次数
            self.retry_delay = float(config.get('retry_delay', 0.05))  # 进一步减少重试间隔
            self.busy_timeout = int(config.get('busy_timeout', 120000))  # 2分钟忙等待
        else:
            # 标准模式配置
            self.timeout = float(config.get('timeout', 30.0))
            self.max_retries = int(config.get('max_retries', 5))
            self.retry_delay = float(config.get('retry_delay', 1.0))
            self.busy_timeout = int(config.get('busy_timeout', 30000))
        
        # 【v24 B180 2026-12-17】父目录不再在实例化时创建，改到「真正要连库」时（_ensure_parent_dir）:
        # 实例化适配器本身不落盘；库文件不存在时读操作直接按「没有」返回（_db_file_missing）。
    
    def _ensure_parent_dir(self):
        """真正要连库（读已存在的库 / 写入）之前才建父目录。"""
        if self.db_path not in (':memory:', ''):
            parent_dir = os.path.dirname(os.path.abspath(self.db_path))
            if parent_dir:  # 避免空路径（如当前目录）
                os.makedirs(parent_dir, exist_ok=True)
    
    def _db_file_missing(self) -> bool:
        """库文件还不存在（内存库除外）。

        【v24 B180 2026-12-17】读操作遇到这种情形直接按「没有」返回：原来一样去连，sqlite3.connect 会把库文件建出来、
        PRAGMA journal_mode=WAL 再带上 -shm——`finhack check` 在没有采集库的项目里跑一遍，项目就「有」了一个 0 表的
        tushare.sqlite。写操作（采集入库 / 建表）不受影响，照旧建库。"""
        return self.db_path not in (':memory:', '') and not os.path.exists(self.db_path)
    
    def get_engine(self):
        """获取SQLAlchemy引擎，优化多线程支持和连接池配置"""
        try:
            self._ensure_parent_dir()
            uri = f"sqlite:///{self.db_path}"
            return create_engine(
                uri,
                connect_args={
                    'timeout': float(self.timeout),  # 确保 timeout 是浮点数
                    'check_same_thread': False  # 允许多线程使用同一连接
                },
                pool_pre_ping=True,
                pool_recycle=3600,  # 1小时后回收连接
                echo=False  # 生产环境关闭SQL回显
            )
        except Exception as e:
            Log.logger.error(f"获取SQLAlchemy引擎异常: {str(e)}")
            raise
    
    @dbMonitor
    def get_connection(self):
        """获取数据库连接，添加重试机制"""
        self._ensure_parent_dir()
        retries = 0
        last_error = None
        
        while retries <= self.max_retries:
            try:
                conn = sqlite3.connect(
                    self.db_path, 
                    timeout=self.timeout,
                    check_same_thread=False  # 允许多线程访问同一连接
                )
                
                # 尝试执行数据库优化设置，启用WAL模式以支持多线程并发
                try:
                    # 启用外键支持
                    conn.execute("PRAGMA foreign_keys = ON")
                    # 启用WAL模式，支持并发读写，大幅减少锁冲突
                    conn.execute("PRAGMA journal_mode = WAL")
                    # 设置为异步模式，进一步提高性能
                    conn.execute("PRAGMA synchronous = OFF")
                    # 增加缓存大小
                    conn.execute("PRAGMA cache_size = 20000")
                    # 临时文件存储在内存中
                    conn.execute("PRAGMA temp_store = MEMORY")
                    # 设置忙等待超时（毫秒）
                    conn.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout)}")
                    # 启用内存映射提高性能
                    conn.execute("PRAGMA mmap_size = 268435456")  # 256MB
                    # 优化页面大小
                    conn.execute("PRAGMA page_size = 4096")
                    # WAL自动检查点设置
                    conn.execute("PRAGMA wal_autocheckpoint = 1000")
                    # 锁定模式设置为NORMAL，允许并发
                    conn.execute("PRAGMA locking_mode = NORMAL")
                except Exception as pragma_error:
                    # 如果设置PRAGMA失败，记录错误但不中断连接
                    Log.logger.warning(f"设置数据库PRAGMA参数失败: {str(pragma_error)}")
                
                # 设置返回结果为字典形式
                conn.row_factory = sqlite3.Row
                return conn, conn.cursor()
            except sqlite3.OperationalError as e:
                # 数据库锁定或繁忙，使用指数退避重试策略
                if "database is locked" in str(e) or "database is busy" in str(e):
                    retries += 1
                    last_error = e
                    if retries <= self.max_retries:
                        # 指数退避：每次重试延迟时间翻倍
                        backoff_delay = self.retry_delay * (2 * (retries - 1))
                        Log.logger.debug(f"数据库锁定，指数退避重试 ({retries}/{self.max_retries})，延迟 {backoff_delay:.3f}秒: {str(e)}")
                        time.sleep(backoff_delay)
                        continue
                    else:
                        Log.logger.warning(f"数据库锁定，重试次数超限，继续尝试: {str(e)}")
                        # 最后一次尝试：使用最长延迟
                        time.sleep(self.retry_delay * 10)
                        try:
                            conn = sqlite3.connect(
                                self.db_path, 
                                timeout=self.timeout * 2,  # 双倍超时
                                check_same_thread=False
                            )
                            # 简化的PRAGMA设置
                            conn.execute("PRAGMA journal_mode = WAL")
                            conn.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout * 2)}")
                            conn.row_factory = sqlite3.Row
                            return conn, conn.cursor()
                        except:
                            pass
                        break
                elif "disk i/o error" in str(e).lower() or "database disk image is malformed" in str(e).lower():
                    Log.logger.error(f"数据库文件损坏或磁盘错误: {str(e)}")
                    # 【v19 2026-12-16】这里不再自己动手「备份 + 删 WAL/SHM」：
                    #  ① -wal 里可能存着尚未 checkpoint 的已提交事务，删掉就是丢数据（主文件里没有）；
                    #  ② "disk i/o error" 多数是瞬时的（网络盘 / 杀毒 / 临时目录），并不是库坏了；
                    #  ③ 上层 DB.get_adapter 对同一类错误还有一段恢复逻辑，两处各删一半更乱。
                    # 恢复统一放在 DB.get_adapter._recover_sqlite：只有确证损坏（malformed）才把
                    # db / -wal / -shm 整组挪到 .corrupt.<时间戳> 备查后重建；IO 错误不动任何文件。
                    # 返回None，让上层代码处理
                    raise
                else:
                    # 其他错误直接抛出
                    raise
            except Exception as e:
                # 其他错误直接抛出
                raise
        
        # 重试次数用尽，抛出最后一个错误
        if last_error:
            raise last_error
        else:
            raise sqlite3.OperationalError("获取数据库连接失败，原因未知")
    
    @dbMonitor
    def exec_sql(self, sql: str) -> bool:
        """执行SQL语句，兼容MySQL和SQLite语法差异，增强重试机制。

        Returns:
            True 表示执行了。出错时不抛（dbMonitor 记 ERROR 后返回 None / False）——delete 靠它判断删没删。
        """
        # 预处理SQL，确保兼容SQLite语法
        sql = self._adapt_sql_for_sqlite(sql)
        
        max_retries = 100
        for attempt in range(max_retries):
            conn, cursor = None, None
            try:
                conn, cursor = self.get_connection()
                
                # 对于批量操作，使用事务
                if any(keyword in sql.upper() for keyword in ['INSERT', 'UPDATE', 'DELETE']) and 'CREATE' not in sql.upper():
                    cursor.execute("BEGIN IMMEDIATE")
                
                cursor.execute(sql)
                conn.commit()
                Log.logger.debug(f"成功执行SQL: {sql[:100]}...")
                return True
                
            except Exception as e:
                if conn:
                    try:
                        conn.rollback()
                    except:
                        pass
                
                if attempt < max_retries - 1 and ("database is locked" in str(e) or "database is busy" in str(e)):
                    backoff_delay = 0.1 * (2 * attempt)
                    Log.logger.warning(f"执行SQL失败，重试 {attempt + 1}/{max_retries}，延迟 {backoff_delay:.3f}秒: {str(e)}")
                    time.sleep(backoff_delay)
                    continue
                else:
                    Log.logger.error(f"SQLite执行SQL错误: {str(e)}\nSQL: {sql}")
                    raise
            finally:
                if conn:
                    conn.close()
    
    def _adapt_sql_for_sqlite(self, sql: str) -> str:
        """将MySQL语法的SQL转换为SQLite兼容的语法"""
        # 处理RENAME TABLE语法
        if sql.lower().startswith('rename table'):
            parts = sql.split()
            if len(parts) >= 5 and parts[3].lower() == 'to':
                old_table = parts[2]
                new_table = parts[4].rstrip(';')
                sql = f"ALTER TABLE {old_table} RENAME TO {new_table}"
        
        # 处理TRUNCATE语法
        if sql.lower().startswith('truncate table'):
            parts = sql.split()
            if len(parts) >= 3:
                table = parts[2].rstrip(';')
                sql = f"DELETE FROM {table}"
        
        # 处理CREATE INDEX语法，移除列名中的长度限制，例如ts_code(10) -> ts_code
        if sql.lower().startswith('create index'):
            # 使用正则表达式匹配类似 column_name(length) 的模式并替换为 column_name
            sql = re.sub(r'(\w+)\s*\(\d+\)', r'\1', sql)
        
        # 替换ISNULL函数为SQLite兼容的写法
        sql = re.sub(r'(?i)not\s+ISNULL\s*\(([^)]+)\)', r'\1 IS NOT NULL', sql)
        sql = re.sub(r'(?i)ISNULL\s*\(([^)]+)\)', r'\1 IS NULL', sql)
        
        # 替换其他MySQL特有函数
        # ...可以根据需要添加更多替换
        
        return sql
    
    @dbMonitor
    def select_to_list(self, sql: str) -> List[Dict[str, Any]]:
        """执行SQL查询，返回结果列表"""
        # 预处理SQL，确保兼容SQLite语法
        sql = self._adapt_sql_for_sqlite(sql)
        
        result_list = []
        # 【v19 R4】这条路径没挂 dbMonitor、异常在这里被咽掉：记下来，调用方用 last_db_error() 区分「出错」与「没有行」
        clear_db_error()
        if self._db_file_missing():        # 【v24 B180】库文件不存在：按「没有行」返回，不去连（连了会把库建出来）
            return []
        conn, cursor = self.get_connection()
        try:
            cursor.execute(sql)
            for row in cursor.fetchall():
                # 转换sqlite3.Row为字典
                result_dict = {key: row[key] for key in row.keys()}
                result_list.append(result_dict)
        except Exception as e:
            Log.logger.error(f"SQLite查询错误: {str(e)}\nSQL: {sql}")
            note_swallowed_error(e)
        finally:
            conn.close()
        return result_list
    
    @dbMonitor
    def select_to_df(self, sql: str) -> pd.DataFrame:
        """执行SQL查询，返回DataFrame"""
        # 预处理SQL，确保兼容SQLite语法
        sql = self._adapt_sql_for_sqlite(sql)
        
        if self._db_file_missing():        # 【v24 B180】同 select_to_list
            return pd.DataFrame()
        conn, cursor = self.get_connection()
        try:
            cursor.execute(sql)
            columns = [col[0] for col in cursor.description]
            rows = cursor.fetchall()
            # 直接按列建表（SELECT a, a、自连接的同名列都保留）。原来是先把每行转成字典再建表：
            # 字典的键不能重复，结果集里有同名列时会丢列。
            if rows:
                results_df = pd.DataFrame([tuple(row) for row in rows], columns=columns)
            else:
                results_df = pd.DataFrame()
        except Exception as e:
            Log.logger.error(f"SQLite查询错误: {str(e)}\nSQL: {sql}")
            results_df = pd.DataFrame()
        finally:
            conn.close()
        return results_df
    
    @dbMonitor
    def select(self, sql: str) -> List[Dict[str, Any]]:
        """执行SQL查询，返回结果集"""
        return self.select_to_list(sql)
    
    @dbMonitor
    def select_one(self, sql: str) -> Optional[Dict[str, Any]]:
        """执行SQL查询，返回单条结果"""
        results = self.select_to_list(sql)
        if results and len(results) > 0:
            return results[0]
        return None
    
    def to_sql(self, df: pd.DataFrame, table_name: str, if_exists='append', **kwargs) -> int:
        """将DataFrame写入数据库，增强错误处理和重试机制"""
        # 空DataFrame检查
        if df.empty or len(df.columns) == 0:
            Log.logger.warning(f"尝试写入空DataFrame到表 {table_name}, 操作已跳过")
            return 0
        
        # 检查是否启用详细分批监控
        chunksize = kwargs.get('chunksize', None)
        enable_detailed_logging = chunksize and chunksize > 1 and len(df) > chunksize
        
        if enable_detailed_logging:
            # 使用自定义分批写入，提供详细日志
            return self._to_sql_with_detailed_logging(df, table_name, if_exists, **kwargs)
        else:
            # 使用原有的简单写入方式
            return self._to_sql_simple(df, table_name, if_exists, **kwargs)
    
    def _to_sql_simple(self, df: pd.DataFrame, table_name: str, if_exists='append', **kwargs) -> int:
        """简单写入方式（数据量小时使用）"""
        max_retries = 100
        for attempt in range(max_retries):
            try:
                engine = self.get_engine()
                # 显式设置index=False，确保不传递conn参数给pandas
                kwargs.pop('connection', None)  # 移除可能存在的connection参数
                kwargs.pop('con', None)  # 移除可能存在的con参数
                
                # 确保正确设置参数，动态计算chunksize避免"too many SQL variables"错误
                # SQLite默认限制999个参数变量，需要根据列数计算安全的chunksize
                safe_chunksize = max(1, min(999 // max(len(df.columns), 1), 1000))
                user_chunksize = kwargs.get('chunksize', safe_chunksize)
                # 即使用户提供了chunksize，也要确保不超过SQLite限制
                final_chunksize = min(user_chunksize, safe_chunksize)
                kwargs.update({
                    'index': False,
                    'if_exists': if_exists,
                    'chunksize': final_chunksize,
                    'method': 'multi'  # 使用批量插入
                })
                
                result = df.to_sql(table_name, engine, **kwargs)
                
                # 增强日志记录：包含日期范围信息和重试信息
                date_info = self._extract_date_range_info(df)
                if attempt > 0:
                    # 重试成功的情况
                    if date_info:
                        Log.logger.info(f"✅ 数据库重试成功：第 {attempt + 1} 次尝试写入 {len(df)} 条记录到表 {table_name} ({date_info})")
                    else:
                        Log.logger.info(f"✅ 数据库重试成功：第 {attempt + 1} 次尝试写入 {len(df)} 条记录到表 {table_name}")
                else:
                    # 第一次就成功的情况
                    if date_info:
                        Log.logger.info(f"成功写入 {len(df)} 条记录到表 {table_name} ({date_info})")
                    else:
                        Log.logger.info(f"成功写入 {len(df)} 条记录到表 {table_name}")
                return result if result is not None else len(df)
                
            except Exception as e:
                if attempt < max_retries - 1 and ("database is locked" in str(e) or "database is busy" in str(e)):
                    backoff_delay = 0.1 * (2 *  attempt)
                    Log.logger.warning(f"🔄 数据库重试：写入表 {table_name} 第 {attempt + 1}/{max_retries} 次失败，{backoff_delay:.3f}秒后重试: {str(e)}")
                    time.sleep(backoff_delay)
                    continue
                else:
                    if attempt > 0:
                        Log.logger.error(f"💥 数据库重试失败：表 {table_name} 经过 {attempt + 1} 次尝试最终失败: {str(e)}")
                    else:
                        Log.logger.error(f"❌ 写入DataFrame到表 {table_name} 失败: {str(e)}")
                    raise
        
        return 0
    
    def _to_sql_with_detailed_logging(self, df: pd.DataFrame, table_name: str, if_exists='append', **kwargs) -> int:
        """
        详细分批写入方式，提供每个批次的状态监控
        """
        chunksize = kwargs.get('chunksize', 100)
        total_chunks = (len(df) + chunksize - 1) // chunksize
        successful_rows = 0
        
        Log.logger.info(f"开始分批写入到表 {table_name}：总数据 {len(df)} 条，分 {total_chunks} 个批次，每批 {chunksize} 条")
        
        # 准备写入参数
        engine = self.get_engine()
        write_kwargs = kwargs.copy()
        write_kwargs.update({
            'index': False,
            'if_exists': if_exists if successful_rows == 0 else 'append',  # 第一批使用原始策略，后续都是append
            'chunksize': None,  # 不使用pandas的内置分批，我们手动控制
            'method': 'multi'
        })
        write_kwargs.pop('connection', None)
        write_kwargs.pop('con', None)
        
        for i in range(total_chunks):
            start_idx = i * chunksize
            end_idx = min((i + 1) * chunksize, len(df))
            chunk_df = df.iloc[start_idx:end_idx].copy()
            
            batch_info = f"批次 {i+1}/{total_chunks}"
            
            try:
                # 单批次写入（成功时不打印详细日志，减少日志输出）
                current_if_exists = write_kwargs['if_exists'] if i == 0 else 'append'
                chunk_kwargs = write_kwargs.copy()
                chunk_kwargs['if_exists'] = current_if_exists
                
                result = chunk_df.to_sql(table_name, engine, **chunk_kwargs)
                successful_rows += len(chunk_df)
                
            except Exception as e:
                Log.logger.error(f"❌ {batch_info} 写入失败：{str(e)} → 表 {table_name}")
                Log.logger.error(f"❌ 失败详情：第{start_idx+1}-{end_idx}行，包含 {len(chunk_df)} 条记录 → 表 {table_name}")
                
                # 如果是关键错误，准备重试整个写入过程  
                if "database is locked" in str(e) or "database is busy" in str(e):
                    Log.logger.warning(f"🔐 数据库锁定/繁忙，此批次写入将触发上层重试机制")
                    # 清理已写入的部分数据
                    try:
                        if successful_rows > 0:
                            Log.logger.warning(f"🧹 需要清理已写入的 {successful_rows} 条记录以便重试")
                            # 这里可以根据需要决定是否清理部分数据
                    except Exception as cleanup_e:
                        Log.logger.error(f"❌ 清理部分数据失败：{str(cleanup_e)}")
                
                raise Exception(f"分批写入在{batch_info}失败：{str(e)} → 表 {table_name}，已成功写入 {successful_rows} 条，失败 {len(df) - successful_rows} 条")
        
        # 最终验证（只在完成时打印汇总日志）
        date_info = self._extract_date_range_info(df)
        if date_info:
            Log.logger.info(f"✅ 分批写入完成：总计 {successful_rows} 条记录到表 {table_name} ({date_info})")
        else:
            Log.logger.info(f"✅ 分批写入完成：总计 {successful_rows} 条记录到表 {table_name}")
        
        return successful_rows
    
    def _extract_date_range_info(self, df: pd.DataFrame) -> str:
        """
        从DataFrame中提取日期范围信息用于日志记录
        
        Args:
            df: DataFrame数据
            
        Returns:
            包含日期范围的字符串，如果没有找到日期列则返回空字符串
        """
        if df.empty:
            return ""
            
        # 常见的日期列名
        date_columns = [
            'trade_date', 'ann_date', 'end_date', 'start_date', 'list_date', 
            'delist_date', 'date', 'cal_date', 'pre_date', 'actual_date'
        ]
        
        # 查找第一个存在的日期列
        date_col = None
        for col in date_columns:
            if col in df.columns:
                date_col = col
                break
                
        if date_col is None:
            # 查找列名包含"date"的列
            for col in df.columns:
                if 'date' in col.lower():
                    date_col = col
                    break
                    
        if date_col is None:
            return ""
            
        try:
            # 获取该列的非空值
            date_series = df[date_col].dropna()
            if date_series.empty:
                return ""
                
            # 转换为字符串并排序（处理不同格式的日期）
            date_strings = date_series.astype(str).sort_values()
            min_date = date_strings.iloc[0]
            max_date = date_strings.iloc[-1]
            
            # 如果最小日期和最大日期相同，只显示一个日期
            if min_date == max_date:
                return f"日期: {min_date}"
            else:
                return f"日期范围: {min_date} ~ {max_date}"
                
        except Exception as e:
            # 如果日期解析出错，返回空字符串
            return ""
    
    def safe_to_sql(self, df: pd.DataFrame, table_name: str, **kwargs) -> int:
        """安全地将DataFrame写入数据库，处理可能的列缺失问题。类型转换已移除。"""
        # 空DataFrame检查
        if df.empty or len(df.columns) == 0:
            Log.logger.warning(f"尝试写入空DataFrame到表 {table_name}, 操作已跳过")
            return 0
        
        final_to_sql_kwargs = kwargs.copy()
        final_to_sql_kwargs.setdefault('index', False)
        final_to_sql_kwargs.setdefault('if_exists', 'append')
        
        # 动态计算安全的chunksize，避免"too many SQL variables"错误
        # SQLite默认限制999个参数变量，需要根据列数计算
        safe_chunksize = max(1, min(999 // max(len(df.columns), 1), 5000))
        user_chunksize = final_to_sql_kwargs.get('chunksize', safe_chunksize)
        # 即使用户提供了chunksize，也要确保不超过SQLite限制
        final_chunksize = min(user_chunksize, safe_chunksize)
        final_to_sql_kwargs['chunksize'] = final_chunksize

        try:
            # 检查表是否存在，不存在则直接写入
            if not self.table_exists(table_name):
                return self.to_sql(df, table_name, **final_to_sql_kwargs)
                
            # 表存在，获取表的列信息
            conn_for_pragma, _ = self.get_connection() # Need a direct connection for PRAGMA
            try:
                cursor_for_pragma = conn_for_pragma.cursor()
                cursor_for_pragma.execute(f"PRAGMA table_info({table_name})")
                table_info = cursor_for_pragma.fetchall()
                existing_columns = {col["name"] for col in table_info}
                
                missing_columns = [col for col in df.columns if col not in existing_columns]
                
                if missing_columns:
                    Log.logger.info(f"表 {table_name} 缺少 {len(missing_columns)} 列：{ ', '.join(missing_columns)}")
                    for col in missing_columns:
                        try:
                            sql_type = "TEXT"  # 默认为TEXT类型
                            
                            alter_sql = f"ALTER TABLE {table_name} ADD COLUMN \"{col}\" {sql_type}"
                            cursor_for_pragma.execute(alter_sql)
                            conn_for_pragma.commit()
                            Log.logger.info(f"成功添加列 {col} 到表 {table_name}")
                        except Exception as add_col_error:
                            conn_for_pragma.rollback()
                            if "duplicate column name" not in str(add_col_error).lower():
                                Log.logger.error(f"添加列 {col} 到表 {table_name} 失败: {str(add_col_error)}")
                                raise # Re-raise if it's not a duplicate column error
                            else:
                                Log.logger.warning(f"尝试添加已存在的列 {col} 到表 {table_name}: {str(add_col_error)}")
            except Exception as e:
                Log.logger.error(f"检查表 {table_name} 结构或添加列时出错: {str(e)}")
                # 继续执行，尝试写入数据，让后续步骤处理错误
            finally:
                if conn_for_pragma:
                    conn_for_pragma.close()
            
            return self.to_sql(df, table_name, **final_to_sql_kwargs)

        except Exception as e:
            error_str = str(e)
            # 检查是否是"no such column"错误 (SQLite specific)
            if "no such column" in error_str.lower():
                column_match = re.search(r"no such column:?\s*[\x27\x22]?([^\x27\x22 ]+)[\x27\x22]?", error_str.lower())
                if column_match:
                    missing_column = column_match.group(1).strip()
                    Log.logger.warning(f"写入时表 {table_name} 中缺少列 {missing_column}，尝试添加该列")
                    
                    if missing_column in df.columns:
                        conn_for_add, _ = self.get_connection()
                        try:
                            cursor_for_add = conn_for_add.cursor()
                            col_type_str = str(df[missing_column].dtype)
                            sql_type = "TEXT"
                            if 'int' in col_type_str:
                                sql_type = "INTEGER"
                            elif 'float' in col_type_str:
                                sql_type = "REAL"
                            elif 'bool' in col_type_str:
                                sql_type = "INTEGER"
                            elif 'datetime' in col_type_str:
                                sql_type = "TEXT"
                            
                            alter_sql = f"ALTER TABLE {table_name} ADD COLUMN \"{missing_column}\" {sql_type}"
                            cursor_for_add.execute(alter_sql)
                            conn_for_add.commit()
                            Log.logger.info(f"成功添加列 {missing_column} 到表 {table_name}")
                            
                            # 重试写入
                            return self.to_sql(df, table_name, **final_to_sql_kwargs)
                        except Exception as add_error:
                            if conn_for_add: conn_for_add.rollback()
                            Log.logger.error(f"重试时添加列 {missing_column} 失败: {str(add_error)}")
                            raise
                        finally:
                            if conn_for_add:
                                conn_for_add.close()
                    else:
                        Log.logger.error(f"DataFrame 中不包含尝试添加的未知列 {missing_column}")
                        raise
                else:
                     Log.logger.error(f"SQLite写入错误 (无法从错误消息中提取列名): {error_str}")
                     raise # Could not parse column name, re-raise
            
            Log.logger.error(f"SQLite写入DataFrame异常: {error_str}")
            raise
    
    @dbMonitor
    def truncate_table(self, table: str) -> bool:
        """截断表 - 增加表存在性检查"""
        try:
            # 先检查表是否存在
            if not self.table_exists(table):
                Log.logger.warning(f"尝试截断不存在的表 {table}，操作跳过")
                return True  # 表不存在时返回True，因为目标已达到（表为空）
            
            self.exec_sql(f"DELETE FROM {table}")
            Log.logger.info(f"成功截断表 {table}")
            return True
        except Exception as e:
            Log.logger.error(f"截断表 {table} 失败: {str(e)}")
            return False
    
    @dbMonitor
    def delete(self, sql: str) -> bool:
        """执行删除操作。真的执行了才返回 True。

        失败时 exec_sql 外面的 dbMonitor 已经记过 ERROR（不抛）并返回 None / False，这里不能跟着返回——
        DB.delete 靠返回值判断「删没删」：原来这里把 dbMonitor 的返回值原样透传（None），DB.delete 看到没抛异常
        就当删成功了，「先删当天再追加」的采集器照常追加，表里就是同一天两份。
        """
        return self.exec_sql(sql) is True
    
    def table_exists(self, table_name: str) -> bool:
        """检查表是否存在"""
        if self._db_file_missing():        # 【v24 B180】库都还没有 = 表一定不存在
            return False
        try:
            conn, cursor = self.get_connection()
            try:
                cursor.execute(f"SELECT name FROM sqlite_master WHERE type='table' AND name='{table_name}'")
                result = cursor.fetchone()
                return result is not None
            finally:
                conn.close()
        except Exception as e:
            Log.logger.error(f"检查表 {table_name} 是否存在时发生错误: {str(e)}")
            return False
    
    def set_index(self, table: str) -> None:
        """设置表索引"""
        index_list=['ts_code','end_date','trade_date']
        
        # 第一步：尝试识别表的主要类型和需要的唯一约束
        unique_constraint_cols = []
        
        # 价格相关表 - 使用(ts_code, trade_date)作为唯一约束
        if ('price_daily' in table or 'price_weekly' in table or 
            'price_monthly' in table or 'daily' in table or 
            'adj_factor' in table):
            if self.column_exists(table, 'ts_code') and self.column_exists(table, 'trade_date'):
                unique_constraint_cols = ['ts_code', 'trade_date']
        
        # 财务相关表 - 使用(ts_code, end_date)作为唯一约束
        elif ('income' in table or 'balancesheet' in table or 
              'cashflow' in table or 'fina_indicator' in table or
              'express' in table):
            if self.column_exists(table, 'ts_code') and self.column_exists(table, 'end_date'):
                unique_constraint_cols = ['ts_code', 'end_date']
        
        # 公告相关表 - 使用(ts_code, ann_date)作为唯一约束
        elif ('announcement' in table or 'forecast' in table or
              'pledge' in table or 'repurchase' in table or
              'dividend' in table):
            if self.column_exists(table, 'ts_code') and self.column_exists(table, 'ann_date'):
                unique_constraint_cols = ['ts_code', 'ann_date']
        
        # 如果没有识别到特定类型，但存在ts_code和trade_date，也使用它们
        elif self.column_exists(table, 'ts_code') and self.column_exists(table, 'trade_date'):
            unique_constraint_cols = ['ts_code', 'trade_date']
        
        # 如果没有识别到特定类型，但存在ts_code和end_date，使用它们
        elif self.column_exists(table, 'ts_code') and self.column_exists(table, 'end_date'):
            unique_constraint_cols = ['ts_code', 'end_date']
        
        # 第二步：为所有表创建索引
        for index in index_list:
            try:
                # 首先检查表中是否存在该列
                if self.column_exists(table, index):
                    # 对于识别出的需要唯一约束的表
                    if unique_constraint_cols and index == unique_constraint_cols[-1] and self.column_exists(table, unique_constraint_cols[0]):
                        try:
                            # 先尝试删除可能存在的重复数据
                            constraint_cols_str = " AND ".join([f"b.{col} = a.{col}" for col in unique_constraint_cols])
                            self.exec_sql(f"""
                                DELETE FROM {table} 
                                WHERE rowid NOT IN (
                                    SELECT MIN(rowid) 
                                    FROM {table} AS a
                                    GROUP BY {', '.join(unique_constraint_cols)}
                                )
                            """)
                            Log.logger.info(f"已删除表 {table} 中的重复数据")
                            
                            # 创建唯一索引
                            unique_index_name = f"idx_{table}_unique_{'_'.join(unique_constraint_cols)}"
                            self.exec_sql(f"CREATE UNIQUE INDEX IF NOT EXISTS {unique_index_name} ON {table}({', '.join(unique_constraint_cols)})")
                            Log.logger.info(f"为表 {table} 创建唯一索引 ({', '.join(unique_constraint_cols)})")
                        except Exception as unique_error:
                            Log.logger.error(f"为表 {table} 创建唯一索引失败: {str(unique_error)}")
                    
                    # 为所有索引列创建普通索引(如果不是唯一索引的一部分)
                    if not (unique_constraint_cols and index in unique_constraint_cols):
                        sql = f"CREATE INDEX IF NOT EXISTS idx_{table}_{index} ON {table}({index})"
                        self.exec_sql(sql)
                else:
                    Log.logger.warning(f"表 {table} 中不存在列 {index}，跳过创建索引")
            except Exception as e:
                Log.logger.warning(f"为表 {table} 创建索引 {index} 失败: {str(e)}")
                
    def column_exists(self, table: str, column: str) -> bool:
        """检查表中是否存在指定列"""
        if self._db_file_missing():        # 【v24 B180】库都还没有 = 列一定不存在
            return False
        try:
            conn, cursor = self.get_connection()
            try:
                cursor.execute(f"PRAGMA table_info({table})")
                columns = [col["name"] for col in cursor.fetchall()]
                return column in columns
            finally:
                conn.close()
        except Exception as e:
            Log.logger.error(f"检查列 {column} 是否存在时发生错误: {str(e)}")
            return False
    
    @dbMonitor
    def replace_table(self, target_table: str, source_table: str) -> Tuple[bool, str]:
        """
        替换表（将source_table替换为target_table）：原表改名为备份表 → 临时表改名为目标表 → 删备份表。

        【v20 B175 2026-12-16】原来每一步的 exec_sql 失败都会被 dbMonitor 咽掉（只记 ERROR、返回 None），
        这里的代码不看返回值，照样打「成功将临时表重命名为 …」并返回 True——其实目标表已经不在、临时表
        也还在，本次采集等于没生效。现在每一步都看结果；失败返回 (False, 现在还在用的表名)。

        Args:
            target_table: 目标表名
            source_table: 源表名（通常是临时表）

        Returns:
            Tuple[bool, str]: (是否成功, 最终使用的表名；一张表都不剩时为空串)
        """
        try:
            if not self.table_exists(source_table):
                Log.logger.error(f"源表 {source_table} 不存在，{target_table} 没有替换")
                return False, target_table if self.table_exists(target_table) else ""

            backup_table = f"{target_table}_old"
            # 上次在两条改名之间断掉：目标表没了、原数据还在备份表里——先改回来，再按正常流程走
            if not self.table_exists(target_table) and self.table_exists(backup_table):
                if self.exec_sql(f"ALTER TABLE {backup_table} RENAME TO {target_table}") is True:
                    Log.logger.warning(f"上次整表替换中断，已把 {backup_table} 改回 {target_table}")
                else:
                    Log.logger.error(f"{backup_table} 改不回 {target_table}（原数据还在 {backup_table} 里）")
                    return False, backup_table

            target_exists = self.table_exists(target_table)
            if target_exists:
                # 目标表在，备份表里只可能是过期的旧数据：先清掉上次留下的备份表
                if self.table_exists(backup_table):
                    self.exec_sql(f"DROP TABLE IF EXISTS {backup_table}")
                if self.exec_sql(f"ALTER TABLE {target_table} RENAME TO {backup_table}") is not True:
                    Log.logger.error(f"原表 {target_table} 改名备份失败，本次不替换（{target_table} 没有改动）")
                    return False, target_table

            if self.exec_sql(f"ALTER TABLE {source_table} RENAME TO {target_table}") is not True:
                if not target_exists:
                    return False, ""
                if self.exec_sql(f"ALTER TABLE {backup_table} RENAME TO {target_table}") is True:
                    Log.logger.warning(f"临时表 {source_table} 改名失败，已把原表从 {backup_table} 改回 {target_table}")
                    return False, target_table
                Log.logger.error(f"临时表改名失败，且 {backup_table} 改不回 {target_table}（原数据还在 {backup_table} 里）")
                return False, backup_table

            if target_exists:
                if self.exec_sql(f"DROP TABLE IF EXISTS {backup_table}") is not True:
                    Log.logger.warning(f"旧表 {backup_table} 没删掉（不影响使用，下次替换时会先清掉）")
            return True, target_table
        except Exception as e:
            Log.logger.error(f"替换表失败: {str(e)}")
            return False, target_table if self.table_exists(target_table) else ""

    def get_table_columns(self, table_name: str) -> list:
        """获取表的列名列表"""
        try:
            sql = f"PRAGMA table_info({table_name})"
            results = self.select_to_list(sql)
            return [row['name'] for row in results]
        except Exception as e:
            Log.logger.error(f"获取表{table_name}列信息失败: {str(e)}")
            return []

    def get_database_info(self) -> dict:
        """获取数据库配置信息，用于调试和性能分析"""
        if self._db_file_missing():        # 【v24 B180】没有库就没有配置可读
            return {}
        try:
            conn, cursor = self.get_connection()
            info = {}
            try:
                # 检查当前数据库模式
                cursor.execute("PRAGMA journal_mode")
                info['journal_mode'] = cursor.fetchone()[0]
                
                cursor.execute("PRAGMA synchronous")
                info['synchronous'] = cursor.fetchone()[0]
                
                cursor.execute("PRAGMA cache_size")
                info['cache_size'] = cursor.fetchone()[0]
                
                cursor.execute("PRAGMA busy_timeout")
                info['busy_timeout'] = cursor.fetchone()[0]
                
                cursor.execute("PRAGMA locking_mode")
                info['locking_mode'] = cursor.fetchone()[0]
                
                info['high_performance_mode'] = self.HIGH_PERFORMANCE_MODE
                info['timeout'] = self.timeout
                info['max_retries'] = self.max_retries
                info['retry_delay'] = self.retry_delay
                info['busy_timeout_config'] = self.busy_timeout
                
            finally:
                conn.close()
            
            Log.logger.info(f"SQLite数据库配置: {info}")
            return info
        except Exception as e:
            Log.logger.error(f"获取数据库信息失败: {str(e)}")
            return {}

    def create_temp_table_safe(self, table_name: str, create_sql: str) -> bool:
        """安全创建临时表，专门处理高并发环境下的表创建"""
        max_retries = 100
        for attempt in range(max_retries):
            try:
                # 先检查表是否已存在
                if self.table_exists(table_name):
                    self.exec_sql(f"DROP TABLE {table_name}")
                
                # 创建表
                self.exec_sql(create_sql)
                Log.logger.debug(f"成功创建临时表: {table_name}")
                return True
                
            except Exception as e:
                if attempt < max_retries - 1 and ("database is locked" in str(e) or "database is busy" in str(e)):
                    backoff_delay = 0.2 * (2 * attempt)
                    Log.logger.warning(f"创建临时表 {table_name} 失败，重试 {attempt + 1}/{max_retries}，延迟 {backoff_delay:.3f}秒")
                    time.sleep(backoff_delay)
                    continue
                else:
                    Log.logger.error(f"创建临时表 {table_name} 最终失败: {str(e)}")
                    return False 