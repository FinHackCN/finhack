import os
import re
import pymysql
import pandas as pd
from sqlalchemy import create_engine, text
from typing import List, Dict, Any, Optional, Tuple

import finhack.library.log as Log
from finhack.library.db_adpter.base import DbAdapter
from finhack.library.monitor import dbMonitor


# 【2026-12-09 开箱即用修复】连接失败时 pymysql 只给一句英文（如 "Can't connect to MySQL server on
# '127.0.0.1'"），新用户不知道该去改哪。按错误码附一句中文指引；口令不入日志。
_CONNECT_HINTS = {
    2003: ("MySQL 服务不可达：请确认 MySQL 已启动，且 data/config/db.conf 里该连接的 host/port 正确"
           "（用 script/docker.sh 创建的容器是 127.0.0.1:3307）"),
    2002: "MySQL 服务不可达（socket 文件不存在）：请确认 MySQL 已启动，或改用 TCP 的 host/port",
    1045: "认证失败：请检查 data/config/db.conf 里该连接的 user/password",
    1044: "无权访问该库：请检查 data/config/db.conf 里该连接的 user 与 db，以及 MySQL 里的授权",
    1049: "数据库不存在：请检查 data/config/db.conf 里该连接的 db，或先导入 database/finhack_structure.sql",
    1040: "连接数已满：请稍后重试，或调大 MySQL 的 max_connections",
}


def connect_hint(code):
    """pymysql 错误码 → 中文排查建议（没有对应建议返回 None）。"""
    return _CONNECT_HINTS.get(code)


def describe_connect_error(config, exc):
    """生成一行不含口令的连接失败说明。"""
    where = f"{config.get('host')}:{config.get('port')}/{config.get('db')}"
    hint = connect_hint(exc.args[0] if exc.args else None)
    return f"连接 MySQL 失败 [{where}]: {exc}" + (f" —— {hint}" if hint else "")


class MySQLAdapter(DbAdapter):
    """MySQL数据库适配器实现"""
    
    def __init__(self, config):
        """
        初始化MySQL适配器
        
        Args:
            config: 数据库配置
        """
        self.config = config
        
    @dbMonitor
    def get_engine(self, read_only=False):
        """获取SQLAlchemy引擎"""
        conn_str = f"mysql+pymysql://{self.config['user']}:{self.config['password']}@" \
                  f"{self.config['host']}:{self.config['port']}/{self.config['db']}?charset={self.config['charset']}"
        return create_engine(conn_str, echo=False)
    
    @dbMonitor
    def get_connection(self):
        """获取数据库连接"""
        try:
            db = pymysql.connect(
                host=self.config['host'],
                port=int(self.config['port']), 
                user=self.config['user'], 
                password=self.config['password'], 
                db=self.config['db'], 
                charset=self.config['charset'],
                cursorclass=pymysql.cursors.DictCursor)
        except pymysql.err.OperationalError as e:
            # dbMonitor 会按「connect」字样重试几次再按方法名给默认值；这里先把中文指引写进日志
            if connect_hint(e.args[0] if e.args else None):
                Log.logger.error(describe_connect_error(self.config, e))
            raise
        return db, db.cursor()
    
    @dbMonitor
    def exec_sql(self, sql: str) -> bool:
        """执行SQL语句（出错时抛异常；True 表示执行了——delete 靠它判断删没删）"""
        # 预处理SQL，确保索引语句包含列长度（对于TEXT/BLOB类型）
        sql = self._adapt_sql_for_mysql(sql)
        
        db, cursor = self.get_connection()
        try:
            cursor.execute(sql)
            db.commit()
            return True                 # True 表示执行了：delete 靠它判断删没删
        except Exception as e:
            Log.logger.error(f"MySQL执行SQL错误: {str(e)}\nSQL: {sql}")
            raise
        finally:
            db.close()
            
    def _adapt_sql_for_mysql(self, sql: str) -> str:
        """
        确保SQL语句兼容MySQL语法，尤其是对于索引创建语句
        
        Args:
            sql: 原始SQL语句
            
        Returns:
            str: 处理后的SQL语句
        """
        # 处理CREATE INDEX语句，确保TEXT/BLOB类型的列有长度限制
        if sql.lower().startswith('create index'):
            # 检查是否已包含长度限制
            if not re.search(r'\([^)]+\(\d+\)\)', sql):
                # 尝试为没有长度限制的列添加限制
                # 匹配 "ON table_name (column_name)" 模式
                match = re.search(r'ON\s+(\w+)\s*\(([^)]+)\)', sql)
                if match:
                    table_name = match.group(1)
                    column_name = match.group(2).strip()
                    
                    # 如果是创建TEXT/BLOB类型列的索引但没有指定长度，添加长度限制
                    if not re.search(r'\(\d+\)', column_name):
                        Log.logger.debug(f"为CREATE INDEX语句添加列长度限制: {sql}")
                        # 添加默认长度32
                        sql = sql.replace(f"({column_name})", f"({column_name}(32))")
                        Log.logger.debug(f"处理后的SQL: {sql}")
        
        return sql
    
    @dbMonitor
    def select_to_list(self, sql: str) -> List[Dict[str, Any]]:
        """执行SQL查询，返回结果列表"""
        result_list = []
        db, cursor = self.get_connection()
        try:
            cursor.execute(sql)
            results = cursor.fetchall()
            for row in results:
                result_list.append(row)
        except Exception as e:
            Log.logger.error(f"MySQL查询错误: {str(e)}\nSQL: {sql}")
            raise
        finally:
            db.close()
        return result_list
    
    @dbMonitor
    def select_to_df(self, sql: str) -> pd.DataFrame:
        """执行SQL查询，返回DataFrame；没有行时也带回列名（与 SQLite / DuckDB 适配器一致）"""
        db, cursor = self.get_connection()
        try:
            cursor.execute(sql)
            results = cursor.fetchall()
            if len(results) > 0:
                results = pd.DataFrame(list(results))
            else:
                # 原来空结果是一张没有任何列的空表：调用方按列名取值会 KeyError，「没查到」和「列写错了」更难分辨
                results = pd.DataFrame(columns=[d[0] for d in (cursor.description or [])])
        except Exception as e:
            Log.logger.error(f"MySQL查询错误: {str(e)}\nSQL: {sql}")
            results = pd.DataFrame()
        finally:
            db.close()
        return results
    
    @dbMonitor
    def select(self, sql: str) -> List[Dict[str, Any]]:
        """执行SQL查询，返回结果集（字典列表）"""
        db, cursor = self.get_connection()
        try:
            cursor.execute(sql)
            results = list(cursor.fetchall())      # pymysql 给的是元组，对外统一成列表（与 SQLite / DuckDB 适配器一致）
        except Exception as e:
            Log.logger.error(f"MySQL查询错误: {str(e)}\nSQL: {sql}")
            results = []
        finally:
            cursor.close()
            db.close()
        return results
    
    @dbMonitor
    def select_one(self, sql: str) -> Optional[Dict[str, Any]]:
        """执行SQL查询，返回第一行（字典）；没有行返回 None——与 SQLite / DuckDB 适配器一致。

        原来返回的是「一行的 DataFrame」（经 select_to_df）。调用方都按字典用：finhack check 的 default_check
        写的是 result.get('cnt') / range_result.get('min_date')，db_analyzer 的 DatabaseAnalyzer 写的是
        result['count']——采集库配成 MySQL 时记录数 / 日期范围静默取不到，表分析拿到的是 Series。
        只取第一行，不把整个结果集读进内存；出错记 ERROR 并返回 None（select_* 一族的约定：不向调用方抛）。
        """
        db, cursor = self.get_connection()
        try:
            cursor.execute(sql)
            row = cursor.fetchone()
        except Exception as e:
            Log.logger.error(f"MySQL查询错误: {str(e)}\nSQL: {sql}")
            row = None
        finally:
            cursor.close()
            db.close()
        return dict(row) if row is not None else None
    
    def to_sql(self, df: pd.DataFrame, table_name: str, if_exists='append', **kwargs) -> int:
        """将DataFrame写入数据库"""
        # 空DataFrame检查
        if df.empty or len(df.columns) == 0:
            Log.logger.warning(f"尝试写入空DataFrame到表 {table_name}, 操作已跳过")
            return 0
            
        engine = self.get_engine()
        result = df.to_sql(table_name, engine, index=False, if_exists=if_exists, chunksize=5000)
        
        # 增强日志记录：包含日期范围信息
        date_info = self._extract_date_range_info(df)
        if date_info:
            Log.logger.info(f"成功写入 {len(df)} 条记录到表 {table_name} ({date_info})")
        else:
            Log.logger.info(f"成功写入 {len(df)} 条记录到表 {table_name}")
            
        return result
    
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
            
        engine = self.get_engine()
        
        final_to_sql_kwargs = kwargs.copy()
        final_to_sql_kwargs.setdefault('index', False)
        final_to_sql_kwargs.setdefault('if_exists', 'append')

        try:
            # 类型转换循环已从此方法中移除
            
            # 检查表是否存在
            if not self.table_exists(table_name):
                # 如果表不存在，直接创建表
                return df.to_sql(table_name, engine, **final_to_sql_kwargs)
            
            # 表存在，获取表的列信息
            try:
                columns_query = f"SHOW COLUMNS FROM {table_name}"
                with engine.connect() as conn:
                    result = conn.execute(text(columns_query))
                    existing_columns = {row[0] for row in result.fetchall()}
                
                missing_columns = [col for col in df.columns if col not in existing_columns]
                
                if missing_columns:
                    for col in missing_columns:
                        col_type_str = str(df[col].dtype)
                        sql_type = "VARCHAR(255)"  # 默认类型
                        if "int" in col_type_str:
                            sql_type = "BIGINT"
                        elif "float" in col_type_str:
                            sql_type = "DOUBLE"
                        elif "datetime" in col_type_str:
                            sql_type = "DATETIME"
                        elif "bool" in col_type_str:
                            sql_type = "BOOLEAN" # MySQL supports BOOLEAN (alias for TINYINT(1))
                        
                        alter_query = f"ALTER TABLE {table_name} ADD COLUMN `{col}` {sql_type}"
                        try:
                            with engine.connect() as conn:
                                conn.execute(text(alter_query))
                                conn.commit()
                            Log.logger.info(f"成功添加列 {col} 到表 {table_name}")
                        except Exception as add_col_error:
                            # 如果添加列失败（且不是因为列已存在），记录错误并抛出异常
                            if "Duplicate column" not in str(add_col_error):
                                Log.logger.error(f"添加列 {col} 到表 {table_name} 失败: {str(add_col_error)}")
                                raise
                            else:
                                Log.logger.warning(f"尝试添加已存在的列 {col} 到表 {table_name}: {str(add_col_error)}")
            except Exception as e:
                Log.logger.warning(f"获取表 {table_name} 的列信息或添加列时失败: {str(e)}")
                # 继续尝试写入，让数据库处理或引发更具体的错误
            
            # 尝试写入数据
            return df.to_sql(table_name, engine, **final_to_sql_kwargs)
                
        except Exception as e:
            error_str = str(e)
            # 检查是否是"Unknown column"错误 (MySQL specific)
            unknown_col_match = re.search(r"Unknown column '([^']+)'", error_str)
            
            if unknown_col_match:
                missing_column = unknown_col_match.group(1)
                Log.logger.warning(f"写入时表 {table_name} 中缺少列 {missing_column}，尝试添加该列")
                
                if missing_column in df.columns:
                    sql_type = "VARCHAR(255)"
                    try:
                        with engine.connect() as conn:
                            alter_query = f"ALTER TABLE {table_name} ADD COLUMN `{missing_column}` {sql_type}"
                            conn.execute(text(alter_query))
                            conn.commit()
                        Log.logger.info(f"成功添加列 {missing_column} 到表 {table_name}")
                        
                        # 重试写入操作
                        return df.to_sql(table_name, engine, **final_to_sql_kwargs)
                    except Exception as add_col_error:
                        Log.logger.error(f"重试时添加列 {missing_column} 失败: {str(add_col_error)}")
                        raise # 添加列失败，重新抛出异常
                else:
                    Log.logger.error(f"DataFrame 中不包含尝试添加的未知列 {missing_column}")
                    raise # 列不在DataFrame中，无法修复，重新抛出原始异常
            else:
                # 如果不是我们可以处理的"Unknown column"错误，则重新抛出原始异常
                Log.logger.error(f"MySQL写入DataFrame异常: {str(e)}")
                raise
    
    @dbMonitor
    def truncate_table(self, table: str) -> bool:
        """截断表 - 增加表存在性检查"""
        try:
            # 先检查表是否存在
            if not self.table_exists(table):
                Log.logger.warning(f"尝试截断不存在的表 {table}，操作跳过")
                return True  # 表不存在时返回True，因为目标已达到（表为空）
            
            self.exec_sql(f"TRUNCATE TABLE {table}")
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
        """检查表是否存在（只看 db.conf 里配置的那个库：原来不带 table_schema 条件，别的库里有同名表也会算「存在」）"""
        try:
            engine = self.get_engine()
            with engine.connect() as connection:
                query = ("SELECT 1 FROM information_schema.tables "
                         f"WHERE table_schema = DATABASE() AND table_name = '{table_name}'")
                result = connection.execute(text(query)).fetchone()
                return result is not None
        except Exception as e:
            Log.logger.error(f"检查表 {table_name} 是否存在时发生错误: {str(e)}")
            return False
    
    def set_index(self, table: str) -> None:
        """设置表索引"""
        index_list=['ts_code','end_date','trade_date']
        for index in index_list:
            try:
                # MySQL索引语法 - 使用列长度限制
                sql = f"CREATE INDEX {index} ON {table} ({index}(10))"
                self.exec_sql(sql)
            except Exception as e:
                Log.logger.warning(f"为表 {table} 创建索引 {index} 失败: {str(e)}")
                
    @dbMonitor
    def replace_table(self, target_table: str, source_table: str) -> Tuple[bool, str]:
        """
        替换表（将source_table替换为target_table）：一条 RENAME 同时把原表改成备份表、临时表改成目标表，
        再删备份表。

        【v20 B175 2026-12-16】原来分两条 RENAME，中间有一瞬间目标表不存在；而且每一步的 exec_sql 失败
        都被 dbMonitor 咽掉（返回 None），代码不看返回值——最坏的情况是原表已经改成 _old、临时表没改过来，
        接着把 _old 删掉并 return True：旧数据没了、新数据卡在临时表、日志写着成功。现在两个名字在一条
        语句里一起改（要么都成、要么都不动），每一步都看结果；上次在中间断掉留下的 _old 先改回来。

        Args:
            target_table: 目标表名
            source_table: 源表名（通常是临时表）

        Returns:
            一个元组 (是否成功, 现在还在用的表名；一张表都不剩时为空串)
        """
        try:
            if not self.table_exists(source_table):
                Log.logger.error(f"源表 {source_table} 不存在，{target_table} 没有替换")
                return False, target_table if self.table_exists(target_table) else ""

            backup_table = f"{target_table}_old"
            # 上次在两条改名之间断掉：目标表没了、原数据还在 _old 里——先改回来
            if not self.table_exists(target_table) and self.table_exists(backup_table):
                if self.exec_sql(f"RENAME TABLE {backup_table} TO {target_table}") is True:
                    Log.logger.warning(f"上次整表替换中断，已把 {backup_table} 改回 {target_table}")
                else:
                    Log.logger.error(f"{backup_table} 改不回 {target_table}（原数据还在 {backup_table} 里）")
                    return False, backup_table

            if self.table_exists(target_table):
                # 目标表在，_old 里只可能是过期的旧数据：先清掉上次留下的，否则 RENAME 会因重名失败
                if self.table_exists(backup_table):
                    self.exec_sql(f"DROP TABLE IF EXISTS {backup_table}")
                sql = f"RENAME TABLE {target_table} TO {backup_table}, {source_table} TO {target_table}"
            else:
                sql = f"RENAME TABLE {source_table} TO {target_table}"
            if self.exec_sql(sql) is not True:
                Log.logger.error(f"表替换没有执行成功：{target_table} 没有更新（临时表 {source_table} 原样保留）")
                return False, target_table if self.table_exists(target_table) else ""

            if self.table_exists(backup_table):
                if self.exec_sql(f"DROP TABLE IF EXISTS {backup_table}") is not True:
                    Log.logger.warning(f"旧表 {backup_table} 没删掉（不影响使用，下次替换时会先清掉）")
            return True, target_table
        except Exception as e:
            Log.logger.error(f"MySQL表替换失败: {str(e)}")
            return False, target_table if self.table_exists(target_table) else ""

    def get_table_columns(self, table_name: str) -> list:
        """
        获取表的列名列表
        
        Args:
            table_name: 表名
            
        Returns:
            列名列表
        """
        try:
            db, cursor = self.get_connection()
            try:
                cursor.execute(f"SHOW COLUMNS FROM {table_name}")
                columns = [row['Field'] for row in cursor.fetchall()]
                return columns
            except Exception as e:
                Log.logger.error(f"获取表 {table_name} 的列失败: {str(e)}")
                return []
            finally:
                db.close()
        except Exception as e:
            Log.logger.error(f"获取数据库连接失败: {str(e)}")
            return [] 