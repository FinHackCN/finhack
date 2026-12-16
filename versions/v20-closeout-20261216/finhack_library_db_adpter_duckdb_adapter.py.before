import os
import re
import time
import pandas as pd
import duckdb
from typing import List, Dict, Any, Optional, Tuple

import finhack.library.log as Log
from finhack.library.db_adpter.base import DbAdapter
from finhack.library.monitor import dbMonitor, note_swallowed_error, clear_db_error


class DuckDBLockConflictError(Exception):
    """库文件正被另一个进程打开。

    DuckDB 同一时间只允许一个进程打开库文件——别的进程连只读都打不开，撞上就立即失败。
    这里单独成一个异常类、信息里不带 connect / timeout / locked 这些字样：dbMonitor 是按这些词判断
    「可重试」的，原来把这条错误（信息末尾带网址 …/connect/concurrency）当成可重试错误，
    等 1、2、4、8、16 秒共 31 秒后才返回空结果——调用方拿到空数据，还以为是查询本身没结果。
    适配器自己已经先快速重试过了（见 LOCK_RETRIES），重试完仍撞锁就把它当成明确的失败报出来。
    """


class DuckDBAdapter(DbAdapter):
    """DuckDB数据库适配器实现"""
    
    # 库文件被别的进程占用时的快速重试：采集写一批只要几十毫秒，等一小会儿多半就过去了；
    # 20 次 × 50 毫秒 = 最多 1 秒。仍不行就抛 DuckDBLockConflictError（不再交给 dbMonitor 等 31 秒）。
    LOCK_RETRIES = 20
    LOCK_RETRY_DELAY = 0.05
    # 写入时把 DataFrame 注册成的临时视图名
    _INPUT_VIEW = 'fh_df_in'
    _NOT_BEFORE = re.compile(r'(?i)not\s+$')
    
    def __init__(self, config):
        """
        初始化DuckDB适配器
        
        Args:
            config: 数据库配置
        """
        self.config = config
        self.db_path = config.get('path', ':memory:')
        
        # 非内存数据库需要检测路径
        if self.db_path not in (':memory:', ''):
            abs_path = os.path.abspath(self.db_path)
            parent_dir = os.path.dirname(abs_path)
            
            # 递归创建父目录（如果不存在）
            if parent_dir:  # 避免空路径（如当前目录）
                os.makedirs(parent_dir, exist_ok=True)
                
    @dbMonitor
    def get_engine(self, read_only=False):
        """获取DuckDB连接"""
        return self._connect(read_only=read_only)
    
    @dbMonitor
    def get_connection(self):
        """获取数据库连接"""
        db = self._connect()
        return db, db

    @staticmethod
    def _is_lock_conflict(error) -> bool:
        text = str(error).lower()
        return 'could not set lock on file' in text or 'conflicting lock is held' in text

    def _connect(self, read_only=False):
        """新建连接；库文件被别的进程占用时先快速重试一小会儿，仍不行就抛 DuckDBLockConflictError。

        各个读写方法都走这里而不是 get_engine()：get_engine 外面套着 dbMonitor，它会把异常咽掉返回 None，
        「正被别的进程占用」这条原因就变成一条 NoneType 的报错，看不出发生了什么。
        """
        last = None
        for attempt in range(self.LOCK_RETRIES + 1):
            try:
                return duckdb.connect(self.db_path, read_only=read_only)
            except Exception as e:
                if not self._is_lock_conflict(e):
                    raise
                last = e
                if attempt < self.LOCK_RETRIES:
                    time.sleep(self.LOCK_RETRY_DELAY)
        waited = self.LOCK_RETRIES * self.LOCK_RETRY_DELAY
        pid = re.search(r'PID\s+(\d+)', str(last))
        who = f'（PID {pid.group(1)}）' if pid else ''
        raise DuckDBLockConflictError(
            f"DuckDB 库文件 {self.db_path} 正被另一个进程{who}打开，等了 {waited:g} 秒仍未释放。"
            f"DuckDB 同一时间只允许一个进程打开库文件（只读也不行）：等那个进程结束再试，"
            f"或把 data/config/db.conf 里这个连接的 type 改成 sqlite（采集写库的同时别的进程照样能读）"
        ) from last

    def close(self):
        """每次操作都是新建连接、用完即关，没有需要关的长连接；留这个方法是为了和别的适配器对齐。"""

    @staticmethod
    def _closing_paren(sql: str, open_idx: int) -> int:
        """open_idx 指向一个左括号，返回与它配对的右括号下标（跳过字符串字面量）；找不到返回 -1。"""
        depth, quote, i, n = 0, None, open_idx, len(sql)
        while i < n:
            ch = sql[i]
            if quote:
                if ch == quote:
                    quote = None
            elif ch in ("'", '"'):
                quote = ch
            elif ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
                if depth == 0:
                    return i
            i += 1
        return -1

    @staticmethod
    def _adapt_sql_for_duckdb(sql: str) -> str:
        """把 MySQL 写法的 ISNULL(x) / NOT ISNULL(x) 改成 DuckDB 认的 (x) IS NULL / (x) IS NOT NULL。

        DuckDB 没有 ISNULL 函数。原来是整句字符串替换：ISNULL(x) 被换成「x IS NOT NULL」（语法合法、答案相反）；
        语句里另有右括号（如 IN (…)）时括号不配对，语法错误被吞成空结果。这里按括号配对取参数
        （ISNULL(f(a, b)) 也对），字符串字面量里的 ISNULL 不动，参数整体加括号（ISNULL(a + b) → (a + b) IS NULL）。
        与 SQLite 适配器的 _adapt_sql_for_sqlite 同一语义。不含 ISNULL( 的语句原样返回。
        """
        if not sql or 'ISNULL' not in sql.upper():
            return sql
        out = []
        low = sql.lower()
        i, n, quote = 0, len(sql), None
        while i < n:
            ch = sql[i]
            if quote:
                if ch == quote:
                    quote = None
                out.append(ch)
                i += 1
                continue
            if ch in ("'", '"'):
                quote = ch
                out.append(ch)
                i += 1
                continue
            if low.startswith('isnull', i) and (i == 0 or not (low[i - 1].isalnum() or low[i - 1] == '_')):
                j = i + 6
                while j < n and low[j].isspace():
                    j += 1
                if j < n and low[j] == '(':
                    k = DuckDBAdapter._closing_paren(sql, j)
                    if k > 0:
                        head = ''.join(out)
                        not_m = DuckDBAdapter._NOT_BEFORE.search(head)
                        inner = sql[j + 1:k]
                        if not_m:
                            out = [head[:not_m.start()], f'({inner}) IS NOT NULL']
                        else:
                            out = [head, f'({inner}) IS NULL']
                        i = k + 1
                        continue
            out.append(ch)
            i += 1
        return ''.join(out)
    
    @dbMonitor
    def exec_sql(self, sql: str) -> bool:
        """执行SQL语句。True 表示执行了；出错时不抛（dbMonitor 记 ERROR 后返回 None / False）——delete 靠它判断删没删。"""
        db = self._connect()
        try:
            # 处理表重命名操作，DuckDB使用ALTER TABLE而不是RENAME TABLE
            if sql.lower().startswith('rename table'):
                # 解析表名
                parts = sql.split()
                if len(parts) >= 5 and parts[3].lower() == 'to':
                    old_table = parts[2]
                    new_table = parts[4].rstrip(';')
                    # 使用DuckDB的ALTER TABLE语法
                    sql = f"ALTER TABLE {old_table} RENAME TO {new_table}"
            
            # 替换SQL中的ISNULL函数为DuckDB支持的IS NULL语法
            sql = self._adapt_sql_for_duckdb(sql)
            db.execute(sql).fetchall()
            return True
        except Exception as e:
            Log.logger.error(f"DuckDB执行SQL错误: {str(e)}\nSQL: {sql}")
            raise
        finally:
            db.close()
    
    @dbMonitor
    def select_to_list(self, sql: str) -> List[Dict[str, Any]]:
        """执行SQL查询，返回结果列表"""
        return self._run_query(sql)

    def _run_query(self, sql: str) -> List[Dict[str, Any]]:
        """一次 execute，列名从 description 取，再把每一行拼成字典（与 MySQL / SQLite 适配器同一形状）。

        原来 select / select_to_list 是在「每一行」的循环里又执行一遍整句 SQL 来取列名——
        行数越多越慢（5,370 行的截面查询 4.95 秒，SQLite 适配器 12 毫秒）。
        """
        # 【v19 R4】异常在这里被咽掉（外层 dbMonitor 看不到）：记下来，调用方用 last_db_error() 区分「出错」与「没有行」
        clear_db_error()
        db = self._connect()
        try:
            cursor = db.execute(self._adapt_sql_for_duckdb(sql))
            columns = [col[0] for col in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]
        except Exception as e:
            Log.logger.error(f"DuckDB查询错误: {str(e)}\nSQL: {sql}")
            note_swallowed_error(e)
            return []
        finally:
            db.close()
    
    @dbMonitor
    def select_to_df(self, sql: str) -> pd.DataFrame:
        """执行SQL查询，返回DataFrame"""
        db = self._connect()
        try:
            results = db.execute(self._adapt_sql_for_duckdb(sql)).df()
        except Exception as e:
            Log.logger.error(f"DuckDB查询错误: {str(e)}\nSQL: {sql}")
            results = pd.DataFrame()
        finally:
            db.close()
        return results
    
    @dbMonitor
    def select(self, sql: str) -> List[Dict[str, Any]]:
        """执行SQL查询，返回结果集"""
        return self._run_query(sql)
    
    @dbMonitor
    def select_one(self, sql: str) -> Optional[Dict[str, Any]]:
        """执行SQL查询，返回第一行（字典）；没有行返回 None——与 SQLite 适配器一致。

        原来返回的是一行的 DataFrame。调用方（finhack check 的 default_check）都是 result.get('cnt') 这样按字典用，
        在 DuckDB 库上拿到的是 Series：记录数 / 日期范围要么取错，要么在 try 里抛异常被咽掉。
        """
        db = self._connect()
        try:
            cursor = db.execute(self._adapt_sql_for_duckdb(sql))
            columns = [col[0] for col in cursor.description]
            rows = cursor.fetchall()
            if not rows:
                return None
            return dict(zip(columns, rows[0]))
        except Exception as e:
            Log.logger.error(f"DuckDB查询错误: {str(e)}\nSQL: {sql}")
            return None
        finally:
            db.close()
    
    def to_sql(self, df: pd.DataFrame, table_name: str, if_exists='append', **kwargs) -> int:
        """将DataFrame写入数据库（整批写入，列类型按 DataFrame 的来；返回写入的行数）"""
        kwargs['if_exists'] = if_exists
        return self._write_in_bulk(df, table_name, **kwargs)
    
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
        """安全地将DataFrame写入数据库：表里缺的列自动补上。返回写入的行数。"""
        return self._write_in_bulk(df, table_name, **kwargs)

    @staticmethod
    def _quote(name) -> str:
        return '"' + str(name).replace('"', '""') + '"'

    @staticmethod
    def _run(db, sql: str, parameters=None):
        """execute 之后把结果取完。

        DuckDB 2.0 起，一条语句的结果没取完（哪怕只是 fetchone 过）就去 register 别的视图，会报
        「connection has an unfinished result from execute()」；1.x 没有这个限制。三个版本上
        execute().fetchall() 都可用：DDL / BEGIN / COMMIT 返回空列表，INSERT / DELETE 返回 [(影响行数,)]。
        """
        return db.execute(sql, parameters).fetchall() if parameters is not None else db.execute(sql).fetchall()

    def _write_in_bulk(self, df: pd.DataFrame, table_name: str, if_exists: str = 'append', index=False,
                       dtype=None, **kwargs) -> int:
        """整批写入：DataFrame 注册成视图，INSERT … SELECT，整个过程一个事务。

        原来是把 DataFrame 交给 pandas 的 to_sql。pandas 对非 SQLAlchemy 连接走的是 SQLite 兜底路径——
        用 executemany 逐行写，而 DuckDB 的 executemany 每行自动提交一次刷盘：全市场一个交易日的日线
        5,370 行要 30 秒以上（SQLite 适配器 0.8 秒），tushare 全量采集在默认库上走不通（B88）。
        pandas 还按 SQLite 方言建表：float64 / int64 都成了 4 字节（价格 40.8 读回 40.79999923706055），
        int64 里出现超过 21.47 亿的值整批报错、前面的行已经落库；NaN 写成 0、None 写成空串，调用方的
        DataFrame 还被原地改了类型；表已存在时返回的是 pandas 的 -1 / -2 而不是行数。

        现在：列类型由数据决定（float64 → DOUBLE、int64 → BIGINT、datetime → TIMESTAMP_NS、date 对象 → DATE），
        缺失写 NULL（与 SQLite 适配器一致），不碰调用方的 DataFrame，失败整批回滚，返回写入的行数。
        只在 to_sql 前面包一层 BEGIN 不管用（pandas 用 conn.cursor() 执行，DuckDB 的 cursor() 事务上下文独立，
        实测仍 30 秒/批），所以必须走「注册视图 + INSERT … SELECT」。

        pandas to_sql 的其它参数里：index=True 时把索引写成第一列（默认不写，与 SQLite 适配器一致）；
        dtype={列: 类型} 只在建表时生效；chunksize / method 等按批写入用不上，接受并忽略。
        """
        if df is None or df.empty or len(df.columns) == 0:
            Log.logger.warning(f"尝试写入空DataFrame到表 {table_name}, 操作已跳过")
            return 0
        if if_exists not in ('append', 'replace', 'fail'):
            raise ValueError(f"if_exists 只能是 append / replace / fail，收到的是 {if_exists!r}")
        if kwargs:
            Log.logger.debug(f"DuckDB 适配器整批写入，用不上 pandas to_sql 的这些参数，已忽略：{sorted(kwargs)}")

        data = df.reset_index() if index else df
        data = data.copy(deep=False)                      # 只换列名 / 分类列的表示，不复制数据，也不动调用方
        dup = [c for c in data.columns[data.columns.duplicated()]]
        if dup:
            raise ValueError(f"DataFrame 里有重复的列名 {dup}，没法对应到表 {table_name} 的列")
        data.columns = [str(c) for c in data.columns]
        for col in data.columns:                          # 分类类型会被 DuckDB 当成 ENUM，以后追加新类别会失败
            if str(data[col].dtype) == 'category':
                data[col] = data[col].astype(object)

        db = self._connect()
        view = self._INPUT_VIEW
        in_transaction = False
        try:
            self._run(db, "BEGIN TRANSACTION")
            in_transaction = True
            exists = self._run(
                db, "SELECT count(*) FROM information_schema.tables WHERE lower(table_name) = lower(?)",
                [table_name])[0][0] > 0
            if exists and if_exists == 'fail':
                raise ValueError(f"表 {table_name} already exists（if_exists='fail'）")
            if exists and if_exists == 'replace':
                self._run(db, f"DROP TABLE {self._quote(table_name)}")
                exists = False

            db.register(view, data)
            # 列类型直接用 DuckDB 从视图上推断出来的（与数据一一对应），dtype 参数可以覆盖；整列都是空的会被推成 NULL 类型，按 VARCHAR 建
            types = dict(self._run(
                db, "SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = ? ORDER BY column_index",
                [view]))
            types = {c: (dtype or {}).get(c) or ('VARCHAR' if t.upper().strip('"') == 'NULL' else t)
                     for c, t in types.items()}

            if not exists:
                self._run(db, f"CREATE TABLE {self._quote(table_name)} ("
                              + ", ".join(f"{self._quote(c)} {t}" for c, t in types.items()) + ")")
            else:
                existing = {row[1].lower() for row in self._run(db, f"PRAGMA table_info('{table_name}')")}
                for c, t in types.items():
                    if c.lower() not in existing:         # DuckDB 的列名不分大小写
                        self._run(db, f"ALTER TABLE {self._quote(table_name)} ADD COLUMN {self._quote(c)} {t}")
                        Log.logger.info(f"表 {table_name} 补了一列 {c}（{t}）")

            columns = ", ".join(self._quote(c) for c in types)
            inserted = self._run(
                db, f"INSERT INTO {self._quote(table_name)} ({columns}) SELECT {columns} FROM {self._quote(view)}")
            inserted_rows = inserted[0][0] if inserted and len(inserted[0]) else None
            if inserted_rows != len(data):
                # 按理到不了这里（同一条语句里的视图）；真出现了就整批回滚，不能带着少了的行当成功
                raise RuntimeError(f"INSERT 影响 {inserted_rows} 行，DataFrame 有 {len(data)} 行")
            self._run(db, "COMMIT")
            in_transaction = False
        except Exception as e:
            if in_transaction:
                try:
                    self._run(db, "ROLLBACK")
                except Exception:
                    pass
            if isinstance(e, ValueError):
                Log.logger.error(f"DuckDB写入取消: {str(e)}")
            else:
                Log.logger.error(f"DuckDB写入错误: {str(e)}\n表: {table_name}")
            raise
        finally:
            try:
                db.unregister(view)
            except Exception:
                pass
            db.close()

        rows = len(data)
        date_info = self._extract_date_range_info(data)
        if date_info:
            Log.logger.info(f"成功写入 {rows} 条记录到表 {table_name} ({date_info})")
        else:
            Log.logger.info(f"成功写入 {rows} 条记录到表 {table_name}")
        return rows
    
    @dbMonitor
    def truncate_table(self, table: str) -> bool:
        """截断表 - 增加表存在性检查"""
        try:
            # 先检查表是否存在
            if not self.table_exists(table):
                Log.logger.warning(f"尝试截断不存在的表 {table}，操作跳过")
                return True  # 表不存在时返回True，因为目标已达到（表为空）
            
            # DuckDB不支持TRUNCATE，使用DELETE代替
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
        try:
            db = self.get_engine()
            query = f"SELECT table_name FROM information_schema.tables WHERE table_name='{table_name}'"
            result = db.execute(query).fetchone()
            db.close()
            return result is not None
        except Exception as e:
            Log.logger.error(f"检查表 {table_name} 是否存在时发生错误: {str(e)}")
            return False

    def get_table_columns(self, table_name: str) -> list:
        """获取表的列名列表（与 MySQL / SQLite 适配器同名同义）。

        采集器建索引 tsSHelper.setIndex 靠它判断表里有哪些字段。原来只有另外两个适配器有这个方法，
        DuckDB 上 setIndex 退回去执行 MySQL 方言的 `SHOW COLUMNS FROM 表`——而新项目默认的采集库就是
        DuckDB，于是每张表建完都报一条 ERROR（syntax error at or near "FROM"）并跳过建索引
        （2026-12-13 净室实测 stock_basic / trade_cal 两张表都是这样）。
        表不存在或查询出错时返回空列表，与另外两个适配器一致，由调用方决定怎么处理。
        """
        try:
            db = self.get_engine()
            try:
                # 与 safe_to_sql 里取现有列用同一种写法；列名在第 2 列
                rows = db.execute(f"PRAGMA table_info('{table_name}')").fetchall()
            finally:
                db.close()
            return [row[1] for row in rows]
        except Exception as e:
            Log.logger.error(f"获取表 {table_name} 的列失败: {str(e)}")
            return []
    
    def set_index(self, table: str) -> None:
        """设置表索引"""
        index_list=['ts_code','end_date','trade_date']
        for index in index_list:
            try:
                # DuckDB索引语法 - 不使用列长度限制
                sql = f"CREATE INDEX IF NOT EXISTS idx_{table}_{index} ON {table}({index})"
                self.exec_sql(sql)
            except Exception as e:
                Log.logger.warning(f"为表 {table} 创建索引 {index} 失败: {str(e)}")
        
    @dbMonitor
    def replace_table(self, target_table: str, source_table: str) -> Tuple[bool, str]:
        """
        替换表（将source_table替换为target_table）
        专门处理DuckDB的表替换逻辑
        
        Args:
            target_table: 目标表名
            source_table: 源表名（通常是临时表）
            
        Returns:
            一个元组 (成功状态, 最终使用的表名)
        """
        try:
            # 检查目标表是否存在
            result = self.select_to_list(f"SELECT name FROM sqlite_master WHERE type='table' AND name='{target_table}'")
            if result:
                # 表存在，先尝试删除原表
                try:
                    # 使用 CASCADE 选项删除表及其依赖
                    self.exec_sql(f"DROP TABLE IF EXISTS {target_table} CASCADE")
                    Log.logger.info(f"成功删除原表 {target_table}")
                except Exception as e:
                    Log.logger.error(f"删除原表失败: {str(e)}")
                    # 尝试使用其他方式处理依赖关系
                    try:
                        # 查找依赖关系
                        deps_query = f"SELECT * FROM duckdb_dependencies() WHERE dependency_name = '{target_table}'"
                        deps = self.select_to_list(deps_query)
                        if deps:
                            Log.logger.info(f"表 {target_table} 存在依赖关系，尝试处理")
                        
                        # 再次尝试删除
                        self.exec_sql(f"DROP TABLE IF EXISTS {target_table}")
                    except Exception as inner_e:
                        Log.logger.error(f"处理依赖关系失败: {str(inner_e)}")
                        # 如果无法删除，备份原表
                        self.exec_sql(f"ALTER TABLE {target_table} RENAME TO {target_table}_backup")
                        Log.logger.info(f"已将原表重命名为 {target_table}_backup")
            
            # 重命名临时表
            self.exec_sql(f"ALTER TABLE {source_table} RENAME TO {target_table}")
            Log.logger.info(f"成功将临时表重命名为 {target_table}")
            return True, target_table
        except Exception as e:
            Log.logger.error(f"DuckDB表替换失败: {str(e)}")
            # 如果所有尝试都失败，使用临时表
            Log.logger.warning(f"无法完成表替换，将使用临时表 {source_table} 作为最终表")
            return False, source_table 