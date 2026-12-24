import sys
import os
import re
import threading
import time
import pandas as pd
from finhack.library.config import Config
import finhack.library.log as Log
from typing import List, Dict, Any, Optional, Union, Tuple
from finhack.library.db_adpter.adapter_factory import DbAdapterFactory

class DB:
    """
    数据库操作统一接口类
    提供统一的数据库访问方法，支持MySQL、DuckDB和SQLite
    隐藏底层适配器细节，让用户代码可以无缝切换数据库

    线程安全说明：
    - 所有写操作（exec, to_sql, safe_to_sql, delete, replace_table）使用全局锁序列化
    - 读操作（select_*, table_exists等）可以并发执行
    - 这是为了解决SQLite多线程并发写入导致的"database is locked"错误
    """

    # 用于缓存数据库适配器
    _adapters = {}

    # 全局数据库写入锁，确保同一时间只有一个线程执行写操作
    # 使用RLock允许同一线程内的嵌套锁定（如replace_table中的多次exec）
    _write_lock = threading.RLock()

    # 锁的统计信息（用于调试）
    _lock_stats = {
        'acquire_count': 0,
        'contention_count': 0,
        'total_wait_time': 0.0
    }
    _stats_lock = threading.Lock()
    
    @staticmethod
    def get_db_engine(connection='default'):
        """
        获取数据库引擎
        
        Args:
            connection: 数据库连接名
            
        Returns:
            数据库引擎对象
        """
        adapter = DbAdapterFactory.get_adapter(connection)
        return adapter.get_engine()
    
    @staticmethod
    def get_adapter(db='default'):
        """
        获取指定的数据库适配器
        
        Args:
            db (str): 数据库配置名称，默认为'default'
            
        Returns:
            DbAdapter: 数据库适配器实例
        """
        try:
            # 检查是否已有缓存
            if db in DB._adapters:
                return DB._adapters[db]
            
            from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
            adapter = DbAdapterFactory.get_adapter(db)
            
            if adapter:
                # 缓存适配器
                DB._adapters[db] = adapter
                return adapter
            else:
                Log.logger.error(f"无法创建数据库适配器: {db}")
                return None
        except ValueError as ve:
            Log.logger.critical(f"数据库配置错误，导致无法获取适配器: {str(ve)}。程序将终止。")
            raise
        except Exception as e:
            # 处理可能的SQLite错误
            msg = str(e).lower()
            if "disk i/o error" in msg or "database disk image is malformed" in msg:
                # 【v19 2026-12-16】原来的「自愈」会先删 -wal / -shm、再删库文件重建，而且两种错误一视同仁：
                #  · "disk i/o error" 多数是瞬时的（网络盘 / 杀毒 / 临时目录），库并没有坏——删掉 WAL 等于丢掉
                #    尚未 checkpoint 的已提交事务，删掉库文件等于整个库被清空（旧数据只剩一份不含 WAL 的拷贝）；
                #  · 重建适配器那行 import 的是不存在的 AdapterFactory（类名是 DbAdapterFactory），必然 ImportError，
                #    被外层 except 吞成「备份数据库文件失败」，库文件却已经删了。
                # 现在只有确证损坏（malformed）才恢复，且是整组挪走备查（不删任何文件）；IO 错误不动文件、返回 None。
                if "database disk image is malformed" in msg:
                    return DB._recover_sqlite(db, e)
                Log.logger.error(f"连接数据库时遇到磁盘I/O错误（库文件未改动，稍后重试）: {str(e)}")
            
            Log.logger.error(f"获取数据库适配器时出错: {str(e)}")
            return None

    @staticmethod
    def _recover_sqlite(db, err):
        """SQLite 库确证损坏（database disk image is malformed）时的恢复：
        把 db / -wal / -shm 整组挪到 <db>.corrupt.<时间戳>（*）备查，再新建一个空库。

        （*）-wal 里可能有尚未 checkpoint 的已提交事务，所以必须跟主文件一起挪、不能删；
        挪不动（文件被占用 / 权限）就什么都不动、返回 None——宁可不可用，也不替用户删数据。
        """
        import os
        import time
        try:
            from finhack.library.config import Config
            db_config = Config.get_config('db', db)
            if not (db_config and db_config.get('type', '').lower() == 'sqlite' and db_config.get('path')):
                Log.logger.error(f"数据库 {db} 确证损坏，但配置不是 sqlite / 没有 path，无法自动恢复: {str(err)}")
                return None
            db_path = db_config['path']
            if not os.path.isabs(db_path):
                db_path = os.path.abspath(os.path.join(os.getcwd(), db_path))
            if not os.path.exists(db_path):
                return None
            stamp = time.strftime('%Y%m%d_%H%M%S')
            moved = []
            try:
                for suffix in ('', '-wal', '-shm'):
                    src = db_path + suffix
                    if os.path.exists(src):
                        dst = f"{db_path}.corrupt.{stamp}{suffix}"
                        os.replace(src, dst)
                        moved.append((src, dst))
            except Exception:
                # 整组挪到一半失败：把已经挪走的挪回去，保持原状（宁可不可用，也不留半截）
                for src, dst in reversed(moved):
                    try:
                        os.replace(dst, src)
                    except Exception:
                        Log.logger.error(f"回滚失败，文件留在: {dst}")
                raise
            Log.logger.critical(
                f"SQLite 库确证损坏，已把原文件整组挪走备查（没有删除任何数据）: {', '.join(d for _s, d in moved)}；"
                f"接下来会新建一个空库。恢复方法：把上面这组文件挪回原路径（或用 sqlite3 .recover 导出），"
                f"原始错误: {str(err)}")
            from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
            adapter = DbAdapterFactory.get_adapter(db)
            if adapter:
                DB._adapters[db] = adapter
            return adapter
        except Exception as rec_err:
            Log.logger.error(f"恢复损坏的 SQLite 库失败（原文件未改动）: {str(rec_err)}")
            return None
    
    @staticmethod
    def exec(sql: str, connection='default') -> None:
        """
        执行SQL语句（线程安全）

        Args:
            sql: SQL语句
            connection: 数据库连接名
        """
        DB.exec_ok(sql, connection)

    @staticmethod
    def exec_ok(sql: str, connection='default') -> bool:
        """
        执行SQL语句（线程安全），并告诉调用方成没成。

        【2026-12-23】exec 按设计恒返回 None——成功、出错、拿不到写锁从返回值上分不出来。preCheck 曾用
        「exec 的返回值是不是 None」判断写入成败，结果只要这次发生过写入就当成失败、变了 / 新增的指标不报。
        需要「写成功才继续」的调用方用本方法；只要副作用、不看成败的照旧用 exec。

        Args:
            sql: SQL语句
            connection: 数据库连接名

        Returns:
            True = 执行了；False = 出错或 5 分钟拿不到写锁（原因已记日志，不抛）
        """
        import time
        start_time = time.time()

        # 获取写入锁，确保线程安全
        lock_acquired = DB._write_lock.acquire(timeout=300)  # 5分钟超时
        if not lock_acquired:
            Log.logger.error(f"获取数据库写入锁超时(5分钟)，SQL执行失败: {sql[:100]}...")
            return False

        try:
            # 更新统计信息
            with DB._stats_lock:
                DB._lock_stats['acquire_count'] += 1
                wait_time = time.time() - start_time
                DB._lock_stats['total_wait_time'] += wait_time
                if wait_time > 0.1:  # 记录等待时间超过100ms的情况
                    DB._lock_stats['contention_count'] += 1

            adapter = DbAdapterFactory.get_adapter(connection)
            try:
                # 适配器的约定是「执行了返回 True」（delete 靠它判断删没删）
                return bool(adapter.exec_sql(sql))
            except Exception as e:
                Log.logger.error(f"执行SQL异常: {str(e)}")
                # 不抛出异常，避免中断程序流程
                return False
        finally:
            DB._write_lock.release()
    
    @staticmethod
    def select_to_list(sql: str, connection='default') -> List[Dict[str, Any]]:
        """
        执行查询，返回字典列表
        
        Args:
            sql: SQL查询
            connection: 数据库连接名
            
        Returns:
            查询结果字典列表
        """
        adapter = DbAdapterFactory.get_adapter(connection)
        try:
            return adapter.select_to_list(sql)
        except Exception as e:
            Log.logger.error(f"执行查询异常: {str(e)}")
            # 【v19 R4】咽掉之前记下原因：调用方用 finhack.library.monitor.last_db_error() 区分「查询出错」与「没有行」
            from finhack.library.monitor import note_swallowed_error
            note_swallowed_error(e)
            return []
    
    @staticmethod
    def select_to_df(sql: str, connection='default') -> pd.DataFrame:
        """
        执行查询，返回DataFrame
        
        Args:
            sql: SQL查询
            connection: 数据库连接名
            
        Returns:
            查询结果DataFrame
        """
        adapter = DbAdapterFactory.get_adapter(connection)
        try:
            return adapter.select_to_df(sql)
        except Exception as e:
            Log.logger.error(f"执行查询异常: {str(e)}")
            return pd.DataFrame()
    
    @staticmethod
    def select(sql: str, connection='default') -> List[Dict[str, Any]]:
        """
        执行查询，返回结果集
        
        Args:
            sql: SQL查询
            connection: 数据库连接名
            
        Returns:
            查询结果集
        """
        adapter = DbAdapterFactory.get_adapter(connection)
        try:
            return adapter.select(sql)
        except Exception as e:
            Log.logger.error(f"执行查询异常: {str(e)}")
            return []
    
    @staticmethod
    def select_one(sql: str, connection='default') -> Optional[Dict[str, Any]]:
        """
        执行查询，返回单条结果
        
        Args:
            sql: SQL查询
            connection: 数据库连接名
            
        Returns:
            单条查询结果
        """
        adapter = DbAdapterFactory.get_adapter(connection)
        try:
            return adapter.select_one(sql)
        except Exception as e:
            Log.logger.error(f"执行查询异常: {str(e)}")
            return None
    
    @staticmethod
    def to_sql(df: pd.DataFrame, table_name: str, connection='default', if_exists='append', **kwargs) -> int:
        """
        将DataFrame写入数据库（线程安全）

        Args:
            df: 待写入的DataFrame
            table_name: 表名
            connection: 数据库连接名
            if_exists: 表已存在时的处理策略
            **kwargs: 其他参数

        Returns:
            写入的行数
        """
        import time
        start_time = time.time()

        # 空DataFrame快速返回
        if df.empty or len(df.columns) == 0:
            return 0

        # 获取写入锁，确保线程安全
        lock_acquired = DB._write_lock.acquire(timeout=300)  # 5分钟超时
        if not lock_acquired:
            Log.logger.error(f"获取数据库写入锁超时(5分钟)，无法写入表 {table_name}")
            return 0

        try:
            # 更新统计信息
            with DB._stats_lock:
                DB._lock_stats['acquire_count'] += 1
                wait_time = time.time() - start_time
                DB._lock_stats['total_wait_time'] += wait_time
                if wait_time > 0.1:
                    DB._lock_stats['contention_count'] += 1

            # 确保connection是字符串
            if not isinstance(connection, str):
                # 尝试从引擎对象中提取连接名称
                if hasattr(connection, 'url') and 'sqlite' in str(connection.url):
                    # 从URL中提取连接名: sqlite:///data/db/tushare.sqlite -> tushare
                    url_str = str(connection.url)
                    if 'tushare' in url_str:
                        Log.logger.warning(f"to_sql收到非字符串连接名, 提取连接为: tushare")
                        connection = 'tushare'
                    else:
                        Log.logger.warning(f"to_sql收到非字符串连接名: {connection}，将使用'default'")
                        connection = 'default'
                else:
                    Log.logger.warning(f"to_sql收到非字符串连接名: {connection}，将使用'default'")
                    connection = 'default'

            # 空DataFrame处理（内部检查，外部已检查但保留安全冗余）
            if df.empty or len(df.columns) == 0:
                return 0

            adapter = DbAdapterFactory.get_adapter(connection)

            # 移除可能会导致问题的参数
            clean_kwargs = kwargs.copy()
            clean_kwargs.pop('con', None)
            clean_kwargs.pop('connection', None)

            return adapter.to_sql(df, table_name, if_exists=if_exists, **clean_kwargs)
        except Exception as e:
            Log.logger.error(f"写入DataFrame异常: {str(e)}")
            return 0
        finally:
            DB._write_lock.release()

    @staticmethod
    def truncate_table(table: str, connection='default') -> bool:
        """
        截断表（线程安全）

        Args:
            table: 表名
            connection: 数据库连接名

        Returns:
            是否成功
        """
        import time
        start_time = time.time()

        # 获取写入锁，确保线程安全
        lock_acquired = DB._write_lock.acquire(timeout=300)
        if not lock_acquired:
            Log.logger.error(f"获取数据库写入锁超时(5分钟)，无法截断表 {table}")
            return False

        try:
            # 更新统计信息
            with DB._stats_lock:
                DB._lock_stats['acquire_count'] += 1
                wait_time = time.time() - start_time
                DB._lock_stats['total_wait_time'] += wait_time
                if wait_time > 0.1:
                    DB._lock_stats['contention_count'] += 1

            adapter = DbAdapterFactory.get_adapter(connection)
            try:
                return adapter.truncate_table(table)
            except Exception as e:
                Log.logger.error(f"截断表异常: {str(e)}")
                return False
        finally:
            DB._write_lock.release()
    
    # 「表不存在」的报错：SQLite「no such table: x」/ DuckDB「Table with name x does not exist!」/
    # MySQL「Table 'db.x' doesn't exist」。括号里是表名。
    _MISSING_TABLE = re.compile(
        r"(?i)no\s+such\s+table:\s*[`\"'\[]?(\w+)"
        r"|table\s+with\s+name\s+[`\"'\[]?(\w+)[`\"'\]]?\s+does\s+not\s+exist"
        r"|table\s+[`\"'\[]?(?:\w+\.)?(\w+)[`\"'\]]?\s+doesn'?t\s+exist")
    _DELETE_TARGET = re.compile(r"(?i)^\s*(?:/\*.*?\*/\s*)?delete\s+from\s+[`\"'\[]?(\w+)")

    @staticmethod
    def _deleted_missing_table(sql: str) -> bool:
        """刚才那次 DELETE 失败，是不是因为要删的表根本不存在。

        「先删当天、再追加」的采集器在空库上第一次跑时表还没建（全量采集从 2000-01-04 起逐日删、写）：
        表都没有，就没有旧数据可删，删除的目的已经达到——算成功，不能让它停下来。
        只认「报错里的表名 == DELETE FROM 的表名」这一种情形，别的一律不算。
        """
        from finhack.library.monitor import last_db_error
        err = last_db_error()
        if err is None:
            return False
        target = DB._DELETE_TARGET.match(sql or '')
        if not target:
            return False
        m = DB._MISSING_TABLE.search(str(err))
        if not m:
            return False
        missing = next((g for g in m.groups() if g), None)
        if not missing or missing.lower() != target.group(1).lower():
            return False
        Log.logger.info(f"表 {missing} 还不存在，没有旧数据要删，删除按已完成处理")
        return True

    @staticmethod
    def delete(sql: str, connection='default', raise_on_fail: bool = False) -> bool:
        """
        执行删除操作（线程安全）

        Args:
            sql: SQL语句
            connection: 数据库连接名
            raise_on_fail: 拿不到写入锁（等 5 分钟）、SQL 出错或执行异常时是否抛出

        Returns:
            删除是否真的执行了。拿不到锁、SQL 出错或执行异常时，默认（历史行为）只记 ERROR 日志并返回
            False；raise_on_fail=True 时直接抛出。「先删当天、再追加」的调用方必须检查结果——
            删除没执行而后面照样追加，表里就是同一天两份（2026-10-28 的 A 股日线 11,140 行 = 5,570×2）。
        """
        import time
        start_time = time.time()

        # 获取写入锁，确保线程安全
        lock_acquired = DB._write_lock.acquire(timeout=300)
        if not lock_acquired:
            msg = f"获取数据库写入锁超时(5分钟)，无法执行删除: {sql[:100]}..."
            if raise_on_fail:
                raise TimeoutError(msg)
            Log.logger.error(msg)
            return False

        try:
            # 更新统计信息
            with DB._stats_lock:
                DB._lock_stats['acquire_count'] += 1
                wait_time = time.time() - start_time
                DB._lock_stats['total_wait_time'] += wait_time
                if wait_time > 0.1:
                    DB._lock_stats['contention_count'] += 1

            adapter = DbAdapterFactory.get_adapter(connection)
            try:
                deleted = adapter.delete(sql)
            except Exception as e:
                if raise_on_fail:
                    raise
                Log.logger.error(f"执行删除异常: {str(e)}")
                return False
            # 适配器只有在 SQL 真的执行了才返回 True。SQL 出错（列名写错…）时适配器不抛——
            # dbMonitor 记一条 ERROR 就返回 None——原来这里不看返回值一律算成功（2026-12-13 实测：
            # DELETE FROM 不存在的表、列名拼错，经 DB.delete 都返回 True）。
            if deleted is not True and not DB._deleted_missing_table(sql):
                msg = f"删除没有执行（SQL 出错，详见上面的 ERROR 日志）: {sql[:100]}"
                if raise_on_fail:
                    raise RuntimeError(msg)
                Log.logger.error(msg)
                return False
            return True
        finally:
            DB._write_lock.release()
    
    @staticmethod
    def delete_strictly(sql: str, connection='default', what: str = '', retries: int = 3, wait_seconds: float = 30,
                        sleep=None) -> bool:
        """「先删、再写」用的删除：必须真的删掉了才算成功（【走查 B79 / B85 2026-12-14】）。

        DB.delete 默认拿不到写入锁（等 5 分钟）或 SQL 出错时只记一条 ERROR 就返回 False——「先删再写」的调用方
        不检查结果就照样追加，表里同一天就是两份。这里等一会再试，几次都没删掉返回 False：调用方必须停止这一步的写入。
        tsSHelper.deleteStrictly 与 BaseCollector.write_db 都走这里。

        Returns:
            True：删除已执行；False：连续 retries 次都没执行（或适配器没执行）
        """
        # 【全面测试第三轮 2026-12-21】time 改为模块顶部导入：函数内 import 拿到的永远是真 time 模块，测试没法只给本模块
        # 换一个「不等待」的 time 替身，只能去动全局 time.sleep——那会让同进程里别的后台线程空转。
        sleep = sleep or time.sleep
        err = None
        for attempt in range(1, max(1, int(retries)) + 1):
            try:
                if DB.delete(sql, connection, raise_on_fail=True):
                    return True
                err = RuntimeError('数据库适配器没有执行删除')
            except Exception as e:
                err = e
            if attempt < retries:
                Log.logger.warning(f"{what or sql[:60]}：旧数据没删掉（{err}），{wait_seconds} 秒后重试 {attempt + 1}/{retries}")
                sleep(wait_seconds)
        Log.logger.error(f"{what or sql[:60]}：旧数据连续 {retries} 次都没删掉（{err}），这一步的数据不写入")
        return False

    @staticmethod
    def count_rows(sql: str, connection='default') -> Optional[int]:
        """SELECT COUNT(*) ... 的结果；查不了返回 None（不抛）。"""
        try:
            row = DB.select_one(sql, connection) or {}
        except Exception as e:
            Log.logger.warning(f"核对行数失败: {str(e)}")
            return None
        for v in (row.values() if isinstance(row, dict) else [row]):
            try:
                return int(v)
            except (TypeError, ValueError):
                continue
        return None

    @staticmethod
    def safe_to_sql(df: pd.DataFrame, table_name: str, connection='default', **kwargs) -> int:
        """
        安全地将DataFrame写入数据库，处理可能的列缺失问题（线程安全）

        Args:
            df: 待写入的DataFrame
            table_name: 表名
            connection: 数据库连接名
            **kwargs: 其他参数

        Returns:
            写入的行数
        """
        import time
        start_time = time.time()

        # 空DataFrame快速返回
        if df.empty or len(df.columns) == 0:
            return 0

        # 获取写入锁，确保线程安全
        lock_acquired = DB._write_lock.acquire(timeout=300)  # 5分钟超时
        if not lock_acquired:
            Log.logger.error(f"获取数据库写入锁超时(5分钟)，无法安全写入表 {table_name}")
            return 0

        try:
            # 更新统计信息
            with DB._stats_lock:
                DB._lock_stats['acquire_count'] += 1
                wait_time = time.time() - start_time
                DB._lock_stats['total_wait_time'] += wait_time
                if wait_time > 0.1:
                    DB._lock_stats['contention_count'] += 1

            # 确保connection是字符串
            if not isinstance(connection, str):
                # 尝试从引擎对象中提取连接名称
                if hasattr(connection, 'url') and 'sqlite' in str(connection.url):
                    # 从URL中提取连接名: sqlite:///data/db/tushare.sqlite -> tushare
                    url_str = str(connection.url)
                    if 'tushare' in url_str:
                        Log.logger.warning(f"safe_to_sql收到非字符串连接名, 提取连接为: tushare")
                        connection = 'tushare'
                    else:
                        Log.logger.warning(f"safe_to_sql收到非字符串连接名: {connection}，将使用'default'")
                        connection = 'default'
                else:
                    Log.logger.warning(f"safe_to_sql收到非字符串连接名: {connection}，将使用'default'")
                    connection = 'default'

            # 空DataFrame处理（内部检查，外部已检查但保留安全冗余）
            if df.empty or len(df.columns) == 0:
                return 0

            adapter = DbAdapterFactory.get_adapter(connection)

            # 移除可能会导致问题的参数
            clean_kwargs = kwargs.copy()
            clean_kwargs.pop('con', None)
            clean_kwargs.pop('connection', None)

            # 确保不重复传递if_exists参数
            if 'if_exists' not in clean_kwargs:
                clean_kwargs['if_exists'] = 'append'

            return adapter.safe_to_sql(df, table_name, **clean_kwargs)
        except Exception as e:
            Log.logger.error(f"安全写入DataFrame异常: {str(e)}")
            return 0
        finally:
            DB._write_lock.release()
    
    @staticmethod
    def table_exists(table_name: str, connection='default') -> bool:
        """
        检查表是否存在
        
        Args:
            table_name: 表名
            connection: 数据库连接名
            
        Returns:
            表是否存在
        """
        adapter = DbAdapterFactory.get_adapter(connection)
        try:
            return adapter.table_exists(table_name)
        except Exception as e:
            Log.logger.error(f"检查表是否存在异常: {str(e)}")
            return False

    @staticmethod
    def get_table_columns(table_name: str, connection='default') -> list:
        """
        取表的列名（三种适配器各自实现；表不存在或出错返回空列表）

        原来需要列名的地方各写各的方言：finhack check 用 PRAGMA table_info（SQLite 才有）、采集器建索引用
        SHOW COLUMNS（MySQL 才有）——采集库一换后端就探不到列。统一走这里。

        Args:
            table_name: 表名
            connection: 数据库连接名

        Returns:
            列名列表
        """
        adapter = DbAdapterFactory.get_adapter(connection)
        try:
            return list(adapter.get_table_columns(table_name) or [])
        except Exception as e:
            Log.logger.error(f"获取表 {table_name} 列名异常: {str(e)}")
            return []
    
    @staticmethod
    def set_index(table: str, connection='default') -> None:
        """
        设置表索引
        
        Args:
            table: 表名
            connection: 数据库连接名
        """
        adapter = DbAdapterFactory.get_adapter(connection)
        try:
            adapter.set_index(table)
        except Exception as e:
            Log.logger.error(f"设置表索引异常: {str(e)}")
    
    # 【v20 B175 2026-12-16】整表替换失败的登记（线程安全）。采集线程里 replace_table 失败原来只留一条 ERROR：
    # 函数返回临时表名、调用方拿去建索引就当成功了——本次采集等于没生效，run 的结果里看不出来
    # （collectThread 只认异常，@tsMonitor 与各接口里的 try/except 又会把异常咽掉）。
    # 现在失败记在这里，TushareCollector.run() 结束时用 pop_replace_failures() 取走并汇总 → 退出码 3。
    _replace_failures = []
    _replace_failures_lock = threading.Lock()

    @staticmethod
    def pop_replace_failures() -> list:
        """取走并清空本进程至今的整表替换失败：[{connection, table, source, in_use, reason}]。"""
        with DB._replace_failures_lock:
            out = list(DB._replace_failures)
            DB._replace_failures.clear()
        return out

    @staticmethod
    def replace_table(target_table: str, source_table: str, connection='default') -> str:
        """
        替换表（将source_table替换为target_table）（线程安全）

        【v20 B175】成败不只看适配器的返回值，还看事实：目标表在、临时表已不在才算成功；否则记一条 ERROR、
        登记到 pop_replace_failures()，并返回空串——成功时返回 target_table，调用方判断成败用
        「返回值是否等于 target_table」（原来失败时返回临时表名，调用方拿去建索引就当成功了）。
        现在还在用的表名记在登记里，供采集结束时汇总打印；采集器统一走 tsSHelper.replaceTable。

        Args:
            target_table: 目标表名
            source_table: 源表名（通常是临时表）
            connection: 数据库连接名

        Returns:
            成功返回 target_table；失败返回空串（失败明细见 pop_replace_failures()）
        """
        import time
        start_time = time.time()

        def _fail(reason, in_use):
            in_use = in_use or ''
            Log.logger.error(f"整表替换失败：{connection}/{target_table} 没有更新（{reason}）；"
                             f"现在还在用的表：{in_use or '（没有）'}")
            with DB._replace_failures_lock:
                DB._replace_failures.append({'connection': connection, 'table': target_table,
                                             'source': source_table, 'in_use': in_use, 'reason': reason})
            return ''

        # 获取写入锁，确保线程安全
        lock_acquired = DB._write_lock.acquire(timeout=300)
        if not lock_acquired:
            return _fail('获取数据库写入锁超时(5分钟)', source_table)

        try:
            # 更新统计信息
            with DB._stats_lock:
                DB._lock_stats['acquire_count'] += 1
                wait_time = time.time() - start_time
                DB._lock_stats['total_wait_time'] += wait_time
                if wait_time > 0.1:
                    DB._lock_stats['contention_count'] += 1

            adapter = DbAdapterFactory.get_adapter(connection)
            try:
                result = adapter.replace_table(target_table, source_table)
            except Exception as e:
                return _fail(f'适配器异常 {type(e).__name__}: {str(e)[:160]}', source_table)

            # 适配器的返回值有三种历史形态：(成功否, 表名) / 布尔 / 表名
            if isinstance(result, tuple) and len(result) == 2:
                success, table_to_use = bool(result[0]), str(result[1] or '')
            elif isinstance(result, bool):
                success, table_to_use = result, (target_table if result else source_table)
            elif isinstance(result, str):
                success, table_to_use = result == target_table, result
            else:
                success, table_to_use = False, source_table

            # 后置校验：适配器说成功不算数——目标表在、临时表已不在才算成功
            try:
                target_ok = bool(adapter.table_exists(target_table))
            except Exception:
                target_ok = False
            try:
                source_gone = not adapter.table_exists(source_table)
            except Exception:
                source_gone = False
            if success and target_ok and source_gone:
                return target_table
            return _fail(f'适配器报告成功={success}，目标表存在={target_ok}，临时表已消失={source_gone}', table_to_use)
        finally:
            DB._write_lock.release()

    def get_lock_stats() -> dict:
        """
        获取数据库写入锁的统计信息

        Returns:
            包含锁统计信息的字典
        """
        with DB._stats_lock:
            stats = DB._lock_stats.copy()

        # 计算平均等待时间
        if stats['acquire_count'] > 0:
            stats['avg_wait_time'] = stats['total_wait_time'] / stats['acquire_count']
        else:
            stats['avg_wait_time'] = 0.0

        # 计算竞争率
        if stats['acquire_count'] > 0:
            stats['contention_rate'] = stats['contention_count'] / stats['acquire_count']
        else:
            stats['contention_rate'] = 0.0

        return stats

    @staticmethod
    def reset_lock_stats() -> None:
        """重置锁统计信息"""
        with DB._stats_lock:
            DB._lock_stats = {
                'acquire_count': 0,
                'contention_count': 0,
                'total_wait_time': 0.0
            }
        Log.logger.info("数据库写入锁统计信息已重置")