import os

import finhack.library.log as Log
from finhack.library.config import Config
from finhack.library.db_adpter.mysql_adapter import MySQLAdapter
from finhack.library.db_adpter.duckdb_adapter import DuckDBAdapter
from finhack.library.db_adpter.sqlite_adapter import SQLiteAdapter

# 【2026-12-09 开箱即用修复】配置缺键/类型未知/构造异常时，原来静默回退到「内存 SQLite」——
# 入库、训练、查询全部"成功"但进程一退出数据就没了（全新环境没装 MySQL 时正是这种情况）。
# 现在默认报错并说明怎么修；确实需要旧行为时设 FINHACK_DB_FALLBACK_SQLITE=1。
_FALLBACK_ENV = 'FINHACK_DB_FALLBACK_SQLITE'


def _fallback_enabled():
    return os.environ.get(_FALLBACK_ENV, '').strip().lower() in ('1', 'true', 'yes', 'on')


class _MissingDbTypeError(Exception):
    """内部信号：连接节不存在或未配置 type（工厂把它转成对外的 ValueError）。"""


class DbAdapterFactory:
    """数据库适配器工厂，负责创建适配器实例"""
    
    _adapters = {}  # 适配器缓存 {connection_name: adapter_instance}
    
    @staticmethod
    def get_adapter(connection='default'):
        """
        获取数据库适配器
        
        Args:
            connection: 数据库连接名称，对应配置文件中的节
            
        Returns:
            对应的数据库适配器实例
        """
        # 检查是否传入了引擎对象而不是连接名
        connection_name = 'default'  # 默认使用default连接
        
        if isinstance(connection, str):
            connection_name = connection
        else:
            # 非字符串连接名处理
            Log.logger.error(f"get_adapter 接收到非字符串连接名: {connection}，将使用默认连接")
            
            # 尝试从引擎对象提取连接信息（主要用于调试）
            try:
                if hasattr(connection, 'url'):
                    url_str = str(connection.url)
                    Log.logger.debug(f"检测到可能的引擎对象，URL: {url_str}")
                else:
                    Log.logger.debug(f"无法识别的连接对象类型: {type(connection)}")
            except:
                pass
        
        # 检查缓存
        if connection_name in DbAdapterFactory._adapters:
            return DbAdapterFactory._adapters[connection_name]
        
        db_type = None   # 异常信息里要用；赋值前就出错时保持 None
        try:
            # 读取数据库配置
            dbcfg = Config.get_config('db', connection_name)
            if 'type' not in dbcfg:
                # 【B05/B24 修复】原实现在这里 sys.exit(1)：库代码直接杀进程，调用方无法
                # 处理，其后的 raise 也是永远到不了的死代码（Config.get_config 对缺失的
                # 节返回 {}，所以「节不存在」与「缺 type」是同一形态）。改为一等异常，
                # 且不落入下面的「回退内存 SQLite」——缺 type 是配置错误，静默回退会让
                # 入库/查询"成功"却什么都没存下。模板 db.conf 的三个 MySQL 节已补 type。
                raise _MissingDbTypeError(
                    f"数据库配置 '{connection_name}' 不存在或缺少 'type' 字段"
                    f"（请在 db.conf 的 [{connection_name}] 节指定 type=mysql/sqlite/duckdb）")
            db_type = dbcfg['type'].lower()
            
            # 根据数据库类型创建适配器
            if db_type == 'duckdb':
                adapter = DuckDBAdapter(dbcfg)
                Log.logger.debug(f"创建DuckDB适配器，连接：{connection_name}")
            elif db_type == 'sqlite':
                adapter = SQLiteAdapter(dbcfg)
                Log.logger.debug(f"创建SQLite适配器，连接：{connection_name}")
            elif db_type == 'mysql':
                # 确保MySQL所需配置都存在
                required_keys = ['host', 'port', 'user', 'password', 'db', 'charset']
                missing_keys = [key for key in required_keys if key not in dbcfg]
                if missing_keys:
                    reason = (f"数据库配置 [{connection_name}] type=mysql 但缺少: {missing_keys}"
                              f"（请在 data/config/db.conf 补齐）")
                    if _fallback_enabled():
                        Log.logger.warning(f"{reason}；{_FALLBACK_ENV}=1 已开启，回退到内存 SQLite（数据不会持久化）")
                        adapter = SQLiteAdapter({'path': ':memory:'})
                    else:
                        raise ValueError(reason)
                else:
                    adapter = MySQLAdapter(dbcfg)
                    Log.logger.debug(f"创建MySQL适配器，连接：{connection_name}")
            else:
                reason = (f"数据库配置 [{connection_name}] 的 type={db_type!r} 无法识别"
                          f"（支持 mysql / sqlite / duckdb）")
                if _fallback_enabled():
                    Log.logger.warning(f"{reason}；{_FALLBACK_ENV}=1 已开启，回退到内存 SQLite（数据不会持久化）")
                    adapter = SQLiteAdapter({'path': ':memory:'})
                else:
                    raise ValueError(reason)
                
            # 缓存适配器实例
            DbAdapterFactory._adapters[connection_name] = adapter
            return adapter
        except _MissingDbTypeError as e:
            Log.logger.error(str(e))
            raise ValueError(str(e)) from None
        except ValueError:
            # 上面主动抛出的配置错误：原样抛给调用方
            raise
        except Exception as e:
            Log.logger.error(f"创建数据库适配器异常（{connection_name}）: {type(e).__name__}: {e}")
            if _fallback_enabled():
                # 旧行为：返回内存SQLite适配器作为回退选项（不缓存，避免把内存库当成长久连接）
                Log.logger.debug(f"异常回退到内存SQLite适配器")
                return SQLiteAdapter({'path': ':memory:'})
            raise ValueError(
                f"创建数据库适配器失败（连接 '{connection_name}', type={db_type}）: "
                f"{type(e).__name__}: {e}\n"
                f"请检查 data/config/db.conf 的 [{connection_name}] 节与对应服务是否可用；"
                f"确需忽略请设 {_FALLBACK_ENV}=1（回退到内存 SQLite，数据不会持久化）。") from e