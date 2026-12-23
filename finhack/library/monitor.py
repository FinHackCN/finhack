import re
import threading
import time
from finhack.library.alert import alert
import traceback
import finhack.library.log as Log
from finhack.library.db_conn_hint import connect_hint, HARD_CONNECT_CODES
from finhack.library.user_error import rate_limit_kind, DatabaseUnavailable

# dbMonitor 咽掉的最近一次数据库异常（线程内）。它失败时不抛异常、只按方法名返回空结果 / None / False，
# 调用方拿不到出错原因；DB.delete 靠它区分「DELETE 的目标表不存在（没有旧数据，目的已达到）」和
# 真正的 SQL 错误——原来两者都算成功（2026-12-13 实测）。
_last_error = threading.local()

# 只有这些才是「已存在 / 重复」：原来只要错误信息里带 exist 或 duplicate 就直接当已存在、不记日志返回 False，
# 「table does not exist」「column does not exist」这类真正的错误也被咽掉了。
_ALREADY_EXISTS = re.compile(
    r"(?i)already exists|duplicate column|duplicate entry|duplicate key|unique constraint")


def last_db_error():
    """本线程最近一次被 dbMonitor 咽掉的数据库异常；没有则返回 None。"""
    return getattr(_last_error, 'value', None)


def note_swallowed_error(err):
    """【v19 R4 2026-12-16】没挂 dbMonitor、在适配器内部自己吞掉异常的查询路径（SQLite / DuckDB 的
    select_to_list / select_to_df）把异常记到这里——调用方用 last_db_error() 才能区分「查询出错」与
    「真的没有行」。原来这类失败与空结果无法区分：取最大日期时把 SQL 出错当成空表、从 2000 年全量重抓。"""
    _last_error.value = err


def clear_db_error():
    """一次可能吞异常的数据库调用开始前清掉上一条的记录（dbMonitor 自己会清；适配器内部吞异常的路径要显式清）。"""
    _last_error.value = None


# 【2026-12-22 文档走查】「环境缺东西」这类确定性错误：重试没有用、每条 SQL 都会再撞一次，原来每次都打整段 traceback
# （全新环境里一次 trainer run 刷了 78 段、两千多行），而且 downstream 拿到的 last_db_error() 是英文原文，没法照着做。
# 这里认出已知的几种，写清「缺什么、怎么办」，每个方法只提示一次；其余错误的行为不变。
_ENV_HINTS = (
    ("'cryptography' package is required",
     "缺 cryptography 包：PyMySQL 连 MySQL 8 的默认认证（caching_sha2_password）需要它。"
     "在 finhack 所在的环境里执行 pip install cryptography（2026-12-22 起锁文件已含；装的是更早的 requirements 就重跑一次 pip install -e .）"),
)
_env_hinted = set()


def env_hint(error_msg: str):
    """已知的环境问题 → 一句「缺什么、怎么办」；不是则返回 None。"""
    for key, hint in _ENV_HINTS:
        if key in error_msg:
            return hint
    return None


# -----------------------------------------------------------------------------------------------
# 【2026-12-23】框架库连不上时的「跳闸」。
# 原来 dbMonitor 挂在三层上（get_connection / adapter.select_to_df / DB.select_to_df 各 5 次指数退避）：库连不上时
# 一次库调用要重试 5×5×5 遍、等几分钟，一条命令里几十次库调用要跑十几分钟才肯罢休（GitHub runner 上
# `trainer run --vendor=sklearn` 跑满 900 秒被杀；用户本机把端口填错也是这样干等），最后还只是几段英文 traceback。
# 现在：① 配置不对（口令 / 授权 / 库名）第一次失败就跳闸；② 服务不可达保留原来单层的 5 次重试（容忍库里正在重启），
# 重试到底再跳闸；③ 跳闸后同一条命令里后续的库调用立刻抛 DatabaseUnavailable（退出码 4，消息写清哪个库、什么原因、
# 怎么办），内层已抛的，外层不再重试、不改写成空结果；④ 长驻进程（dashboard）里 60 秒后放一次新尝试，库恢复后自愈。
_DB_BREAKER = {}            # 连接签名 → (跳闸时刻, 说明)
_DB_BREAKER_RESET_S = 60


def _conn_sig(instance):
    cfg = getattr(instance, 'config', None)
    if isinstance(cfg, dict):
        return '%s %s' % (cfg.get('path') or '%s:%s/%s' % (cfg.get('host'), cfg.get('port'), cfg.get('db')), type(instance).__name__)
    return type(instance).__name__ if instance is not None else 'static'


def _conn_where(instance):
    cfg = getattr(instance, 'config', None)
    if isinstance(cfg, dict):
        return str(cfg.get('path') or '%s:%s/%s' % (cfg.get('host'), cfg.get('port'), cfg.get('db')))
    return '?'


def _connect_code(exc):
    """pymysql 连接类错误码（异常第一个参数是已知码）；不是连接类错误返回 None。"""
    args = getattr(exc, 'args', None)
    return args[0] if args and isinstance(args[0], int) and connect_hint(args[0]) is not None else None


def _trip(instance, exc, code, hard):
    """跳闸：记下这次的原因，之后同一连接直接抛 DatabaseUnavailable。"""
    where = _conn_where(instance)
    hint = connect_hint(code) or ''
    msg = (f"数据库连不上 [{where}]：{str(exc)[:200]}"
           + (f"\n  {hint}" if hint else '')
           + ("\n  这是配置问题，重试没有用。" if hard else "\n  已重试多次仍连不上，本命令后续不再重试。")
           + "\n  怎么办：按上面的提示改 data/config/db.conf 里对应的连接，或先把数据库启动起来（docs/安装.md）；"
             "更多排查顺序见 docs/常见问题.md。")
    err = DatabaseUnavailable(msg)
    _DB_BREAKER[_conn_sig(instance)] = (time.time(), msg)
    _last_error.value = err
    Log.logger.error(msg.replace('\n', ' '))
    return err


def db_breaker_open_for_test():
    """测试用：清空跳闸状态。"""
    _DB_BREAKER.clear()

class tsMonitor:
    """
    Tushare API调用监视器
    处理限流、权限和异常重试

    重试策略：
    - 每分钟限流：指数退避重试，最大100次
    - 每日/每小时配额用完：立即停止
    - 权限不足：立即停止
    - 其他异常：最多重试10次
    """
    def __init__(self, func):
        self.func = func

    def __get__(self, instance, owner):
        def wrapper(*args, **kwargs):
            res = False
            try_times = 0
            max_retries = 100  # 最大重试次数
            base_delay = 15    # 基础延迟（秒）

            while try_times <= max_retries:
                try:
                    res = self.func(*args, **kwargs)
                    break
                except Exception as e:
                    error_msg = str(e)

                    if rate_limit_kind(error_msg) == "minute":   # 新旧措辞都认（频率超限(N次/分钟)）
                        # 限流错误：指数退避重试
                        try_times += 1
                        if try_times > max_retries:
                            Log.logger.error(f"{self.func.__name__}:达到最大重试次数{max_retries}，停止重试。")
                            alert.send(self.func.__name__, 'Tushare限流，重试次数超限', f'已重试{max_retries}次，请检查账户积分或稍后重试')
                            break

                        # 指数退避：15, 30, 60, 120... 秒
                        delay = min(base_delay * (2 ** (try_times - 1)), 300)  # 最多等待5分钟
                        Log.logger.warning(f"{self.func.__name__}:触发限流，第{try_times}/{max_retries}次重试，等待{delay}秒。\n{error_msg}")
                        time.sleep(delay)
                        continue

                    elif rate_limit_kind(error_msg) in ("day", "hour"):
                        Log.logger.warning(f"{self.func.__name__}:今日/每小时权限已用完，停止重试。\n{error_msg}")
                        break

                    elif "您没有访问该接口的权限" in error_msg:
                        Log.logger.warning(f"{self.func.__name__}:没有访问该接口的权限，停止重试。\n{error_msg}")
                        break

                    else:
                        # 其他异常：最多重试10次
                        if try_times < 10:
                            try_times += 1
                            Log.logger.error(f"{self.func.__name__}:未知异常，第{try_times}/10次重试。\n{error_msg}")
                            alert.send(self.func.__name__, '未知异常，等待重试', str(error_msg))
                            time.sleep(15)
                            continue
                        else:
                            info = traceback.format_exc()
                            Log.logger.error(f"{self.func.__name__}:同步异常，{str(info)}")
                            alert.send(self.func.__name__, '同步异常', str(info))
                            break

            Log.logger.info(f"{self.func.__name__}:同步完毕")
            return res
        return wrapper
        
        
class dbMonitor:
    """
    数据库操作监视器
    处理数据库连接异常和重试
    """
    def __init__(self, func):
        self.func = func
 
    def __get__(self, instance, owner):
        def wrapper(*args, **kwargs):
            res = None
            try_times = 0
            _last_error.value = None
            
            # 设置最大重试次数和延迟
            max_retries = 5
            retry_delay = 1
            
            # 获取方法名，用于日志记录
            func_name = self.func.__name__

            # 已跳闸的连接：不再连、不再重试（到时间就放一次新尝试，看库回来没有）
            sig = _conn_sig(instance)
            tripped = _DB_BREAKER.get(sig)
            if tripped is not None:
                if time.time() - tripped[0] < _DB_BREAKER_RESET_S:
                    raise DatabaseUnavailable(tripped[1])
                _DB_BREAKER.pop(sig, None)
            
            while try_times <= max_retries:
                try:
                    # 如果是类方法调用（instance存在），确保正确传递self参数
                    if instance is not None:
                        res = self.func(instance, *args, **kwargs)
                    else:
                        res = self.func(*args, **kwargs)
                    break
                except DatabaseUnavailable:
                    # 内层已定性「库不可用」：外层不再重试、不改写成空结果
                    raise
                except Exception as e:
                    error_msg = str(e).lower()

                    # 「已存在 / 重复键」：不需要重试，按原语义不记 ERROR、直接返回 False
                    if _ALREADY_EXISTS.search(str(e)):
                        Log.logger.info(f"{func_name}: {str(e)}")
                        _last_error.value = e
                        return False

                    # 连不上库：配置不对立刻跳闸；服务不可达在 get_connection 这一层重试到底再跳闸
                    code = _connect_code(e)
                    if code is not None:
                        hard = code in HARD_CONNECT_CODES
                        if hard or (func_name == 'get_connection' and try_times >= max_retries):
                            raise _trip(instance, e, code, hard) from e

                    # 环境缺东西（如 cryptography）：重试没有用——一句「缺什么、怎么办」，每个方法只提示一次，不打 traceback
                    hint = env_hint(str(e))
                    if hint:
                        err = RuntimeError(f"{hint}（原始错误：{str(e)[:160]}）")
                        _last_error.value = err
                        if func_name == 'get_connection':
                            raise err from e          # 让外层方法也走到这里，按同一个原因收尾
                        if (func_name, hint) not in _env_hinted:
                            _env_hinted.add((func_name, hint))
                            Log.logger.error(f"{func_name}: 数据库操作没有执行——{hint}")
                        if func_name.startswith('select'):
                            if func_name == 'select_to_df':
                                import pandas as pd
                                return pd.DataFrame()
                            elif func_name == 'select_one':
                                return None
                            return []
                        if func_name in ['to_sql', 'safe_to_sql']:
                            return 0
                        return None
                    
                    # 数据库锁定或连接错误需要重试
                    retry_needed = (
                        "database is locked" in error_msg or 
                        "database is busy" in error_msg or
                        "connect" in error_msg or
                        "timeout" in error_msg
                    )
                    
                    if retry_needed and try_times < max_retries:
                        try_times += 1
                        Log.logger.warning(f"{func_name}: 数据库操作异常，等待重试 ({try_times}/{max_retries})。\n{str(e)}")
                        
                        # 记录调用参数，有助于调试
                        if args:
                            arg_str = ", ".join([f"{a}" for a in args])
                            Log.logger.warning(f"参数: {arg_str}")
                        if kwargs:
                            kwarg_str = ", ".join([f"{k}={v}" for k, v in kwargs.items()])
                            Log.logger.warning(f"关键字参数: {kwarg_str}")
                            
                        # 指数退避，每次重试延迟增加
                        sleep_time = retry_delay * (2 ** (try_times - 1))
                        time.sleep(sleep_time)
                        continue
                    else:
                        # 记录详细错误信息
                        info = traceback.format_exc()
                        Log.logger.error(f"{func_name}: 数据库操作失败，{str(e)}\n{info}")
                        _last_error.value = e
                        
                        # 如果是非重试错误或已达到最大重试次数，则停止重试
                        if try_times >= max_retries:
                            Log.logger.error(f"{func_name}: 达到最大重试次数 {max_retries}")
                        
                        # 根据方法返回类型，提供适当的默认值
                        if func_name.startswith('select'):
                            if func_name == 'select_to_df':
                                import pandas as pd
                                return pd.DataFrame()
                            elif func_name == 'select_one':
                                return None
                            else:
                                return []
                        elif func_name in ['table_exists', 'truncate_table']:
                            return False
                        elif func_name in ['to_sql', 'safe_to_sql']:
                            return 0
                        elif func_name == 'replace_table':
                            # 获取源表名参数（通常是第二个参数）
                            source_table = args[1] if len(args) > 1 else None
                            return (False, source_table)
                        elif func_name == 'get_connection':
                            # get_connection 方法应该抛出异常而不是返回None
                            raise e
                        else:
                            return None
            return res
        return wrapper