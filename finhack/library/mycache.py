import os
import pickle
import sys
import tempfile
import threading
import time

import redis

from finhack.library.config import Config

try:
    from runtime.constant import *      # KV_CACHE_DIR 等项目内路径（保持原有的 import * 写法）
except ImportError:                     # 不在项目上下文里（单测、仓外脚本）：FileCache 退到系统临时目录
    KV_CACHE_DIR = None


# 【2026-12-09 开箱即用修复】
# 1) 原 FileCache.set/get 用到 time.time() 却没有 import time——带 expire 的写入会 NameError；
#    写入改为「临时文件 + 原子替换」，读到损坏/半截文件按未命中处理。
# 2) 原实现：配置为 redis（模板默认）而本机没有 Redis 时，第一次 mycache.get/set 直接抛
#    ConnectionError，回测被打断。现在 Redis 连不上时降级为文件缓存并告警一次。
# 3) 可用环境变量 FINHACK_CACHE_TYPE=file|redis 临时覆盖 core.conf 的 [cache] type。
_CACHE_TYPE_ENV = 'FINHACK_CACHE_TYPE'
_warned = set()


def _warn_once(tag, msg):
    if tag not in _warned:
        _warned.add(tag)
        print(f"【finhack】{msg}", file=sys.stderr, flush=True)


def cache_type():
    """缓存类型：环境变量 FINHACK_CACHE_TYPE > core.conf [cache] type > redis（与原默认一致）。
    任何非 file 的取值都按 redis 处理（与原实现一致），未知取值提示一次。"""
    t = (os.environ.get(_CACHE_TYPE_ENV) or '').strip().lower()
    if t in ('file', 'redis'):
        return t
    try:
        t = ((Config.get_config('core', 'cache') or {}).get('type') or 'redis')
    except Exception as e:  # noqa: BLE001 —— 配置读不到时按默认处理，不让 import 崩
        _warn_once('cache_cfg', f"缓存：读取 core.conf [cache] 失败（{type(e).__name__}），按 redis 处理。")
        t = 'redis'
    t = (str(t) or 'redis').strip().lower()
    if t not in ('file', 'redis'):
        _warn_once('cache_type', f"缓存：core.conf [cache] type={t!r} 无法识别（可选 file / redis），按 redis 处理。")
        t = 'redis'
    return t


def _kv_cache_dir():
    d = globals().get('KV_CACHE_DIR')
    if d:
        return d
    d = os.path.join(tempfile.gettempdir(), 'finhack_kv_cache')
    _warn_once('kv_dir', f"缓存：不在项目目录下，文件缓存写到临时目录 {d}。")
    return d


class FileCache:
    def __init__(self, cache_dir=None):
        if cache_dir is None:
            cache_dir = _kv_cache_dir()
        self.cache_dir = cache_dir
        if not os.path.exists(cache_dir):
            os.makedirs(cache_dir, exist_ok=True)

    def _get_file_path(self, key):
        safe_key = str(key).replace('/', '_').replace('..', '_')
        return os.path.join(self.cache_dir, safe_key)

    #expire，秒
    def set(self, key, value, expire=None):
        file_path = self._get_file_path(key)
        data_to_store = {
            'expire_at': time.time() + expire if expire else None,
            'value': value
        }
        # 并发写同一个 key：各自写临时文件再原子替换，磁盘上的文件始终是完整的
        tmp = f"{file_path}.tmp.{os.getpid()}.{threading.get_ident()}"
        try:
            with open(tmp, 'wb') as f:
                pickle.dump(data_to_store, f)
            os.replace(tmp, file_path)
        finally:
            if os.path.exists(tmp):
                try:
                    os.remove(tmp)
                except OSError:
                    pass
        return True

    def get(self, key):
        file_path = self._get_file_path(key)
        if not os.path.exists(file_path):
            return None
        try:
            with open(file_path, 'rb') as f:
                data_stored = pickle.load(f)
        except Exception:  # noqa: BLE001 —— 损坏/半截文件按未命中处理
            return None

        # 检查是否过期
        if data_stored['expire_at'] is not None and data_stored['expire_at'] < time.time():
            try:
                os.remove(file_path)  # 删除过期文件（别的进程可能已经删了）
            except OSError:
                pass
            return None

        return data_stored['value']


class RedisCache:
    def __init__(self):
        cfg = Config.get_config('db', 'redis')
        redisPool = redis.ConnectionPool(host=cfg['host'], port=int(cfg['port']),
                                         password=cfg['password'], db=int(cfg['db']))
        self.client = redis.Redis(connection_pool=redisPool)

    def set(self, key, value, expire=0):
        serialized_value = pickle.dumps(value)
        if expire > 0:
            self.client.set(key, serialized_value, ex=expire)
        else:
            self.client.set(key, serialized_value)
        return True

    def get(self, key):
        serialized_value = self.client.get(key)
        if serialized_value is None:
            return None
        # 使用pickle反序列化数据
        return pickle.loads(serialized_value)


class ResilientCache:
    """Redis 优先；Redis 不可用（没起服务、配置缺失、口令错）时降级为文件缓存并告警一次。

    降级只发生在出错之后，Redis 正常时行为与 RedisCache 完全一致。"""

    def __init__(self, backend=None, fallback=None):
        self._fallback = fallback or FileCache()
        self._degraded = False
        if backend is None:
            try:
                backend = RedisCache()
            except Exception as e:  # noqa: BLE001 —— db.conf 缺 [redis] 节/缺键
                self._degrade(e)
                backend = None
        self._backend = backend

    def _degrade(self, err):
        self._degraded = True
        _warn_once(
            'redis_down',
            f"缓存：Redis 不可用（{type(err).__name__}: {str(err)[:120]}），本次运行降级为文件缓存。"
            "请检查 data/config/db.conf 的 [redis] 配置与 Redis 服务；"
            "本机不想装 Redis，可把 data/config/core.conf 的 [cache] type 改为 file。")

    def get(self, key):
        if self._degraded:
            return self._fallback.get(key)
        try:
            return self._backend.get(key)
        except (redis.exceptions.RedisError, OSError) as e:
            self._degrade(e)
            return self._fallback.get(key)

    def set(self, key, value, expire=0):
        if self._degraded:
            return self._fallback.set(key, value, expire=expire or None)
        try:
            return self._backend.set(key, value, expire=expire)
        except (redis.exceptions.RedisError, OSError) as e:
            self._degrade(e)
            return self._fallback.set(key, value, expire=expire or None)


def build_cache(ctype=None):
    """按配置创建缓存对象：file → FileCache；redis（及其它取值）→ ResilientCache。"""
    ctype = (ctype or cache_type() or 'redis').strip().lower()
    if ctype == 'file':
        return FileCache()
    return ResilientCache()


mycache = build_cache()
