import os
import sys
from loguru import logger

# 日志级别环境变量化（2026-11-01，P0-0.2）：
# 背景：引擎侧日志走 loguru 默认 stderr handler（DEBUG 级），scheduler 链脚本把 stderr
# 整体重定向进任务日志 → indicators 全量链单次 4.8GB / 3340 万行 DEBUG（磁盘与 grep 灾难）。
# 用法：链环境设 FINHACK_LOG_LEVEL=INFO（或 WARNING）即掐掉海量 DEBUG；未设置时保持
# 原行为（DEBUG）零变化。systemd 侧经 finhack-dc.service 的 Environment= 注入，覆盖
# update_all / daily_indicators / factors_full_rebuild 全部子任务。
# 实现：loguru 默认 handler 的 id 恒为 0（官方保证 "the default handler ... id 0"），
# 此处按 id 精确替换为同格式但受控级别的 stderr handler，不动其余 sink
# （tasks.py 任务抽屉 sink / Log 类文件 sink 均不受影响——后者自带级别参数）。
_ENV_LEVEL = os.environ.get('FINHACK_LOG_LEVEL', '').strip().upper()
if _ENV_LEVEL:
    try:
        logger.remove(0)          # 默认 stderr handler（DEBUG）
    except ValueError:
        pass                       # 已被移除（如 Log 实例化先发生），无需处理
    logger.add(sys.stderr, level=_ENV_LEVEL,
               format="{time} - {name} - {level} - {message}")
_LOG_DEFAULT_LEVEL = _ENV_LEVEL or 'DEBUG'


class Log():
    def __init__(self,module,vendor,action,logs_dir="",background=False,level=None):
        # level 缺省：环境变量优先，无环境变量时保持原默认 DEBUG
        if level is None:
            level = _LOG_DEFAULT_LEVEL
        log_path=f"{logs_dir}{module}_{vendor}_{action}.log"
        logger.remove(handler_id=None) 
        fmt = "{time} - {name} - {level} - {message}"
        logger.add(log_path, level=level, format=fmt, retention='7 days', filter=lambda record: record["extra"].get("name") == "core")

        if background==False:
            logger.add(sys.stderr, level=level, format=fmt, filter=lambda record: record["extra"].get("name") == "core")
        self.logger=logger.bind(name="core")
    
class tLog():
    def __init__(self,id,logs_dir="",background=False,level=None):
        if level is None:
            level = _ENV_LEVEL or 'INFO'
        log_path=logs_dir+"/trader/"+id+'.log'
        #logger.remove(handler_id=None) 
        fmt = "{message}"
        logger.add(log_path, level=level, format=fmt, filter=lambda record: record["extra"].get("name") == "trader")
        
        if background==False:
            logger.add(sys.stderr, level=level, format=fmt, filter=lambda record: record["extra"].get("name") == "trader")
        self.logger=logger.bind(name="trader")       


def info(msg):
    logger.info(msg)

def error(msg):
    logger.error(msg)

def debug(msg):
    logger.debug(msg)

def warning(msg):
    logger.warning(msg)

def critical(msg):
    logger.critical(msg)
    
