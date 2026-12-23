"""给用户看的错误（【v19 2026-12-16】）。

库代码里遇到「缺前置数据 / 缺服务 / 配置不对」这类**不是程序 bug** 的情形时抛它：命令行入口（finhack.core.core.do_action）
接住后把消息原样打到 stderr、以退出码 4 结束，不打印 traceback；库的其他调用方（dashboard 的进程内回测、函数式 API）
照常按异常处理——所以库代码里**不要**直接 sys.exit。
"""


class UserFacingError(RuntimeError):
    """用户侧原因导致的失败：消息本身要写清「缺什么、怎么办」。"""
    exit_code = 4


class DatabaseUnavailable(UserFacingError):
    """框架库连不上 / 配置不对：dbMonitor 判定「重试没有用」或「已经重试到底」后抛它（2026-12-23）。
    消息里写清是哪个库（host:port/库 或文件）、原始原因、怎么办；同一条命令里后续的库调用立刻抛同一个，不再重试。"""


def rate_limit_kind(msg_or_exc) -> str:
    """tushare 限流/配额类别：'day' | 'hour' | 'minute' | ''（不是限流）。

    两代措辞都认（2026-12-21 全面核查：生产日志里 tushare 已改口「抱歉，您访问接口(xxx)频率超限(500次/分钟)」
    「(5次/天)」「(1次/分钟)」，而采集器各处只认旧的「每分钟最多访问 / 每天最多访问 / 每小时最多访问」，
    于是限流全部落到「未知异常」分支：10×15 秒重试 + 告警，日配额还被重试烧光）。
    判定顺序：天 → 小时 → 分钟（「频率超限(5次/天)」同时含「频率超限」与「次/天」，先判天）。
    用法：minute → 等一会儿重试；day/hour → 本时段放弃（整表/当天），不要重试；'' → 不是限流。"""
    msg = str(msg_or_exc)
    if '每天最多访问' in msg or '每日最多' in msg or '次/天' in msg or '访问次数已达' in msg:
        return 'day'
    if '每小时最多访问' in msg or '次/小时' in msg:
        return 'hour'
    if '每分钟最多访问' in msg or '次/分钟' in msg or '最多访问' in msg or '频率超限' in msg:
        return 'minute'
    return ''
