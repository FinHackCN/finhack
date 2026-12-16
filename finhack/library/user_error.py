"""给用户看的错误（【v19 2026-12-16】）。

库代码里遇到「缺前置数据 / 缺服务 / 配置不对」这类**不是程序 bug** 的情形时抛它：命令行入口（finhack.core.core.do_action）
接住后把消息原样打到 stderr、以退出码 4 结束，不打印 traceback；库的其他调用方（dashboard 的进程内回测、函数式 API）
照常按异常处理——所以库代码里**不要**直接 sys.exit。
"""


class UserFacingError(RuntimeError):
    """用户侧原因导致的失败：消息本身要写清「缺什么、怎么办」。"""
    exit_code = 4
