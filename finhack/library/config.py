import configparser
import os
import sys

from finhack.library.user_error import UserFacingError

# 【2026-12-09 开箱即用修复（B07）】原实现在 import 时确定配置目录：runtime 模块不可用时，
# 一路兜底到「仓库上级目录的 demo_project/data/config」——全新机器上这个目录不存在（配置全空、
# 后续报错不知所云），而源码恰好放在 finhack-dev 下时会读到生产项目的配置，还把那个目录
# 塞进了 sys.path。现在：
#   1. 环境变量 FINHACK_CONFIG_DIR —— 脚本/单测显式指定；
#   2. 当前项目的 runtime.constant.CONFIG_DIR —— 在项目目录下运行 finhack 命令时的正常路径；
#   3. 都没有：首次读取时告警一次，并按「无配置」返回空（保持原来「读不到返回空 dict」的形态）。
# 每次调用重新求值：runtime 模块晚于本模块进入 sys.path 的场景（先 import、后切到项目）也能生效。
_ENV = 'FINHACK_CONFIG_DIR'
_warned = False


def _with_slash(d):
    d = str(d)
    return d if d.endswith(('/', os.sep)) else d + '/'


def _resolve_config_dir():
    d = (os.environ.get(_ENV) or '').strip()
    if d:
        return _with_slash(os.path.abspath(os.path.expanduser(d)))
    try:
        from runtime.constant import CONFIG_DIR
    except ImportError:
        return None
    return _with_slash(CONFIG_DIR) if CONFIG_DIR else None


def config_dir():
    """返回配置目录（以 / 结尾）；找不到时告警一次并返回空串。"""
    global _warned
    d = _resolve_config_dir()
    if d is None and not _warned:
        _warned = True
        print("【finhack】未找到项目配置目录（data/config）：请在项目目录下运行 finhack 命令，"
              f"或设置环境变量 {_ENV}=<项目>/data/config。本次按「无配置」处理（配置项为空）。",
              file=sys.stderr, flush=True)
    return d or ''


def _read(config_name):
    # 【全面测试第二轮 D9】None 名 TypeError；名字带路径分隔符 / '..' 能读到配置目录之外的文件。
    if not isinstance(config_name, str) or not config_name.strip():
        raise UserFacingError(f"配置文件名不能为空（收到 {config_name!r}）；应形如 'trader'（对应 <配置目录>/trader.conf）")
    name = config_name.strip()
    if (name.startswith(('/', '~')) or os.sep in name or '\\' in name or '\x00' in name or '..' in name
            or (os.altsep and os.altsep in name)):
        raise UserFacingError(f"配置文件名 {config_name!r} 不合法：只能是文件名（不含目录、'..'、'~'）；"
                              "配置目录由 FINHACK_CONFIG_DIR 或当前项目决定")
    path = os.path.join(config_dir(), name + '.conf')
    parser = configparser.ConfigParser()
    if path and os.path.isfile(path):
        # 【2026-12-12 开箱即用修复】不带 encoding 时按系统区域设置解码：配置文件是 UTF-8（含中文注释），
        # 在西文 Windows（cp1252）或非 UTF-8 区域设置下直接 UnicodeDecodeError，所有命令启动即崩。
        parser.read(path, encoding='utf-8')
    return parser


class Config:
    @staticmethod
    def get_config(config_name, section='default'):
        config = _read(config_name)
        if section not in config.sections():
            return {}
        return {key: value for key, value in config.items(section)}

    @staticmethod
    def get_section_list(config_name):
        return _read(config_name).sections()
