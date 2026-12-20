# -*- coding: utf-8 -*-
"""运行期路径的统一解析：项目目录 / finhack 包目录 / 外部引擎解释器 / 调度器配置文件。

【2026-12-12 开箱即用修复（走查 H1 / H2 / H3）】原来这些位置写死在
finhack/server/default/api.py 与 finhack/api/functional.py 里，全是作者机器上的目录
（/mnt/ssd2/finhack-dev/…、/data/ssd2/…、/root/anaconda3/envs/…）。后果：
  - 作者机器上，别的项目的 dashboard / 函数式 API 会被这些路径带到生产项目上（B07 同类）；
    「删模型」接口拿不到项目数据目录时兜底到生产目录去 glob 删除；
  - 别的机器上这些目录都不存在：写库接口 500、函数式 API import 不上 runtime、外部引擎子进程 FileNotFoundError。

现在的规则：
  - 项目目录：runtime.constant.BASE_DIR（经 finhack 命令行启动后一定有）→ 环境变量 FINHACK_PROJECT_PATH
    → 当前工作目录（须像个 finhack 项目：有 .proj 或 data/config/constant.conf）；都不是就返回 None，由调用方给出指引。
  - finhack 包目录：已导入的 finhack 包所在的上一级目录（在原作者机器上与原来写死的逐字相同）。
  - 外部引擎解释器：环境变量 FINHACK_VENDOR_PY_<VENDOR> / FINHACK_VENDOR_PY → 作者机器上原来的那个 conda 环境
    （路径存在才沿用）→ 当前解释器。
  - 调度器（finhack-dc）的 tasks.yaml：环境变量 FINHACK_DC_TASKS_YAML → 默认 /data/ssd2/finhack-dc/scheduler/tasks.yaml
    （这是 finhack-dc 的约定位置，不属于某个 finhack 项目；别的机器上没有 finhack-dc 时调度面板接口本来就连不上）。

本模块导入时没有任何副作用（不 import runtime、不改 sys.path）。
"""
import os
import sys

PROJECT_PATH_ENV = 'FINHACK_PROJECT_PATH'
VENDOR_PY_ENV = 'FINHACK_VENDOR_PY'
DC_TASKS_YAML_ENV = 'FINHACK_DC_TASKS_YAML'

# 作者机器上各外部引擎所在的 conda 环境（原来写死在 functional.VENDOR_ENV 里）
_VENDOR_DEFAULT_PY = {
    'finhack': '/root/anaconda3/envs/finhack/bin/python',
    'finhack-dev': '/root/anaconda3/envs/finhack-dev/bin/python',
}
_DC_TASKS_YAML_DEFAULT = '/data/ssd2/finhack-dc/scheduler/tasks.yaml'


def looks_like_project(path):
    """目录像不像一个 finhack 项目（finhack project create 建出来的都有 .proj 与 data/config/constant.conf）。"""
    if not path:
        return False
    return (os.path.isfile(os.path.join(str(path), '.proj'))
            or os.path.isfile(os.path.join(str(path), 'data', 'config', 'constant.conf')))


def runtime_value(name, default=None):
    """从项目运行期模块 runtime.constant 取一个常量；取不到（没在项目里启动过）返回 default。"""
    try:
        mod = __import__('runtime.constant', fromlist=[name])
        return getattr(mod, name, default)
    except Exception:
        return default


def project_dir():
    """当前项目目录；确定不了返回 None（不落到任何别的项目上）。"""
    base = runtime_value('BASE_DIR')
    if base:
        return str(base)
    env = os.environ.get(PROJECT_PATH_ENV)
    if env and looks_like_project(env):
        return os.path.abspath(env)
    cwd = os.getcwd()
    if looks_like_project(cwd):
        return cwd
    return None


def package_dir():
    """已导入的 finhack 包的上一级目录（把 finhack 当源码目录用时，它就是仓库根）。"""
    try:
        import finhack
        return os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__)))
    except Exception:
        return None


def import_dirs():
    """要保证可导入的三个目录（存在的才返回）：finhack 包目录、项目目录、项目的 data/cache（runtime 在这里）。"""
    dirs = []
    pkg = package_dir()
    if pkg and os.path.isdir(pkg):
        dirs.append(pkg)
    proj = project_dir()
    if proj:
        dirs.append(str(proj))
        dirs.append(os.path.join(str(proj), 'data', 'cache'))
    return [d for d in dirs if os.path.isdir(d)]


def ensure_importable():
    """把 import_dirs() 里还不在 sys.path 的目录插到最前面（与原来写死的写法保持同样的顺序：越靠后的越靠前）。"""
    added = []
    for d in import_dirs():
        if d not in sys.path:
            sys.path.insert(0, d)
            added.append(d)
    return added


def data_dir():
    """当前项目的 data 目录；确定不了项目返回 None。"""
    proj = project_dir()
    return os.path.join(str(proj), 'data') if proj else None


def pkl_lock_path():
    """pkl 树写锁文件：<项目>/data/cache/runtime/update_all.lock（与调度链脚本里的 LOCK_FILE 是同一个文件）。"""
    proj = project_dir()
    return os.path.join(str(proj), 'data', 'cache', 'runtime', 'update_all.lock') if proj else None


def vendor_python(env_name='finhack', vendor=None):
    """外部引擎子进程该用哪个解释器。

    优先级：FINHACK_VENDOR_PY_<VENDOR 大写> → FINHACK_VENDOR_PY → 作者机器上原来的 conda 环境（路径存在才用）
    → 当前解释器（新机器上把外部引擎装进当前环境即可用）。
    """
    env = os.environ
    if vendor:
        v = env.get(VENDOR_PY_ENV + '_' + str(vendor).upper())
        if v:
            return v
    v = env.get(VENDOR_PY_ENV)
    if v:
        return v
    default = _VENDOR_DEFAULT_PY.get(env_name)
    if default and os.path.isfile(default):
        return default
    return sys.executable


def dc_tasks_yaml():
    return os.environ.get(DC_TASKS_YAML_ENV) or _DC_TASKS_YAML_DEFAULT


class LazyProjectValue:
    """项目运行期常量（runtime.constant.X）的惰性占位。

    【全面测试 D5 / 用户裁决 2026-12-21】finhack/library 的 kline.py、data.py、ai.py 原来在模块级
    `from runtime.constant import *`——项目外（装好包直接 import、单测、Notebook）一 import 就崩。
    现在项目内照旧走那条 import；项目外用本类占位：第一次被当成路径用（str / os.fspath / f-string / 拼接）时
    才去 runtime.constant 取，取不到就抛 UserFacingError，绝不落到 'None/…' 这种路径上。
    好处是「先 import、后进项目」也能拿到真值（旧写法在 import 时刻就定死了）。"""

    __slots__ = ("_name",)

    def __init__(self, name):
        self._name = name

    def _resolve(self):
        v = runtime_value(self._name)
        if not v:
            from finhack.library.user_error import UserFacingError
            raise UserFacingError(
                f"不在 finhack 项目内（或没有经 finhack 命令行启动）：取不到 runtime.constant.{self._name}。"
                f"请在项目目录下运行 finhack 命令，或设置 {PROJECT_PATH_ENV}=<项目路径>。")
        return str(v)

    def __str__(self):
        return self._resolve()

    def __fspath__(self):
        return self._resolve()

    def __format__(self, format_spec):
        return format(self._resolve(), format_spec)

    def __add__(self, other):
        return self._resolve() + other

    def __radd__(self, other):
        return other + self._resolve()

    def __eq__(self, other):
        return self._resolve() == other

    def __hash__(self):
        return hash(self._resolve())

    def __bool__(self):
        return bool(runtime_value(self._name))      # 没有项目：按「没有这个路径」处理，不在这里抛

    def __repr__(self):
        return f"<runtime.constant.{self._name}（惰性，未在项目内解析）>"
