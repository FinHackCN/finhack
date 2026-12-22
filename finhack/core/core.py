import os
import time
import shutil
import argparse
import importlib
import importlib.util
import inspect
import finhack.library.log as Log
from finhack.library.utils import Utils
from finhack.core.loader.class_loader import ClassLoader
from finhack.core.version import get_version
from finhack.library.user_error import UserFacingError
import sys


# 不带值的开关（action='store_true' / 帮助）：其后的 token 不是它的值
CLI_FLAG_OPTIONS = frozenset({'--background', '-h', '--help'})


def _cli_debug_enabled() -> bool:
    """命令行参数解析的调试输出开关（环境变量 FINHACK_CLI_DEBUG=1 开启，默认关）。

    默认关闭的原因：[append_args] 调试行会污染每一条命令的标准输出（B19）。
    与库日志级别的 FINHACK_LOG_LEVEL 同一风格——平时安静，排障时打开。
    """
    v = (os.environ.get('FINHACK_CLI_DEBUG') or '').strip().lower()
    return v not in ('', '0', 'false', 'no', 'off')


def _describe_create_failure(project_path, e):
    """【全面测试第二轮 CLI-3】把建项目失败说清楚：原因在前、路径截断在后（4000 字符的路径原来把提示全挤出屏幕），
    /proc 这类位置按「不可写」解释，而不是照抄 FileNotFoundError。"""
    import errno as _errno
    text = str(project_path)
    shown = text if len(text) <= 120 else text[:80] + f"…（共 {len(text)} 字符）"
    hints = {
        _errno.ENOENT: "上级目录不存在，或位置不可写（例如 /proc、只读挂载）——finhack 不会自动创建上级目录，请先建好上级目录",
        _errno.EACCES: "没有写权限",
        _errno.EPERM: "没有写权限",
        _errno.EROFS: "文件系统只读",
        _errno.ENAMETOOLONG: "路径过长（文件系统上限通常是每段 255 字节、整条 4096 字节）",
        _errno.ENOSPC: "磁盘空间不足",
        _errno.EEXIST: "目标已存在",
        _errno.EXDEV: "模板与目标不在同一个文件系统",
    }
    err = e.errno if isinstance(e, OSError) else None
    if hints.get(err):
        head = f"{hints[err]}（{type(e).__name__}，errno={err}）。"
    else:
        head = f"{type(e).__name__}: {str(e)[:300]}"
    return head + f"\n目标路径：{shown}\n"


def split_bare_kv(argv):
    """拆出裸 key=value 写法（不含 '--' 前缀）。

    Returns:
        (overrides, rest): overrides 为 {key: value}（同一键后者覆盖前者），
        rest 为去掉这些 token 后的参数列表（保持原顺序）。
    """
    overrides, rest = {}, []
    for tok in argv:
        if '=' in tok and not tok.startswith('-'):
            key, value = tok.split('=', 1)
            overrides[key] = value
        else:
            rest.append(tok)
    return overrides, rest


def collect_cli_overrides(argv, value_keys, flag_options=CLI_FLAG_OPTIONS):
    """识别命令行里的参数覆盖项——三种写法一视同仁（B12）。

    - 裸 key=value
    - --key=value（等号写法无歧义：任何键都收，未在配置里声明的键不再被静默丢弃）
    - --key value（仅当 key 是「取值的键」——已注册的取值选项 / 配置里的键 / 等号写法
      出现过的键；且下一个 token 存在、不以 '-' 开头。未知的 '--xxx' 不成对吞 token，
      以免把位置参数或拼错的开关当成它的值）

    Args:
        argv: 不含程序名的参数列表（含裸 key=value）
        value_keys: 允许使用「--key value」写法的键集合
        flag_options: 不带值的开关（原样跳过）

    Returns:
        [(pos, key, value)]：pos 为该覆盖项首个 token 在 argv 中的下标，升序。
        只识别不删除——原 token 的去留由调用方决定。
    """
    out = []
    n = len(argv)
    for i, tok in enumerate(argv):
        if '=' in tok and not tok.startswith('-'):
            key, value = tok.split('=', 1)
            out.append((i, key, value))
            continue
        if not tok.startswith('--'):
            continue
        body = tok[2:]
        if '=' in body:
            key, value = body.split('=', 1)
            out.append((i, key, value))
        elif (body in value_keys and tok not in flag_options
              and i + 1 < n and not argv[i + 1].startswith('-')):
            out.append((i, body, argv[i + 1]))
    return out


def registered_value_options(parser):
    """parser 上已注册的「取值选项」键名（去掉 '--' 前缀；不带值的开关不算）。"""
    keys = set()
    for action in getattr(parser, '_actions', []):
        if getattr(action, 'nargs', None) == 0:
            continue
        for opt in getattr(action, 'option_strings', []) or []:
            if opt.startswith('--'):
                keys.add(opt[2:])
    return keys


def _coerce_bool_like(v):
    """布尔字面量字符串 → bool（仅精确 'true'/'false'，大小写不敏感；其余原样返回）。

    【2026-12-10 根治】args.conf 的布尔值以字符串注入 args（argparse Namespace 不做类型
    转换），而下游 `getattr(args, 'append', False)` 直接做真值判断——'false' 是非空字符串
    恒为真。实证危害：finhack kline cache 配置 append=false 仍走 append 短路，对已存在
    parquet 的年份重建静默无效。与 64105ff（vendor 裸写法）同族，本函数统一根治。
    """
    if isinstance(v, str):
        s = v.strip().lower()
        if s == 'true':
            return True
        if s == 'false':
            return False
    return v


def build_namespace(parser, argv, cfg_items, extra_value_keys=None):
    """把「配置默认值 + 命令行覆盖项」合成最终参数命名空间（纯函数，可单测）。

    - 配置键注册为 --key（default=配置值），命令行没给的键最终取配置值；
    - 三种命令行写法统一进 cmdline_args（按出现顺序，后出现者覆盖先出现者），并以
      最高优先级落到 args——下游用 args._cmdline_args 判定「这是命令行显式传参」，
      此前带 -- 的写法不进这个字典，会被下游当成配置值再用配置盖回去；
    - 已注册的保留参数（--vendor/--project_path/--section）不重复 add_argument
      （原实现遇裸 vendor=x 会 ArgumentError；配置里给了值而命令行没给时沿用配置值）。

    Args:
        parser: generate_args 建好的 parser（含 module/action 位置参数与保留选项；会被追加参数组）
        argv: 不含程序名的完整参数列表（含裸 key=value）
        cfg_items: [(key, default)]，按配置叠加顺序（后者覆盖前者）
        extra_value_keys: 额外允许「--key value」写法的键（【v19】动作登记过的参数，见 cli_spec.value_options）——
            没进配置的键原来不认空格写法（`factor show --factor pe_0` → AttributeError），与「三种写法等价」的承诺不符

    Returns:
        (args, cmdline_args)
    """
    _bare, rest = split_bare_kv(argv)
    registered = registered_value_options(parser)
    # 第一遍只认等号写法（裸 / -- 均无歧义），据此得到「取值的键」，再认「--key value」
    eq_keys = {k for _p, k, _v in collect_cli_overrides(argv, set())}
    value_keys = registered | {k for k, _d in cfg_items} | eq_keys | set(extra_value_keys or ())
    cmdline_args = {}
    for _pos, key, value in collect_cli_overrides(argv, value_keys):
        cmdline_args[key] = _coerce_bool_like(value)   # 按出现顺序，后者覆盖前者

    args_list = {}
    for key, default in cfg_items:         # 命令行没给的键才用配置值
        if key not in cmdline_args:
            args_list[key] = _coerce_bool_like(default)
    args_list.update(cmdline_args)         # 命令行参数（优先级最高）

    group = parser.add_argument_group('config')
    for key, default in args_list.items():
        if key in registered:
            continue
        group.add_argument('--' + key, metavar='', default=default)
        registered.add(key)

    args, _unknown = parser.parse_known_args(rest)
    for key in registered_value_options(parser) & set(args_list):
        if key not in cmdline_args:
            setattr(args, key, args_list[key])   # 保留参数取配置值（命令行没给时）
    for key, value in cmdline_args.items():
        setattr(args, key, value)
    args._cmdline_args = cmdline_args
    return args, cmdline_args


# 【2026-12-09 开箱即用修复】project create 之后的下一步指引（原来创建完只打一行「创建完毕」，
# 新用户不知道还要配数据库、采行情）。纯文本，便于单测与维护。
PROJECT_NEXT_STEPS = """接下来：
  1. cd {p}          # 框架命令都要在项目目录下执行（或用 -p 指定路径）
  2. 数据库与缓存：采集库默认是 SQLite 单文件 data/db/tushare.sqlite，不用装、不用配；
     MySQL 与 Redis 给入库 / 训练 / 缓存用：data/config/db.conf 默认对应仓库 script/docker.sh 创建的容器
     （MySQL 127.0.0.1:3307、Redis 6380，口令 finhack）；没有的话先在仓库根目录运行: bash script/docker.sh
     用自建 MySQL/Redis，就把 db.conf 里的端口和口令改成你自己的
  3. 行情数据，三选一:
     a) 最省事（零网络、无需 token）：演示数据包 100 只 A 股 + 8 个指数 2019～2025
        finhack demo init                                   # 解压到 data/market/；数字与 docs/快速开始.md 一致
     b) 免费、自己采（先装可选依赖: pip install -e ".[akshare]"）
        finhack collector run --vendor=akshare limit=50      # 先抓 50 只试跑；确认无误后去掉 limit 抓全市场（约 1 小时）
     c) 有 tushare token（填在 data/config/ts.conf）
        finhack collector run --vendor=tushare               # 全量：空库从 2000-01-04 起逐日补齐，要跑很久；
                                                            # 积分低的 token 会有部分接口无权限（日志里写明是哪些）
  4. 行情 -> 基础字段入库: finhack factor init
  5. 计算因子: finhack factor run
  6. 回测: finhack trader run --vendor=backtest
     策略放 strategies/{{市场}}/{{策略名}}.py（模板自带 buyhold / ma_cross / ml_topn）；
     strategy/ 是旧版实盘宿主的目录，新项目不用管它（两个目录的区别见 strategy/README.md）
     之后: finhack trainer run（训练模型）→ finhack server run（Web 界面）
更多命令: finhack -h"""


def project_next_steps(project_path):
    return PROJECT_NEXT_STEPS.format(p=project_path)


class Core:
    def __init__(self,project_path='',args=True):
        self.project_path=project_path
        if _cli_debug_enabled():
            print(f"[core] project_path={project_path!r}", flush=True)
        self.usage=self.load_help_text()
        if args:
            self.generate_args()
            self.check_project()
        self.check_env()
        self.refresh_runtime()
        if args:
            self.append_args()
            self.generate_global()
            self.init_logger()
        else:
            sys.path.append(self.project_path)
            sys.path.append(self.project_path+'/data/cache/')


    def load_help_text(self):
        """从配置文件加载帮助文本"""
        # 首先尝试从项目路径读取
        help_file_path = os.path.join(self.project_path, 'data', 'config', 'help.conf')
        
        # 如果项目路径下不存在help.conf，尝试从模板目录读取
        if not self.project_path or not os.path.exists(help_file_path):
            template_path = Utils.get_template_path()
            help_file_path = os.path.join(template_path, 'data', 'config', 'help.conf')
            
            # 如果模板目录下也不存在help.conf，返回空字符串
            if not os.path.exists(help_file_path):
                return ""
        
        try:
            with open(help_file_path, 'r', encoding='utf-8') as f:
                return f.read()
        except Exception as e:
            print(f"读取帮助文件失败: {e}")
            # 读取失败时返回空字符串
            return ""

    def init_logger(self):
        from runtime.constant import LOGS_DIR
        vendor="default" if self.args.vendor is None else self.args.vendor
        action="run" if self.args.action is None else self.args.action
        # 从参数中获取日志级别，默认为INFO
        log_level = getattr(self.args, 'log_level', 'INFO') if hasattr(self.args, 'log_level') else 'INFO'
        Log.logger=Log.Log(module=self.args.module,vendor=vendor,action=action,logs_dir=LOGS_DIR,background=self.args.background,level=log_level).logger
        
    #追加配置文件中的参数
    def append_args(self):
        sys.path.append(self.project_path)
        sys.path.append(self.project_path+'/data/cache/')
        from finhack.library.config import Config

        debug = _cli_debug_enabled()
        #读取args文件下所有分区
        my_args_group_list=Config.get_section_list('args')

        # 先做一次预解析，只为得知 module/action/vendor（选配置分区用）。裸 key=value
        # 先摘出来，避免被 argparse 当成 module/action 位置参数。
        _argv = sys.argv[1:]
        _cli_overrides, _rest = split_bare_kv(_argv)
        args, unknown = self.parser.parse_known_args(_rest)
        if debug:
            print(f"[append_args] sys.argv={sys.argv}", flush=True)
            print(f"[append_args] unknown={unknown}", flush=True)

        # 【2026-12-10 修复】裸写法 vendor=x 会被 split_bare_kv 摘进 _cli_overrides，预解析的 args.vendor
        # 是 None → 下方按 'default' 选配置段 → [module-vendor] 专属段静默失效（如 finhack trader run vendor=qmt
        # 读不到 [trader-qmt]）。--vendor=x / -v x 写法预解析拿得到，所以此前没暴露。两处都看，裸写法优先级最高。
        vendor = _cli_overrides.get('vendor') or args.vendor or 'default'
        model = args.module

        # 配置键按叠加顺序收集（后者覆盖前者）：[global] → [module] → [module-vendor]
        # → [module-vendor-action] → model.conf [args] → model.conf [args.section]
        section_arg = getattr(args, 'section', None)
        cfg_items = []
        for section in ('global', model, f"{model}-{vendor}", f"{model}-{vendor}-{args.action}"):
            if section in my_args_group_list:
                cfg_items.extend(Config.get_config('args', section).items())
        cfg_items.extend(Config.get_config(model, 'args').items())
        if section_arg is not None and section_arg != '':
            cfg_items.extend(Config.get_config(model, section_arg).items())

        # 合成最终参数：配置默认值注册为 --key；三种命令行写法统一进 cmdline_args
        # 并以最高优先级落到 args（细节见 build_namespace）
        from finhack.core import cli_spec
        self.args, cmdline_args = build_namespace(
            self.parser, _argv, cfg_items,
            extra_value_keys=cli_spec.value_options(model, args.action))
        args = self.args
        if debug:
            print(f"[append_args] cmdline_args={cmdline_args}", flush=True)
            for debug_key in ['freq', 'cash', 'strategy', 'market']:
                if debug_key in args.__dict__:
                    print(f"[append_args] args_list['{debug_key}']={args.__dict__[debug_key]}", flush=True)
                    print(f"[append_args] 最终 args.{debug_key}={getattr(args, debug_key)}", flush=True)


        import runtime.global_var as global_var
        global_var.args=args

    def generate_global(self):
        import runtime.global_var as global_var 
        global_var.pid = os.getpid()
        arg_vars=vars(global_var.args).copy()
        arg_vars['background']=None
        hash=Utils.md5(str(arg_vars))
        global_var.hash=hash
        global_var.module_name=global_var.args.module
        global_var.action_name=global_var.args.action
        

        
        
    @staticmethod
    def _atomic_write(path, content):
        # 并行启动多个回测进程时，直接 open(path,'w') 会互相截断同一份生成的
        # constant.py / global_var.py，导致其它进程在 import 时读到写了一半的文件
        # （典型现象：ImportError: cannot import name 'LOGS_DIR'）。
        # 改为先写临时文件再 os.replace 原子替换，保证磁盘上的文件始终完整可用。
        # 临时文件名带 pid，避免多进程共用同一 tmp 名导致互相 os.replace 抢占失败。
        tmp = f"{path}.tmp.{os.getpid()}"
        with open(tmp, 'w') as f:
            f.write(content)
        os.replace(tmp, path)

    def refresh_runtime(self):
        project_path=self.project_path
        # 【2026-12-22 净室走查 B187】项目里的 data/cache/ 被手删（或拷项目时没拷缓存目录）时，原来任何 finhack 命令都是
        # _atomic_write 的 FileNotFoundError traceback、退出码 1。runtime 包每次命令都按配置重新生成，目录不在就建出来。
        _rt = os.path.join(project_path, 'data', 'cache', 'runtime')
        os.makedirs(_rt, exist_ok=True)
        if not os.path.exists(os.path.join(_rt, '__init__.py')):
            with open(os.path.join(_rt, '__init__.py'), 'w') as _f:
                _f.write('')
        # 【W4 2026-12-15 CI #8】路径写进生成的 .py 必须用 repr()：原来直接 '"' + path + '"'——Windows 路径里的反斜杠
        # 成了转义序列（D:\a\_temp → \a 是响铃、\_ 是非法转义 SyntaxWarning），BASE_DIR 变成另一个字符串，
        # 后面日志目录打不开、整个命令一启动就 traceback。POSIX 路径不含反斜杠，repr 与原来等价。
        framework_dir = Utils.get_framework_path()
        constant=''
        with open(project_path+"/data/config/constant.conf", 'r') as f:
            constant = f.read()
            constant=constant.replace('{BASE_DIR}', repr(project_path))
            constant=constant.replace('{FRAMEWORK_DIR}', repr(framework_dir))
        self._atomic_write(project_path+"/data/cache/runtime/constant.py", constant)

        global_var=''
        with open(project_path+"/data/config/global_var.conf", 'r') as f:
            global_var = f.read()
            global_var=global_var.replace('{BASE_DIR}', repr(project_path))
            global_var=global_var.replace('{FRAMEWORK_DIR}', repr(framework_dir))
        self._atomic_write(project_path+"/data/cache/runtime/global_var.py", global_var)
        
    
    def check_project(self):
        args, unknown = self.parser.parse_known_args()
        module=args.module
        action=args.action
        if module=="project":
            project_path=args.project_path
            # 裸 project_path=x 写法同样生效（与 --project_path=x / -p x 一致）
            # 【全面测试第二轮 CLI-2】裸 project_path= （空值）以前被当成「没写」，静默落到 project_<时间戳>；
            # 现在显式写了就用它（哪怕是空串），空串在下面按「路径为空」报错。
            _bare_project_path = split_bare_kv(sys.argv[1:])[0].get('project_path')
            if _bare_project_path is not None:
                project_path = _bare_project_path
            # 【2026-12-12 开箱即用修复】原来：没给 -p 就先把 self.project_path 改成
            # <当前目录>/project_<时间戳>，然后才看 action——action 不是 create（list / 拼错 /
            # 没写 / 尚未实现的 renew）时一路落到 refresh_runtime，对新用户就是一段
            # FileNotFoundError …/project_<时间戳>/data/config/constant.conf 的 traceback。
            # 现在先校验 action；默认路径只在 create 时才用，self.project_path 不再被误改。
            if action!="create":
                if action=="renew":
                    print("【finhack】project renew 尚未实现。\n")
                else:
                    print(f"【finhack】project 模块不支持动作 {action!r}（没写动作时按 run 处理）。\n"
                          "可用命令：\n"
                          "  finhack project create -p <项目路径>    创建新项目（目标目录必须不存在）\n"
                          "  finhack project create                   在当前目录下建 project_<时间戳>\n"
                          "完整命令列表：finhack -h\n")
                sys.exit(1)
            if project_path==None:
                project_path=os.getcwd()+"/project_"+str(int(time.time()))
                self.project_path=project_path
            elif not str(project_path).strip():
                print("创建失败！项目路径为空：请用 -p <项目路径>、--project_path=<路径> 或 project_path=<路径> 给一个非空路径"
                      "（不写路径才会建在当前目录下的 project_<时间戳>）。")
                sys.exit(1)

            template_path=Utils.get_template_path()
            if action=="create":
                project_path=project_path.replace('//','/')
                # 【2026-12-09 开箱即用修复】目录已存在时原来直接抛 FileExistsError（traceback）；
                # 模板目录里的 __pycache__/*.pyc 原来会被原样复制进新项目。
                if os.path.isfile(project_path):
                    print(f"创建失败！已存在同名文件：{project_path}\n"
                          "请换一个路径（-p /path/to/project），或先删除/改名这个文件。")
                    sys.exit(1)
                if os.path.exists(project_path):
                    print(f"创建失败！目录已存在：{project_path}\n"
                          "请换一个路径（-p /path/to/project），或先删除/改名已有目录。")
                    sys.exit(1)
                try:
                    shutil.copytree(template_path, project_path,
                                    ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
                except Exception as e:
                    print("创建失败！" + _describe_create_failure(project_path, e))
                    sys.exit(1)
                if not os.path.exists(project_path+"/.proj"):
                    print(f"创建失败！模板不完整：{template_path}（缺 .proj）")
                    sys.exit(1)
                print(f"创建完毕！项目路径为 {project_path}")
                print(project_next_steps(project_path))
                sys.exit(0)

    
    def check_env(self):
        # 【v19】模块名写错 → 先说清有哪些模块（原来一路走到 import 才甩 ModuleNotFoundError 的 traceback）
        from finhack.core import cli_spec
        _m = getattr(self.args, 'module', None)
        if _m and _m not in cli_spec.MODULES:
            _proj = str(getattr(self.args, 'project_path', None) or os.getcwd())
            if not cli_spec.custom_module_files(_m, _proj):
                print(cli_spec.unknown_module_message(_m, _proj), file=sys.stderr)
                sys.exit(2)
        if self.project_path!='':
            return True
        args, unknown = self.parser.parse_known_args() 
        project_path=args.project_path
        # 裸 project_path=x 写法同样生效（与 --project_path=x / --project_path x 一致）
        project_path=split_bare_kv(sys.argv[1:])[0].get('project_path') or project_path
        if project_path==None:
            project_path=os.getcwd()
        project_file=project_path+"/.proj"
        if not os.path.exists(project_file):
            print("当前目录非项目目录，请切换到项目目录下执行命令，或使用-p参数指定项目路径，若未创建项目，请使用create命令创建项目！\n")
            sys.exit(1)
        self.project_path=project_path
    
    
    #生成参数
    def generate_args(self):
        # 检查是否无参数，直接显示帮助信息
        if len(sys.argv) == 1:
            print(self.usage)
            sys.exit(0)

        # 检查是否有 -h/--help 参数（在解析前检查）
        if '-h' in sys.argv or '--help' in sys.argv:
            # 【v19 2026-12-16】模块级 / 动作级帮助：`finhack factor -h`、`finhack factor run -h`。
            # 原来 8 个模块的 -h 打印的是同一份全局帮助；模块 / 动作没登记（或用户自定义模块）时仍是完整帮助。
            text = self._scoped_help(sys.argv[1:])
            if text:
                print(text)
            else:
                self._show_full_help()
            sys.exit(0)

        parser = argparse.ArgumentParser(description='',usage=self.usage, add_help=False)
        parser.add_argument('module', help='需要调用的模块')
        parser.add_argument('action', nargs='?', default='run', help='需要执行的动作（默认: run）')
        parser.add_argument("--background",  default=False, action='store_true', help="是否在后台运行")
        parser.add_argument('-p', '--project_path', metavar='', help='项目路径')
        parser.add_argument("--vendor",  metavar='',  help="模块的供给侧")
        parser.add_argument("--section",  metavar='',  help="配置文件section")
        # 【2026-12-09 开箱即用修复】原来 finhack --version 不被识别，报的是「缺少 module 参数」
        parser.add_argument('--version', action='version', version=f'finhack {get_version()}',
                            help='显示版本号并退出')

        # 解析参数
        args, unknown = parser.parse_known_args()

        self.parser=parser
        self.args=args
        return parser
        
    
    #重新解析参数（动态注册了新的--key参数后需要重新解析）
    def parse_args(self, argv=None):
        args, unknown = self.parser.parse_known_args(argv)
        self.args = args
        return args

    @staticmethod
    def _scoped_help(argv):
        """【v19】`-h` 之前的位置参数里带了模块 / 动作时，给模块级 / 动作级帮助；没登记返回 ''（调用方给完整帮助）。"""
        from finhack.core import cli_spec
        positional = []
        for tok in argv:
            if tok in ('-h', '--help'):
                continue
            if tok.startswith('-') or '=' in tok:
                continue
            positional.append(tok)
        module = positional[0] if positional else None
        action = positional[1] if len(positional) > 1 else None      # 只写了模块 → 模块级帮助
        if module in cli_spec.MODULES:
            if action and action in cli_spec.MODULES[module]['actions']:
                return cli_spec.render_action_help(module, action)
            return cli_spec.render_module_help(module)
        if module:
            # 【2026-12-22 净室走查】项目自定义模块（loader/<模块>_loader.py 或 <模块>/<vendor>/）：原来也是整份全局帮助，
            # 看不出这个模块有哪些动作、参数从哪来。项目路径按 -p / --project_path= / project_path= / 当前目录找。
            proj = cli_spec.project_path_from_argv(argv)
            if cli_spec.custom_module_files(module, proj):
                return cli_spec.render_custom_module_help(module, proj, action)
        return ''

    def _show_full_help(self):
        """显示完整的帮助信息"""
        full_help = """
FinHack 量化框架 - 完整命令帮助

用法: finhack {module} {action} [参数...]

参数写法（三种等价，按出现顺序后者覆盖前者；优先级高于配置文件）:
  key=value      --key=value      --key value
  例: finhack trader run --vendor=backtest market=cn_stock strategy=buyhold
  调试参数解析: FINHACK_CLI_DEBUG=1 finhack ...   （输出 [append_args] 明细）

全局参数:
  --vendor={vendor}      模块的供给侧（如 tushare / default / backtest / unitrader）
  --background           后台运行
  -p / --project_path    项目路径（三种写法等价: -p /path  --project_path=/path  project_path=/path）
  --section={section}    配置文件section
  --log_level={level}    日志级别 (DEBUG/INFO/WARNING/ERROR)
  --version              显示版本号并退出

================================
项目模块 (project)
================================
finhack project create -p {project_path}            # 创建新项目（目标目录必须不存在；模板自带 strategies/cn_stock/buyhold.py 冒烟策略）
finhack project create                              # 不指定路径: 在当前目录下建 project_<时间戳>
finhack project renew                               # 未实现

================================
演示数据包 (demo)
================================
finhack demo init                                   # 把自带的演示数据包（100 只 A 股 + 8 个指数 2019～2025）解压到项目 data/market/，零网络、无需 token
finhack demo init --source=/path/finhack-demo-cn_stock-2019-2025.tar.gz   # 指定本地包或 URL

================================
数据采集模块 (collector)
================================
finhack collector run --vendor=akshare limit=50         # 免费数据源（无需 token；先装 pip install -e ".[akshare]"），先抓 50 只试跑
finhack collector run --vendor=akshare                   # 去掉 limit 抓全市场（约 1 小时）
finhack collector run --vendor=tushare                  # 采集tushare数据（全量：空库从 2000-01-04 起逐日补齐，要跑很久）
finhack collector fix --vendor=tushare                  # 修复数据缺失和异常
finhack collector fix --vendor=tushare --start_date=20250601 --end_date=20250630
finhack collector fix --vendor=tushare --auto=true      # 自动修复质量异常数据
finhack collector stop --vendor=tushare                 # 停止采集
finhack collector save --vendor=tushare                 # 导出数据到CSV
finhack collector count --vendor=tushare                # 数据库统计
finhack collector reconcile --vendor=tushare table=astock_price_adj_factor api=adj_factor like=920%.BJ   # 按代码与数据源对账（只报告；加 apply=true 才改库；since=YYYYMMDD 只看这一天之后）

================================
检查模块 (check)
================================
finhack check                                           # 检查全部（data, cache, factors）
finhack check --target=data                             # 只检查数据（可选 data/cache/factors，逗号分隔组合）

================================
K线模块 (kline)
================================
finhack kline cache --market=cn_stock --freq=1d         # 缓存指定市场与频率（不带 market/freq 时处理全部）
finhack kline stop                                      # 停止任务

================================
因子模块 (factor)
================================
finhack factor init market=cn_stock                     # 行情 → 基础字段入库（factor run 的前置步骤）
finhack factor init market=global_cryptospot            #   可选: start_date/end_date/codes/process_num
finhack factor run task_list=alpha101                   # 计算因子（task_list 为 alphalist 文件名；先跑 factor init）
finhack factor list                                     # 查看可用因子列表
finhack factor show --factor=pe_0                       # 查看因子信息
finhack factor analys --factor=pe_0                     # 分析因子
finhack factor analys_all                               # 分析所有因子
finhack factor mining --method=gplearn                  # 使用gplearn因子挖掘
finhack factor mining --method=chatgpt --prompt=autoalpha --model=gpt-4-1106-preview
# 未实现: factor compute（抛 NotImplementedError）

每个模块 / 动作有自己的帮助: finhack factor -h、finhack factor run -h、finhack collector fix -h ……

================================
交易模块 (trader)
================================
策略按市场分目录存放: strategies/{market}/{strategy}.py

# 回测 (vendor=backtest)
finhack trader run --vendor=backtest market=cn_stock strategy=buyhold \\
  start_time=2024-01-02 end_time=2024-01-10 cash=1000000

# 模拟盘 (vendor=unitrader；channel=paper 为本地模拟盘，其余 channel 对接交易网关)
finhack trader run --vendor=unitrader channel=paper market=global_cryptospot strategy=buyhold \\
  start_time=2024-01-01 end_time=2024-01-15

# 外部回测引擎 vendor（rqalpha、backtrader 实测可用，需先 pip install 对应包；zipline / veighna / nautilus / lean / freqtrade 已注册、未验证）
finhack trader run --vendor=rqalpha market=cn_stock strategy=ma_cross

# 其他
finhack trader show --id={instance_id}                  # 显示回测结果
finhack trader auto                                    # 自动交易(多进程)——涉及真实通道，确认配置后再用

================================
模型训练模块 (trainer)
================================
finhack trainer auto --vendor=lightgbm                  # 自动训练lightgbm
finhack trainer run --vendor=lightgbm market=cn_stock freq=1d \\
  start_date=20200101 valid_date=20210101 end_date=20220101 \\
  matrix_list=alpha101_001,alpha101_002 loss=l2 device=cpu
#   matrix_list = 用作特征的因子名（必填，逗号分隔；先 finhack factor run 算出来）
#   三个日期把数据切成 训练[start,valid) / 验证[valid,end) / 预测[end 之后]——end_date 是验证集终点，
#   预测段从 end_date 起往后取，所以 end_date 之后要有数据，否则「模型有了、预测没有」
#   无 GPU 的机器加 device=cpu（模板 args.conf 默认 device=gpu）

================================
Web 服务模块 (server)
================================
finhack server run port=5055                           # 启动 Flask server + dashboard
# 浏览器打开 http://localhost:5055/dashboard → 因子管理/分析/ML训练/回测/数据管理

================================
常用流程
================================
finhack demo init                                    # 最省事：演示数据包（100 只 A 股 + 8 个指数 2019～2025）直接解压到项目
finhack collector run --vendor=akshare limit=50       # 或自己采（免费源；有 tushare token 换成 --vendor=tushare）
finhack check --target=data                            # 数据检查
finhack factor init                                    # 行情 → 基础字段入库
finhack factor run task_list=alpha101                  # 因子计算
finhack trainer auto --vendor=lightgbm                 # 训练
finhack trader run --vendor=backtest market=cn_stock strategy=buyhold   # 回测

更多文档: https://github.com/FinHackCN/FinHack
"""
        print(full_help)
        
        
    def load_module(self):
        module=self.args.module
        module_loader_path="finhack.core.loader."+self.args.module+"_loader"
        class_name=module.capitalize()+"Loader"
        action=self.args.action
        user_module_path=self.project_path+'/loader/'+self.args.module+"_loader.py"
        # 【2026-12-22 净室走查】项目自定义模块没有自己的 Loader（框架也没登记同名 Loader）→ 直接用 BaseLoader：
        # 文档承诺「Loader 可选，不加就用框架的 BaseLoader」，原来走 get_module 抛 ModuleNotFoundError 是一段 traceback。
        from finhack.core import cli_spec as _spec
        _has_fw_loader = importlib.util.find_spec(module_loader_path) is not None
        if (not _has_fw_loader and not os.path.exists(user_module_path)
                and _spec.custom_module_files(self.args.module, self.project_path)):
            import finhack.core.loader.base_loader as _base
            module = _base
        else:
            module = ClassLoader.get_module(module_path=module_loader_path,user_module_path=user_module_path)
        self.module=module
        
        if "base_loader.py" == os.path.basename(inspect.getfile(module)):
            self.class_name='BaseLoader'
        else:
            self.class_name=class_name
        self.action=action
        
    def do_action(self):
        from finhack.core import cli_spec
        loader = getattr(self.module, self.class_name)
        try:
            loader_obj = loader(self.args)
        except ModuleNotFoundError as e:
            # 【v19】供给侧不存在 / 依赖没装：所有加载器（含没走 BaseLoader 的 kline / server）在这里统一接住
            self._module_import_failed(e)
            raise

        klass = None
        target = None
        if callable(getattr(loader_obj, self.action, None)):
            target = loader_obj
        else:
            klass = loader_obj.klass
            klass.args = self.args
            if callable(getattr(klass, self.action, None)):
                target = klass
        if target is None:
            # 【v19 2026-12-16】动作写错 → 列出可用动作并退出码 2（原来 AttributeError 的 traceback）
            self._unknown_action(loader_obj, klass)

        # 【v19】登记为必填的参数缺失 → 说清缺什么、怎么给（原来 Attribute 时才是 traceback）
        for key in cli_spec.required_params(self.args.module, self.action):
            if getattr(self.args, key, None) in (None, ''):
                print(f"【finhack】{self.args.module} {self.action} 需要参数 {key}"
                      f"（{cli_spec.param_desc(self.args.module, self.action, key)}）\n"
                      f"  三种写法等价：--{key}=值   {key}=值   --{key} 值\n"
                      f"  例: {cli_spec.action_example(self.args.module, self.action, getattr(self.args, 'vendor', None))}\n"
                      f"  更多: finhack {self.args.module} {self.action} -h", file=sys.stderr, flush=True)
                sys.exit(2)

        # 【v25 B188】外部回测引擎没装（rqalpha 等：引擎包不在默认依赖里）：原来要等宿主深处 import 时才抛
        # ModuleNotFoundError——traceback 打两遍、退出码 1，没有「缺什么、怎么办」。只在 run 之前查
        # （list / show / stop 不需要引擎）；项目里自带这个 vendor 的宿主时不查。
        if self.action == 'run':
            _miss = cli_spec.missing_engine(self.args.module, getattr(self.args, 'vendor', None), getattr(self, 'project_path', '') or '')
            if _miss:
                print(cli_spec.missing_engine_message(self.args.module, _miss), file=sys.stderr, flush=True)
                sys.exit(2)
        method = getattr(target, self.action)
        try:
            rc = method()
        except UserFacingError as e:
            print(f"【finhack】{e}", file=sys.stderr, flush=True)
            self._kline_corrupt_summary()
            sys.exit(e.exit_code)
        self._kline_corrupt_summary()
        # 【12-14 B89】run 动作返回非 0 的 int → 进程退出码（采集全部失败 / 熔断 = 3、校验未通过 = 4）；
        # bool 不算（True/False 是各动作自己的返回语义），非 run 动作的 int 也不算（它们各有各的语义）——
        # 需要退出码的其他动作由各自的加载器自己 sys.exit（如 CollectorLoader.fix）。
        # 【v19】库代码抛 UserFacingError（缺数据 / 缺服务 / 配置不对，消息写清怎么办）→ 原样打印、退出码 4、不出 traceback。
        if self.action == 'run' and isinstance(rc, int) and not isinstance(rc, bool) and rc != 0:
            sys.exit(rc)

    @staticmethod
    def _kline_corrupt_summary():
        """【v20 B174】本次命令读到过读不出来的行情文件（已补回 / 带着缺口继续 / 跳过）→ 结束前汇总打一遍。
        只在数据模块已经被加载过的命令里做（没碰行情的命令不去 import 它）。"""
        if sys.modules.get('finhack.library.data') is None:
            return
        try:
            summary = sys.modules['finhack.library.data'].corrupt_klines_summary()
            if summary:
                print(f"【finhack】{summary}", file=sys.stderr, flush=True)
        except Exception:
            pass

    def _module_import_failed(self, e):
        """【v19】加载器 import 失败的分流：模块的供给侧不存在 → 列内置供给侧；第三方依赖没装 → 给 pip 命令。"""
        from finhack.core import cli_spec
        name = getattr(e, 'name', '') or ''
        parts = name.split('.')
        module = getattr(self.args, 'module', None)
        if len(parts) >= 3 and parts[0] == 'finhack' and parts[1] == module:
            print(cli_spec.unknown_vendor_message(module, getattr(self.args, 'vendor', None) or 'default', self.project_path),
                  file=sys.stderr, flush=True)
            sys.exit(2)
        if parts and parts[0] != 'finhack':
            print(f"【finhack】模块 {module} 依赖的包 {parts[0]!r} 没有安装：pip install {parts[0]}"
                  f"（可选依赖见 setup.py 的 extras_require，例如 pip install -e '.[akshare]'）",
                  file=sys.stderr, flush=True)
            sys.exit(2)

    def _unknown_action(self, loader_obj, klass):
        """【v19】动作不存在：内置模块按登记列可用动作，用户自定义模块列加载器 / 实现类上的公开方法。"""
        import difflib
        from finhack.core import cli_spec
        module = self.args.module
        names = list(cli_spec.MODULES.get(module, {}).get('actions', {}))
        for obj in (loader_obj, klass):
            for n in dir(obj or ()):
                if not n.startswith('_') and n not in names and callable(getattr(type(obj), n, None)):
                    if n in ('background', 'run_trader'):
                        continue
                    names.append(n)
        lines = [f"【finhack】{module} 模块没有动作 {self.action!r}（没写动作时按 run 处理）。"]
        # 【v24 B182】已下线的旧动作：直接说改成用什么
        retired = cli_spec.RETIRED_ACTIONS.get(module, {}).get(str(self.action))
        if retired:
            lines.append(f"  {module} {self.action} 是旧版动作，已下线：{retired}")
        near = difflib.get_close_matches(str(self.action), names, n=1)
        if near:
            lines.append(f"  你是不是想输入 {near[0]!r}？  finhack {module} {near[0]}")
        lines.append(f"  可用动作: {' / '.join(names) if names else '（一个都没有）'}")
        lines.append(f"  查看参数与示例: finhack {module} -h   /   finhack {module} <动作> -h")
        print('\n'.join(lines), file=sys.stderr, flush=True)
        sys.exit(2)
