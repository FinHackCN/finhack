import psutil
import time
import os
import traceback
from runtime.constant import *
import runtime.global_var as global_var
import finhack.library.log as Log
import sys
import importlib
import importlib.util

# 从独立文件导入 ClassLoader，避免循环导入
from finhack.core.loader.class_loader import ClassLoader

class BaseLoader():
    def __init__(self,args):
        if args.background:
            self.background(args)

        # 调试：打印接收到的参数
        import logging
        logger = logging.getLogger(__name__)
        logger.info(f"[BaseLoader] 接收到的args.__dict__: {args.__dict__}")

        self.args=args
        self.module_name=args.module
        
        if self.args.vendor==None:
            self.vendor="default"
        else:
            self.vendor=self.args.vendor
            
        if args.action=="stop":
            return
            
        self.module_path="finhack."+self.module_name+"."+self.vendor+"."+self.vendor+'_'+self.module_name
        self.user_module_path=BASE_DIR+"/"+self.module_name+"/"+self.vendor+"/"+self.vendor+'_'+self.module_name+".py"
        try:
            self.module = ClassLoader.get_module(module_path=self.module_path,user_module_path=self.user_module_path)
        except ModuleNotFoundError as e:
            # 【v19 2026-12-16】--vendor 写错 / 没写（按 default）而这个模块没有 default 实现 → 列出内置供给侧，
            # 退出码 2（原来是一段 ModuleNotFoundError 的 traceback）
            # 缺的是「finhack.<模块>.<vendor>…」路径上的某一段（包或文件）才算供给侧不存在；缺第三方依赖的不算
            _name = getattr(e, 'name', '') or ''
            _parts = _name.split('.')
            if (_name and (_name == self.module_path or self.module_path.startswith(_name + '.'))
                    and len(_parts) >= 3 and _parts[0] == 'finhack' and _parts[1] == self.module_name):
                import sys as _sys
                from finhack.core import cli_spec
                print(cli_spec.unknown_vendor_message(self.module_name, self.vendor, BASE_DIR), file=_sys.stderr, flush=True)
                _sys.exit(2)
            raise
        Log.logger.debug(f"module_path:{self.module_path}")
        Log.logger.debug(f"user_module_path:{self.user_module_path}")
        try:
            Log.logger.debug(f"klass:{self.vendor.capitalize()+self.module_name.capitalize()}")
            
            # 分步处理：先获取类，再实例化
            class_name = self.vendor.capitalize() + self.module_name.capitalize()
            
            # 第一步：检查类是否存在
            try:
                klass_type = getattr(self.module, class_name)
                Log.logger.debug(f"成功找到类: {class_name}")
            except AttributeError as e:
                Log.logger.error(f"找不到类 '{class_name}' 在模块 {self.module}")
                Log.logger.error(f"模块中可用的类和函数: {[name for name in dir(self.module) if not name.startswith('_')]}")
                raise AttributeError(f"模块 {self.module.__name__} 中不存在类 '{class_name}'") from e
            
            # 第二步：尝试实例化类
            try:
                self.klass = klass_type(self.args)
                Log.logger.debug(f"成功实例化类: {class_name}")
            except Exception as e:
                Log.logger.error(f"实例化类 '{class_name}' 时出错: {str(e)}")
                Log.logger.error(f"错误类型: {type(e).__name__}")
                Log.logger.error("类实例化失败，可能的原因:")
                Log.logger.error("1. 类的__init__方法有错误")
                Log.logger.error("2. 类依赖的模块或包未正确导入")
                Log.logger.error("3. 类初始化需要必要的参数但未提供")
                Log.logger.error("完整错误信息:")
                traceback.print_exc()
                raise Exception(f"类 '{class_name}' 实例化失败: {str(e)}") from e
            self.klass.args=self.args
            Log.logger.debug(f"klass object:{self.klass}")
            
        except AttributeError as e:
            # 处理类不存在的情况
            class_name = self.vendor.capitalize() + self.module_name.capitalize()
            Log.logger.error(f"类 '{class_name}' 不存在")
            Log.logger.error(f"模块路径: {self.module_path}")
            Log.logger.error(f"用户模块路径: {self.user_module_path}")
            
            if hasattr(self.module, '__file__'):
                Log.logger.error(f"实际加载的模块文件: {self.module.__file__}")
            
            # 检查文件是否存在
            module_file_path = self.module_path.replace('.', '/') + ".py"
            if not os.path.exists(module_file_path) and not os.path.exists(self.user_module_path):
                Log.logger.error(f"模块文件均不存在:")
                Log.logger.error(f"  - 系统模块: {module_file_path}")
                Log.logger.error(f"  - 用户模块: {self.user_module_path}")
            
            Log.logger.error(f"请检查:")
            Log.logger.error(f"1. 类名是否正确: {class_name}")
            Log.logger.error(f"2. 模块文件是否存在且语法正确")
            Log.logger.error(f"3. 类是否正确定义并导出")
            Log.logger.error(f"4. 包是否正确安装")
            
            print("完整错误追踪:", file=sys.stderr)
            traceback.print_exc()
            # 【2026-12-19】原来这里是裸 exit() → 退出码 0：宿主类名不对（如 QmtTrader 无 __init__(args) 的旧宿主）在调度里
            # 会被当成成功。改为非 0 退出，并给一行面向用户的说明。
            print(f"【finhack】{self.module_name} 模块的供给侧 '{self.vendor}' 加载失败：模块里没有类 '{class_name}'"
                  f"（宿主需按 __init__(args) + run() 的约定实现；写法见 finhack/trader/ 下自带宿主）", file=sys.stderr, flush=True)
            sys.exit(1)
            
        except Exception as e:
            # 处理其他类型的异常
            class_name = self.vendor.capitalize() + self.module_name.capitalize()
            Log.logger.error(f"加载类 '{class_name}' 时发生未知错误: {str(e)}")
            Log.logger.error(f"错误类型: {type(e).__name__}")
            Log.logger.error("请检查:")
            Log.logger.error("1. 模块文件语法是否正确")
            Log.logger.error("2. 模块依赖是否完整")
            Log.logger.error("3. 类定义是否正确")
            
            print("完整错误追踪:", file=sys.stderr)
            traceback.print_exc()
            # 【2026-12-19】同上：裸 exit() 退出码 0 → 非 0（实例化失败 = 宿主代码缺陷，不是用户参数问题，按 1 退出）
            print(f"【finhack】{self.module_name} 模块的供给侧 '{self.vendor}' 加载失败：类 '{class_name}' 实例化 / 调用出错"
                  f"（{type(e).__name__}: {str(e)[:120]}）；宿主需按 __init__(args) + run() 的约定实现", file=sys.stderr, flush=True)
            sys.exit(1)
        
    def background(self,args):
        pass

        
    
    def run(self):
        klass=self.klass
        klass.args=self.args
        klass.run()


    def stop(self):
        """【2026-12-12 开箱即用修复（走查 B47）】只停止「本项目」的该模块任务，且不会把 stop 命令自己杀掉。

        原来按命令行做子串匹配：自己的命令行同样满足（退出码 143），别的项目的同类任务也会被一起杀；
        .pids 文件里的 PID 被回收复用后还会杀到无关进程。规则与实现见 stop_helper。"""
        from finhack.core.loader.stop_helper import stop_tasks
        args = getattr(global_var, 'args', None)
        stop_tasks(module_name=global_var.module_name,
                   vendor=getattr(args, 'vendor', None),
                   base_dir=BASE_DIR,
                   log=Log.logger)
