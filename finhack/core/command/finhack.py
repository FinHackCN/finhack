#!/usr/bin/env python
import os
import sys
import multiprocessing
import atexit
from finhack.core.core import Core

def child_process_action(core):
    """子进程执行函数
    
    Args:
        core: Core实例
    """
    # 注册子进程退出时的清理函数，如果有的话
    # atexit.register(Utils.child_cleanup)
    core.do_action()
    # 子进程完成任务后退出
    os._exit(0)

def _run_detached(core):
    """没有 os.fork 的平台（Windows）用独立子进程实现「后台运行」。

    【2026-12-12 开箱即用修复】原来 --background 直接 os.fork()，Windows 上是
    AttributeError: module 'os' has no attribute 'fork'——而模拟盘/实盘的常规用法就是后台运行。
    语义与 fork 版保持一致：父进程立刻返回并把子进程 PID 记进 .pids（供 finhack <module> stop 用），
    子进程用同一个解释器执行同一条命令（去掉 --background），输出追加到项目 data/logs/ 下。
    Windows 分支（creationflags）在 Linux 上无法实测，只做了静态核对。"""
    import subprocess
    argv = [a for a in sys.argv[1:] if not a.startswith('--background')]
    out = None
    try:
        log_dir = os.path.join(core.project_path or '', 'data', 'logs')
        if core.project_path and os.path.isdir(log_dir):
            name = 'background_%s_%s.out' % (core.args.module, core.args.vendor or 'default')
            out = open(os.path.join(log_dir, name), 'ab')
    except Exception:
        out = None
    kw = dict(stdin=subprocess.DEVNULL,
              stdout=out or subprocess.DEVNULL,
              stderr=subprocess.STDOUT if out else subprocess.DEVNULL,
              cwd=os.getcwd())
    if sys.platform == 'win32':
        kw['creationflags'] = (getattr(subprocess, 'CREATE_NEW_PROCESS_GROUP', 0)
                               | getattr(subprocess, 'DETACHED_PROCESS', 0)
                               | getattr(subprocess, 'CREATE_NO_WINDOW', 0))
    else:
        kw['start_new_session'] = True
    try:
        p = subprocess.Popen([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, **kw)
    except Exception as e:
        print(f"创建后台进程失败！{type(e).__name__}: {e}")
        sys.exit(1)
    finally:
        if out is not None:
            out.close()
    return p.pid


def _make_stdio_safe():
    """stdout/stderr 编不了中文时（西文 Windows 上被重定向到管道 / 文件的流是 cp1252、非 UTF-8 区域设置），把这个流
    改成 UTF-8，而不是让 print 直接 UnicodeEncodeError（否则 finhack -h 都看不了）。
    【2026-12-12】先是 errors='backslashreplace'：不崩，但 `finhack demo init | tee log` 在西文 Windows 上得到的是
    `\\u6821\\u9a8c\\u901a\\u8fc7` 这样一屏转义——人读不了，按中文输出写的检查也匹配不到（docs-walkthrough 的
    Windows 走查 2026-12-23 就红在 grep「0 错误」这一步）。
    被重定向的流改成 UTF-8 不影响终端：Windows 的交互式控制台本来就按 UTF-8 走（PEP 528），UTF-8 的流这里原样不动；
    编得了中文的流（GBK 等）也不动。改不了编码的流再退回 backslashreplace。"""
    for name in ('stdout', 'stderr'):
        s = getattr(sys, name, None)
        enc = str(getattr(s, 'encoding', '') or '').lower().replace('-', '').replace('_', '')
        if not enc or enc.startswith('utf') or not hasattr(s, 'reconfigure'):
            continue
        try:
            '中文'.encode(enc)
        except Exception:
            try:
                s.reconfigure(encoding='utf-8')
            except Exception:
                try:
                    s.reconfigure(errors='backslashreplace')
                except Exception:
                    pass


def main():
    """主函数，处理命令行参数并启动框架"""
    _make_stdio_safe()
    # 初始化核心类
    core = Core()
    
    # 加载模块
    core.load_module()

    # 处理后台运行
    from finhack.library.utils import Utils
    if core.args.background:
        if not hasattr(os, 'fork'):
            # Windows：没有 os.fork，改用独立子进程（见 _run_detached）
            pid = _run_detached(core)
        else:
            # 创建子进程
            pid = os.fork()  # 创建一个新进程
            if pid == -1:  # 创建进程失败
                print("创建后台进程失败！")
                sys.exit(1)
            elif pid == 0:  # 子进程中执行
                child_process_action(core)
        if pid != 0:  # 父进程中继续执行
            if core.args.action == "stop":
                # 【2026-12-12 走查 B47】stop 自己不是任务，不记进 .pids——
                # 原来记了，这个 PID 一旦被回收再分给别的进程，下一次 stop 就会去终止它。
                print("停止后台任务！")
            else:
                Utils.write_pids(pid)
                print("启动后台任务！")
    else:
        # 注册父进程退出时的清理函数
        # atexit.register(Utils.auto_exit)
        core.do_action()

if __name__ == '__main__':
    main()