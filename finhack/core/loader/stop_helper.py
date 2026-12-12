# -*- coding: utf-8 -*-
"""`finhack <module> stop` 的公共实现（BaseLoader / KlineLoader 共用）。

【2026-12-12 开箱即用修复（走查 B47）】原来的问题：
  1. 「按进程名兜底」用子串匹配（命令行里出现 python / finhack / 模块名 / vendor 就算），
     stop 命令自己的命令行同样满足 → 自己把自己 terminate 掉（退出码 143）；
  2. 不看项目路径：同一台机器上别的项目的同类任务（例如别的项目的 `finhack server run`）会被一起杀掉；
  3. .pids 文件只追加不清理，PID 被系统回收再分给别的进程后，stop 会把那个无关进程杀掉。

现在的规则——只终止「能确认是本项目的 <module> 任务、且动作不是 stop」的进程：
  - 命令行必须是 finhack 命令行任务，认三种形态：
      a) python -m finhack.core.command.finhack <module> <action> …
      b) …/bin/finhack <module> <action> …（console_scripts 入口，或 python …/bin/finhack …）
      c) python -c "<代码>"：函数式 API backtest_vendor_subprocess 起的外部引擎子进程
         （代码里 `from finhack.trader.<vendor>.<vendor>_trader import …`）
  - 模块名精确相等；给了 --vendor 时 vendor 精确相等，没给时任意 vendor；
  - 动作不是 stop（别的终端正在执行的 stop 命令不是任务）；
  - 不是当前进程自己，也不是当前进程的祖先；
  - 项目归属：命令行里带 --project_path / project_path / -p 的，必须等于本项目（BASE_DIR）；
    不带的看进程的工作目录是不是本项目（两条路径都先解析符号链接再比较，
    /data/ssd2/x 与 /mnt/ssd2/x 这类同一目录的两种写法算相等）；
  - 确认不了归属的进程不碰，只在日志里列出。
  - .pids 文件里的 PID 若已经不属于本项目的任务（多半是 PID 被回收后分给了别的进程），不终止、从文件里清掉并提示。

零网络、无平台专有调用：psutil 的进程 / 工作目录 / 子进程接口在 Linux / macOS / Windows 上都有。
"""
import os
import re
import time

CLI_MODULE = 'finhack.core.command.finhack'
_VENDOR_RUNNER = re.compile(r'from\s+finhack\.trader\.([A-Za-z0-9_]+)\.\1_trader\s+import\s')
_KEY_OPTS = ('-p', '--project_path', '--project-path', '--vendor')


def norm_path(path):
    """比较两条路径是不是同一个目录：先解析符号链接，再统一大小写与分隔符（Windows）。"""
    if not path:
        return ''
    try:
        return os.path.normcase(os.path.realpath(os.path.normpath(str(path))))
    except Exception:
        return os.path.normcase(os.path.normpath(str(path)))


def parse_task(cmdline):
    """从一条命令行（list[str]）里认出 finhack 任务；认不出返回 None。

    返回 {'module', 'action', 'vendor', 'project_path'}；vendor 没写时是 'default'，project_path 没写时是 None。
    """
    argv = [str(a) for a in (cmdline or []) if a]
    if not argv:
        return None
    rest = argv[1:]

    def is_finhack_exe(token):
        return os.path.basename(str(token).replace('\\', '/')).lower() == 'finhack'

    if len(rest) >= 2 and rest[0] == '-m' and rest[1] == CLI_MODULE:
        rest = rest[2:]
    elif is_finhack_exe(argv[0]):
        pass
    elif rest and is_finhack_exe(rest[0]):
        rest = rest[1:]
    elif len(rest) >= 2 and rest[0] == '-c':
        # 函数式 API 起的外部引擎子进程：python -c "… from finhack.trader.<vendor>.<vendor>_trader import …"
        m = _VENDOR_RUNNER.search(rest[1])
        if m:
            return {'module': 'trader', 'action': 'run', 'vendor': m.group(1), 'project_path': None}
        return None
    else:
        return None

    pos, opts, i = [], {}, 0
    while i < len(rest):
        a = rest[i]
        if a in _KEY_OPTS and i + 1 < len(rest):
            key = a.lstrip('-').replace('-', '_')
            opts['project_path' if key in ('p', 'project_path') else key] = rest[i + 1]
            i += 2
        elif a.startswith('--') and '=' in a:
            key, val = a[2:].split('=', 1)
            opts[key.replace('-', '_')] = val
            i += 1
        elif a.startswith('-p') and len(a) > 2 and not a.startswith('--'):
            opts['project_path'] = a[2:]
            i += 1
        elif not a.startswith('-') and '=' in a:
            key, val = a.split('=', 1)                  # 裸 key=value 写法
            opts[key] = val
            i += 1
        elif not a.startswith('-'):
            pos.append(a)
            i += 1
        else:
            i += 1                                      # 其它选项（--background 等）与位置参数无关
    if len(pos) < 2:
        return None
    module, action = pos[0], pos[1]
    if not (module.isidentifier() and action.isidentifier()):
        return None
    return {'module': module, 'action': action,
            'vendor': opts.get('vendor') or 'default', 'project_path': opts.get('project_path')}


def classify(task, cwd, module, vendor, base_norm, self_pids=(), pid=None):
    """判定一个进程 relative 到本次 stop 的类别。

    target        本项目的该模块任务 → 终止
    self          stop 命令自己或它的祖先
    stop_cmd      另一个 stop 命令（不是任务）
    not_task      命令行不是 finhack 任务
    other_module / other_vendor / other_project   不是这次要停的
    unknown_owner 读不到工作目录、命令行里也没有项目路径 → 确认不了归属
    """
    if pid is not None and pid in self_pids:
        return 'self'
    if task is None:
        return 'not_task'
    if task['action'] == 'stop':
        return 'stop_cmd'
    if task['module'] != module:
        return 'other_module'
    if vendor is not None and task['vendor'] != vendor:
        return 'other_vendor'
    where = norm_path(task['project_path'] or cwd or '')
    if not where:
        return 'unknown_owner'
    if base_norm and where != base_norm:
        return 'other_project'
    return 'target'


def _describe(verdict, task, cwd):
    if verdict == 'stop_cmd':
        return '它是另一个 finhack stop 命令'
    if verdict == 'not_task':
        return '它的命令行不是 finhack 任务'
    if task is None:
        return verdict
    if verdict == 'other_project':
        return '它属于项目 %s' % (task['project_path'] or cwd)
    if verdict == 'other_module':
        return '它是 %s 模块的任务' % task['module']
    if verdict == 'other_vendor':
        return '它是 %s 模块 %s 这个 vendor 的任务' % (task['module'], task['vendor'])
    return verdict


def _inspect(psutil, pid, module, vendor, base_norm, self_pids):
    """PID 文件里的一个 PID：返回 (类别, task, cwd, proc)。'gone' = 进程已不存在（或是僵尸进程）。"""
    if not psutil.pid_exists(pid):
        return 'gone', None, None, None
    try:
        proc = psutil.Process(pid)
        if proc.status() == psutil.STATUS_ZOMBIE:
            return 'gone', None, None, None
        cmdline = proc.cmdline()
    except psutil.AccessDenied:
        return 'denied', None, None, None        # 读不到命令行：确认不了归属，不碰
    except psutil.NoSuchProcess:
        return 'gone', None, None, None
    try:
        cwd = proc.cwd()
    except Exception:
        cwd = None
    task = parse_task(cmdline)
    return classify(task, cwd, module, vendor, base_norm, self_pids, pid), task, cwd, proc


def stop_tasks(module_name, vendor=None, base_dir=None, log=None, graceful_timeout=5, kill_timeout=3):
    """停止本项目（base_dir）的 `finhack <module_name>` 任务。返回各类结果的字典。

    先按 data/cache/runtime/<module>[_vendor].pids 里记的 PID 找，再按命令行兜底；两处用的是同一套判定。
    graceful_timeout / kill_timeout：发出终止信号后等它自己退出多久、强制结束之后再等多久（秒）。
    """
    import psutil
    info = getattr(log, 'info', None) or (lambda *a, **k: None)
    warn = getattr(log, 'warning', None) or (lambda *a, **k: None)
    error = getattr(log, 'error', None) or (lambda *a, **k: None)
    res = {'terminated': [], 'failed': [], 'stale': [], 'kept': [], 'other_project': [],
           'unconfirmed': [], 'skipped_self': [], 'pids_file': None}
    if not module_name:
        warn("没有要停止的模块名，什么也没做")
        return res
    module_name = str(module_name)
    try:
        self_pids = {os.getpid()} | {p.pid for p in psutil.Process().parents()}
    except Exception:
        self_pids = {os.getpid()}
    base_norm = norm_path(base_dir)
    targets = []

    # ① PID 文件（本项目 data/cache/runtime 下，记的是本项目后台任务的 PID）
    #    带 --vendor：只看 <module>_<vendor>.pids；不带 = 任意 vendor，<module>.pids 和各个 <module>_<vendor>.pids 都看
    #    （启动后台任务时两个文件都会记一笔，只看 <module>.pids 的话，另一个文件里的陈旧 PID 会一直留着）
    runtime_dir = os.path.join(base_dir or '', 'data', 'cache', 'runtime')
    if vendor:
        pids_files = [os.path.join(runtime_dir, '%s_%s.pids' % (module_name, vendor))]
    else:
        pids_files = [os.path.join(runtime_dir, module_name + '.pids')]
        try:
            pids_files += sorted(os.path.join(runtime_dir, f) for f in os.listdir(runtime_dir)
                                 if f.startswith(module_name + '_') and f.endswith('.pids')
                                 and os.path.isfile(os.path.join(runtime_dir, f)))
        except OSError:
            pass
    res['pids_file'] = pids_files[0]
    res['pids_files'] = list(pids_files)
    keep_by_file = {}                               # 文件 → 写回的内容；处理中途出错的文件不在这里（原样保留）
    judged = {}                                     # PID → 判定结果（同一个 PID 记在两个文件里时只判一次）
    origin = {}                                     # PID → 它记在哪个文件里（停不掉的写回原处）
    for pids_path in pids_files:
        if not os.path.isfile(pids_path):
            continue
        keep = []
        try:
            with open(pids_path, 'r', encoding='utf-8') as f:
                lines = f.read().split('\n')
            for raw in lines:
                s = raw.strip()
                if not s:
                    continue
                if not s.isdigit():
                    warn(f"PID 文件 {pids_path} 中包含无效数据: {s}，已忽略")
                    continue
                pid = int(s)
                if pid in judged:                   # 另一个文件里已经判过
                    if judged[pid] == 'denied':
                        keep.append(s)              # 确认不了归属的，在记着它的每个文件里都保留
                    continue
                verdict, task, cwd, proc = _inspect(psutil, pid, module_name, vendor, base_norm, self_pids)
                judged[pid] = verdict
                if verdict == 'gone':
                    continue                                  # 进程早就不在了：这条记录不再保留（原行为）
                if verdict == 'denied':
                    keep.append(s)
                    res['kept'].append(pid)
                    warn(f"无权限确认 PID {pid} 是不是本项目的任务，没有动它（PID 文件里保留）")
                    continue
                if verdict == 'self':
                    continue                                  # 以前 --background stop 把自己记了进来
                if verdict != 'target':
                    res['stale'].append(pid)
                    warn(f"PID 文件里的 {pid} 不是本项目的 {module_name} 任务（{_describe(verdict, task, cwd)}），"
                         f"多半是这个 PID 被系统回收后分给了别的进程——没有终止它，并从 PID 文件清掉；"
                         f"如果它确实是你要停的任务，请手动处理")
                    continue
                targets.append(pid)
                origin[pid] = pids_path
            keep_by_file[pids_path] = keep
        except Exception as e:
            error(f"通过 PID 文件终止进程时出错: {e}（PID 文件 {pids_path} 原样保留）")

    # ② 按命令行兜底（前台任务不记 PID 文件；别的项目 / 无关进程一律不碰）
    seen = set(targets)
    try:
        for proc in psutil.process_iter(['pid', 'name', 'cmdline']):
            try:
                pid = proc.pid
                cmdline = proc.info.get('cmdline')
                if pid in self_pids or not cmdline:
                    continue
                joined = ' '.join(str(a) for a in cmdline)
                if 'finhack' not in joined:
                    continue
                task = parse_task(cmdline)
                try:
                    cwd = proc.cwd()
                except Exception:
                    cwd = None
                verdict = classify(task, cwd, module_name, vendor, base_norm, self_pids, pid)
                if verdict == 'target':
                    if pid not in seen:
                        seen.add(pid)
                        targets.append(pid)
                elif verdict == 'other_project':
                    res['other_project'].append((pid, task['project_path'] or cwd))
                elif verdict == 'unknown_owner':
                    res['unconfirmed'].append(pid)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
    except Exception as e:
        error(f"通过进程名兜底终止进程时出错: {e}")

    # ③ 终止：先整个进程树发终止信号，等 5 秒，还活着的强制结束
    procs = []
    for pid in targets:
        try:
            procs.append(psutil.Process(pid))
        except psutil.NoSuchProcess:
            pass
    for p in procs:
        try:
            for child in p.children(recursive=True):
                try:
                    child.terminate()
                except psutil.Error:
                    pass
            p.terminate()
        except psutil.NoSuchProcess:
            pass
        except psutil.AccessDenied:
            res['failed'].append(p.pid)
            warn(f"无权限终止进程 PID: {p.pid}")
    def _running(p):
        """还在跑吗：进程已经退出、或只剩一个等父进程回收的僵尸，都算停了。
        （后台任务的父进程若不回收子进程，它退出后会一直是僵尸状态，pid 一直「存在」——不能因此报停止失败。）"""
        try:
            return p.is_running() and p.status() != psutil.STATUS_ZOMBIE
        except psutil.Error:
            return False

    def _wait_all(procs_, timeout):
        deadline = time.time() + timeout
        while True:
            alive = [p for p in procs_ if _running(p)]
            if not alive or time.time() >= deadline:
                return alive
            time.sleep(0.1)

    denied = set(res['failed'])
    alive = _wait_all(procs, graceful_timeout)                # 给一点时间自己收尾退出
    for p in alive:
        try:
            p.kill()
        except psutil.Error:
            pass
    alive = _wait_all(alive, kill_timeout)
    res['terminated'] = sorted({p.pid for p in procs if p.pid not in denied} - {p.pid for p in alive})
    res['failed'] = sorted(denied | {p.pid for p in alive})

    # ④ PID 文件写回：只留「无权限确认」和「停不掉」的（停不掉的写回它原来记的那个文件）
    for pids_path, keep in keep_by_file.items():
        try:
            data = keep + [str(pid) for pid in res['failed'] if origin.get(pid) == pids_path]
            tmp = pids_path + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                f.write(''.join(s + '\n' for s in data))
            os.replace(tmp, pids_path)
        except Exception as e:
            error(f"写回 PID 文件 {pids_path} 失败: {e}")

    # ⑤ 汇总
    where = base_dir or os.getcwd()
    if res['terminated']:
        info(f"已停止 {len(res['terminated'])} 个 {module_name} 进程（项目 {where}）：{res['terminated']}")
    if res['failed']:
        warn(f"部分进程停止失败！pid列表：{res['failed']}")
    if not res['terminated'] and not res['failed']:
        info(f"未找到需要停止的进程（项目 {where}）")
    other = sorted({w for _, w in res['other_project']})
    if other:
        info(f"发现 {len(res['other_project'])} 个其它项目的 {module_name} 任务，没有动："
             + '；'.join(f'{pid} → {w}' for pid, w in res['other_project'][:5])
             + '。要停它们，请到那个项目目录下执行（或加 project_path=<项目路径>）')
    if res['unconfirmed']:
        warn(f"有 {len(res['unconfirmed'])} 个 finhack 进程读不到工作目录、命令行里也没有项目路径，确认不了属于哪个项目，没有动："
             f"{res['unconfirmed']}；需要的话请手动处理")
    return res
