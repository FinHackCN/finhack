"""命令行说明与校验的唯一出处（【v19 2026-12-16】）。

以前全框架只有一份 `finhack -h`：`finhack factor -h`、`finhack trader -h` …… 8 个模块打印的是同一份全局帮助；
模块 / 动作 / 供给侧写错都是一段 Python traceback（ModuleNotFoundError / AttributeError / KeyError）。一个上千 star
的开源项目，新用户第一步 `finhack trader run`（忘了写 --vendor）看到的就是 `KeyError: 'benchmark'`。

本文件给每个模块登记：一句话用途、动作（说明 / 参数 / 是否必填 / 示例）。`finhack/core/core.py` 用它来
  · `finhack <module> -h` / `finhack <module> <action> -h` 打印模块级 / 动作级帮助；
  · 模块、动作、供给侧不存在时给出「可用的是哪些」并退出码 2（不再 traceback）；
  · 动作的必填参数缺失时说清缺什么、怎么给；
  · 动作登记过的参数支持 `--key value`（空格写法）——README 承诺三种写法等价，原来没进配置的键不认这种写法
    （`factor show --factor pe_0` → AttributeError）。
只登记「写错会直接报错 / 用法不直观」的那部分，没登记的模块 / 动作照旧按原逻辑跑（用户自定义模块与 vendor 不受影响）。
"""

# 每个动作：desc（一句话）/ params（{参数名: 说明}）/ required（必填）/ example / note

import importlib.util
import os
import shutil
MODULES = {
    'project': {
        'summary': '新建与管理项目',
        'actions': {
            'create': {'desc': '创建新项目（目标目录必须不存在；不写 -p 就在当前目录下建 project_<时间戳>）',
                       'params': {'project_path': '项目路径（-p /path、--project_path=/path、project_path=/path 三种写法等价）'},
                       'example': 'finhack project create -p ~/my_project'},
            'renew': {'desc': '尚未实现'},
        },
    },
    'collector': {
        'summary': '行情与基础数据采集',
        'vendors_hint': '采集器必须用 --vendor 指定数据源',
        'actions': {
            'run': {'desc': '采集（tushare 需要 token；akshare 免费无需 token）',
                    'params': {'vendor': '数据源：tushare / akshare',
                               'limit': 'akshare：只抓前 N 只试跑（如 limit=50）',
                               'start_date': '开始日期 YYYYMMDD', 'end_date': '结束日期 YYYYMMDD'},
                    'example': 'finhack collector run --vendor=akshare limit=50',
                    'exit': '0 正常；3 一只都没成功 / 熔断中止 / token 无效；4 写后校验未通过'},
            'fix': {'desc': '检测并补采「已采过的表」里缺的交易日（tushare）',
                    'params': {'auto': 'true：不逐项确认直接修复', 'start_date': '只检查这个区间', 'end_date': '只检查这个区间'},
                    'example': 'finhack collector fix --vendor=tushare --auto=true',
                    'exit': '0 完成；3 没有开始 / 中途中止（token 无效、额度用尽），原因见上一行'},
            'stop': {'desc': '停止本项目的采集任务', 'example': 'finhack collector stop --vendor=tushare'},
            'save': {'desc': '把采集库里的数据导出成 CSV', 'example': 'finhack collector save --vendor=tushare'},
            'count': {'desc': '采集库统计（只看采集库；akshare 默认落文件，没有东西可统计）',
                      'example': 'finhack collector count --vendor=tushare'},
            'reconcile': {'desc': '按代码与数据源对账（只报告；apply=true 才改库）',
                          'params': {'table': '表名', 'api': 'tushare 接口名', 'like': '代码过滤，如 920%.BJ',
                                     'apply': 'true 才改库', 'since': 'YYYYMMDD，只看这一天之后'},
                          'example': 'finhack collector reconcile --vendor=tushare table=astock_price_adj_factor api=adj_factor like=920%.BJ'},
        },
    },
    'check': {
        'summary': '项目体检（数据库 / 缓存 / 因子库）',
        'actions': {'run': {'desc': '体检并出报告（data/reports/check_report.html）',
                            'params': {'target': 'data / cache / factors，逗号分隔；all = 全部'},
                            'example': 'finhack check --target=data'}},
    },
    'kline': {
        'summary': 'K 线缓存（CSV 行情 → parquet 缓存）',
        'actions': {'cache': {'desc': '把 CSV 行情转成 parquet 缓存；不带 market / freq 时处理全部市场与频率',
                              'params': {'market': '市场（默认 all）', 'freq': '频率（默认 all）', 'year': '只处理某一年',
                                         'force': 'true：已有缓存也重建', 'append': 'true：追加而不是重建'},
                              'example': 'finhack kline cache --market=cn_stock --freq=1d'},
                    'stop': {'desc': '停止缓存任务', 'example': 'finhack kline stop'}},
    },
    'factor': {
        'summary': '因子：行情 → 基础字段入库、计算公式因子、查看 / 分析 / 挖掘',
        'actions': {
            'init': {'desc': '行情 → 基础字段入库（open / high / low / close / volume … 落到 data/factors/）；factor run 的前置步骤',
                     'params': {'market': '市场（默认 cn_stock）', 'freq': '频率（默认 1d）',
                                'start_date': 'YYYYMMDD，不写 = 全部历史', 'end_date': 'YYYYMMDD，不写 = 到最新',
                                'codes': '只处理这些标的（逗号分隔）', 'process_num': '并行进程数（auto / 整数）'},
                     'example': 'finhack factor init market=cn_stock',
                     'exit': '0 成功；1 有失败的标的；3 没有任何产出（没行情 / 没列表）'},
            'run': {'desc': '计算清单里的因子（alpha 公式 / 技术指标）；先做 factor init',
                    'params': {'task_list': '清单名：data/config/factorlist/alphalist/<市场>/x<频率>/ 下的文件名（多个用逗号分隔）',
                               'market': '市场（默认 cn_stock）', 'freq': '频率（默认 1d）',
                               'start_date': 'YYYYMMDD（默认取 args.conf 的 [factor-default-run]）',
                               'end_date': 'YYYYMMDD（同上）', 'codes': '只算这些标的', 'process_num': '并行进程数'},
                    'required': ['task_list'],
                    'example': 'finhack factor run market=cn_stock task_list=alpha101',
                    'exit': '0 有产出；2 没有开始（缺 task_list / 清单不存在 / 没有基础字段，附指引）；3 全部失败'},
            'list': {'desc': '列出因子库里全部因子名', 'example': 'finhack factor list'},
            'show': {'desc': '看一段因子值与描述统计',
                     'params': {'factor': '因子名', 'start_date': 'YYYYMMDD，缺省近一年', 'end_date': 'YYYYMMDD，缺省到今天'},
                     'required': ['factor'], 'example': 'finhack factor show --factor=alpha101_001'},
            'analys': {'desc': '单因子分析（IC / 分层 / alphalens 全景）',
                       'params': {'factor': '因子名', 'stock25': '标的池（逗号分隔；缺省按配置）', 'start_date': 'YYYYMMDD',
                                  'end_date': 'YYYYMMDD'},
                       'required': ['factor'], 'example': 'finhack factor analys --factor=alpha101_001'},
            'analys_all': {'desc': '分析因子库里的全部因子', 'params': {'start_date': 'YYYYMMDD', 'end_date': 'YYYYMMDD'},
                           'example': 'finhack factor analys_all'},
            'mining': {'desc': '因子挖掘（gplearn 遗传 / chatgpt | kimi 大模型）',
                       'params': {'method': 'gplearn / chatgpt / kimi', 'prompt': 'chatgpt / kimi 用的提示', 'model': 'chatgpt / kimi 用的模型（要自己的 API key）',
                                  'stock25': '训练标的池（逗号分隔，必给）', 'stock300': '检验标的池（逗号分隔，必给）',
                                  'min_n': 'gplearn：每轮随机抽几个已分析因子做种子（最少，默认 5）', 'max_n': 'gplearn：最多（默认 20）',
                                  'max_rounds': 'gplearn：挖几轮后结束（默认 1；0 = 不限，一直跑到手动停止）',
                                  'start_date': 'YYYYMMDD', 'end_date': 'YYYYMMDD'},
                       'required': ['method', 'stock25', 'stock300'],
                       'example': 'finhack factor mining --method=gplearn stock25=… stock300=… start_date=20230101 end_date=20251231'},
            'compute': {'desc': '单股因子计算：当前版本未实现（抛 NotImplementedError）'},
        },
    },
    'trader': {
        'summary': '回测 / 模拟盘 / 实盘（策略放 strategies/{市场}/{策略名}.py）',
        'vendors_hint': '回测用 --vendor=backtest，模拟盘 / 实盘用 --vendor=unitrader；不写 --vendor 是旧版实盘宿主（读 strategy/ 目录）',
        'actions': {
            'run': {'desc': '跑策略（回测 / 模拟盘按 --vendor 区分）',
                    'params': {'vendor': 'backtest（回测）/ unitrader（模拟盘、实盘）',
                               'market': '市场（默认 cn_stock）', 'strategy': '策略名（模板自带 buyhold / ma_cross / ml_topn）',
                               'start_time': '开始时间 2024-01-02', 'end_time': '结束时间 2025-12-31',
                               'cash': '初始资金', 'model_id': 'ml_topn 等策略用的模型 ID（trainer run 结束时打印）',
                               'channel': 'unitrader：paper = 本地模拟盘，其余对接交易网关'},
                    'example': 'finhack trader run --vendor=backtest market=cn_stock strategy=buyhold start_time=2024-01-02 end_time=2024-06-28'},
            'show': {'desc': '打印一份已落盘回测的绩效摘要与最近成交',
                     'params': {'id': '回测结果 instance_id（trader run 结束时打印的「回测结果已保存: …/<id>.pkl」）'},
                     'required': ['id'], 'example': 'finhack trader show --id=20241216_095418_139236_cn_stock_ma_cross'},
            'auto': {'desc': '多进程自动交易（旧版实盘宿主，涉及真实通道，确认配置后再用）'},
        },
    },
    'trainer': {
        'summary': '模型训练（lightgbm / sklearn）',
        'vendors_hint': '训练器必须用 --vendor 指定（lightgbm / sklearn）',
        'actions': {
            'run': {'desc': '训练一个模型：数据切成 训练[start,valid) / 验证[valid,end) / 预测[end 之后]',
                    'params': {'vendor': 'lightgbm / sklearn', 'market': '市场（默认 cn_stock）', 'freq': '频率（默认 1d）',
                               'start_date': '训练集起点 YYYYMMDD', 'valid_date': '验证集起点 YYYYMMDD',
                               'end_date': '验证集终点 YYYYMMDD（预测段从这里往后取）',
                               'matrix_list': '用作特征的因子名，逗号分隔（先 finhack factor run 算出来）',
                               'loss': '损失函数', 'device': 'cpu / gpu（没有 GPU 的机器写 device=cpu）',
                               'algorithm': 'sklearn 训练器的算法（ridge / lasso / 随机森林 …，默认 ridge；lightgbm 不用）'},
                    'example': 'finhack trainer run --vendor=lightgbm market=cn_stock freq=1d start_date=20190101 '
                               'valid_date=20220101 end_date=20231231 loss=l2 device=cpu matrix_list=alpha101_001,alpha101_002'},
            'auto': {'desc': '自动训练（lightgbm）：每轮从因子库随机抽 min_f～max_f 个因子、按相关性去冗余后训练一个模型，累计 max_models 个后结束并打汇总',
                     'params': {'max_models': '最多训练几个模型（默认 10；0 = 不限，一直跑到手动停止）',
                                'min_f': '每轮最少抽几个因子', 'max_f': '每轮最多抽几个因子', 'process': '并行进程数',
                                'replace': 'true 时同参数模型也重训'},
                     'example': 'finhack trainer auto --vendor=lightgbm max_models=5',
                     'exit': '0 至少训练/命中一个且无失败；1 全部失败'},
        },
    },
    'helper': {
        'summary': '辅助工具（结构化数据等）',
        'vendors_hint': '必须用 --vendor 指定（内置：struct）',
        'actions': {'run': {'desc': '按 --vendor 执行对应的辅助工具',
                            'params': {'vendor': '辅助工具的供给侧'},
                            'example': 'finhack helper run --vendor=struct'}},
    },
    'server': {
        'summary': 'Web 界面（Flask + dashboard）',
        'actions': {'run': {'desc': '启动 Web 服务；浏览器打开 http://localhost:<port>/dashboard',
                            'params': {'port': '端口（默认 5555）'},
                            'example': 'finhack server run port=5055'}},
    },
    'demo': {
        'summary': '演示数据包：100 只 A 股 + 8 个指数 2019～2025 日线 + 列表 / 复权 / 分红 / 日历（只有行情，没有因子和模型）',
        'actions': {'init': {'desc': '校验 sha256 后把演示数据包解压到项目的 data/market/，并按数据源接入规范逐文件校验',
                            'params': {'source': '包的本地路径或 URL；不写 = 仓库自带 examples/demo-data/ 里的包，没有就从 GitHub Release 下载',
                                       'force': 'true：项目里已有的同名文件也覆盖（默认只补缺的）',
                                       'skip_verify': 'true：没有 .sha256 校验文件时也解压（默认不放行）'},
                            'example': 'finhack demo init -p ~/fh_demo',
                            'exit': '0 成功；2 用法错误；4 包不存在 / 校验不通过 / 下载失败 / 数据不合规范（消息写清怎么办）'}},
    },
    'run': {
        'summary': '统一流程编排：一条命令串起 因子 → 分析 → 训练 → 回测',
        'actions': {'run': {'desc': '按 steps 顺序执行',
                            'params': {'steps': 'factor,analyze,train,trader（逗号分隔）', 'market': '市场',
                                       'freq': '频率', 'task_list': '因子清单', 'matrix_list': '特征因子',
                                       'strategy': '策略名', 'start_date': 'YYYYMMDD', 'end_date': 'YYYYMMDD', 'valid_date': 'YYYYMMDD'},
                            'example': 'finhack run --steps=factor,trader market=cn_stock task_list=alpha101 strategy=buyhold'}},
    },
}

# 动作名 -> 一句话（模块没登记、或用户自定义模块时用来列「可用动作」）
ACTION_ONE_LINERS = {'run': '执行', 'stop': '停止任务', 'list': '列出', 'show': '查看', 'save': '导出', 'count': '统计',
                      'fix': '检测并修复', 'init': '初始化 / 入库'}

# 【v24 B182 2026-12-17】已下线的旧动作：实现类上已经没有同名方法，命令行按「动作不存在」处理（退出码 2 + 列可用动作），
# 这里再补一句「改成用什么」，免得用户对着可用动作列表猜。
RETIRED_ACTIONS = {
    'factor': {
        'calc': '已由 factor run task_list=<清单名> 取代——把公式写进 data/config/factorlist/alphalist/<市场>/x<频率>/ 下的清单'
                '（finhack factor run market=cn_stock task_list=alpha101）',
    },
}

# 【v25 B188 2026-12-17】外部回测引擎：目录已注册（finhack/trader/<vendor>/）、引擎包却不在默认依赖里
# （setup.py 的 extras 也没有）。`finhack trader run --vendor=<这些>` 开跑前查一次——原来要等宿主深处 import
# 时才抛 ModuleNotFoundError：traceback 打两遍、退出码 1，没有「缺什么、怎么办」。
#   vendor → (引擎包的 import 名, pip 安装名, 补充说明)；import 名为 None = 不是 pip 包（lean：dotnet 命令）。
EXTERNAL_ENGINES = {
    'trader': {
        'rqalpha': ('rqalpha', 'rqalpha', ''),
        'backtrader': ('backtrader', 'backtrader', ''),
        'zipline': ('zipline', 'zipline-reloaded', 'pip 包名与 import 名不同'),
        'veighna': ('vnpy', 'vnpy', '宿主另需 vnpy_portfoliostrategy：pip install vnpy_portfoliostrategy'),
        'freqtrade': ('freqtrade', 'freqtrade', ''),
        'nautilus': ('nautilus_trader', 'nautilus_trader', ''),
        'lean': (None, None, '需要 .NET SDK（dotnet 命令）与 QuantConnect Lean 源码，不是 pip 包'),
    }
}


def missing_engine(module, vendor, project_path=''):
    """【v25 B188】外部引擎没装 → 返回 {'vendor', 'pip', 'note'} 供提示用；不用拦 → None
    （内置引擎 / 没登记的模块或 vendor / 已安装 / 项目自带这个 vendor 的宿主 / 探测不了）。只探测，不 import 引擎。"""
    spec = EXTERNAL_ENGINES.get(module, {}).get(str(vendor or ''))
    if not spec:
        return None
    if project_path:
        own = os.path.join(project_path, str(module), str(vendor), f'{vendor}_{module}.py')
        if os.path.exists(own):          # 项目自己的宿主优先于框架自带的：装不装引擎由它决定
            return None
    import_name, pip_name, note = spec
    if import_name is None:
        ok = shutil.which('dotnet') is not None
    else:
        try:
            ok = importlib.util.find_spec(import_name) is not None
        except Exception:
            ok = True                    # 探测不了就不拦，交给原来的流程
    return None if ok else {'vendor': str(vendor), 'pip': pip_name, 'note': note}


def missing_engine_message(module, info):
    """引擎没装时给用户看的话：缺什么、怎么装、不装用什么代替（不出 traceback）。"""
    if info.get('pip'):
        # extras 名 = vendor 名（setup.py extras_require），在仓库目录下用 extras 最省事；否则裸 pip 名。
        how = f"先装再跑：pip install -e \".[{info['vendor']}]\"（在 finhack 仓库目录下）或 pip install {info['pip']}"
    else:
        how = f"先装再跑：{info.get('note') or '这个引擎不是 pip 包，见 docs/回测与策略.md'}"
    lines = [f"【finhack】外部回测引擎 {info['vendor']} 没有安装（它不在 finhack 的默认依赖里，要单独装）。",
             f"  {how}"]
    if info.get('pip') and info.get('note'):
        lines.append(f"  说明：{info['note']}")
    lines.append(f"  不想装：用内置引擎——finhack {module} run --vendor=backtest（同一个策略文件，不用改）")
    return '\n'.join(lines)


def module_names():
    return list(MODULES)


def value_options(module, action):
    """某动作登记过的参数名（含必填项）——用于让 `--key value`（空格写法）被识别。"""
    spec = MODULES.get(module or '', {}).get('actions', {}).get(action or '', {})
    return set(spec.get('params', {}))


def required_params(module, action):
    spec = MODULES.get(module or '', {}).get('actions', {}).get(action or '', {})
    return list(spec.get('required', []))


def param_desc(module, action, key):
    return MODULES.get(module or '', {}).get('actions', {}).get(action or '', {}).get('params', {}).get(key, '')


def action_example(module, action, vendor=None):
    spec = MODULES.get(module or '', {}).get('actions', {}).get(action or '', {})
    ex = spec.get('example') or f'finhack {module} {action}'
    if vendor and '--vendor=' not in ex and 'vendor=' not in ex and module in ('collector', 'trainer'):
        ex = ex.replace(f'finhack {module} {action}', f'finhack {module} {action} --vendor={vendor}', 1)
    return ex


def builtin_vendors(module):
    """框架自带了这个模块的哪些供给侧：finhack/<module>/<vendor>/<vendor>_<module>.py。"""
    import os
    import finhack
    base = os.path.join(os.path.dirname(os.path.abspath(finhack.__file__)), str(module))
    out = []
    if os.path.isdir(base):
        for v in sorted(os.listdir(base)):
            if v.startswith('_') or not os.path.isdir(os.path.join(base, v)):
                continue
            if os.path.exists(os.path.join(base, v, f'{v}_{module}.py')):
                out.append(v)
    return out


def render_module_help(module):
    spec = MODULES.get(module)
    if not spec:
        return ''
    lines = [f'finhack {module} —— {spec["summary"]}', '',
             f'用法: finhack {module} <action> [参数...]', '', '动作:']
    for name, a in spec['actions'].items():
        lines.append(f'  {name:<12} {a.get("desc", "")}')
        for k, d in a.get('params', {}).items():
            star = '（必填）' if k in a.get('required', []) else ''
            lines.append(f'  {"":<12}   {k:<16} {d}{star}')
        if a.get('example'):
            lines.append(f'  {"":<12}   例: {a["example"]}')
        if a.get('exit'):
            lines.append(f'  {"":<12}   退出码: {a["exit"]}')
        lines.append('')
    if spec.get('vendors_hint'):
        lines.append(f'供给侧（--vendor=…）: {spec["vendors_hint"]}')
    vendors = builtin_vendors(module)
    if vendors:
        lines.append(f'内置供给侧: {" / ".join(vendors)}')
    lines += ['',
              '参数写法（三种等价，优先级高于 data/config/args.conf）: key=value   --key=value   --key value',
              f'查看某个动作的参数与示例: finhack {module} <action> -h      全部命令: finhack -h']
    return '\n'.join(lines)


def render_action_help(module, action):
    spec = MODULES.get(module, {}).get('actions', {}).get(action)
    if not spec:
        return ''
    lines = [f'finhack {module} {action} —— {spec.get("desc", "")}', '',
             f'用法: finhack {module} {action} [参数...]', '']
    if spec.get('params'):
        lines.append('参数:')
        for k, d in spec['params'].items():
            star = '  【必填】' if k in spec.get('required', []) else ''
            lines.append(f'  {k:<16} {d}{star}')
        lines.append('')
    if spec.get('exit'):
        lines += [f'退出码: {spec["exit"]}', '']
    if spec.get('example'):
        lines += ['例:', f'  {spec["example"]}', '']
    vendors = builtin_vendors(module)
    if vendors:
        lines.append(f'供给侧（--vendor=…）: {" / ".join(vendors)}')
    lines += [f'本模块的全部动作: finhack {module} -h      全部命令: finhack -h']
    return '\n'.join(lines)


def unknown_module_message(module, project_path=''):
    import difflib
    msg = [f'【finhack】没有模块 {module!r}。']
    near = difflib.get_close_matches(str(module), MODULES.keys(), n=1)
    if near:
        msg.append(f'你是不是想输入 {near[0]!r}？  finhack {near[0]} -h')
    msg.append(f'内置模块: {" / ".join(MODULES)}')
    msg.append('自定义模块: 在项目目录下放 <模块名>/<vendor>/<vendor>_<模块名>.py（业务类，vendor 缺省 default），'
               '可选再加 loader/<模块名>_loader.py 做动作级前后处理，然后 finhack <模块名> run（本项目路径：'
               f'{project_path or "当前目录"}）')
    return '\n'.join(msg)


# ---------------------------------------------------------------------------
# 【2026-12-22 净室走查】项目自定义模块：登记 = 项目里有 loader/<模块>_loader.py，或 <模块>/<vendor>/<vendor>_<模块>.py
# （BaseLoader 真正加载的就是后者；原来命令行校验只认 loader 文件——文档「Loader 可选，不加就用 BaseLoader」走不通）。
# ---------------------------------------------------------------------------
def custom_module_files(module, project_path):
    """返回 {'loader': 路径|None, 'klass': 路径|None, 'vendor': vendor|None}；两样都没有 → None（不是自定义模块）。"""
    module = str(module or '')
    if not module or not project_path:
        return None
    loader = os.path.join(project_path, 'loader', f'{module}_loader.py')
    loader = loader if os.path.isfile(loader) else None
    klass, vendor = None, None
    base = os.path.join(project_path, module)
    if os.path.isdir(base):
        for v in sorted(os.listdir(base)):
            p = os.path.join(base, v, f'{v}_{module}.py')
            if not v.startswith('_') and os.path.isfile(p):
                klass, vendor = p, v
                if v == 'default':
                    break
    if loader is None and klass is None:
        return None
    return {'loader': loader, 'klass': klass, 'vendor': vendor}


def project_path_from_argv(argv):
    """从命令行里取项目路径：-p X / --project_path=X / --project_path X / project_path=X；没给就是当前目录。
    是不是项目、是不是自定义模块由 custom_module_files 判断（找不到文件就不认）。"""
    proj = os.getcwd()
    toks = [t for t in argv if t not in ('-h', '--help')]
    for i, t in enumerate(toks):
        val = None
        if t in ('-p', '--project_path') and i + 1 < len(toks):
            val = toks[i + 1]
        elif t.startswith('--project_path=') or t.startswith('project_path='):
            val = t.split('=', 1)[1]
        if val:
            proj = val
            break
    return proj


def _class_methods(py_path):
    """用 ast 列出业务类里公开的方法名（不 import 用户代码）。"""
    import ast
    try:
        tree = ast.parse(open(py_path, encoding='utf-8').read())
    except Exception:  # noqa: BLE001
        return []
    names = []
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and not node.name.startswith('_'):
            for b in node.body:
                if isinstance(b, ast.FunctionDef) and not b.name.startswith('_'):
                    names.append(b.name)
    return names


def render_custom_module_help(module, project_path, action=None):
    files = custom_module_files(module, project_path) or {}
    lines = [f'finhack {module} —— 项目自定义模块', '',
             f'用法: finhack {module} <action> [参数...]', '', '来源:']
    if files.get('loader'):
        lines.append(f'  Loader:   {files["loader"]}（动作级前后处理；没有就用框架的 BaseLoader）')
    if files.get('klass'):
        methods = _class_methods(files['klass'])
        lines.append(f'  业务类:   {files["klass"]}')
        if methods:
            lines.append(f'  动作（业务类的同名方法）: {" / ".join(methods)}')
    # 参数：args.conf 里 [<模块>] 段的实际键
    import configparser
    conf = os.path.join(project_path, 'data', 'config', 'args.conf')
    if os.path.isfile(conf):
        cp = configparser.ConfigParser(strict=False, inline_comment_prefixes=('#', ';'))
        try:
            cp.read(conf, encoding='utf-8')
            if cp.has_section(module):
                keys = [(k, v) for k, v in cp.items(module) if v is not None]
                if keys:
                    lines += ['', f'参数（data/config/args.conf [{module}] 段；命令行 key=… 优先于配置）:']
                    for k, v in keys:
                        lines.append(f'  {k:<16} {v}')
        except configparser.Error:
            pass
    if action:
        lines += ['', f'动作 {action!r} 没有单独登记帮助；它就是业务类（或 Loader）上的同名方法。']
    lines += ['', f'例:', f'  finhack {module} run', f'  finhack {module} run key=value ...',
              f'本模块的帮助: finhack {module} -h      全部命令: finhack -h',
              '怎么写自定义模块: docs/架构与扩展.md 第 7 节']
    return '\n'.join(lines)


def unknown_vendor_message(module, vendor, project_path=''):
    vendors = builtin_vendors(module)
    lines = [f'【finhack】{module} 模块没有供给侧 {vendor!r}' + ('（没写 --vendor 时按 default 处理）' if vendor == 'default' else '') + '。']
    hint = MODULES.get(module, {}).get('vendors_hint')
    if hint:
        lines.append(f'  {hint}')
    if vendors:
        lines.append(f'  内置的供给侧: {" / ".join(vendors)}')
        for v in vendors[:3]:
            lines.append(f'    例: finhack {module} run --vendor={v}')
    lines.append(f'  自定义供给侧: 在项目目录下放 {module}/{vendor}/{vendor}_{module}.py（本项目路径：{project_path or "当前目录"}）')
    return '\n'.join(lines)
