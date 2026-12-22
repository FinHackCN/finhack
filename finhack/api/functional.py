#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
finhack 顶层函数式 API（无状态，每次传 market/freq）。

统一入口，内部委托现有模块（alphaEngine/factorAnalyzer/factorMining/trainer/trader），
市场/频率作为参数，1d/1m 自动适配（底层 loadFactorsAuto + analys resample）。

用法：
    import finhack
    finhack.compute_factors(['alpha191','alpha101'], market='cn_stock', freq='1d',
                            start_date='20200101', end_date='20201231')
    finhack.analyze('alpha191_001', market='cn_stock', freq='1d', start_date='20200101', end_date='20201231')
    model_id = finhack.train(['alpha191_001','alpha101_028'], market='cn_stock', freq='1d',
                             start_date='20180101', valid_date='20200101', end_date='20210101')
    finhack.backtest(strategy='ma_cross', market='cn_stock', freq='1d',
                     start_date='2023-01-01', end_date='2023-06-30')
"""
import os
import sys
import threading

from finhack.library.runtime_paths import vendor_python as _vendor_python      # 解析规则集中在此（无导入副作用）
from finhack.library.runtime_paths import package_dir as _package_dir

# backtest() 经 sys.argv 拼 CLI 参数再调 main() —— 并发调用 argv 互踩，全局锁串行化
_BT_LOCK = threading.Lock()


def _ensure_path():
    """保证项目运行期模块（runtime）可导入。

    【2026-12-12 走查 H2】原来每次调用都把写死的「作者机器上的源码树 + 生产项目的 data/cache」插到 sys.path 最前：
    在作者机器上别的项目里直接用函数式 API，import runtime 会解析到生产项目（B07 同类）；
    在别的机器上两个目录都不存在，函数式 API 直接 ImportError。现在用当前项目，解析规则见 runtime_paths。"""
    from finhack.library.runtime_paths import ensure_importable
    return ensure_importable()


def _project_path():
    """当前项目目录（runtime.constant.BASE_DIR → 环境变量 FINHACK_PROJECT_PATH → 当前目录）。

    【2026-12-12 走查 H2】原来取不到时落到作者机器上的生产项目；现在确定不了就报错并说明怎么办。"""
    from finhack.library.runtime_paths import project_dir
    proj = project_dir()
    if not proj:
        raise RuntimeError('无法确定 finhack 项目目录：请在项目目录下调用（没有项目就先 finhack project create 新建），'
                           '或设置环境变量 FINHACK_PROJECT_PATH 指向项目目录')
    return proj


def compute_factors(task_list, market='cn_stock', freq='1d', start_date='', end_date='',
                    code_list=None, process_num='auto', kind='alpha'):
    """计算因子并落盘。1d/1m 自动适配（底层 loadFactorsAuto）。

    Args:
        task_list: alphalist/indicatorlist 文件名列表，如 ['alpha191','alpha101'] 或 ['basics']
        kind: 'alpha' → alphaEngine（alpha 公式）；'indicator' → indicatorEngine（技术指标/基础字段）
    Returns:
        alpha: computeAlphaBatch 结果；
        indicator: 统计 dict {requested, resolved, unresolved, levels}（批量计算+落盘；
                   【2026-12-12】原来返回 None。unresolved 是清单里解析不到指标函数的条目——
                   全部解析不到时不会有任何指标产出，命令行入口会以退出码 2 结束，这里只提示不抛异常）
    """
    _ensure_path()
    if kind == 'alpha':
        from finhack.factor.default.alphaEngine import alphaEngine
        alpha_list = alphaEngine.get_alpha_list(market, freq, ','.join(task_list))
        return alphaEngine.computeAlphaBatch(
            market, freq, alpha_list, start_date=start_date, end_date=end_date,
            code_list=code_list or [], process_num=process_num)
    else:
        from finhack.factor.default.indicatorEngine import indicatorEngine
        indicator_list = indicatorEngine.getIndicatorList(market, freq, ','.join(task_list))
        return indicatorEngine.computeIndicatorBatch(
            market, freq, indicator_list, start_date=start_date, end_date=end_date,
            code_list=code_list or [], process_num=process_num)


def analyze(factor_name, market='cn_stock', freq='1d', start_date='', end_date='',
            code_list=None, days=(1, 2, 3, 5, 8, 13, 21), **kwargs):
    """因子分析（IC/IR/Sharpe/score）。1d 原样 / 1m 自动 resample 到日。
    结果入 MySQL factors_analysis（兼容）+ parquet 降级。"""
    _ensure_path()
    from finhack.factor.default.factorAnalyzer import factorAnalyzer
    return factorAnalyzer.analys(
        factor_name, market=market, freq=freq, start_date=start_date, end_date=end_date,
        code_list=code_list or [], days=list(days), **kwargs)


def analyze_detail(factor_name, market='cn_stock', freq='1d', start_date='', end_date='',
                   code_list=None, n_quantiles=10, days=(1, 2, 3, 5, 8, 13, 21), os_ratio=0.20):
    """深度因子分析（dashboard 用）：返回 IC 时序/IC 衰减/分位分层/多空/分布 dict。
    与 analyze 对称，但返回丰富结构供前端画图（不写库）。os_ratio 控制样本外(OS)子窗口占比。"""
    _ensure_path()
    from finhack.factor.default.factorAnalyzer import factorAnalyzer
    return factorAnalyzer.factor_detail(
        factor_name, market=market, freq=freq, start_date=start_date, end_date=end_date,
        code_list=code_list, n_quantiles=n_quantiles, days=days, os_ratio=os_ratio)


def mine(prompt='', model='', method='gpt', market='cn_stock', freq='1d',
         code_list=None, start_date='', end_date='', max_rounds=5, **kwargs):
    """因子挖掘（LLM 生成公式 → 计算 → 分析 → 达标落盘实名因子）。method='gpt'/'kimi'。
    model='' 落 config [ai] 的模型（gpt-4 等硬编码名打 kimi 端点会 4xx）；
    max_rounds 控制批数（有界循环，任务可自然结束）。
    gplearn（遗传编程）需 train/label 数据，建议用 CLI: finhack factor mining --method=gplearn。"""
    _ensure_path()
    from finhack.factor.default.factorMining import factorMining
    codes = code_list or []
    if method.lower() in ('gpt', 'chatgpt', 'openai'):
        return factorMining.gpt(prompt, model, codes, market=market, freq=freq,
                                start_date=start_date, end_date=end_date, max_rounds=max_rounds)
    elif method.lower() == 'kimi':
        return factorMining.kimi(prompt, model, codes, market=market, freq=freq,
                                 start_date=start_date, end_date=end_date, max_rounds=max_rounds)
    elif method.lower() == 'gplearn':
        # S2-F8：gplearn 走 CLI 子进程通道（函数式入口未实现；子进程隔离防污染 server）
        import subprocess as _sp
        import sys as _sys
        from runtime.constant import BASE_DIR as _BD
        import shutil as _sh
        _fh = _sh.which('finhack') or os.path.join(os.path.dirname(_sys.executable), 'finhack')
        cmd = [_fh, 'factor', 'mining', '--method=gplearn',
               f'--market={market}', f'--freq={freq}']
        if start_date:
            cmd.append(f'--start_date={start_date}')
        if end_date:
            cmd.append(f'--end_date={end_date}')
        if prompt:
            cmd.append(f'--prompt={prompt}')
        print('[gplearn] subprocess:', ' '.join(cmd), flush=True)
        pr = _sp.run(cmd, cwd=_BD, capture_output=True, text=True, timeout=3600)
        print(pr.stdout[-3000:] if pr.stdout else '', flush=True)
        if pr.returncode != 0:
            raise RuntimeError(f'gplearn CLI 失败(rc={pr.returncode}): {(pr.stderr or pr.stdout or "")[-500:]}')
        return {'ok': True, 'method': 'gplearn', 'stdout_tail': (pr.stdout or '')[-1000:]}
    else:
        raise NotImplementedError(f"未知挖掘方法 {method}")


def train(factor_list, market='cn_stock', freq='1d', start_date='', valid_date='', end_date='',
          label='abs', shift=10, loss='mse', vector_list=None, model_type='lightgbm', **kwargs):
    """ML 训练。返回 model_id（md5）；pred 入库为因子 pred_<md5>（回测 get_factors 读）。
    model_type: lightgbm / xgboost / random_forest / extra_trees / ridge / lasso / linear / mlp。"""
    _ensure_path()
    import runtime.global_var as global_var, json as _json

    class _Args:
        device = 'cpu'
    global_var.args = _Args()

    # param 可能是 JSON 字符串（前端 JSON.stringify 传来的）或 dict，统一转成 dict
    _param = kwargs.get('param', {})
    if isinstance(_param, str):
        try:
            _param = _json.loads(_param)
        except Exception:
            _param = {}

    if model_type == 'lightgbm':
        from finhack.trainer.lightgbm.lightgbm_trainer import LightgbmTrainer
        return LightgbmTrainer().start_train(
            market=market, freq=freq, start_date=start_date, valid_date=valid_date, end_date=end_date,
            matrix_list=factor_list, vector_list=vector_list or [], label=label, shift=shift,
            loss=loss, param=_param, filter_name=kwargs.get('filter_name', ''),
            replace=kwargs.get('replace', False), processors=kwargs.get('processors') or None)

    # sklearn 系（xgboost / random_forest / extra_trees / ridge / lasso / linear / mlp）
    from finhack.trainer.sklearn.sklearn_trainer import SklearnTrainer
    if model_type not in ('xgboost', 'random_forest', 'extra_trees', 'ridge', 'lasso', 'linear', 'mlp'):
        raise ValueError(f'暂不支持模型类型 {model_type}')
    return SklearnTrainer().start_train(
        market=market, freq=freq, start_date=start_date, valid_date=valid_date, end_date=end_date,
        matrix_list=factor_list, vector_list=vector_list or [], label=label, shift=shift,
        loss=loss, param=_param, filter_name=kwargs.get('filter_name', ''),
        replace=kwargs.get('replace', False), algorithm=model_type,
        processors=kwargs.get('processors') or None)


def backtest(strategy, market='cn_stock', freq='1d', start_date='', end_date='',
             cash=1000000, account_type=None, project_path=None, vendor='backtest', **kwargs):
    """回测。account_type 自动从 market_context 推断。
    vendor='backtest'（默认，native 引擎）：经 sys.argv 拼 CLI 参数 → 全局锁串行化：
        并发回测任务的 argv 会互踩（可能拿别人的 strategy/market 跑）。
    vendor 为外部引擎（rqalpha/backtrader/zipline/veighna/freqtrade/nautilus/lean）：
        直接透传 --vendor=<X> 走同一条 CLI 链（loader 自动路由到对应 XTrader），
        结果落 data/backtest/<X>_results/（VendorResult parquet/json），不进 native pkl。"""
    _ensure_path()
    from finhack.library import market_context
    if account_type is None:
        at = market_context.get_account_type(market)
        account_type = {'CASH': 'stock', 'FUTURES': 'futures', 'CRYPTO': 'crypto'}.get(at, 'stock')
    proj = project_path or _project_path()
    from finhack.core.command.finhack import main
    import threading
    with _BT_LOCK:
        old_argv = sys.argv
        sys.argv = ['finhack', 'trader', 'run', f'--vendor={vendor}', f'--project_path={proj}',
                    f'market={market}', f'freq={freq}',
                    f'strategy={strategy}', f'cash={cash}', f'account_type={account_type}']
        # 【2026-12-22 净室走查 B23】不给日期就别传空串：finhack run --steps=…,trader 不写日期时原来把 start_time=/end_time=
        # 原样塞给 trader run → 「无法解析日期」一段 traceback。现在不传，trader 自己用 args.conf [trader] 的默认区间。
        for _k, _v in (('start_time', start_date), ('end_time', end_date)):
            if _v:
                _v = str(_v).strip()
                if len(_v) == 8 and _v.isdigit():          # 因子 / 训练那头是 YYYYMMDD，trader run 要 YYYY-MM-DD
                    _v = f'{_v[:4]}-{_v[4:6]}-{_v[6:]}'
                sys.argv.append(f'{_k}={_v}')
        for _k, _v in kwargs.items():
            sys.argv.append(f'{_k}={_v}')
        try:
            main()
        except SystemExit:
            pass
        finally:
            sys.argv = old_argv


# ===================== M5 ML 训练工作包（滚动训练/推理日更/评估/搜索/对比） =====================

def trainer_options():
    """标签与 processor 注册表自描述（webui 下拉数据源）。"""
    _ensure_path()
    from finhack.trainer.labels import list_labels
    from finhack.trainer.processors import list_processors
    return {'labels': list_labels(), 'processors': list_processors()}


def train_rolling(factor_list, market='cn_stock', freq='1d', start_date='', end_date='',
                  label='abs', shift=10, loss='ds', vector_list=None, model_type='lightgbm',
                  train_len=500, valid_len=60, step=60, param=None, processors=None,
                  code_list=None, replace=False):
    """walk-forward 滚动训练（M5-B）。OOS pred 入库为 pred_{run_md5}，AITopN 可直接消费。"""
    _ensure_path()
    import runtime.global_var as global_var

    class _Args:
        device = 'cpu'
    global_var.args = _Args()
    from finhack.trainer.rolling import train_rolling as _tr
    return _tr(market=market, freq=freq, start_date=start_date, end_date=end_date,
               matrix_list=factor_list, vector_list=vector_list or [], label=label, shift=shift,
               train_len=int(train_len), valid_len=int(valid_len), step=int(step),
               param=param or {}, loss=loss, processors=processors, code_list=code_list,
               model_type=model_type, replace=replace)


def pred_daily(models=None, market=None, today=None, dry_run=False, min_codes=1000):
    """推理日更（M5-A）：对 daily_pred=1 的模型生产当日 pred 行。"""
    _ensure_path()
    from finhack.trainer.daily import pred_daily as _pd
    return _pd(only_models=models, market=market, today=today, dry_run=dry_run,
               min_codes=int(min_codes))


def evaluate_model(model_id, market='cn_stock', freq='1d', horizons=(1, 5, 10, 20),
                   n_quantiles=10):
    """模型评估标准件（M5-F）：IC/IR/分组多空/换手/IC 衰减一键输出。"""
    _ensure_path()
    from finhack.trainer.evaluate import evaluate_model as _em
    return _em(model_id, market=market, freq=freq, horizons=tuple(int(h) for h in horizons),
               n_quantiles=int(n_quantiles))


def search_hyper(factor_list, market='cn_stock', freq='1d', start_date='', valid_date='',
                 end_date='', label='abs', shift=10, loss='mse', n_trials=30,
                 search_space=None, base_param=None, processors=None, timeout=1800, code_list=None):
    """超参搜索（M5-G，optuna TPE，目标=验证窗 rank IC）。"""
    _ensure_path()
    import runtime.global_var as global_var

    class _Args:
        device = 'cpu'
    global_var.args = _Args()
    from finhack.trainer.search import search_hyper as _sh
    return _sh(market=market, freq=freq, start_date=start_date, valid_date=valid_date,
               end_date=end_date, matrix_list=factor_list, label=label, shift=shift,
               loss=loss, n_trials=n_trials, search_space=search_space,
               base_param=base_param, processors=processors, timeout=timeout, code_list=code_list)


def compare_runs(model_ids=None, limit=20, order_by='created_at'):
    """实验对比（M5-C3）：按指标排序的历史模型/run 对比表。"""
    _ensure_path()
    from finhack.trainer.recorder import compare_runs as _cr
    return _cr(model_ids=model_ids, limit=limit, order_by=order_by)


def daily_toggle(model_id, on=True):
    """推理日更开关（M5-A）：auto_train.daily_pred 置位。"""
    _ensure_path()
    from finhack.trainer.recorder import assert_model_id
    assert_model_id(model_id)   # 【2026-12-20 全面测试 F2】model_id 直接拼进 UPDATE，原来不过白名单（WebUI 可达）
    from finhack.library.db import DB
    from finhack.trainer import recorder
    recorder.ensure_tables()
    DB.exec("UPDATE auto_train SET daily_pred=%d WHERE hash='%s'" % (1 if on else 0, model_id),
            'finhack')
    return {'model_id': model_id, 'daily_pred': bool(on)}


def monitor_models(today=None, only_models=None):
    """模型漂移监控（M5-H）：freshness/coverage/KS/lagged IC + 告警分级。"""
    _ensure_path()
    from finhack.trainer.monitor import monitor_models as _mm
    return _mm(today=today, only_models=only_models)


# 各 vendor 的运行环境路由（对齐 tests/vendor_pipeline/e2e_matrix.py 的 DEV_ENV_VENDORS）：
# nautilus/lean 依赖 dotnet+SDK10，只在 finhack-dev env；其余外部引擎装在 finhack env。
# unitrader：Mode C 模拟盘（channel=paper，PaperChannel+三张表，纯 pandas 轻依赖）；
#   实盘通道（qmt/ctp/binance/ibkr）接口已定型但未授权，webui 仅放行 paper。
VENDOR_ENV = {
    'backtest':   dict(env='finhack'),
    'nautilus':   dict(env='finhack-dev'),
    'lean':       dict(env='finhack-dev'),
    'unitrader':  dict(env='finhack'),
    'rqalpha':    dict(env='finhack'),
    'backtrader': dict(env='finhack'),
    'zipline':    dict(env='finhack'),
    'veighna':    dict(env='finhack'),
    'freqtrade':  dict(env='finhack'),
}
# 各 vendor 子进程用的解释器。【2026-12-12 走查 H2】原来写死 /root/anaconda3/envs/<env>/bin/python——
# 别的机器上没有这个路径，外部引擎回测子进程直接 FileNotFoundError。现在的规则（见 runtime_paths.vendor_python）：
# 环境变量 FINHACK_VENDOR_PY_<VENDOR> / FINHACK_VENDOR_PY → 上面 env 在作者机器上的原路径（存在才沿用）→ 当前解释器。
for _v, _meta in VENDOR_ENV.items():
    _meta['py'] = _vendor_python(_meta['env'], _v)


def vendor_python(vendor):
    """重新解析某个 vendor 该用的解释器（VENDOR_ENV[vendor]['py'] 是 import 时的值）。"""
    if vendor not in VENDOR_ENV:
        raise KeyError(f'未知 vendor: {vendor}（可选: {", ".join(VENDOR_ENV)}）')
    return _vendor_python(VENDOR_ENV[vendor]['env'], vendor)


def backtest_vendor_subprocess(strategy, market='cn_stock', freq='1d', start_date='', end_date='',
                               cash=1000000, account_type=None, project_path=None,
                               vendor='rqalpha', log_fn=None, timeout=3600, **kwargs):
    """外部引擎回测（子进程隔离版，webui /api/run/backtest 专用）。

    为什么不 in-process：外部框架重依赖 + 全局 monkeypatch（rqalpha BaseDataSource 等），
    in-process 跑会污染 dashboard server；nautilus/lean 还只在 finhack-dev env。
    为什么不走 CLI（python -m finhack...trader run --vendor=X）：CLI 的 BaseLoader 会优先
    加载项目级覆盖 demo_project/trader/<v>/<v>_trader.py（旧架构 stub，import 即崩）——
    故与 tests/vendor_pipeline/e2e_matrix.stage_vendor 同构：子进程直接 import 包内
    <V>Trader(args).run()，结果落 data/backtest/<X>_results/（VendorResult）。
    log_fn(line)：stdout 逐行回调（server 侧转发进任务日志抽屉）。
    返回 {'prefix': 结果前缀, 'returncode': rc, 'vendor': vendor}——prefix 取该引擎
    结果目录里最新 __result.json 的 mtime（vendor trader 自身负责落盘）。"""
    import subprocess, glob as _glob
    from finhack.library import market_context
    if vendor not in VENDOR_ENV or vendor == 'backtest':
        raise ValueError(f'backtest_vendor_subprocess 仅用于外部引擎，收到 {vendor}')
    if account_type is None:
        at = market_context.get_account_type(market)
        account_type = {'CASH': 'stock', 'FUTURES': 'futures', 'CRYPTO': 'crypto'}.get(at, 'stock')
    proj = project_path or _project_path()
    py = vendor_python(vendor)                      # 运行时再解析一次（环境变量改了也算）
    cls = vendor.capitalize() + 'Trader'          # rqalpha → RqalphaTrader（与 e2e 映射一致）
    # 额外标量参数注入子进程 Namespace（unitrader paper 的 channel/match_mode/slip 等；
    # 仅收 str/int/float/bool/None——复杂对象不跨进程传）
    extra = {k: v for k, v in (kwargs or {}).items()
             if isinstance(v, (str, int, float, bool)) or v is None}
    runner = (
        "import sys, argparse; sys.path.insert(0, {pkg!r}); sys.path.insert(0, {proj!r});"
        "sys.path.insert(0, {proj!r} + '/data/cache');"
        "from finhack.trader.{v}.{v}_trader import {cls};"
        "ns = argparse.Namespace(vendor={v!r}, module='trader', action='run',"
        " market={market!r}, freq={freq!r}, start_time={s!r}, end_time={e!r},"
        " strategy={st!r}, cash={cash!r}, account_type={at!r}, project_path={proj!r},"
        " benchmark=None, universe=None);"
        "[setattr(ns, k, v) for k, v in {extra!r}.items()];"
        "res = {cls}(args=ns).run();"
        "print('[vendor-runner] done', type(res).__name__)"
    ).format(pkg=_package_dir(), proj=proj, v=vendor, cls=cls, market=market, freq=freq,
             s=start_date, e=end_date, st=strategy, cash=cash, at=account_type, extra=extra)
    argv = [py, '-c', runner]

    # vendor trader 落盘约定：os.path.join(project_path, 'backtest', f'{vendor}_results')
    # （见各 <V>Trader.run；注意与 native pkl 的 data/backtest/ 不同级）
    out_dir = os.path.join(proj, 'backtest', f'{vendor}_results')
    _before = {p for p in _glob.glob(os.path.join(out_dir, '*__result.json'))}

    if log_fn:
        log_fn(f'[vendor:{vendor}] argv: {" ".join(argv)[:400]}')
    env = dict(os.environ)
    proc = subprocess.Popen(argv, cwd=proj, env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, bufsize=1)
    try:
        for line in proc.stdout:
            line = line.rstrip()
            if log_fn and line:
                log_fn(line)
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        raise RuntimeError(f'vendor {vendor} 子进程超时（>{timeout}s）已被杀')
    finally:
        if proc.poll() is None:
            proc.kill()
    if proc.returncode != 0:
        raise RuntimeError(f'vendor {vendor} 子进程退出码 {proc.returncode}')

    # 定位本次产物：新出现的 __result.json，或（覆盖写场景）mtime 最新的一个
    after = _glob.glob(os.path.join(out_dir, '*__result.json'))
    new = [p for p in after if p not in _before]
    pool = new or after
    if not pool:
        raise RuntimeError(f'vendor {vendor} 运行完成但未找到 __result.json（目录 {out_dir}）')
    latest = max(pool, key=os.path.getmtime)
    prefix = latest[:-len('__result.json')]
    if log_fn:
        log_fn(f'[vendor:{vendor}] 结果前缀: {prefix}')
    return {'prefix': prefix, 'returncode': proc.returncode, 'vendor': vendor}


def run_pipeline(steps=('factor', 'analyze', 'train', 'trader'), market='cn_stock', freq='1d',
                 start_date='', end_date='', valid_date='', factor_task=None, factor_list=None,
                 strategy='ma_cross', code_list=None, **kwargs):
    """统一流程编排：依次执行 steps 指定环节（factor→analyze→train→trader）。

    Args:
        steps: 要执行的环节子集，如 ('factor','analyze') 或 ('trader',)
        factor_task: 因子计算的 task_list（alphalist 文件名，如 ['alpha191']）
        factor_list: train 的特征因子名列表（如 ['alpha191_001','alpha101_028']）；也用于 analyze
        strategy: trader 环节的策略名
        valid_date: train 的验证集起始日
    """
    if 'factor' in steps:
        print(f"[pipeline] factor: {factor_task or ['alpha191']}")
        compute_factors(factor_task or ['alpha191'], market, freq, start_date, end_date, code_list=code_list)
    if 'analyze' in steps:
        fl = factor_list or factor_task or []
        for f in fl:
            try:
                print(f"[pipeline] analyze: {f}")
                analyze(f, market, freq, start_date, end_date, code_list=code_list)
            except Exception as e:
                print(f"[pipeline] analyze {f} 跳过: {e}")
    if 'train' in steps and factor_list:
        print(f"[pipeline] train: {factor_list}")
        train(factor_list, market, freq, start_date, valid_date or start_date, end_date,
              **{k: v for k, v in kwargs.items() if k in ('label', 'shift', 'loss')})
    if 'trader' in steps:
        print(f"[pipeline] trader: {strategy}")
        backtest(strategy, market, freq, start_date, end_date, code_list=code_list)

