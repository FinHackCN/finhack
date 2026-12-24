# -*- coding: utf-8 -*-
"""labelEngine —— 标签 DSL 引擎（M4-1：label 防泄漏结构化）。

背景
----
旧标签体系（trainer/labels.py 注册表）里「未来引用」直接写成 pandas
`df['close'].shift(-shift)`，负号散落在各标签函数体内：合法域（标签=未来收益）
与非法域（因子表达式绝不能用未来数据）只靠约定，引擎不设防。负 shift 一旦
被写进因子公式，alphaEngine.delay() 会静默接受并产出未来数据——前视泄漏。

DSL 设计（schema 五字段，任务规格固定）
------------------------------------
    label(
        name='abs',           # 标签名（与旧注册表同名可无缝接管）
        decision_t='T',       # 决策锚：T 日（收盘后）决策，特征只可见 ≤T 数据
        entry_t='T+1',        # 入场锚：决策后 1 根 bar（T+1 开盘）
        exit_t='T+shift',     # 出场锚：决策后 shift 根 bar（shift 为运行时参数）
        formula='$exit_close / $entry_open',   # 收益 = exit 价 / entry 价
    )

formula 合法语法（label 域专属）：
    $field          决策日 T 的字段值（≤T，天然无未来）
    $entry_<field>  入场锚字段（如 $entry_open = T+1 日 open）
    $exit_<field>   出场锚字段（如 $exit_close = T+shift 日 close）
    fwd($f, k)      显式负向 Ref：T+k 的字段（k≥1 整数或参数表达式）——
                    **负向引用的唯一合法入口**，仅本引擎命名空间存在
    其余算子        复用 alphaEngine 的 WorldQuant 算子表（mean/rank/log/…），
                    另加 label 专属横截面算子 cs_median / cs_mean

防泄漏隔离（引擎层面，两个命名空间物理分离）
------------------------------------------
1. 因子域（alphaEngine，domain='factor' 默认）：
   - 解析期：_assert_factor_domain 扫描公式 AST——fwd() 调用、shift/delay 的
     负常数参数 → 直接抛 FormulaEvalError（信息即红线说明）；
   - 运行期：delay() 对 period<0 抛错（捕获表达式算出的动态负数）。
   computeAlpha/_process_alpha_df（因子批量生产路径）无任何旁路参数。
2. label 域（本引擎）：
   - 负向引用只能经 fwd()/entry/exit 锚进入，锚偏移经 schema 校验
     （1 ≤ entry ≤ exit），未来窗口显式、可审计；
   - label 域同样禁止 shift(x,-n)/delay(x,-n) 写法——统一走 fwd()，
     全系统负向引用只有一种语法、只在一个域。
3. alphaEngine.calc 的 _domain='label' 仅为旧标签路径（labels.py 'mv' 的
   既有公式）保留一个版本周期；因子计算代码路径不可达。

回退开关：环境变量 FINHACK_LABEL_ENGINE=legacy → labels.get_label_fn 走旧
注册表（旧行为逐字保留）；默认 dsl。

配置发现（factor 配置体系，与 alphalist 同构）
------------------------------------------
    {CONFIG_DIR}/factorlist/labellist/*.json                    全局
    {CONFIG_DIR}/factorlist/labellist/{market}/*.json           市场级
    {CONFIG_DIR}/factorlist/labellist/{market}/{freq}/*.json    市场频率级
每个 json 为单个 label 定义（或定义数组），市场级覆盖全局同名；代码内置
BUILTIN_SPECS 为兜底（无配置文件也可用），配置文件覆盖内置。
"""
import ast
import contextlib
import json
import os
import re
import traceback

import pandas as pd

import finhack.library.log as Log
from finhack.factor.default.alphaEngine import (
    alphaEngine, FormulaEvalError, _OPERATOR_NS)

try:
    from runtime.constant import CONFIG_DIR
except ImportError:  # 独立/测试环境兜底
    CONFIG_DIR = os.environ.get('FINHACK_CONFIG_DIR', '/tmp/dummy') + '/'


class LabelSpecError(Exception):
    """标签 DSL 定义非法（schema 缺字段/锚偏移越界/公式含禁用语法等）。"""


# ---------------------- 内置标签（与旧注册表逐字等价口径） ----------------------

BUILTIN_SPECS = [
    {'name': 'abs', 'decision_t': 'T', 'entry_t': 'T+1', 'exit_t': 'T+shift',
     'formula': '$exit_close/$entry_open',
     'desc': '未来 shift 日绝对收益（DSL）：close(T+shift)/open(T+1)，与旧内置 abs 逐字等价'},
    {'name': 'mv', 'decision_t': 'T', 'entry_t': 'T+1', 'exit_t': 'T+shift',
     'formula': 'mean(fwd($close,shift),shift-1)/mean(fwd($close,shift),shift-1)/delay($open,1)+1',
     'desc': '均值波动比（DSL）：与旧内置 mv 经 alphaEngine 的公式逐字等价（含原式 X/X 段）'},
    {'name': 'rank_ret', 'decision_t': 'T', 'entry_t': 'T+1', 'exit_t': 'T+shift',
     'formula': 'rank($exit_close/$entry_open)',
     'desc': '未来 shift 日收益的截面排名（pct 0~1）（DSL），与旧 rank_ret 等价'},
    {'name': 'excess_ret', 'decision_t': 'T', 'entry_t': 'T+1', 'exit_t': 'T+shift',
     'formula': '$exit_close/$entry_open-cs_median($exit_close/$entry_open)',
     'desc': '未来收益减当日截面中位数（市场中性超额）（DSL），与旧 excess_ret 等价'},
]

_REQUIRED_KEYS = {'name', 'decision_t', 'entry_t', 'exit_t', 'formula'}
_OPTIONAL_KEYS = {'desc', 'params'}
_NAME_RE = re.compile(r'^[a-z][a-z0-9_]*$')
_ANCHOR_RE = re.compile(r'\$(entry|exit)_([a-zA-Z0-9_]+)')
_FWD_RE = re.compile(r'fwd\(\s*\$([a-zA-Z0-9_]+)\s*,\s*([a-zA-Z0-9_+\-*/ ]+?)\s*\)')
_OFFSET_RE = re.compile(r'^T\+([a-zA-Z0-9_+\-*/ ]+)$')


# ---------------------- label 域专属横截面算子（不进因子域命名空间） ----------------------

def cs_median(x):
    """当日截面中位数（label 域专属）：excess_ret 等中性化标签用。"""
    return x.groupby(level='time').transform('median')


def cs_mean(x):
    """当日截面均值（label 域专属）。"""
    return x.groupby(level='time').transform('mean')


_LABEL_ONLY_NS = {'cs_median': cs_median, 'cs_mean': cs_mean}


# ---------------------- schema 校验 ----------------------

def validate_spec(spec):
    """校验单个 label DSL 定义，非法抛 LabelSpecError。返回 spec（dict）。"""
    if not isinstance(spec, dict):
        raise LabelSpecError(f"label 定义必须是 JSON 对象: {spec!r}")
    keys = set(spec.keys())
    missing = _REQUIRED_KEYS - keys
    if missing:
        raise LabelSpecError(f"label 定义缺字段 {sorted(missing)}: {spec!r}")
    unknown = keys - _REQUIRED_KEYS - _OPTIONAL_KEYS
    if unknown:
        raise LabelSpecError(f"label 定义含未知字段 {sorted(unknown)}（合法: "
                             f"{sorted(_REQUIRED_KEYS)}+{sorted(_OPTIONAL_KEYS)}）: {spec!r}")
    name = spec['name']
    if not isinstance(name, str) or not _NAME_RE.match(name):
        raise LabelSpecError(f"label 名必须匹配 {_NAME_RE.pattern}: {name!r}")
    dt = spec['decision_t']
    if dt not in ('T', 'T+0'):
        raise LabelSpecError(f"label[{name}] decision_t 仅支持 'T'（当日收盘后决策）: {dt!r}")
    for k in ('entry_t', 'exit_t'):
        v = spec[k]
        if not isinstance(v, str) or not _OFFSET_RE.match(v.strip()):
            raise LabelSpecError(f"label[{name}] {k} 必须形如 'T+<offset>'（offset 为正整数或"
                                 f"参数表达式）: {v!r}")
        off = _OFFSET_RE.match(v.strip()).group(1).strip()
        if re.fullmatch(r'\d+', off) and int(off) < 1:
            raise LabelSpecError(f"label[{name}] {k} 偏移必须 ≥1（入场在决策之后）: {v!r}")
    # 双字面偏移可静态比较；参数化偏移（如 'T+shift'）在 compute 期校验
    _e = _OFFSET_RE.match(spec['entry_t'].strip()).group(1).strip()
    _x = _OFFSET_RE.match(spec['exit_t'].strip()).group(1).strip()
    if re.fullmatch(r'\d+', _e) and re.fullmatch(r'\d+', _x) and int(_x) < int(_e):
        raise LabelSpecError(f"label[{name}] exit 偏移({_x}) 必须 ≥ entry 偏移({_e})")
    f = spec['formula']
    if not isinstance(f, str) or not f.strip():
        raise LabelSpecError(f"label[{name}] formula 不能为空")
    # 负向引用统一走 fwd()：label 域同样禁止 shift/delay 负数写法
    if re.search(r'\b(shift|delay)\s*\(\s*[^()]*,\s*-\s*\d+', f):
        raise LabelSpecError(f"label[{name}] formula 禁止 shift/delay 负数期写法——负向引用"
                             f"统一用 fwd($field, k)（k≥1）: {f!r}")
    # fwd 常数 k 必须 ≥1
    for m in _FWD_RE.finditer(f):
        k = m.group(2).strip()
        if re.fullmatch(r'-\s*\d+', k) or (re.fullmatch(r'\d+', k) and int(k) < 1):
            raise LabelSpecError(f"label[{name}] fwd 偏移必须 ≥1: {f!r}")
    return spec


# ---------------------- 配置发现与注册表 ----------------------

_SPEC_CACHE = {}   # (market, freq) -> {'specs': {...}, 'sig': mtime 指纹}


def _discovery_dirs(market=None, freq=None):
    base = os.path.join(CONFIG_DIR, 'factorlist', 'labellist')
    dirs = [base]
    if market:
        dirs.append(os.path.join(base, market))
        if freq:
            dirs.append(os.path.join(base, market, freq))
    return dirs


def _dir_sig(dirs):
    sig = []
    for d in dirs:
        if not os.path.isdir(d):
            sig.append((d, None))
            continue
        for fn in sorted(os.listdir(d)):
            if fn.endswith('.json'):
                p = os.path.join(d, fn)
                sig.append((p, os.path.getmtime(p)))
    return tuple(sig)


def load_specs(market=None, freq=None):
    """加载 label DSL 注册表：内置兜底 + 配置文件覆盖（市场/频率级 > 全局 > 内置）。"""
    dirs = _discovery_dirs(market, freq)
    sig = _dir_sig(dirs)
    hit = _SPEC_CACHE.get((market, freq))
    if hit and hit['sig'] == sig:
        return hit['specs']
    specs = {}
    for s in BUILTIN_SPECS:
        specs[s['name']] = dict(s)
    n_files = 0
    for d in dirs:   # 后面的目录（更具体）覆盖前面
        if not os.path.isdir(d):
            continue
        for fn in sorted(os.listdir(d)):
            if not fn.endswith('.json'):
                continue
            path = os.path.join(d, fn)
            try:
                with open(path, 'r', encoding='utf-8') as f:
                    obj = json.load(f)
                items = obj if isinstance(obj, list) else [obj]
                for it in items:
                    validate_spec(it)
                    specs[it['name']] = dict(it)
                n_files += 1
            except LabelSpecError:
                raise
            except Exception as e:
                raise LabelSpecError(f"label 配置文件解析失败 [{path}]: {e}") from e
    Log.logger.info(f"labelEngine.load_specs: {len(specs)} 个标签（内置 {len(BUILTIN_SPECS)}"
                    f"+配置 {n_files} 文件覆盖/扩展）")
    _SPEC_CACHE[(market, freq)] = {'specs': specs, 'sig': sig}
    return specs


def list_specs(market=None, freq=None):
    """[{name, desc, decision_t, entry_t, exit_t, formula, source}]。"""
    out = []
    for name, s in sorted(load_specs(market, freq).items()):
        out.append({'name': name, 'desc': s.get('desc', ''), 'decision_t': s['decision_t'],
                    'entry_t': s['entry_t'], 'exit_t': s['exit_t'], 'formula': s['formula']})
    return out


def has_spec(name, market=None, freq=None):
    return name in load_specs(market, freq)


# ---------------------- 偏移解析 ----------------------

def _resolve_k(kexpr, params, name=''):
    """把偏移表达式（'1' / 'shift' / 'shift-1'）解析成 int，非法/负数即抛错。"""
    kexpr = kexpr.strip()
    try:
        k = int(eval(kexpr, {'__builtins__': {}}, {k: v for k, v in params.items()}))
    except Exception as e:
        raise LabelSpecError(f"label[{name}] 偏移表达式不可解析 [{kexpr!r}]"
                             f"（可用参数: {sorted(params)}）: {e}") from e
    if k < 1:
        raise LabelSpecError(f"label[{name}] 偏移必须 ≥1（未来窗口）: {kexpr!r} = {k}")
    return k


# ---------------------- 核心计算 ----------------------

def compute(name, df, shift=10, market=None, freq=None, extra_params=None):
    """按 DSL 定义计算标签列。

    参数:
        name:  标签名（load_specs 注册）
        df:    行情面板，须含 time/code 列与 formula 引用的价量字段
               （getTrainData 口径：groupby ffill + reset_index 后的帧）
        shift: 持仓期参数（映射 exit_t='T+shift' 的 shift）
    返回:
        Series（名字 'label'，索引与入参 df 行对齐）——供 df['label'] = ... 直接赋值。
    """
    specs = load_specs(market, freq)
    if name not in specs:
        raise LabelSpecError(f"未知标签 '{name}'。可用 DSL 标签: {sorted(specs)} "
                             f"（新增标签在 factorlist/labellist/ 下加 json，"
                             f"或回退旧注册表设 FINHACK_LABEL_ENGINE=legacy）")
    spec = specs[name]
    params = dict(extra_params or {})
    params.setdefault('shift', shift)
    if spec.get('params'):
        params.update(spec['params'])
    return _compute(spec, df, params)


def _compute(spec, df, params):
    name = spec['name']
    if df is None or df.empty:
        raise LabelSpecError(f"label[{name}] 输入 df 为空")
    entry_expr = spec['entry_t'].split('+', 1)[1].strip()
    exit_expr = spec['exit_t'].split('+', 1)[1].strip()
    entry_k = _resolve_k(entry_expr, params, name)
    exit_k = _resolve_k(exit_expr, params, name)
    if entry_k < 1:
        raise LabelSpecError(f"label[{name}] entry 偏移必须 ≥1: {entry_k}")
    if exit_k < entry_k:
        raise LabelSpecError(f"label[{name}] exit 偏移({exit_k}) 必须 ≥ entry 偏移({entry_k})")

    formula = spec['formula']

    # 1) 锚引用 → fwd($field, 偏移表达式)：负向引用唯一入口显式化
    formula = _ANCHOR_RE.sub(
        lambda m: 'fwd($%s, %s)' % (m.group(2),
                                    entry_expr if m.group(1) == 'entry' else exit_expr),
        formula)

    # 2) 语法归一（|| && ^ 三元），label 域不做因子域防泄漏扫描
    formula = alphaEngine._prep_formula(formula, _domain='label')

    # 3) 计算面板：统一 (time, code) MultiIndex，使 alphaEngine 算子（groupby
    #    level='time'/'code'）与 staged 未来序列索引一致
    if isinstance(df.index, pd.MultiIndex) and set(['time', 'code']) <= set(df.index.names):
        _df = df.copy()
    else:
        for c in ('time', 'code'):
            if c not in df.columns:
                raise LabelSpecError(f"label[{name}] 输入 df 缺列 {c}（getTrainData 口径）")
        _df = df.set_index(['time', 'code'])
    if not _df.index.is_monotonic_increasing:
        _df = _df.sort_index()
    if _df.index.duplicated().any():
        raise LabelSpecError(f"label[{name}] 输入 df 存在重复 (time,code) 行，无法对齐回写")

    # 4) fwd 负向 Ref 落地：groupby(code).shift(-k)，staged 进求值命名空间
    staged = {}

    def _stage(m):
        field, kexpr = m.group(1), m.group(2).strip()
        k = _resolve_k(kexpr, params, name)
        if field not in _df.columns:
            raise LabelSpecError(f"label[{name}] fwd 引用未知字段 {field}"
                                 f"（可用列: {list(_df.columns)[:20]}）")
        key = f'fwd:{field}:{kexpr}'
        if key not in staged:
            staged[key] = _df[field].astype(float).groupby(level='code').shift(-k)
        return "_L_['%s']" % key

    formula = _FWD_RE.sub(_stage, formula)

    # 5) 决策日（≤T）字段引用 → df['field']
    for col in alphaEngine.get_col_list(formula):
        clean = col[1:]
        if clean not in _df.columns:
            raise LabelSpecError(f"label[{name}] 缺少字段 {clean}"
                                 f"（可用列: {list(_df.columns)[:20]}）")
        formula = formula.replace(col, f"df['{clean}']")
        _df[clean] = _df[clean].astype(float)

    # 6) 受控命名空间求值：因子域算子表 + label 专属 cs_* + staged 未来序列 + 参数
    ns = dict(_OPERATOR_NS)
    ns.update(_LABEL_ONLY_NS)
    ns['df'] = _df
    ns['_L_'] = staged
    ns.update({k: v for k, v in params.items() if isinstance(k, str) and k.isidentifier()})
    try:
        tree = ast.parse(formula)   # 语法检查（缺括号等在求值前给出可读错误）
    except SyntaxError as e:
        raise LabelSpecError(f"label[{name}] formula 语法错误 [{formula}]: {e}") from e
    # 【全面测试第二轮 2026-12-20；2026-12-25 收尾并入】属性访问一律拒绝（与因子域 _preflight_formula 同口径）：eval 的空内建
    # 挡不住 `rank.__globals__['__builtins__']['print'](…)` 这类属性链（修前实测这条公式在沙箱里真的执行了 print）——
    # label 规格来自项目内 factorlist/labellist/*.json，能写这个文件的人等于能在 server 进程里执行任意代码。DSL 只用算子与 $字段。
    _attrs = sorted({n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)})[:8]
    if _attrs:
        raise LabelSpecError(f"label[{name}] formula 不允许属性访问（.{_attrs[0]} 等），只支持算子与 $字段")
    try:
        res = eval(formula, {'__builtins__': {}}, ns)
    except Exception as e:
        Log.logger.error(f"label[{name}] DSL 求值失败 [{formula}] -> {type(e).__name__}: {e}")
        raise LabelSpecError(f"label[{name}] formula 求值失败 {type(e).__name__}: {e}"
                             f" | formula: {formula[:200]}") from e
    if isinstance(res, pd.DataFrame):
        res = res.iloc[:, 0]
    if not isinstance(res, pd.Series):
        raise LabelSpecError(f"label[{name}] formula 结果不是序列: {type(res)}")
    res = res.astype(float)

    # 7) 对齐回输入 df 行序（getTrainData 直接 df['label']=... 赋值按索引对齐）。
    #    rank/cs_* 等 DSL 算子可能按组重排输出索引——与 _df.index 不等时旧逻辑
    #    跳过对齐，RangeIndex 输入帧拿到 MultiIndex 序列 → setitem 炸
    #    incompatible index（全市场 597 万行 rank_ret 实锤）。统一按 (time,code)
    #    标签回写调用方行序，再位对位还原调用方索引。
    if isinstance(df.index, pd.MultiIndex) and {'time', 'code'} <= set(df.index.names or []):
        tgt = df.index
        if not res.index.equals(tgt):
            res = res.reindex(tgt)
    else:
        tgt = pd.MultiIndex.from_frame(df[['time', 'code']])
        if not res.index.equals(tgt):
            res = res.reindex(tgt)
        res.index = df.index   # 行序已与 df 一致，位对位还原索引标签
    res.name = 'label'
    return res


def to_train_fn(name, market=None, freq=None):
    """包装成旧标签函数契约 fn(df, shift, market, freq) -> Series——labels.get_label_fn
    DSL 默认路径的适配器（AITopN/getTrainData 零改动接管）。"""
    def _fn(df, shift, market_=None, freq_=None):
        return compute(name, df, shift=shift, market=market_ or market, freq=freq_ or freq)
    _fn.label_name = name
    _fn.label_is_dsl = True
    return _fn


def _selftest():
    """合成面板自检：abs DSL 数值/NaN 位与手写口径逐位一致；隔离红线触发。"""
    df = pd.DataFrame({
        'time': pd.to_datetime(['2024-01-01'] * 2 + ['2024-01-02'] * 2 +
                               ['2024-01-03'] * 2 + ['2024-01-04'] * 2),
        'code': ['A', 'B'] * 4,
        'open': [10, 20, 11, 21, 12, 22, 13, 23],
        'close': [10.5, 20.5, 11.5, 21.5, 12.5, 22.5, 13.5, 23.5],
    })
    lab = compute('abs', df, shift=2, market='cn_stock', freq='1d')
    # A 票 T0: close(T2)/open(T1) = 12.5/11 ；T1: close(T3)/open(T2) = 13.5/12
    assert abs(lab.iloc[0] - 12.5 / 11) < 1e-12, lab.iloc[0]
    assert abs(lab.iloc[1] - 22.5 / 21) < 1e-12, lab.iloc[1]
    assert abs(lab.iloc[2] - 13.5 / 12) < 1e-12, lab.iloc[2]
    assert abs(lab.iloc[3] - 23.5 / 22) < 1e-12, lab.iloc[3]
    assert lab.iloc[4:].isna().all(), '尾部窗口越界必须 NaN（T2/T3 无 T+2）'
    # shift=1 时 T2 可算（close(T3)/open(T3)）、T3 NaN
    lab1 = compute('abs', df, shift=1, market='cn_stock', freq='1d')
    assert abs(lab1.iloc[4] - 13.5 / 13) < 1e-12 and lab1.iloc[6:].isna().all()

    # rank_ret / excess_ret 与手写口径一致
    rr = compute('rank_ret', df, shift=1, market='cn_stock', freq='1d')
    raw = df.groupby('code')['close'].shift(-1) / df.groupby('code')['open'].shift(-1)
    manual = raw.groupby(df['time']).rank(pct=True)
    pd.testing.assert_series_equal(pd.Series(rr.values, index=raw.index),
                                   pd.Series(manual.values, index=raw.index),
                                   check_names=False)
    er = compute('excess_ret', df, shift=1, market='cn_stock', freq='1d')
    manual_er = raw - raw.groupby(df['time']).transform('median')
    pd.testing.assert_series_equal(pd.Series(er.values, index=raw.index),
                                   pd.Series(manual_er.values, index=raw.index),
                                   check_names=False)

    # schema 红线
    for bad, why in [
        ({'name': 'x', 'decision_t': 'T', 'entry_t': 'T+0', 'exit_t': 'T+1',
          'formula': '$exit_close'}, 'entry 偏移 0'),
        ({'name': 'x', 'decision_t': 'T', 'entry_t': 'T+2', 'exit_t': 'T+1',
          'formula': '$exit_close'}, 'exit < entry'),
        ({'name': 'x', 'decision_t': 'T+1', 'entry_t': 'T+1', 'exit_t': 'T+2',
          'formula': '$exit_close'}, 'decision_t 非 T'),
        ({'name': 'x', 'decision_t': 'T', 'entry_t': 'T+1', 'exit_t': 'T+2',
          'formula': 'shift($close,-1)'}, 'shift 负数写法'),
        ({'name': 'x', 'decision_t': 'T', 'entry_t': 'T+1', 'exit_t': 'T+2',
          'formula': 'fwd($close,0)'}, 'fwd k<1'),
        ({'name': 'x', 'decision_t': 'T', 'entry_t': 'T+1'}, '缺 formula'),
    ]:
        try:
            validate_spec(bad)
            raise AssertionError(f'应拒绝: {why}')
        except LabelSpecError:
            pass

    # 因子域隔离：负向引用进因子表达式必须被引擎拒绝
    from finhack.factor.default.alphaEngine import alphaEngine as ae, FormulaEvalError as FEE
    _idx = df.set_index(['time', 'code']).sort_index()
    for f_ in ['shift($close,-1)', 'delay($close,-2)', 'fwd($close,1)',
               '($close/shift($open, -3))']:
        try:
            ae.calc(formula=f_, df=_idx.copy(), market='cn_stock', freq='1d')
            raise AssertionError(f'因子域应拒绝负向引用: {f_}')
        except FEE:
            pass
    print('labelEngine selftest OK:', [s['name'] for s in BUILTIN_SPECS])
    return True


if __name__ == '__main__':
    _selftest()
