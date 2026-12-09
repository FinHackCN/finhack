# -*- coding: utf-8 -*-
"""统一节点注册表（统一引擎方案 Phase 1，2026-11-01）。

设计（方案 v2 §4.2，Zipline「结构化黑盒」模式）：
- 两类节点同一契约 FactorNodeSpec：
  * 函数节点（指标）：@factor_node 显式声明 inputs/outputs/kind/lookback——
    替代 indicatorEngine.getIndicatorInfo 的正则源码猜测（其三缺陷：
    跨函数累计/df.join 不可见/跨文件泄漏，见调研报告 P2）；
  * 表达式节点（alpha）：包装 alphalist 公式（$col 提取依赖、算子白名单、
    formula_hash 稳定身份——行号重排时可检测）。
- Phase 1 为影子模式：注册表只读构建 + 对拍报告，**不改变任何引擎执行路径**；
  指标模块未加声明时以正则结果兜底注册（declared=False），绞杀者迁移。
- OPERATOR_LIB_SEMVER：算子库语义版本，进入 Phase 3 缓存键（sim_cache 模式）。
  历史：1.0.0=初始算子库；1.1.0=2026-10-30 shadowfix（内建撞名修复，
  min/max/sum 语义面变化，38 因子重算）。

用法：
    from finhack.factor.default.nodeRegistry import nodeRegistry, factor_node
    snap = nodeRegistry.snapshot(market='cn_stock', freq='1d')      # 指标节点+对拍
    snap2 = nodeRegistry.alpha_snapshot(market='cn_stock', freq='1d',
                                        task_list='alpha191,alpha101')  # 表达式节点
    nodeRegistry.diff_report(market='us_stock', freq='1d', out_path=...)
"""
import hashlib
import importlib.util
import os
import re
import sys
import traceback
from dataclasses import dataclass, field
from typing import Callable, List, Optional

# 算子库语义版本（修改任何算子的数值语义/预热约定时 bump；进缓存键）
OPERATOR_LIB_SEMVER = '1.1.0'

# 模块类型判定（与 indicatorEngine L550-558 同规则——extend 特判为 P0-0.3 引入）
def module_type_of(module_name: str) -> str:
    t = module_name.split('_')[0]
    if t == 'basics' or t == 'extend':
        return 'ts'
    return t          # ts / cs / mix


# 虚拟基础字段集（名单里 {field}_0 行的本义：从因子库/kline 读取，不该进正则解析——
# 否则会被 P2-e kwarg 污染误配到无关函数，如 high_0 → STO 实证案例）
BASE_FIELDS = {'open', 'high', 'low', 'close', 'volume', 'amount', 'vwap', 'returns',
               'adj_factor', 'index'}
BASE_FIELD_SUFFIXES = ('_hfq',)


@dataclass
class FactorNodeDecl:
    """@factor_node 声明元数据（挂在函数 __factor_node__ 上）。"""
    family: str
    kind: str                                  # ts / cs / mix
    inputs: Callable[[list], List[str]]        # params -> 依赖列（p[0]=family 占位）
    outputs: Callable[[list], List[str]]       # params -> 产出列（裸列名，无 _参数后缀）
    lookback: Optional[Callable[[list], int]] = None   # params -> 预热天数（未知 None）
    params_schema: Optional[dict] = None       # {"窗口": ("int", 默认值), ...}
    note: str = ''


def factor_node(family=None, kind=None, inputs=None, outputs=None,
                lookback=None, params_schema=None, note=''):
    """指标函数声明装饰器（零行为变化：返回原函数，只挂元数据）。

    @factor_node(family='EMA', kind='ts',
                 inputs=lambda p: ['close'],
                 outputs=lambda p: ['EMA'],
                 lookback=lambda p: 3 * int(p[1]) if len(p) > 1 else 270)
    def EMA(df, p): ...
    """
    def _deco(func):
        func.__factor_node__ = FactorNodeDecl(
            family=family or func.__name__,
            kind=kind or 'ts',
            inputs=inputs or (lambda p: []),
            outputs=outputs or (lambda p: [func.__name__]),
            lookback=lookback, params_schema=params_schema, note=note)
        return func
    return _deco


# ---------------- 表达式节点（alpha） ----------------

@dataclass
class ExprNode:
    name: str                 # alpha191_001（公开名，行号身份保持兼容）
    formula: str              # 原始行
    inputs: List[str]         # $col 去符号后的依赖列
    operators: List[str]      # 用到的算子（白名单交集）
    formula_hash: str         # 归一化公式的 sha256[:16]（稳定身份，行号重排可检测）
    unsupported: List[str] = field(default_factory=list)   # 黑名单字段命中（跳过语义）

    def cache_key(self, upstream_version: str = '') -> str:
        """内容寻址键雏形（Phase 3 manifest 采用）：定义+算子库语义版本+上游数据版本。"""
        h = hashlib.sha256(f'{self.formula}|opsem={OPERATOR_LIB_SEMVER}'
                           f'|up={upstream_version}'.encode()).hexdigest()
        return h[:32]


def _alpha_operators() -> set:
    """算子白名单（alphaEngine 模块级 _OPERATOR_NS 的函数名集合）。"""
    try:
        import finhack.factor.default.alphaEngine as _ae
        ns = getattr(_ae, '_OPERATOR_NS', None)
        if ns:
            return {k for k, v in ns.items() if callable(v) and not k.startswith('_')}
        return {k for k, v in vars(_ae).items()
                if callable(v) and not k.startswith('_')}
    except Exception:
        return set()


def expr_node_of(name: str, formula: str) -> ExprNode:
    from finhack.factor.default.alphaEngine import alphaEngine
    prep = alphaEngine._prep_formula(formula)
    cols = sorted({c[1:] for c in alphaEngine.get_col_list(prep)})
    ops_ns = _alpha_operators()
    ops = sorted({t for t in re.findall(r'[A-Za-z_][A-Za-z0-9_]*', prep) if t in ops_ns})
    black = [w for w in ('indneutralize', 'cap', 'filter', 'self', 'banchmarkindex') if w in formula]
    norm = re.sub(r'\s+', '', prep)
    return ExprNode(name=name, formula=formula, inputs=cols, operators=ops,
                    formula_hash=hashlib.sha256(norm.encode()).hexdigest()[:16],
                    unsupported=black)


def _iter_indicator_py(indicators_dir: str, market: str, freq: str):
    """列出市场目录与 _common（x{freq} 与 x1d 回退）下的全部指标 .py（镜像引擎目录规则）。"""
    seen = set()
    for d in (f'{indicators_dir}/{market}/x{freq}',
              f'{indicators_dir}/_common/x{freq}',
              f'{indicators_dir}/_common/x1d'):
        if os.path.isdir(d):
            for f in sorted(os.listdir(d)):
                if '__' not in f and f.endswith('.py') and f not in seen:
                    seen.add(f)
                    yield os.path.join(d, f)


# ---------------- 注册表主体 ----------------

class nodeRegistry:
    _decl_cache = {}      # resolved_path -> {func_name: FactorNodeDecl}（进程内）
    _import_errors = {}   # module -> err

    @classmethod
    def _module_path(cls, module_name: str, market: str, freq: str):
        """模块文件解析：镜像 indicatorEngine 的三级回退（市场目录 → _common/x{freq} → _common/x1d）。"""
        from runtime.constant import INDICATORS_DIR
        for p in (f'{INDICATORS_DIR}/{market}/x{freq}/{module_name}.py',
                  f'{INDICATORS_DIR}/_common/x{freq}/{module_name}.py',
                  f'{INDICATORS_DIR}/_common/x1d/{module_name}.py'):
            if os.path.isfile(p):
                return p
        return None

    @classmethod
    def declared_nodes(cls, module_name: str, market: str, freq: str) -> dict:
        """importlib 加载指标模块，收集带 @factor_node 声明的函数。
        模块导入失败记录 _import_errors（不中断——这本身就是对拍报告的一部分）。"""
        path = cls._module_path(module_name, market, freq)
        if path is None:
            return {}
        if path in cls._decl_cache:
            return cls._decl_cache[path]
        decls = {}
        try:
            spec = importlib.util.spec_from_file_location(f'_nodereg_{module_name}', path)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            for fn in dir(mod):
                f = getattr(mod, fn, None)
                d = getattr(f, '__factor_node__', None)
                if isinstance(d, FactorNodeDecl):
                    decls[fn] = d
        except Exception as e:
            cls._import_errors[module_name] = f'{type(e).__name__}: {e}'
        cls._decl_cache[path] = decls
        return decls

    # ---- 指标快照 + 对拍 ----
    @classmethod
    def snapshot(cls, market: str, freq: str = '1d', task_list: str = 'all') -> dict:
        """构建指标节点快照：显式声明优先，正则兜底（declared=False），附对拍差异。

        返回 {'nodes': {indicator: {...}}, 'diff': [...], 'import_errors': {...}}。
        正则侧直接调用生产 indicatorEngine.getIndicatorInfo（lru 缓存，保证与产线一致）。
        """
        from finhack.factor.default.indicatorEngine import indicatorEngine
        names = indicatorEngine.getIndicatorList(market, freq, task_list)
        nodes, diff = {}, []
        for ind in names:
            parts = ind.split('_')
            family = parts[0]
            params = parts[:-1]           # 与引擎一致：p[0]=family 占位
            # 虚拟基础字段豁免：{base}_0 / {base}_hfq_0 直接标 base 节点，
            # 不进正则解析（防 P2-e kwarg 污染误配，如 high_0 → STO）
            is_base = (family in BASE_FIELDS or family.endswith(BASE_FIELD_SUFFIXES)) \
                and len(parts) <= 2
            if is_base:
                nodes[ind] = {'family': family, 'kind': 'base', 'module': None,
                              'function': None, 'params': [], 'declared': False,
                              'note': '虚拟基础字段（因子库/kline 直读）'}
                continue
            try:
                mod, func, _code, ret_fields, ref_fields = \
                    indicatorEngine.getIndicatorInfo(ind, market, freq)
            except Exception as e:
                nodes[ind] = {'family': family, 'error': f'regex-resolve-failed: {e}',
                              'declared': False}
                diff.append({'indicator': ind, 'issue': 'regex_resolve_failed', 'detail': str(e)[:120]})
                continue
            decl = None
            if mod:
                decls = cls.declared_nodes(mod, market, freq)
                decl = decls.get(func)
            if decl is not None:
                node = {'family': family, 'kind': decl.kind, 'module': mod, 'function': func,
                        'params': params[1:] if len(params) > 1 else [],
                        'inputs_declared': decl.inputs(list(params)),
                        'outputs_declared': decl.outputs(list(params)),
                        'lookback': (decl.lookback(list(params))
                                     if decl.lookback else None),
                        'declared': True}
            else:
                node = {'family': family, 'kind': module_type_of(mod or ''),
                        'module': mod, 'function': func,
                        'params': params[1:] if len(params) > 1 else [],
                        'inputs_regex': ref_fields or [],
                        'outputs_regex': ret_fields or [],
                        'declared': False}
            nodes[ind] = node
            # ---- 对拍：已声明节点比对声明 vs 正则；未声明节点做缺陷启发式标记 ----
            if decl is not None:
                if set(decl.inputs(list(params))) != set(ref_fields or []):
                    diff.append({'indicator': ind, 'issue': 'inputs_mismatch',
                                 'declared': sorted(decl.inputs(list(params))),
                                 'regex': sorted(ref_fields or [])})
                if set(decl.outputs(list(params))) != set(ret_fields or []):
                    diff.append({'indicator': ind, 'issue': 'outputs_mismatch',
                                 'declared': sorted(decl.outputs(list(params))),
                                 'regex': sorted(ret_fields or [])})
            else:
                outs, ins = set(ret_fields or []), set(ref_fields or [])
                if ins & outs:
                    diff.append({'indicator': ind, 'issue': 'regex_defect_a_overlap',
                                 'detail': f'引用∩产出={sorted(ins & outs)}（跨函数累计污染嫌疑）'})
                if not ins:
                    # 分类豁免：mix 型外部源（DB 直读，无 df 内依赖是设计使然）；
                    # 纯 ts/extend 模块 ref 空则是真缺陷（P2-d：函数内中途 return 清空
                    # indicator_code/return_fileds 状态机，头部引用丢失，如 PPSR_0）
                    if (mod or '').startswith('mix') or (mod or '') in ('financial', 'volumeprice'):
                        diff.append({'indicator': ind, 'issue': 'mix_external_source',
                                     'detail': 'mix 型 DB/外部源指标，df 内无依赖列属预期'})
                    else:
                        diff.append({'indicator': ind,
                                     'issue': 'regex_defect_d_no_inputs',
                                     'detail': '正则未提取到任何依赖列（中途 return 清空/赋值不可见）'})
        # ---- 反查：已声明但名单未收录（P2-b join 不可见的量化——这些函数可用但名单缺失） ----
        listed = set(names)
        declared_not_listed = []
        try:
            from runtime.constant import INDICATORS_DIR
            for _p in sorted(set(list(_iter_indicator_py(INDICATORS_DIR, market, freq)))):
                _mod = os.path.splitext(os.path.basename(_p))[0]
                for _fn, _d in cls.declared_nodes(_mod, market, freq).items():
                    for _fam in [_d.family, _fn]:
                        if not any(n == _fam or n.startswith(_fam + '_') for n in listed):
                            declared_not_listed.append({'module': _mod, 'function': _fn,
                                                        'family': _d.family})
                            break
        except Exception as e:
            diff.append({'indicator': '(reverse-check)', 'issue': 'reverse_check_failed',
                         'detail': str(e)[:120]})
        if declared_not_listed:
            diff.append({'indicator': '(reverse-check)',
                         'issue': 'declared_not_in_list',
                         'detail': f'{len(declared_not_listed)} 个已声明函数未被名单收录'
                                   f'（join 不可见/未注册）：'
                                   f'{[x["function"] for x in declared_not_listed[:15]]}'})
        return {'nodes': nodes, 'diff': diff, 'import_errors': dict(cls._import_errors),
                'declared_not_in_list': declared_not_listed}

    # ---- 表达式快照 ----
    @classmethod
    def alpha_snapshot(cls, market: str, freq: str = '1d', task_list: str = 'alpha191,alpha101') -> dict:
        from finhack.factor.default.alphaEngine import alphaEngine
        alpha_list = alphaEngine.get_alpha_list(market, freq, task_list)
        nodes = {}
        for item in alpha_list:
            try:
                e = expr_node_of(item['name'], item['formula'])
                nodes[item['name']] = {
                    'formula': item['formula'], 'inputs': e.inputs,
                    'operators': e.operators, 'formula_hash': e.formula_hash,
                    'unsupported_fields': e.unsupported,
                    'op_semver': OPERATOR_LIB_SEMVER}
            except Exception as ex:
                nodes[item['name']] = {'formula': item.get('formula', ''),
                                       'error': f'{type(ex).__name__}: {str(ex)[:150]}'}
        return {'nodes': nodes, 'op_semver': OPERATOR_LIB_SEMVER}

    # ---- 对拍报告（人读） ----
    @classmethod
    def diff_report(cls, market: str, freq: str = '1d', task_list: str = 'all',
                    out_path: str = '') -> str:
        snap = cls.snapshot(market, freq, task_list)
        nodes, diff = snap['nodes'], snap['diff']
        n_dec = sum(1 for v in nodes.values() if v.get('declared'))
        lines = [f'# 节点注册表对拍报告 {market}/{freq} [{task_list}]',
                 f'- 指标总数: {len(nodes)}｜显式声明: {n_dec}｜正则兜底: {len(nodes) - n_dec}',
                 f'- 模块导入失败: {snap["import_errors"] or "无"}',
                 f'- 差异/缺陷标记: {len(diff)} 条', '']
        by_issue = {}
        for d in diff:
            by_issue.setdefault(d['issue'], []).append(d)
        for issue, items in sorted(by_issue.items()):
            lines.append(f'## {issue}（{len(items)}）')
            for d in items[:40]:
                lines.append(f'- {d["indicator"]}: { {k: v for k, v in d.items() if k != "issue"} }')
            if len(items) > 40:
                lines.append(f'- ...（其余 {len(items) - 40} 条略）')
            lines.append('')
        text = '\n'.join(lines)
        if out_path:
            os.makedirs(os.path.dirname(out_path) or '.', exist_ok=True)
            with open(out_path, 'w', encoding='utf-8') as f:
                f.write(text)
        return text
