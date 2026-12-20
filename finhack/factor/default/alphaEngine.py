from multiprocessing import cpu_count 
import os
import re
import multiprocessing as mp
from functools import partial

import ast
import contextlib
import threading
import time
import datetime
import builtins
import traceback

import pandas as pd
from numpy import abs
from numpy import sign
import numpy as np
import bottleneck as bn
from functools import reduce
from scipy.stats import rankdata

np.seterr(all='ignore',over='ignore',divide='ignore') 
import warnings
warnings.filterwarnings("ignore", category=RuntimeWarning) 
from runtime.constant import *
from finhack.factor.default.factorManager import factorManager
import finhack.library.log as Log

class FormulaEvalError(Exception):
    """公式求值失败（语法错误/字段缺失/算子异常/非法参数）。

    语义约定（替代旧行为：求值异常只打 debug 日志后静默返回空 Series，调用方无从感知）：
    calc/_process_alpha_df 对求值失败 Log.error 后抛出本异常（链上原始异常），
    调用方可捕获感知；批量链 computeAlpha 捕获后置 status='error' 记入结果。
    既定"跳过"契约（公式含引擎不支持字段 indneutralize/cap 等）仍返回空结果并打警告，
    与求值失败区分。"""


# ============ 语法域隔离（M4-1：label DSL 防泄漏结构化）============
# 两类语法的合法域在引擎层面物理分离：
#   factor 域（默认）——因子表达式：绝不允许引用未来数据。负期 shift/delay 与
#     fwd() 在解析期(_assert_factor_domain)与运行期(delay 守卫)双重拒绝；
#   label 域——标签 DSL（finhack/factor/default/labelEngine.py）：负向引用仅经
#     fwd()/entry/exit 锚合法，labelEngine 自有命名空间求值。
# alphaEngine.calc 的 _domain='label' 仅供旧标签路径（labels.py 'mv' 既有公式）
# 保留一个版本周期的旁路；因子生产链 computeAlpha/_process_alpha_df 无旁路参数。
# 当前语法域（factor/label）按**线程**隔离（2026-12-12 leak-guard-fix：原为进程级列表，dashboard
# 多线程下 label 域求值期间并发的 factor 求值会读到 label 域→运行期守卫被绕过）。
# mp.Pool worker（fork/spawn）默认 factor 域：fork 继承的是建池线程的域状态——computeAlphaBatch
# 在主线程默认 factor 域下建池；**禁止在 label 域 with 块内建进程池**（见 _domain_scope 注释）。
_DOMAIN_TLS = threading.local()


def _current_domain():
    """当前线程的语法域（未设置=factor）。守卫与 _domain_scope 统一经此读写。"""
    return getattr(_DOMAIN_TLS, 'domain', 'factor')


@contextlib.contextmanager
def _domain_scope(domain='factor'):
    """临时切换**当前线程**的公式求值语法域（factor/label），退出恢复。
    注意：域是线程局部量——不要在本 with 块内创建进程池（worker 继承的域状态不可控）。"""
    old = _current_domain()
    _DOMAIN_TLS.domain = domain
    try:
        yield
    finally:
        _DOMAIN_TLS.domain = old


# 【全面测试 2026-12-20 M4】calc 的「不支持字段」跳过名单按整词匹配：原来用子串 `in`，
# $capex / $market_cap / $capacity / $escape_ratio 这类正常字段被当成 cap 静默算成空 Series
# （/factor/trial 返回空，而批量链 computeAlpha 没有这份名单、能算出来——两条链口径不一）。
_SKIP_FIELD_RE = re.compile(r'(?<![A-Za-z0-9_])(indneutralize|cap|filter|self|banchmarkindex)(?![A-Za-z0-9_])')

_FUTURE_REF_MSG = ("防泄漏语法隔离[M4-1]: 负向引用（shift/delay 负数期、fwd()）仅 label 域合法，"
                   "因子表达式绝不能引用未来数据。标签 DSL 见 finhack/factor/default/labelEngine.py")


def _assert_factor_domain(formula):
    """因子域静态扫描：fwd() 调用与 shift/delay/delta 负常数参数一律拒绝。

    动态负数（窗口是表达式算出来的）由 delay()/delta() 运行期守卫兜底。
    2026-12-12 leak-guard-fix：原实现直接 ast.parse 含 `$` 占位符的公式——`$` 非法标识符
    必 SyntaxError → 直接 return，负期扫描从未对生产公式生效（实证 shift($close,-1) 放行）。
    修法：扫描前把 `$` 替换为合法标识符前缀（只改扫描副本，不影响返回给求值的公式）；
    扫描名单加入 delta（其实现直接 groupby.diff 不经 delay 守卫——运行期另加同款守卫）。"""
    formula = str(formula)
    if re.search(r'\bfwd\s*\(', formula):
        raise FormulaEvalError(_FUTURE_REF_MSG + f" [fwd 非因子域算子]: {formula[:120]}")
    try:
        # 【B137】先 strip：行首空格在 exec 模式下是 unexpected indent，会被下面这个 except 吞掉、扫描静默失效
        tree = ast.parse(re.sub(r'\$', '_S_', formula).strip())   # $close → _S_close（合法 Name，调用结构不变）
    except SyntaxError:
        return   # 语法坏的交给后续 eval 原样报错
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) \
                and node.func.id in ('shift', 'delay', 'delta') and len(node.args) >= 2:
            a = node.args[1]
            neg = (isinstance(a, ast.UnaryOp) and isinstance(a.op, ast.USub)
                   and isinstance(a.operand, ast.Constant)
                   and isinstance(a.operand.value, (int, float)))
            neg = neg or (isinstance(a, ast.Constant)
                          and isinstance(a.value, (int, float)) and a.value < 0)
            if neg:
                raise FormulaEvalError(
                    _FUTURE_REF_MSG + f" [shift/delay/delta 负数期]: {formula[:120]}")


class RewriteNode(ast.NodeTransformer):
    def visit_IfExp(self, node):
        # `(条件 ? 真值 : 假值)` 被文本替换成 `条件 if 真值 else 假值`，解析出来 test=真值、body=条件，这里换回来
        self.generic_visit(node)      # 嵌套的三元先转换（原来靠 ast.walk 的访问顺序才覆盖到）
        tmp=node.body
        node.body=node.test
        node.test=tmp
        test=ast.unparse(node.test)
        body=ast.unparse(node.body)
        orelse=ast.unparse(node.orelse)
        # 【B137 2026-12-15】返回表达式节点（Call），不是语句节点：原来返回 .body[0]（Expr 语句）塞进了表达式树，
        # ast.unparse 把语句当行首输出（带换行），ternary_trans 再把换行换成空格——产出的公式以空格开头、
        # 中间夹着连续空格；下游 exec 模式的 ast.parse 报 unexpected indent 被吞掉，比较重写与负数期扫描都没生效。
        newnode=ast.parse("where(%s,%s,%s)" % (test,body,orelse), mode='eval').body
        return newnode



def ternary_trans(formula):
    if not '?' in formula:
        return formula
    formula = formula.strip()
    import re
    _cols = re.findall(r'\$[a-zA-Z0-9_]+', formula)
    _ph = {}
    for i, c in enumerate(_cols):
        p = f'_col{i}_'
        _ph[p] = c
        formula = formula.replace(c, p)
    formula=formula.replace('?',' if ')
    formula=formula.replace(':',' else ')
    # 【B137】从根节点整体转换：子节点原地替换，输出不再带行首空格 / 换行
    tree=RewriteNode().visit(ast.parse(formula, mode='eval'))
    ast.fix_missing_locations(tree)
    formula=ast.unparse(tree)
    for p, c in _ph.items():
        formula = formula.replace(p, c)
    return formula

def and_trans(formula):
    tree=ast.parse(formula)
    Log.logger.debug(formula)
    Log.logger.debug(ast.dump(tree))

    for node in ast.walk(tree):
        ast.fix_missing_locations(RewriteNode().visit(node))
    formula=ast.unparse(tree)
    #print("\n转义公式:"+formula+"\n")
    return formula

# pandas 的 < > <= >= == != 要求两侧 Series 索引"标签+行序完全一致"(identically-labeled)，
# 而本引擎 corr/covariance 与各 ts_* 循环算子输出是 code 分块行序、df 列与算术结果是 time 行序，
# 标签相同行序不同时比较直接抛 "Can only compare identically-labeled Series objects"
# (算术符/&/|会自动按标签对齐故不受影响)。比较前统一 reindex 对齐。
def _cmp_align(x, y):
    if isinstance(x, pd.Series) and isinstance(y, pd.Series) and not x.index.equals(y.index):
        idx = x.index.union(y.index)
        x, y = x.reindex(idx), y.reindex(idx)
    return x, y

def _cmp_lt(x, y):
    x, y = _cmp_align(x, y); return x < y

def _cmp_gt(x, y):
    x, y = _cmp_align(x, y); return x > y

def _cmp_le(x, y):
    x, y = _cmp_align(x, y); return x <= y

def _cmp_ge(x, y):
    x, y = _cmp_align(x, y); return x >= y

def _cmp_eq(x, y):
    x, y = _cmp_align(x, y); return x == y

def _cmp_ne(x, y):
    x, y = _cmp_align(x, y); return x != y

_CMP_FUNC = {ast.Lt: '_cmp_lt', ast.Gt: '_cmp_gt', ast.LtE: '_cmp_le',
             ast.GtE: '_cmp_ge', ast.Eq: '_cmp_eq', ast.NotEq: '_cmp_ne'}

class CompareRewrite(ast.NodeTransformer):
    """把 a < b 等单目比较重写为 _cmp_lt(a, b)：比较前先做索引对齐再比较"""
    def visit_Compare(self, node):
        self.generic_visit(node)
        if len(node.ops) == 1 and type(node.ops[0]) in _CMP_FUNC:
            return ast.Call(func=ast.Name(id=_CMP_FUNC[type(node.ops[0])], ctx=ast.Load()),
                            args=[node.left, node.comparators[0]], keywords=[])
        return node

def coviance(x, y, window=10):
    return covariance(x, y, window)
def covariance(x, y, window=10):
    window=int(window)
    if window < 1:   # 【全面测试第二轮】窗口 0 原返回整列 NaN 而不报错，与其余滚动算子口径不一致
        raise FormulaEvalError(f"covariance 的窗口必须 ≥1（收到 {window}）")
    if type(x)==type(()):
        x=x[0]
    if type(y)==type(()):
        y=y[0]

    df=pd.DataFrame({'x':x,'y':y}).sort_index()
    # sort_index: groupby 迭代产出 code 分块行序，归一回 time 行序(与其余算子一致，
    # 亦避免下游比较运算 identically-labeled 报错)
    return df.groupby('code', group_keys=False).apply(lambda g: g['x'].rolling(window).cov(g['y'])).sort_index()
def corr(x, y, window=10):
    return correlation(x, y, window)
def correlation(x, y, window=10):
    window=int(window)
    if window < 1:   # 【全面测试第二轮】窗口 0 原返回整列 NaN 而不报错，与其余滚动算子口径不一致
        raise FormulaEvalError(f"correlation 的窗口必须 ≥1（收到 {window}）")
    if type(x)==type(()):
        x=x[0]
    if type(y)==type(()):
        y=y[0]
        
    df=pd.DataFrame({'x':x,'y':y}).sort_index()
    # sort_index: groupby 迭代产出 code 分块行序，归一回 time 行序(与其余算子一致，
    # 亦避免下游比较运算 identically-labeled 报错)
    return df.groupby('code', group_keys=False).apply(lambda g: g['x'].rolling(window).corr(g['y'])).sort_index()
    
def log(df):
    df=np.log(df)
    return df
 
def min(x,y):
    df=pd.DataFrame()
    df['x']=x
    df['y']=y
    df['min']=df.min(axis=1)
    return df['min']
    
def max(x,y):
    df=pd.DataFrame()
    df['x']=x
    df['y']=y
    df['max']=df.max(axis=1)
    return df['max']
        

def add(x,y):        
    df=pd.DataFrame()
    df['x']=x
    df['y']=y
    df['z']=df['x']+df['y']
    return df['z']        
        
        
def sub(x,y):        
    df=pd.DataFrame()
    df['x']=x
    df['y']=y
    df['z']=df['x']-df['y']
    return df['z']           
        
def mul(x,y):        
    df=pd.DataFrame()
    df['x']=x
    df['y']=y
    df['z']=df['x']*df['y']
    return df['z']   
    
def div(x,y):        
    df=pd.DataFrame()
    df['x']=x
    df['y']=y
    df['z']=df['x']/df['y']
    return df['z']   
 
def sqrt(x):  
    return np.sqrt(x)
    
def abs(x):  
    return np.absolute(x)
    
def sin(x):
    return np.sin(x)   # 【修复】原误写 np.sign（符号函数）——三角函数 sin，公式库当前零使用，防未来踩坑
    
def cos(x):  
    return np.cos(x)
    
def tan(x):  
    return np.tan(x)
 
        
def where(c,t,f):
    df=pd.DataFrame()
    df['c']=c
    df['t']=t
    df['f']=f
    df['r']=df.apply(lambda x:x.t if x.c else x.f, axis=1)
    return df['r']
        

def sum(x, y=None):
    """WorldQuant sum(x, N)：按 code 滚动 N 期和（ts_sum 语义）。

    单参形式不受支持：旧实现 `builtins.sum(x)` 是全列求和（对 Series 还会广播成
    每行=全列和的常数列），与 WorldQuant 滚动语义不符且静默产出错值；缺窗口 N
    一律抛 FormulaEvalError 让调用方感知。"""
    if y is None:
        raise FormulaEvalError(
            "sum(x, N) 必须带滚动窗口 N（WorldQuant 滚动 N 期和语义）；单参 sum 不受支持")
    return ts_sum(x, y)

def ts_sum(df, window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=bn.move_sum(group.values,len(group))
        else:
            ts_array=bn.move_sum(group.values,window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df     


def delta(df, period=1):
    if type(df)==type(()):
        df=df[0]
    period=int(period)   # alpha101 存在 delta(x, 1.06) 类小数窗口(表达式算出)，pandas diff 要求 int
    # 【M4-1 防泄漏·2026-12-12 补守卫】delta 直接 groupby.diff 不经 delay——此前负期畅通无阻
    # （实证 delta($close,-1) 第 0 行用到明日价）。与 delay 同款：因子域负期拒绝，label 域放行。
    if period < 0 and _current_domain() != 'label':
        raise FormulaEvalError(_FUTURE_REF_MSG + f" [delta 运行期负期 {period}]")
    df=df.groupby('code').diff(period)
    if len(df.index.names)==3:
        df=df.droplevel(1)
    return df


#横截面标准化：Alpha101 定义 scale(x, a) = x * a / sum(|x|)，sum 在横截面(同一时刻所有股票)上进行
def scale(df, k=1):
    if type(df)==type(()):
        df=df[0]
    # 用 transform 保持原索引结构，避免 groupby.apply 引入额外层级；sum=0 时置 0
    abs_sum = df.groupby('time').transform(lambda x: np.abs(x).sum())
    return df.mul(k).div(abs_sum.replace(0, np.nan)).fillna(0)

def prod(df, window=10):
    return product(df,window)

def np_ts_prod(arr, window=10):
    result = [0] * (window-1)
    n=len(arr) - window + 1
    for i in range(n):
        result.append(np.prod(arr[i:i+window]))
    return result
 

def product(df, window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=np_ts_prod(np.nan_to_num(group.values),len(group))
        else:
            ts_array=np_ts_prod(np.nan_to_num(group.values),window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df
    
def mean(df, window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=bn.move_mean(group.values,len(group))
        else:
            ts_array=bn.move_mean(group.values,window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df         
    

def tsmin(df, window=10):
    return ts_min(df,window)
    
def tsmax(df, window=10):
    return ts_max(df,window)
    
def ts_min(df, window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=bn.move_min(group.values,len(group))
        else:
            ts_array=bn.move_min(group.values,window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df       

def ts_max(df, window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=bn.move_max(group.values,len(group))
        else:
            ts_array=bn.move_max(group.values,window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df     

def delay_1(df):
    return delay(df,1)

def delay_3(df):
    return delay(df,3)
    
def delay_5(df):
    return delay(df,5)
    
def delay_7(df):
    return delay(df,7)


def shift(df, period=1):
    return delay(df,period)

    
def delay(df, period=1):
    # 【M4-1 防泄漏】运行期负期守卫：因子域 period<0 一律拒绝（前视泄漏）。
    # 动态负数（窗口为表达式）在此兜底；静态负常数在 _assert_factor_domain 解析期拦截。
    # label 域的负向引用走 labelEngine.fwd() 的显式 staging，不经本函数；
    # 旧标签路径（labels.py 'mv'）经 calc(_domain='label') 旁路，保留一个版本周期。
    try:
        _p = int(period)
    except (TypeError, ValueError):
        # 【全面测试 2026-12-20 M4】原来兜底成 _p=1 只影响守卫，真正 shift 仍用原始 period，报的是 pandas 的错
        raise FormulaEvalError(f"delay/shift 的期数必须是整数，收到 {period!r}") from None
    if _p < 0 and _current_domain() != 'label':
        raise FormulaEvalError(_FUTURE_REF_MSG + f" [delay 运行期负期 {period}]")
    # 【全面测试 2026-12-20 M4】用解析出的整数期：delay(x, 3.0) / shift(x, 3e0) 这类「浮点写法的整数期」
    # 原来守卫放行后在 pandas 里报错，而 delta(x, 3.0) 能算——两个算子口径对齐
    df=df.groupby('code').shift(_p)
    if len(df.index.names)==3:
        df=df.droplevel(1)
    return df

def std(df, window=10):
    return stddev(df,window)


def stddev(df, window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=bn.move_std(group.values,len(group))
        else:
            ts_array=bn.move_std(group.values,window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df    



def rolling_rank(na):
    return rankdata(na)[-1]

def tsrank(df, window=10):
    return ts_rank(df, window)





def ts_rank(df, window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_rank_all=[]
    for name,group in grouped:
        # rank=group.rolling(window)
        # rank= group.rolling(window).apply(lambda z: np.nan if np.all(np.isnan(z)) else ((rankdata(z[~np.isnan(z)])[-1] -1) * (len(z)-1) / (len(z[~np.isnan(z)]) - 1) + 1), raw = True)
        if len(group)<window:
            ts_rank_array=bn.move_rank(group.values,len(group))
        else:
            ts_rank_array=bn.move_rank(group.values,window)
    
        ts_rank_series=group
        ts_rank_series.values[:] = ts_rank_array
        ts_rank_all.append(ts_rank_series)
        
    df=pd.concat(ts_rank_all)    
    return df
  

def rank(df):
    if type(df)==type(()):
        df=df[0] 
    df=df.groupby('time').rank(pct=True)
    if len(df.index.names)==3:
        df=df.droplevel(1)
    return df  
    

        
        
def ts_argmax(df, window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=bn.move_argmax(group.values,len(group))
        else:
            ts_array=bn.move_argmax(group.values,window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df        
        
        
    
def ts_argmin(df, window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=bn.move_argmin(group.values,len(group))
        else:
            ts_array=bn.move_argmin(group.values,window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df       
        
        

    
    
    
def sign(x):
    return np.sign(x)

    
def signedpower(x,t):
    return np.sign(x)*(np.abs(x)**t)    
  
def sequence(n):
    return np.arange(1,n+1)    
    
    
def decay_linear(A,n):
    return decaylinear(A,n)
    
    

    
def np_decaylinear(arr, window=10):
    w = np.arange(window,0,-1) 
    w = w/w.sum()    
    result = [0] * (window-1)
    n=len(arr) - window + 1
    for i in range(n):
        result.append((arr[i:i+window] * w).sum())
    return result
 

#这里decaylinear和wma的实现一样了，待修改
def decaylinear(df,window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=np_decaylinear(np.nan_to_num(group.values),len(group))
        else:
            ts_array=np_decaylinear(np.nan_to_num(group.values),window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df         
    
    
def np_wma(arr, window=10):
    w = np.arange(window,0,-1) 
    w = w/w.sum()    
    result = [0] * (window-1)
    n=len(arr) - window + 1
    for i in range(n):
        result.append((arr[i:i+window] * w).sum())
    return result
 


def wma(df,window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=np_wma(np.nan_to_num(group.values),len(group))
        else:
            ts_array=np_wma(np.nan_to_num(group.values),window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df      
    
    


    
    
def np_lowday(arr, window=10):
    result = [0] * (window-1)
    n=len(arr) - window + 1
    for i in range(n):
        x=(window-1) -  np.argsort(arr[i:i+window])[0]
        result.append(x)
    return result
    
    
def lowday(df,window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=np_lowday(np.nan_to_num(group.values),len(group))
        else:
            ts_array=np_lowday(np.nan_to_num(group.values),window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df         
    
    

    
    
def np_highday(arr, window=10):
    result = [0] * (window-1)
    n=len(arr) - window + 1
    for i in range(n):
        x=(window-1) -  np.argsort(arr[i:i+window])[window-1]
        result.append(x)
    return result
    
    
def highday(df,window=10):
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if len(group)<window:
            ts_array=np_highday(np.nan_to_num(group.values),len(group))
        else:
            ts_array=np_highday(np.nan_to_num(group.values),window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df         
   

 
def np_sumif(arr,condition,window=10):
    result = [0] * (window-1)
    n=len(arr) - window + 1
    for i in range(n):
        x=np.sum(condition[i:i+window]*arr[i:i+window])
        result.append(x)
    return result

def _sumif_condition(condition, group, name):
    """取 group 这一段行对应的条件值（与 group.index 同序的 float 数组，缺失 / NaN 记 0）。"""
    if isinstance(condition, pd.Series) and isinstance(condition.index, pd.MultiIndex) \
            and 'code' in (condition.index.names or []):
        return np.nan_to_num(condition.reindex(group.index).to_numpy(dtype=float), nan=0.0)
    try:                                   # 兼容按 code 单级索引传入的写法
        vals = condition.loc[name].values
    except Exception as e:
        raise FormulaEvalError(
            f"sumif 的条件无法与数据对齐（条件索引 {getattr(condition, 'index', None)}，"
            f"应为 (time, code) 两级索引）: {type(e).__name__}: {e}") from e
    return np.nan_to_num(np.asarray(vals, dtype=float), nan=0.0)

def sumif(df,window,condition):
    """WorldQuant sumif(x, N, cond)：按 code 滚动 N 期，只累加 cond 为真的位置。

    【B138 2026-12-15】cond 是和 x 同标签的 (time, code) 两级索引 Series（公式里写 `$close<delay($close,1)`，
    比较重写后行序还可能与 x 不同）。原来按 code 取 `condition.loc[name]`——第一级是 time，必 KeyError
    （alpha191_144 / 190 每晚失败）。改成按 group 的行标签对齐。"""
    window=int(window)
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        cond=_sumif_condition(condition, group, name)
        if len(group)<window:
            ts_array=np_sumif(np.nan_to_num(group.values),cond,len(group))
        else:
            ts_array=np_sumif(np.nan_to_num(group.values),cond,window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df    

    
    
    
def np_regbeta(arr,B,window=10):
    result = [0] * (window-1)
    n=len(arr) - window + 1
    try:
        for i in range(n):
            if len(arr[i:i+window])<len(B):
                x=np.cov(arr[i:i+window], B[:len(arr[i:i+window])])[0][1]/np.var(B[:len(arr[i:i+window])])
            else:
                x=np.cov(arr[i:i+window], B)[0][1]/np.var(B)
            result.append(x)
    except Exception as e:
        Log.logger.warning(arr)
        Log.logger.warning(B)
        Log.logger.warning(window)
    return result

def regbeta(A,B,window=0):
    window=int(window)
    # 【全面测试第二轮 2026-12-20】window=0 原表示「全样本」：对早期行做全样本回归 = 用到未来数据（前缀不变性
    # 对拍实测截断前后最大差 0.93），而默认值恰是 0——两参写法 regbeta($close,$open) 就是一个前视因子，且不经任何
    # 防泄漏守卫。生产 alphalist 零处使用 regbeta，直接拒绝；要长窗口语义请显式给窗口。
    if window < 1:
        raise FormulaEvalError(f"regbeta 的窗口必须 ≥1（收到 {window}）：0 = 全样本回归会用到未来数据 [M4-1 防泄漏]")
    grouped=A.groupby('code')
    ts_all=[]
    for name,group in grouped:
        if window==0:
            tmp_window=len(B)
        else:
            tmp_window=window
        if len(group)<tmp_window:
            tmp_window=len(group)
        
        ts_array=np_regbeta(np.nan_to_num(group.values),B,tmp_window)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df      
    
    
    
    
    
    
def smean(x,n,m):
    return sma(x,n,m)   
def sma(x,n,m=2):
    # 【全面测试第二轮 2026-12-20】N=0 原除零得 ±inf（实测 sma($close,0,2) 末值 -inf）、N<0 照算不误——
    # 与其余滚动算子「窗口必须 ≥1」对齐；N 仍是原值，不取整（alpha101 有小数窗口写法）
    try:
        _n = float(n)
    except (TypeError, ValueError):
        _n = float('nan')
    if not _n >= 1:
        raise FormulaEvalError(f"sma/smean 的 N 必须 ≥1（收到 {n!r}）")
    x = x.fillna(0)
    sma_all=[]
    grouped=x.groupby('code')
    for name,group in grouped:
        res = group.copy()
        for i in range(1,len(group)):
            res.iloc[i] = (group.iloc[i]*m+group.iloc[i-1]*(n-m))/float(n)
        res=pd.Series(res,index=group.index)
        sma_all.append(res)
    df=pd.concat(sma_all)    
    return df    
    
    
    
    
    
    
def np_sma(arr, n,m):
    result=[arr[0]]
    for i in range(1,len(arr)):
        result.append((arr[i]*m+arr[i-1] * (n-m))/float(n))
    return result
 


def sma(df,n,m=2):
    # 【全面测试第二轮 2026-12-20】N<1 拒绝——模块里 sma 定义了两次，本定义覆盖了上面同名旧定义，以这里为准
    # （原 N=0 除零得 ±inf、负 N 照算不误；N 仍是原值，不取整——alpha101 有小数窗口写法）
    try:
        _n = float(n)
    except (TypeError, ValueError):
        _n = float('nan')
    if not _n >= 1:
        raise FormulaEvalError(f"sma/smean 的 N 必须 ≥1（收到 {n!r}）")
    grouped=df.groupby('code')
    ts_all=[]
    for name,group in grouped:
        ts_array=np_sma(group.values,n,m)
    
        ts_series=group
        ts_series.values[:] = ts_array
        ts_all.append(ts_series)
        
    df=pd.concat(ts_all)    
    return df       
    


def count(condition, n):
    grouped=condition.groupby('code')
    c_all=[]
    for name,group in grouped:
        cache = group.fillna(0)#now condition is the boolean DataFrame/Series/Array
        c=cache.rolling(window = n, center = False, min_periods=minp(n) ).sum()    
        c_all.append(c)
    df=pd.concat(c_all) 
    return df
    
    
def sumac(df, window=10):
    grouped=df.groupby('code')
    s_all=[]
    for name,A in grouped:
        s=A.rolling(window=window,min_periods = minp(window)).sum().fillna(method = 'ffill')
        s_all.append(s)
    df=pd.concat(s_all)      
    return df     

    


def minp(d):
    """
    :param d: Pandas rolling 的 window
    :return: 返回值为 int，对应 window 的 min_periods
    """
    if not isinstance(d, int):
        d = int(d)
    if d <= 10:
        return d - 1
    else:
        return d * 2 // 3


# ============ 公式求值命名空间（防 Python 内建泄漏）============
# 缺陷背景：eval 若继承调用帧命名空间，公式函数名在非本模块上下文（外部脚本、被
# 重构/复制的求值点等）会解析到 Python 内建——builtins.sum(iterable, start) 的
# "全列和 + start"标量语义使 sum($col,N) 静默产出错值（实测 sum(col,3)=全列和110+3=113），
# builtins.min/max(Series, k) 直接抛 truth-value-ambiguous。统一改为：公式求值
# 只见"本模块定义的 WorldQuant 算子表 + df + 常量"，__builtins__ 置空从根阻断。
import inspect as _inspect

def _build_operator_ns():
    """收集本模块定义的全部函数作为算子表（sum/min/max/abs 等映射到 WorldQuant 语义，
    _cmp_* 比较辅助与 ts_* 全量在内；不含 np/pd/builtins 等外部对象）。"""
    ns = {}
    for k, v in list(globals().items()):
        if _inspect.isfunction(v) and getattr(v, '__module__', None) == __name__:
            ns[k] = v
    return ns

_OPERATOR_NS = _build_operator_ns()

_EVAL_GLOBALS = {'__builtins__': {}}   # 空内建：公式名解析绝不回落 Python 内建

def _eval_formula(formula, df):
    """在受控命名空间求值公式：可见集 = 算子表 + {'df': df} + 字面常量。
    未知名（含所有 Python 内建名）抛 NameError，由调用方包成 FormulaEvalError。"""
    ns = dict(_OPERATOR_NS)
    ns['df'] = df
    return eval(formula, _EVAL_GLOBALS, ns)


# 引擎明确拒绝的调用形态（与算子实现里运行期抛的同一句话）：能在加载数据前判出来
_STATIC_REJECT = {
    'sum': "sum(x, N) 必须带滚动窗口 N（WorldQuant 滚动 N 期和语义）；单参 sum 不受支持",
}

def _preflight_formula(formula):
    """加载数据之前的公式静态预检（B132）：只看公式文本，不读任何数据。

    能判定的是「无论数据长什么样都算不出来」的公式：
      - 语法错误（SyntaxError）；
      - 公式里引用了算子表之外的名字（NameError）：没实现的算子（indneutralize 等）、拼错 / 没加 $ 的字段；
      - 算子的实参个数 / 关键字与定义不符（TypeError）；
      - sum(x) 单参（引擎明确拒绝的用法）。
    判不了的（要看数据：字段缺失、窗口里的值非法、比较索引不对齐等）照旧进加载与求值——
    运行期能算出来的调用，签名一定绑得上，所以这里不会误杀。
    返回 None（通过）或错误说明字符串（以异常类型名开头，与运行期报错的写法一致，便于 summarize_alpha 归类）。
    formula 应已 _prep_formula 预处理（$tr 等已展开、比较已改写）。"""
    formula = str(formula)
    src = formula
    for col in sorted(alphaEngine.get_col_list(formula), key=len, reverse=True):
        src = src.replace(col, "df['%s']" % col[1:])
    try:
        tree = ast.parse(src.strip(), mode='eval')      # 与 eval() 同口径：eval 模式、先去掉首尾空白
    except SyntaxError as e:
        return f"SyntaxError: {e.msg}（公式第 {e.lineno} 行第 {e.offset} 列附近）"
    unknown = sorted({n.id for n in ast.walk(tree)
                      if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)
                      and n.id != 'df' and n.id not in _OPERATOR_NS})
    if unknown:
        return (f"NameError: name '{unknown[0]}' is not defined（未定义的名字：{', '.join(unknown)}"
                f"——引擎没有这个算子，或字段没写成 $字段名）")
    # 【全面测试 2026-12-20 M4·回归修正】顺序：先报未定义名字（alpha101 的 `indclass.sector` 这类公式保持
    # 原有的 NameError 口径，test_v17 两例不回归），再拒属性访问；没有未知名字的属性链（df.__init__…）
    # 照样在这里被拒，且仍先于下面的 lambda 放行。
    # 【全面测试 2026-12-20 M4】属性访问一律拒绝：eval 的沙箱只是「空内建 + 算子表」，
    # `df.__init__.__globals__['__builtins__']['__import__']('os')` 这类属性链能直接取回真内建
    # （公式入口未鉴权、server 默认绑 0.0.0.0，等于任意代码执行）。公式取列只走 df['列名']，
    # 正常公式不需要任何属性访问；这一条对含 lambda 的公式同样生效（原来含 lambda 就整体跳过检查）。
    _attrs = sorted({n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)})[:8]
    if _attrs:
        return ("FormulaEvalError: 公式里不允许属性访问（.name / .__globals__ 等），只支持算子与 $字段："
                + ', '.join(_attrs))
    if re.search(r'\b(lambda|for)\b', src):
        return None          # 含 lambda / 推导式：其中的名字是局部绑定的，名字检查不做（保守放行）
    bad = []
    for n in ast.walk(tree):
        if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id in _OPERATOR_NS):
            continue
        fname = n.func.id
        kws = [k.arg for k in n.keywords if k.arg]
        if fname in _STATIC_REJECT and len(n.args) == 1 and not kws:
            bad.append(f"FormulaEvalError: {_STATIC_REJECT[fname]}")
            continue
        try:
            # 用实参的 AST 节点做绑定：只检查个数 / 关键字名，下面按参数名取回窗口实参的节点
            bound = _inspect.signature(_OPERATOR_NS[fname]).bind(*n.args, **{k.arg: k.value for k in n.keywords if k.arg})
        except TypeError as e:
            bad.append(f"TypeError: 算子 {fname} 的实参与定义不符：{e}")
            continue
        # 窗口参数必须是常数：各算子都直接 int(window)，写成表达式算出来的 Series 一定 TypeError（alpha191_064 每晚白耗 113 秒）
        for pname in _WINDOW_PARAMS.get(fname, ()):
            node = bound.arguments.get(pname)
            nodes = node if isinstance(node, list) else [node]      # *args 形参绑成列表
            if any(isinstance(x, ast.AST) and not _is_const_number(x) for x in nodes):
                bad.append(f"TypeError: 算子 {fname} 的窗口参数 {pname} 必须是常数（如 5 或 2+3），现在是会算出序列的表达式")
    return '；'.join(bad) if bad else None


_WINDOW_PARAMS = {name: ('window',) for name in (
    'ts_sum', 'mean', 'tsmin', 'tsmax', 'ts_min', 'ts_max', 'stddev', 'std', 'tsrank', 'ts_rank', 'ts_argmax',
    'ts_argmin', 'decaylinear', 'wma', 'lowday', 'highday', 'sumif', 'prod', 'product', 'coviance', 'covariance',
    'corr', 'correlation', 'regbeta')}
_WINDOW_PARAMS.update({name: ('period',) for name in ('delta', 'delay', 'shift')})
_WINDOW_PARAMS.update({'sum': ('y',), 'sma': ('n', 'm'), 'smean': ('n', 'm'), 'count': ('n',), 'sequence': ('n',)})
_CONST_NODES = (ast.Expression, ast.Constant, ast.UnaryOp, ast.unaryop, ast.BinOp, ast.operator, ast.Load)   # operator / unaryop 是各运算符节点的基类


def _is_const_number(node):
    """这个实参是不是「只由数字字面量和算术运算组成」的常数表达式（5、2+3、-1、3.6）。"""
    for sub in ast.walk(ast.Expression(body=node)):
        if not isinstance(sub, _CONST_NODES):
            return False
    try:
        return isinstance(eval(compile(ast.Expression(node), '<window>', 'eval'), {'__builtins__': {}}, {}),
                          (int, float))
    except Exception:  # noqa: BLE001 —— 除零等：也不是能用的窗口
        return False



class alphaEngine():   

    @staticmethod
    def get_alpha_list(market,freq,task_list):
        """
        获取所有的alpha列表
        返回包含alpha_name和formula的字典列表
        """
        alpha_list = []
        
        for root, dirs, files in os.walk(CONFIG_DIR + f"/factorlist/alphalist/{market}/{freq}/"):
            dirs.sort()                      # 遍历顺序与文件系统无关（同 getIndicatorList，CI 排障 12-14）
            for file in sorted(files):
                if file in task_list.split(','):
                    with open(os.path.join(root, file), 'r', encoding='utf-8') as f:
                        lines = [line.strip() for line in f.readlines()]
                        file_name = os.path.splitext(file)[0]
                        for i, formula in enumerate(lines, 1):
                            # 【2026-12-12 晚 走查 B64】# 开头的注释行不是公式；行号仍按文件里的物理行数——alpha 的名字是
                            # {清单名}_{行号}（dashboard 新建因子时按「追加到末尾的下一行」命名），跳过注释但不能让后面的行改号
                            if formula.startswith('#'):
                                continue
                            alpha_name = f"{file_name}_{str(i).zfill(3)}"
                            alpha_list.append({"name": alpha_name, "formula": formula})
                            
        for root, dirs, files in os.walk(CONFIG_DIR + f"/factorlist/alphalist/{market}/x{freq}/"):
            dirs.sort()
            for file in sorted(files):
                if file in task_list.split(','):
                    with open(os.path.join(root, file), 'r', encoding='utf-8') as f:
                        lines = [line.strip() for line in f.readlines()]
                        file_name = os.path.splitext(file)[0]
                        for i, formula in enumerate(lines, 1):
                            # 【2026-12-12 晚 走查 B64】# 开头的注释行不是公式；行号仍按文件里的物理行数——alpha 的名字是
                            # {清单名}_{行号}（dashboard 新建因子时按「追加到末尾的下一行」命名），跳过注释但不能让后面的行改号
                            if formula.startswith('#'):
                                continue
                            alpha_name = f"{file_name}_{str(i).zfill(3)}"
                            alpha_list.append({"name": alpha_name, "formula": formula})
                            
        return alpha_list


    def get_col_list(formula):
            #根据 $符号匹配列名
        col_list = []
        col_list = re.findall(r'(?:\$)[a-zA-Z0-9_]+', formula)
        col_list=list(set(col_list))
        return col_list

    def computeAlphaBatch(market="cn_stock",freq="1d",alpha_list=[],start_date='',end_date='',code_list=[], process_num="auto"):
            # 确定进程数量
        if process_num == "auto":
            # 【走查 B23 2026-12-14】与指标引擎同口径：baseFields.auto_process_num（2～8，按可用内存封顶），
            # 原来取「核数 - 1」且无内存约束
            from finhack.factor.default.baseFields import auto_process_num
            process_num = auto_process_num()
        else:
            # 如果指定了进程数，确保它是整数
            process_num = int(process_num)
        
        print(f"使用进程数: {process_num}")

        # 创建进程池
        pool = mp.Pool(processes=process_num)

        # 定义部分函数
        partial_computeAlpha = partial(alphaEngine.computeAlpha, market=market, freq=freq, start_date=start_date, end_date=end_date, code_list=code_list)

        # 使用进程池并行计算
        results = pool.map(partial_computeAlpha, alpha_list)

        # 关闭进程池
        pool.close()
        pool.join()

        return results


    def computeAlpha(alpha_item, market="cn_stock", freq="1d", start_date='', end_date='', code_list=[]):
        try:
            # 计算单个alpha因子
            """
            计算单个alpha因子
            
            参数:
                alpha_item: 单个alpha项，包含name和formula
                market: 市场类型
                freq: 频率
                start_date: 开始日期
                end_date: 结束日期
                code_list: 代码列表
            
            返回:
                计算结果包含alpha_name和alpha_result
            """
            alpha_name = alpha_item["name"]
            formula = alpha_item["formula"]
            last_error = None                                   # 【B16】最后一次异常，"empty" 时带回给调用方

            Log.logger.info(f"开始计算Alpha因子: {alpha_name}")
            Log.logger.info(f"计算参数 - market: {market}, freq: {freq}, start_date: {start_date}, end_date: {end_date}")
            Log.logger.info(f"原始公式: {formula}")

            pd.options.display.max_rows = 100
            t1=time.time()
            
            # 公式预处理
            original_formula = formula
            formula=formula.replace("||"," | ")
            formula=formula.replace("&&"," & ")
            formula=formula.replace("^"," ** ")
            formula=formula.replace("\n"," ")
            
            Log.logger.debug(f"公式预处理后: {formula}")

            if '?' in formula:
                formula=ternary_trans(formula)
                Log.logger.debug(f"三元运算符转换后: {formula}")

            col_list=alphaEngine.get_col_list(formula)
            Log.logger.info(f"公式依赖的列: {col_list}")

            time_ranges = factorManager.timeSplit(start_date, end_date, freq)
            Log.logger.info(f"时间范围拆分为 {len(time_ranges)} 个区间: {time_ranges}")

            # 【B132 2026-12-15】加载数据之前的静态预检：生产公式清单里 29 条恒失败公式（没实现的算子 indneutralize /
            # cap / self、语法笔误……）原来每晚都先把全年全市场的依赖数据加载完，才在求值那一步失败（12-15 夜合计
            # 1509 CPU 秒）。只看公式文本就能判死的（SyntaxError / NameError / 实参与定义不符 / sum 单参）到这里直接返回
            # status=error，不进区间循环、不加载数据；要看数据的失败照旧进加载与求值。
            _prep = alphaEngine._prep_formula(formula)
            _why = _preflight_formula(_prep)
            if _why:
                computation_time = time.time() - t1
                Log.logger.error(f"Alpha因子 {alpha_name} 公式静态检查未通过（没有加载数据，耗时 {computation_time:.2f} 秒）: {_why} | 公式: {str(original_formula)[:200]}")
                return {"name": alpha_name, "status": "error", "result": pd.DataFrame(),
                        "error": f"公式静态检查未通过（未加载数据）: {_why}"}
            _prep_cols = alphaEngine.get_col_list(_prep)     # 含 $tr / $dtm 等展开后的真实依赖字段

            all_results = []  # 收集各时间区间的计算结果，用于跨区间合并
            skipped_ranges = 0   # 【B131】「已存在 / 已不旧于依赖字段」而跳过的区间数：这是没事可做，不是失败
            nodata_ranges = 0    # 【2026-12-22 净室走查 B20】区间里一行依赖数据都没有（如默认窗口到「今天」、行情只到 2025）也不是失败

            # 遍历时间区间
            for i, (range_start, range_end) in enumerate(time_ranges):
                Log.logger.info(f"处理Alpha时间区间 [{i+1}/{len(time_ranges)}]: {range_start} - {range_end}")
                    
                # 判断当前是否为最后一个time_ranges元素
                is_last_range = (i == len(time_ranges) - 1)
                    
                # 如果不是最后一个区间，检查因子是否已存在
                # 【2026-12-12 走查 B59】最后一个区间原来不管存不存在都要重算：纯公式清单当天第二次运行，
                # 60 多秒全花在最后一个区间的重算上。现在库里的 pkl 已经不旧于公式依赖的字段时也跳过；
                # FINHACK_FACTOR_FORCE=1 时两个区间的跳过都关闭（见 factorManager.skipDisabled）。
                if not is_last_range and not factorManager.skipDisabled():
                    should_skip = True
                    factor_info = factorManager.inspectFactor(alpha_name, market=market, freq=freq,start_date=range_start, end_date=range_end,only_exists=True)
                    if not factor_info["exists"]:
                        should_skip = False
                        Log.logger.debug(f"Alpha因子 {alpha_name} 在时间区间 {range_start}-{range_end} 不存在，需要计算")
                    else:
                        Log.logger.debug(f"Alpha因子 {alpha_name} 在时间区间 {range_start}-{range_end} 已存在")
                        
                    if should_skip:
                        Log.logger.info(f"时间区间 {range_start} - {range_end} 的Alpha因子已存在，跳过计算")
                        skipped_ranges += 1
                        continue
                elif (not factorManager.skipDisabled()
                      and factorManager.factorFilesUpToDate([alpha_name], [s.replace('$', '', 1) for s in _prep_cols],
                                                            market, freq, range_start, range_end, code_list=code_list)):
                    Log.logger.info(f"时间区间 {range_start} - {range_end} 的Alpha因子 {alpha_name} 已不旧于依赖字段，跳过计算")
                    skipped_ranges += 1
                    continue
                    
                # 加载该时间区间的依赖字段数据
                # 根据频率调整起始日期，确保有足够的历史数据用于计算
                adjusted_start_date = factorManager.adjustStartDateByFreq(range_start, freq)
                Log.logger.info(f"调整Alpha计算窗口 - 原始: {range_start}, 调整后: {adjusted_start_date}")
                
                Log.logger.info(f"开始加载Alpha依赖数据 - 字段: {[s.replace('$', '', 1) for s in col_list]}")
                # 统一 freq 感知加载：loadFactorsAuto 内部按 freq 自动 chunk(1m)/全量(1d)。
                # 1d/1m 都走 _process_alpha_df（去重→列替换→eval→结果处理→存盘），消除双路径。
                # （_prep / _prep_cols 已在区间循环之前算好——静态预检要先于任何数据加载，B132）
                # 【B20】区间内连基础字段 close 都没有（默认窗口到「今天」而行情只到 2025）：无事可做，不是失败。
                # 不能靠「加载了多少行」判断——按回看窗口加载时上一年的尾bar 会进来，算出来的却全是区间外的。
                try:
                    _base_here = factorManager.inspectFactor('close', market=market, freq=freq,
                                                            start_date=range_start, end_date=range_end, only_exists=True)
                except Exception:  # noqa: BLE001
                    _base_here = None
                if not (_base_here or {}).get('exists') and not factorManager.skipDisabled():   # FINHACK_FACTOR_FORCE=1 时照旧去算
                    nodata_ranges += 1
                    Log.logger.info(f"时间区间 {range_start} - {range_end} 没有基础字段数据，这个区间无事可做")
                    continue
                _loaded_rows = 0
                for _chunk_df in factorManager.loadFactorsAuto(
                            matrix_list=[s.replace('$', '', 1) for s in _prep_cols],
                            code_list=code_list, market=market, freq=freq,
                            start_date=adjusted_start_date, end_date=range_end):
                    _loaded_rows += int(len(_chunk_df)) if _chunk_df is not None else 0
                    _r = alphaEngine._process_alpha_df(_chunk_df, _prep, alpha_name,
                                                       range_start, range_end, market, freq)
                    if _r is not None and not _r.empty:
                        all_results.append(_r)
                continue  # 下方 1d 旧路径（df=loadFactors + 内联列替换/eval/save）已被上方取代，保留待清理
                df = factorManager.loadFactors(
                            matrix_list=[s.replace('$', '', 1) for s in col_list],
                            vector_list=[],
                            code_list=code_list,
                            market=market,
                            freq=freq,
                            start_date=adjusted_start_date,  # 使用调整后的起始日期
                            end_date=range_end,
                            cache=True  # 使用缓存加速
                )

                Log.logger.info(f"成功加载Alpha数据 - 数据量: {len(df)}, 列数: {len(df.columns)}")
                Log.logger.debug(f"数据列名: {list(df.columns)}")
                Log.logger.debug(f"数据索引信息: {df.index.names if hasattr(df.index, 'names') else 'Simple Index'}")
                
                if len(df) > 0:
                    Log.logger.debug(f"Alpha数据样本:\n{df.head()}")

                # 防御：去除重复 (time,code) 行（多市场数据质量参差；get_factors 读取时已去重，mock/其他来源未必）
                if isinstance(df.index, pd.MultiIndex) and df.index.duplicated().any():
                    _dup = int(df.index.duplicated().sum())
                    df = df[~df.index.duplicated(keep='last')]
                    Log.logger.debug(f"去除重复索引行 {_dup} 条")

                if df.empty:
                    Log.logger.warning(f"Alpha数据为空，跳过该区间: {alpha_name} [{range_start}-{range_end}]")
                    continue
                
                try:
                    Log.logger.debug("开始处理Alpha公式中的列名替换")
                    processed_formula = formula
                    for col in col_list:
                        clean_col = col[1:]  # 移除$符号
                        if clean_col not in df.columns:
                            Log.logger.error(f"Alpha计算缺少必需的列: {clean_col}")
                            Log.logger.error(f"可用的列: {list(df.columns)}")
                            Log.logger.error(f"公式: {original_formula}")
                            continue
                        
                        processed_formula = processed_formula.replace(col, f"df['{clean_col}']")
                        df[clean_col] = df[clean_col].astype(float)
                        Log.logger.debug(f"列 {col} -> df['{clean_col}']，数据类型转换为float")
                        
                except KeyError as e:
                    Log.logger.error(f"Alpha公式处理错误 - {alpha_name}: {str(e)}")
                    Log.logger.error(f"原始公式: {original_formula}")
                    Log.logger.error(f"处理后公式: {processed_formula}")
                    Log.logger.error(f"可用列: {list(df.columns)}")
                    continue

                Log.logger.info(f"{alpha_name} 最终计算公式: {processed_formula}")
                
                try:
                    Log.logger.debug("开始执行Alpha公式计算")
                    res = eval(processed_formula)
                    Log.logger.info(f"Alpha公式计算完成，结果类型: {type(res)}")
                    
                    if hasattr(res, 'shape'):
                        Log.logger.debug(f"计算结果形状: {res.shape}")
                    elif hasattr(res, '__len__'):
                        Log.logger.debug(f"计算结果长度: {len(res)}")
                        
                except Exception as e:
                    Log.logger.error(f"Alpha公式执行失败 - {alpha_name}: {str(e)}")
                    Log.logger.error(f"公式: {processed_formula}")
                    last_error = f"{type(e).__name__}: {str(e)[:160]}"     # 【B16】带给调用方汇总（NameError = 未实现算子等）
                    Log.logger.error(f"数据信息: {len(df)} rows, columns: {list(df.columns)}")
                    traceback.print_exc()
                    continue

                # 创建结果DataFrame
                result_df = pd.DataFrame()
                
                try:
                    # 检查res是否为Series或DataFrame，并相应处理
                    if isinstance(res, pd.Series):
                        Log.logger.debug("将Series结果转换为DataFrame")
                        result_df = pd.DataFrame({alpha_name: res})
                    elif isinstance(res, pd.DataFrame):
                        Log.logger.debug("处理DataFrame结果")
                        if len(res.columns) == 1:
                            result_df = res.rename(columns={res.columns[0]: alpha_name})
                        else:
                            Log.logger.debug(f"DataFrame有多列({len(res.columns)})，选择第一列")
                            result_df = pd.DataFrame({alpha_name: res.iloc[:, 0]})
                    else:
                        Log.logger.warning(f"未知的结果类型: {type(res)}，尝试转换为DataFrame")
                        result_df = pd.DataFrame({alpha_name: res})
                        
                    Log.logger.info(f"结果DataFrame创建成功，数据量: {len(result_df)}")
                    
                except Exception as e:
                    Log.logger.error(f"创建结果DataFrame失败: {str(e)}")
                    Log.logger.error(f"结果类型: {type(res)}")
                    if hasattr(res, 'shape'):
                        Log.logger.error(f"结果形状: {res.shape}")
                    traceback.print_exc()
                
                # 过滤结果，确保只保存在指定日期范围内的数据
                if not result_df.empty:
                    # 使用当前处理的时间范围进行过滤，而不是整个任务的日期范围
                    current_start_date = range_start
                    current_end_date = range_end
                    
                    # 确保end_date处理
                    if current_end_date == 'now':
                        current_end_date = datetime.datetime.now().strftime("%Y%m%d")
                        
                    try:
                        # 获取结果DataFrame中的时间索引
                        if isinstance(result_df.index, pd.MultiIndex):
                            times = result_df.index.get_level_values('time')
                        else:
                            # 如果不是MultiIndex，检查是否有time列
                            if 'time' in result_df.columns:
                                times = result_df['time']
                            else:
                                # 假设整个索引就是时间
                                times = result_df.index
                        
                        # 确保times是datetime类型
                        if not pd.api.types.is_datetime64_any_dtype(times):
                            try:
                                # 尝试将times转换为datetime
                                times = pd.to_datetime(times)
                                Log.logger.debug("成功将Alpha结果时间索引转换为datetime类型")
                            except Exception as e:
                                Log.logger.error(f"无法将Alpha结果时间索引转换为datetime: {str(e)}")
                                Log.logger.error("跳过日期过滤，使用原始数据")
                                continue
                        
                        # 统一时区处理
                        # 1. 先判断times是否有时区信息
                        has_tz = False
                        if hasattr(times, 'tz') and times.tz is not None:
                            has_tz = True
                            tz_info = times.tz
                            Log.logger.debug(f"检测到Alpha结果时区信息: {tz_info}")
                        
                        # 2. 转换输入的日期为datetime对象
                        start_datetime = pd.to_datetime(current_start_date)
                        end_datetime = pd.to_datetime(current_end_date) + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
                        
                        # 3. 根据times的时区情况统一处理
                        if has_tz:
                            # 如果times有时区，将start_datetime和end_datetime本地化为相同时区
                            try:
                                start_datetime = start_datetime.tz_localize(tz_info)
                                end_datetime = end_datetime.tz_localize(tz_info)
                            except TypeError:  # 已经有时区信息的情况
                                start_datetime = start_datetime.tz_convert(tz_info)
                                end_datetime = end_datetime.tz_convert(tz_info)
                        else:
                            # 如果times没有时区，移除所有时区信息
                            if hasattr(times, 'dt'):  # Series类型
                                times = times.dt.tz_localize(None)
                            else:  # DatetimeIndex类型
                                times = times.tz_localize(None)
                            
                            # 确保start_datetime和end_datetime也没有时区信息
                            if hasattr(start_datetime, 'tzinfo') and start_datetime.tzinfo is not None:
                                start_datetime = start_datetime.tz_localize(None)
                            if hasattr(end_datetime, 'tzinfo') and end_datetime.tzinfo is not None:
                                end_datetime = end_datetime.tz_localize(None)
                        
                        # 创建日期过滤条件
                        date_mask = (times >= start_datetime) & (times <= end_datetime)
                        
                        # 应用过滤
                        filtered_df = result_df[date_mask]
                        
                        # 如果过滤后结果为空，则记录警告
                        if filtered_df.empty and not result_df.empty:
                            Log.logger.warning(f"Alpha日期过滤后没有符合范围 {current_start_date} - {current_end_date} 的数据")
                            Log.logger.warning(f"时间范围: {start_datetime} - {end_datetime}")
                            Log.logger.warning(f"样本时间: {times.iloc[0] if hasattr(times, 'iloc') else times[0]}")
                        else:
                            Log.logger.info(f"Alpha日期过滤: {len(result_df)} -> {len(filtered_df)} 条记录")
                            result_df = filtered_df
                    except Exception as e:
                        Log.logger.error(f"Alpha日期过滤过程出错: {str(e)}")
                        Log.logger.error(f"当前处理区间: {current_start_date} - {current_end_date}")
                        if 'times' in locals():
                            Log.logger.error(f"时间数据类型: {type(times)}")
                            Log.logger.error(f"时区信息: {getattr(times, 'tz', None)}")
                            if len(times) > 0:
                                Log.logger.error(f"样本时间: {times.iloc[0] if hasattr(times, 'iloc') else times[0]}")
                        Log.logger.error("跳过日期过滤，使用原始数据")
                        traceback.print_exc()
                
                # 整理结果的索引结构
                if 'time' in result_df.columns:
                    result_df = result_df.reset_index(drop=True)
                else:
                    result_df = result_df.reset_index(drop=False)
                
                # 排序和设置索引
                try:
                    result_df = result_df.sort_values(by=['time', 'code'])
                    result_df = result_df.set_index(['time', 'code'])
                    Log.logger.debug("成功设置Alpha结果的时间和代码索引")
                except Exception as e:
                    Log.logger.error(f"设置Alpha结果索引时出错: {str(e)}")
                    Log.logger.error(f"结果DataFrame列名: {list(result_df.columns)}")
                    if 'time' not in result_df.columns:
                        Log.logger.error("结果中缺少time列")
                    if 'code' not in result_df.columns:
                        Log.logger.error("结果中缺少code列")
                    traceback.print_exc()
                
                # 保存因子数据
                try:
                    Log.logger.info(f"开始保存Alpha因子数据: {alpha_name}")
                    factorManager.saveFactors(result_df, [alpha_name], market, freq)
                    Log.logger.info(f"Alpha因子数据保存完成: {alpha_name}")
                except Exception as e:
                    Log.logger.error(f"保存Alpha因子数据失败: {str(e)}")
                    Log.logger.error(f"因子名: {alpha_name}, 数据量: {len(result_df)}")
                    traceback.print_exc()
                
                Log.logger.info(f"计算Alpha因子 {alpha_name} 区间 [{range_start}-{range_end}] 成功，数据量: {len(result_df)}")
                if len(result_df) > 0:
                    Log.logger.debug(f"Alpha结果数据样本:\n{result_df.head()}")

                all_results.append(result_df)

            # 所有时间区间处理完毕，汇总结果
            computation_time = time.time() - t1
            if all_results:
                final_result = pd.concat(all_results)
                Log.logger.info(f"Alpha因子 {alpha_name} 全部区间完成: {len(all_results)} 个区间, 合并后数据量: {len(final_result)}, 总耗时: {computation_time:.2f} 秒")
                return {"name": alpha_name, "status": "ok", "result": final_result}
            elif skipped_ranges and skipped_ranges + nodata_ranges == len(time_ranges):
                # 【B131】每个区间都是「已是最新」被跳过的：没有可算的东西。原来落到下面的 empty（所有区间均无有效结果），
                # 被 summarize_alpha 当成失败——输入没有变化的那天（周末 / 节假日 / 当天第二次运行）公式清单全是「失败」，
                # 命令行退出码 3、还提示「检查基础字段是否已入库」。
                Log.logger.info(f"Alpha因子 {alpha_name} 的 {len(time_ranges)} 个区间都已是最新，无需重算（FINHACK_FACTOR_FORCE=1 可强制），总耗时: {computation_time:.2f} 秒")
                return {"name": alpha_name, "status": "skipped", "result": pd.DataFrame()}
            else:
                # status 契约（2026-11-01 起）：ok=有结果 / empty=算过但全部区间无有效结果 / error=异常 / skipped=已是最新没算
                Log.logger.warning(f"Alpha因子 {alpha_name} 所有区间均无有效结果, 总耗时: {computation_time:.2f} 秒")
                return {"name": alpha_name, "status": "empty", "result": pd.DataFrame(), "error": last_error}

        except Exception as e:
            Log.logger.error(f"计算Alpha因子 {alpha_item['name']} 失败: {str(e)}")
            Log.logger.error(f"Alpha项信息: {alpha_item}")
            Log.logger.error(f"计算参数: market={market}, freq={freq}, start_date={start_date}, end_date={end_date}")
            traceback.print_exc()
            # status 契约（2026-11-01 兑现，此前仅返回空 DataFrame，消费方按 status 分类恒得 ok）：
            # ok=有结果 / empty=全部区间无有效结果 / error=异常（error 为首行摘要，完整栈在上方日志）
            return {"name": alpha_item["name"], "status": "error",
                    "error": f"{type(e).__name__}: {str(e)[:300]}",
                    "result": pd.DataFrame()}

    # ============ 单公式计算工具（供 factorMining 等复用）============
    @staticmethod
    def _prep_formula(formula, _domain='factor'):
        """公式预处理：语法转换 + alpha191 特殊字段展开 + 三元 + 域防泄漏扫描。

        _domain='factor'（默认）：末尾过 _assert_factor_domain——负向引用（shift/delay
        负数期、fwd()）在解析期即拒绝（M4-1 语法域隔离）。_domain='label' 仅供
        labelEngine/旧标签路径，跳过因子域扫描。"""
        formula = formula.replace("||", " | ").replace("&&", " & ").replace("^", " ** ").replace("\n", " ")
        # alpha191 #69 的 dtm/dbm 等（无 indicator 定义时的兜底展开）
        formula = formula.replace("$dtm", " ($open<=delay($open,1)?0:max(($high-$open),($open-delay($open,1)))) ")
        formula = formula.replace("$dbm", " ($open>=delay($open,1)?0:max(($open-$low),($open-delay($open,1)))) ")
        formula = formula.replace("$tr", " max(max($high-$low,abs($high-delay($close,1))),abs($low-delay($close,1))) ")
        formula = formula.replace("$hd", " $high-delay($high,1) ")
        formula = formula.replace("$ld", " delay($low,1)-$low ")
        if '?' in formula:
            formula = ternary_trans(formula)
        # 比较运算符重写为 _cmp_*（比较前先索引对齐）：修 corr/ts 算子(code 分块行序)与
        # df 列/算术结果(time 行序)之间比较时 "identically-labeled" 报错（如 alpha191_148）。
        # 放三元转换之后，where(...) 条件里的比较也能被覆盖。
        if re.search(r'[<>]=?|==|!=', formula):
            _cols = re.findall(r'\$[a-zA-Z0-9_]+', formula)
            _ph = {}
            for i, c in enumerate(_cols):
                p = f'_ph{i}_'
                _ph[p] = c
                formula = formula.replace(c, p)   # $xxx 非法标识符，先占位
            try:
                tree = CompareRewrite().visit(ast.parse(formula))
                ast.fix_missing_locations(tree)
                formula = ast.unparse(tree)
            except SyntaxError:
                pass                              # 解析失败保持原样，交给 eval 原样报错
            for p, c in _ph.items():
                formula = formula.replace(p, c)
        if _domain == 'factor':
            _assert_factor_domain(formula)
        return formula

    @staticmethod
    def get_df(formula='', df=pd.DataFrame(), code_list=[], market='cn_stock', freq='1d',
               start_date='', end_date=''):
        """准备公式依赖的数据。df 非空时直接用；否则按公式字段 loadFactors。
        返回 DataFrame（索引 time, code）。"""
        try:
            if df is None or df.empty:
                col_list = alphaEngine.get_col_list(formula)
                df = factorManager.loadFactors(
                    matrix_list=[c[1:] for c in col_list],
                    code_list=code_list, market=market, freq=freq,
                    start_date=start_date, end_date=end_date)
            if df is None or df.empty:
                return pd.DataFrame()
            if isinstance(df.index, pd.MultiIndex):
                df = df.sort_index()
            return df
        except Exception as e:
            Log.logger.error(f"get_df error: {e}")
            return pd.DataFrame()

    @staticmethod
    def calc(formula='', df=pd.DataFrame(), name='alpha', save=False,
             market='cn_stock', freq='1d', code_list=[], start_date='', end_date='',
             _domain='factor'):
        """在给定 df 上计算单个 alpha 公式，返回结果 Series（索引 time,code）。
        df 为空时自动 loadFactors；save=True 时落盘为因子。

        _domain（M4-1 语法域隔离）：默认 'factor'——负向引用（shift/delay 负数期、
        fwd()）解析期+运行期双重拒绝；'label' 仅供旧标签路径（labels.py 'mv'）
        一个版本周期的旁路，因子生产链不可达。

        失败语义（修正：原为求值异常只打 debug 日志后静默返回空 Series，调用方无从感知）：
        - 公式含引擎不支持字段（indneutralize/cap/filter/self/banchmarkindex）→
          Log.warning + 返回空 Series（既定跳过契约，与求值失败区分）；
        - 无输入数据 → Log.warning + 返回空 Series；
        - 缺字段 / 公式求值异常 / 单参 sum 等非法算子用法 / 负向引用 → Log.error + 抛 FormulaEvalError
          （raise ... from 原始异常），调用方可捕获感知。"""
        # 跳过当前引擎不支持的公式（依赖行业/市值/基准等外部数据）
        # 【全面测试 2026-12-20 M4】公式必须是字符串：None / 数字 / 列表进来时原来在 `todo in formula` 与
        # .replace 上冒裸 TypeError / AttributeError，违反本函数「只抛 FormulaEvalError」的契约
        if not isinstance(formula, str):
            raise FormulaEvalError(f"公式必须是字符串，收到 {type(formula).__name__}: {str(formula)[:80]}")
        # 跳过当前引擎不支持的公式（依赖行业/市值/基准等外部数据）；整词匹配见 _SKIP_FIELD_RE
        _skip = _SKIP_FIELD_RE.search(formula)
        if _skip:
            Log.logger.warning(f"calc 跳过不支持的公式字段 [{_skip.group(0)}]: {str(formula)[:80]}")
            return pd.Series()
        try:
            formula = alphaEngine._prep_formula(formula, _domain=_domain)
        except FormulaEvalError:
            raise
        except Exception as e:   # noqa: BLE001 —— 语法预处理只做文本 / AST 变换，这里炸了就是公式本身坏
            # 含 ? 的坏语法（三元转换）、十万项长链的 AST 递归等，原来以裸 SyntaxError / RecursionError 冒出
            raise FormulaEvalError(
                f"公式语法错误/无法解析 [{name}] {type(e).__name__}: {e} | 公式: {str(formula)[:200]}") from e
        col_list = alphaEngine.get_col_list(formula)
        # 【B132】加载数据之前先做静态预检（label 域有自己的算子命名空间，不在这里判名字）
        if _domain == 'factor':
            _why = _preflight_formula(formula)
            if _why:
                Log.logger.error(f"calc 公式静态检查未通过（没有加载数据）[{name}]: {_why} | 公式: {str(formula)[:200]}")
                raise FormulaEvalError(f"公式静态检查未通过（未加载数据）: {_why}")
        if df is None or df.empty:
            df = alphaEngine.get_df(formula=formula, code_list=code_list, market=market, freq=freq,
                                    start_date=start_date, end_date=end_date)
        if df is None or df.empty:
            Log.logger.warning(f"calc 无输入数据，返回空 Series: {str(formula)[:80]}")
            return pd.Series()
        # 【B139】长名先替换：$close_x 必须先于 $close 换成 df['close_x']，否则被吃成 df['close']_x（语法错误）
        for col in sorted(col_list, key=len, reverse=True):
            clean = col[1:]
            if clean not in df.columns:
                raise FormulaEvalError(
                    f"calc 缺少字段 {clean}（可用列: {list(df.columns)[:20]}）: {str(formula)[:120]}")
            formula = formula.replace(col, f"df['{clean}']")
            df[clean] = df[clean].astype(float)
        try:
            with _domain_scope(_domain):
                res = _eval_formula(formula, df)
        except Exception as e:
            Log.logger.error(f"calc 公式求值失败 [{name}]: {str(formula)[:200]} -> {type(e).__name__}: {e}")
            raise FormulaEvalError(
                f"公式求值失败 [{name}] {type(e).__name__}: {e} | 公式: {str(formula)[:200]}") from e
        if isinstance(res, pd.DataFrame):
            res = res.iloc[:, 0]
        if not isinstance(res, pd.Series):
            # 【全面测试 2026-12-20 M4】公式只写了个算子名（结果是函数对象）/ 字符串字面量时，
            # 原来在 pd.Series(...) 里冒裸 TypeError / ValueError——结果不是数值的按求值失败报
            if callable(res) or isinstance(res, (str, bytes, bytearray, dict, list, tuple, set)):
                raise FormulaEvalError(
                    f"公式结果不是数值 [{name}]: 得到 {type(res).__name__} | 公式: {str(formula)[:120]}")
            try:
                res = pd.Series(res, index=df.index)
            except Exception as e:   # noqa: BLE001
                raise FormulaEvalError(
                    f"公式结果不是数值 [{name}] {type(e).__name__}: {e} | 公式: {str(formula)[:120]}") from e
        if save and not res.empty:
            res.name = name
            factorManager.saveFactors(res.to_frame(name=name), [name], market, freq)
        return res

    @staticmethod
    def _process_alpha_df(df, formula, alpha_name, range_start, range_end,
                          market='cn_stock', freq='1d'):
        """在给定 df（全量或 chunk）上算 alpha 并存盘。供 computeAlpha 的 1d/1m 两种模式复用。
        formula 应已 _prep_formula 预处理（含 dtm/dbm 展开）。返回 result_df 或 None。"""
        import datetime as _dt
        if df is None or df.empty:
            return None
        if isinstance(df.index, pd.MultiIndex) and df.index.duplicated().any():
            df = df[~df.index.duplicated(keep='last')]
        if df.empty:
            return None
        # 【P0-B1 哨兵】同日多时间戳检测：横截面算子 groupby('time') 一旦同日多戳即分裂，
        # rank(pct=True) 单元素组恒返回 0.5、因子信息静默归零。此处只告警不自动改写
        # (自动归一会改变落盘时间戳语义、与存量因子库混戳)；治本在数据层时区归一
        # (data.py::_normalize_kline_time + build_codebased_parquet 按市场 tz)。
        try:
            if isinstance(df.index, pd.MultiIndex) and 'time' in (df.index.names or []):
                _ts = pd.Series(df.index.get_level_values('time'))
                if pd.api.types.is_datetime64_any_dtype(_ts):
                    _nuniq = _ts.groupby(_ts.dt.normalize()).nunique()
                    _bad_days = _nuniq[_nuniq > 1]
                    if not _bad_days.empty:
                        Log.logger.error(
                            f"[cross-section guard] {alpha_name}({market}/{freq}): "
                            f"{len(_bad_days)} 个交易日存在多个时间戳，横截面算子(rank/scale)将失效! "
                            f"样例: {[str(d.date()) for d in _bad_days.head(3).index]} "
                            f"—— 检查数据源时区/DST(见 P0-B1 时区归一修复)")
        except Exception:
            pass
        try:
            cols = alphaEngine.get_col_list(formula)
            for col in sorted(cols, key=len, reverse=True):   # 【B139】长名先替换，$close 不吃 $close_x
                clean = col[1:]
                if clean not in df.columns:
                    Log.logger.warning(f"{alpha_name} 缺字段 {clean}，跳过该区间（可字段: {list(df.columns)[:20]}）")
                    return None
                formula = formula.replace(col, f"df['{clean}']")
                df[clean] = df[clean].astype(float)
            try:
                res = _eval_formula(formula, df)
            except Exception as e:
                Log.logger.error(f"_process_alpha_df 公式求值失败 [{alpha_name}]: {str(formula)[:200]} "
                                 f"-> {type(e).__name__}: {e}")
                traceback.print_exc()
                raise FormulaEvalError(
                    f"公式求值失败 [{alpha_name}] {type(e).__name__}: {e} | 公式: {str(formula)[:200]}") from e
            if isinstance(res, pd.DataFrame):
                res = res.iloc[:, 0]
            if not isinstance(res, pd.Series):
                res = pd.Series(res, index=df.index)
            result_df = pd.DataFrame({alpha_name: res})
            if result_df.empty:
                return None
            # 日期过滤（只保留 range_start~range_end）
            rs = range_start if range_start != 'now' else _dt.datetime.now().strftime('%Y%m%d')
            re_ = range_end if range_end != 'now' else _dt.datetime.now().strftime('%Y%m%d')
            try:
                if isinstance(result_df.index, pd.MultiIndex):
                    times = result_df.index.get_level_values('time')
                else:
                    times = result_df.index
                if not pd.api.types.is_datetime64_any_dtype(times):
                    times = pd.to_datetime(times)
                s_dt = pd.to_datetime(rs)
                e_dt = pd.to_datetime(re_) + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
                result_df = result_df[(times >= s_dt) & (times <= e_dt)]
            except Exception as e:
                Log.logger.debug(f"_process_alpha_df 日期过滤跳过: {e}")
            if result_df.empty:
                return None
            if 'time' in result_df.columns:
                result_df = result_df.reset_index(drop=True)
            else:
                result_df = result_df.reset_index(drop=False)
            try:
                result_df = result_df.sort_values(by=['time', 'code']).set_index(['time', 'code'])
            except Exception:
                pass
            try:
                factorManager.saveFactors(result_df, [alpha_name], market, freq)
            except Exception as e:
                Log.logger.error(f"_process_alpha_df save 失败 [{alpha_name}]: {e}")
                traceback.print_exc()
                raise FormulaEvalError(f"因子落盘失败 [{alpha_name}] {type(e).__name__}: {e}") from e
            return result_df
        except FormulaEvalError:
            raise                      # 求值/落盘失败向上抛（computeAlpha 记 status='error'）
        except Exception as e:
            Log.logger.error(f"_process_alpha_df error [{alpha_name}]: {str(formula)[:200]} -> {type(e).__name__}: {e}")
            traceback.print_exc()
            raise FormulaEvalError(
                f"公式处理失败 [{alpha_name}] {type(e).__name__}: {e} | 公式: {str(formula)[:200]}") from e
        