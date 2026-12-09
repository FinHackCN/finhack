# -*- coding: utf-8 -*-
"""标签注册机制（M5-E，统一 ML 训练工作包；M4-1 扩展 DSL 默认路径）。

两级标签来源：
1. label DSL（默认，M4-1）：label(name, decision_t, entry_t, exit_t, formula)
   结构化定义——factorlist/labellist/*.json + labelEngine 内置，负向引用（未来
   数据）只能经 fwd()/entry/exit 锚进入，引擎层面与因子表达式语法隔离
   （因子域负期 shift/delay 与 fwd() 一律拒绝）。防泄漏设计见
   docs/label-DSL-防泄漏设计.md。
2. 旧注册表（回退，保留一个版本周期）：本文件 get_label_fn 按名查
   name → label_fn(df, shift, market, freq)。设置环境变量
   FINHACK_LABEL_ENGINE=legacy 即整体回退旧路径（AITopN 对拍通过前的回退通道）。

标签函数契约：
    fn(df: DataFrame, shift: int, market: str, freq: str) -> Series(与 df 等长)
    df 含列：time/code/open/high/low/close（loadFactors 后 ffill 过）。
    返回列名必须为 'label' 的取值（getTrainData 自行赋给 df['label']）。
    语义红线：标签是「未来收益」——只允许引用 T+1 及以后的价格（shift 负方向），
    注册时在 desc 里写明口径。
"""
import os
import traceback

import numpy as np
import pandas as pd


_LABEL_REGISTRY = {}


def _dsl_enabled():
    """M4-1 默认走 label DSL；FINHACK_LABEL_ENGINE=legacy 回退旧注册表。"""
    return os.environ.get('FINHACK_LABEL_ENGINE', 'dsl').strip().lower() != 'legacy'


def register_label(name, desc=''):
    """装饰器：注册标签函数。同名重复注册后者覆盖（便于项目级覆盖）。"""
    def deco(fn):
        fn.label_desc = desc
        fn.label_name = name
        _LABEL_REGISTRY[name] = fn
        return fn
    return deco


def get_label_fn(name):
    """取标签函数：DSL 优先（默认），DSL 未定义该名或整体 legacy 时回落旧注册表。"""
    if _dsl_enabled():
        try:
            from finhack.factor.default import labelEngine
            if labelEngine.has_spec(name):
                return labelEngine.to_train_fn(name)
        except Exception as e:
            print(f"[M4-1] label DSL 不可用，回落旧注册表 ({type(e).__name__}: {e})")
            traceback.print_exc()
    fn = _LABEL_REGISTRY.get(name)
    if fn is None:
        from finhack.factor.default import labelEngine
        raise ValueError(
            f"未知标签 '{name}'。可用: DSL {sorted(labelEngine.load_specs())} / "
            f"内置 {sorted(_LABEL_REGISTRY)}（新增标签加 factorlist/labellist/*.json "
            f"或用 register_label 注册）")
    return fn


def list_labels():
    """[{name, desc}] —— webui /api/trainer/options 数据源（DSL 与内置合并，DSL 优先）。"""
    out = {}
    for k, v in _LABEL_REGISTRY.items():
        out[k] = {'name': k, 'desc': getattr(v, 'label_desc', '')}
    if _dsl_enabled():
        try:
            from finhack.factor.default import labelEngine
            for s in labelEngine.list_specs():
                out[s['name']] = {'name': s['name'],
                                  'desc': s.get('desc') or out.get(s['name'], {}).get('desc', '')}
        except Exception as e:
            print(f"[M4-1] list_labels DSL 合并失败: {e}")
    return [out[k] for k in sorted(out)]


# ---------------------- 内置标签（与旧 getTrainData 逐字等价） ----------------------

@register_label('abs', '未来第 shift 日绝对收益：close(T+shift)/open(T+1)（原内置 abs）')
def _label_abs(df, shift, market, freq):
    return df.groupby('code', group_keys=False).apply(
        lambda x: x['close'].shift(-1 * shift) / x['open'].shift(-1))


@register_label('mv', '均值波动比（原内置 mv）：mean(shift(close,-s),s-1)/mean(shift(close,-s),s-1)/shift(open,1)+1，经 alphaEngine 计算（M4-1 起 label 域旁路保留）')
def _label_mv(df, shift, market, freq):
    from finhack.factor.default.alphaEngine import alphaEngine
    formula = ("mean(shift($close,%s),%s)/mean(shift($close,%s),%s)/shift($open,1)+1"
               % (str(-1 * shift), str(shift - 1), str(-1 * shift), str(shift - 1)))
    df_tmp = df.set_index(['time', 'code'])[['open', 'close']]
    # _domain='label'：旧公式含负期 shift（未来收益窗口）——M4-1 因子域守卫下的
    # 标签域旁路，仅供本旧注册表路径；DSL 路径的等价定义见 labelEngine 'mv'。
    return alphaEngine.calc(formula=formula, df=df_tmp, market=market, freq=freq,
                            _domain='label')


# ---------------------- 试验标签（E3 验收用 + 常用补充口径） ----------------------

@register_label('rank_ret', '未来 shift 日收益的截面排名（pct，0~1）：rank 化标签训练「学排名」而非学幅度')
def _label_rank_ret(df, shift, market, freq):
    raw = df.groupby('code', group_keys=False).apply(
        lambda x: x['close'].shift(-1 * shift) / x['open'].shift(-1))
    # 对齐无关化（全市场 597 万行实锤炸点）：apply 输出按 code 重排——先 reindex 回
    # df 行序，再用 ndarray key 分组（纯位置、零隐式对齐），返回显式 df.index——
    # 规避 pandas 2.x groupby(Series) 在大数据路径下的索引对齐副作用
    raw = raw.reindex(df.index)
    ranked = raw.groupby(df['time'].values).rank(pct=True)
    return pd.Series(np.asarray(ranked), index=df.index)


@register_label('excess_ret', '未来 shift 日收益相对当日截面中性的超额（减截面中位数）：剥离市场 beta 的标签')
def _label_excess_ret(df, shift, market, freq):
    raw = df.groupby('code', group_keys=False).apply(
        lambda x: x['close'].shift(-1 * shift) / x['open'].shift(-1))
    raw = raw.reindex(df.index)   # 同 rank_ret：回 df 行序 + ndarray key 分组
    med = raw.groupby(df['time'].values).transform('median')
    return pd.Series(np.asarray(raw) - np.asarray(med), index=df.index)


def _selftest():
    """最小自检：构造 2 票 5 日数据验证 abs/rank_ret/excess_ret 数值方向。"""
    import pandas as pd
    import numpy as np

    df = pd.DataFrame({
        'time': pd.to_datetime(['2024-01-01'] * 2 + ['2024-01-02'] * 2 + ['2024-01-03'] * 2),
        'code': ['A', 'B'] * 3,
        'open': [10, 20, 11, 21, 12, 22],
        'high': [11, 21, 12, 22, 13, 23],
        'low': [9.5, 19.5, 10.5, 20.5, 11.5, 21.5],
        'close': [10.5, 20.5, 11.5, 21.5, 12.5, 22.5],
    })
    lab = get_label_fn('abs')(df, 1, 'cn_stock', '1d')
    # A 票 T0 标签 = close(T1)/open(T0+1)=11.5/11
    assert abs(lab.iloc[0] - 11.5 / 11) < 1e-12, lab.iloc[0]
    rr = get_label_fn('rank_ret')(df, 1, 'cn_stock', '1d')
    assert rr.dropna().between(0, 1).all()
    er = get_label_fn('excess_ret')(df, 1, 'cn_stock', '1d')
    # 同日两票超额和为 0（中位数中性）——按 df['time'] 分组检验，与 apply 输出顺序无关
    daily_sum = er.groupby(df['time']).sum().dropna()
    assert (daily_sum.abs() < 1e-12).all(), daily_sum
    try:
        get_label_fn('no_such_label')
        raise AssertionError('should raise')
    except ValueError:
        pass
    return True


if __name__ == '__main__':
    _selftest()
    print('labels selftest OK:', [x['name'] for x in list_labels()])
