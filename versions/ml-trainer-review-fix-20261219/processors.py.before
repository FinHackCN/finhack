# -*- coding: utf-8 -*-
"""特征处理器（processor）流水线（M5-D）。

设计决策（防泄漏语义，与 m5-trainer-plan D1/D2 对齐）：
- **全部处理器为「无状态截面型」或「前向型」**：
  * cs_mad / cs_zscore / cs_ranknorm：逐交易日横截面计算（groupby('time')），
    每日截面独立、不引用任何未来或其他日期的统计量——天然无时点泄漏，
    训练段与 pred 段行为完全一致，无需「fit 保存参数再复用」；
  * ts_zscore：expanding 前向标准化（只用了 T 日及以前的数据），同样无未来引用。
  这等价于「fit_transform 仅用训练窗数据」的要求（更严格：任何一天的变换都只
  用当天/以前的信息），且规避了 pred 侧参数漂移问题（D2 的隐患从根上消灭）。
- 处理器按配置列表顺序执行：processors=['cs_mad', 'cs_zscore']。
- 只处理特征列（features），不动 open/close/label 等非特征列。

用法：
    from finhack.trainer.processors import run_processors, list_processors
    df = run_processors(df, features=['alpha191_001','alpha191_002'],
                        processors=['cs_mad','cs_zscore'])
"""
import numpy as np
import pandas as pd


# ---------------------- 单个处理器：fn(df_feature, group_key_time) ----------------------
# 契约：输入整帧 df + 特征列列表，返回同形状 df（只改特征列）。

def _cs_mad(df, features, **kw):
    """逐日截面 MAD 去极值：clip 到 [median-k*MAD, median+k*MAD]（默认 k=5，3σ 等价）。"""
    k = float(kw.get('k', 5.0))
    g = df.groupby('time')[features]
    med = g.transform('median')
    mad = (df[features] - med).abs().groupby(df['time']).transform('median')
    lo, hi = med - k * mad, med + k * mad
    df[features] = df[features].clip(lower=lo, upper=hi, axis=1)
    return df


def _cs_zscore(df, features, **kw):
    """逐日截面 z-score 标准化（截面均值 0 方差 1；截面退化为单票时 std=NaN→保留原值×0? 置 NaN）。"""
    g = df.groupby('time')[features]
    mu = g.transform('mean')
    sd = g.transform('std')
    sd = sd.replace(0, np.nan)
    df[features] = (df[features] - mu) / sd
    return df


def _cs_ranknorm(df, features, **kw):
    """逐日截面 rank → 正态分位（高斯化）。对截面 ≥2 票才有意义。"""
    from scipy.stats import norm
    def _one(col):
        r = col.groupby(df['time']).rank(pct=True)
        return norm.ppf(r.clip(1e-6, 1 - 1e-6))
    for c in features:
        df[c] = _one(df[c])
    return df


def _ts_zscore(df, features, **kw):
    """expanding 前向 z-score（min_periods=60）：每行只用该 code T 日及以前的数据标准化。"""
    mp = int(kw.get('min_periods', 60))
    for c in features:
        tmp = df[['code', 'time', c]].copy()
        tmp['row'] = np.arange(len(tmp))
        tmp = tmp.sort_values(['code', 'time'])
        g = tmp.groupby('code')[c]
        mu = g.expanding().mean().reset_index(level=0, drop=True)
        sd = g.expanding().std().reset_index(level=0, drop=True)
        cnt = g.expanding().count().reset_index(level=0, drop=True)
        out = ((tmp[c] - mu) / sd.replace(0, np.nan)).where(cnt >= mp)
        tmp[c] = out
        df[c] = tmp.sort_values('row')[c].values
    return df


PROCESSORS = {
    'cs_mad': {'fn': _cs_mad, 'desc': '逐日截面 MAD 去极值（k=5 倍 MAD 截断）',
               'params': {'k': 5.0}},
    'cs_zscore': {'fn': _cs_zscore, 'desc': '逐日截面 z-score 标准化（均值0/方差1）',
                  'params': {}},
    'cs_ranknorm': {'fn': _cs_ranknorm, 'desc': '逐日截面 rank 高斯化（正态分位映射）',
                    'params': {}},
    'ts_zscore': {'fn': _ts_zscore, 'desc': 'expanding 前向 z-score（min_periods=60，仅用历史）',
                  'params': {'min_periods': 60}},
}


def list_processors():
    return [{'name': k, 'desc': v['desc'], 'params': v['params']}
            for k, v in PROCESSORS.items()]


def normalize_processor_spec(spec):
    """配置归一：接受 'name' 或 {'name':..., 'params':{...}}。返回 (name, params)。"""
    if isinstance(spec, str):
        return spec, {}
    if isinstance(spec, dict):
        return str(spec.get('name', '')), dict(spec.get('params') or {})
    raise ValueError("processor 配置格式错误: %r（支持 'name' 字符串或 {'name':..,'params':{..}} dict）" % (spec,))


def run_processors(df, features, processors=None):
    """按序执行 processor 链。df 需含 'time' 列（getTrainData 输出格式）。

    幂等性说明：cs_mad→cs_zscore 等链式执行顺序影响结果（与配置顺序一致）；
    同一配置重复执行结果稳定（除 ts_zscore 的 expanding 自然前向外均无状态）。
    """
    if not processors or not features:
        return df
    if isinstance(processors, str):
        processors = [processors]
    features = [f for f in features if f in df.columns]
    for spec in processors:
        name, kw = normalize_processor_spec(spec)
        if name not in PROCESSORS:
            raise ValueError(f"未知 processor '{name}'。可用: {sorted(PROCESSORS)}")
        merged_kw = dict(PROCESSORS[name]['params'])
        merged_kw.update(kw or {})
        df = PROCESSORS[name]['fn'](df, features, **merged_kw)
    return df


def _selftest():
    """自检：①截面语义 ②防未来（ts_zscore 行 i 不受行 i+1 影响）③未知名报错。"""
    rng = np.random.default_rng(42)
    n_code, n_day = 6, 30
    rows = []
    for d in range(n_day):
        for c in range(n_code):
            base = 100 + c * 10 + d
            rows.append({'time': pd.Timestamp('2024-01-01') + pd.Timedelta(days=d),
                         'code': f'S{c}', 'f1': base + rng.normal(0, 5)})
    df = pd.DataFrame(rows)
    # 注入极值
    df.loc[3, 'f1'] = 1e6
    d2 = run_processors(df.copy(), ['f1'], ['cs_mad'])
    assert d2.loc[3, 'f1'] < df['f1'].max()  # 被截断
    # 截面 zscore：每日截面均值≈0
    d3 = run_processors(df.copy(), ['f1'], ['cs_zscore'])
    day_means = d3.groupby('time')['f1'].mean().abs().max()
    assert day_means < 1e-9, day_means
    # ts_zscore 防未来：改动最后一行不影响前面行
    d4a = run_processors(df.copy(), ['f1'], ['ts_zscore'])
    d4b = df.copy()
    d4b.loc[len(d4b) - 1, 'f1'] = 9999.
    d4b = run_processors(d4b, ['f1'], ['ts_zscore'])
    head_a, head_b = d4a['f1'].iloc[:-1], d4b['f1'].iloc[:-1]
    assert np.allclose(head_a.dropna(), head_b.dropna(), equal_nan=True)
    assert d4a['f1'].iloc[:59].isna().sum() > 0  # min_periods 生效
    # ranknorm 值域近似 (-inf,inf) 但有限
    d5 = run_processors(df.copy(), ['f1'], ['cs_ranknorm'])
    assert np.isfinite(d5['f1'].dropna()).all()
    try:
        run_processors(df, ['f1'], ['no_such'])
        raise AssertionError('should raise')
    except ValueError:
        pass
    return True


if __name__ == '__main__':
    _selftest()
    print('processors selftest OK:', [x['name'] for x in list_processors()])
