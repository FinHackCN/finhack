import os
import re
import gc
import time
import objgraph
import hashlib
import datetime
import warnings
import traceback
import numpy as np
import pandas as pd
from functools import lru_cache
from importlib import import_module
from multiprocessing import cpu_count 
import importlib
from runtime.constant import *
from finhack.library.db import DB
from finhack.library.config import Config
from finhack.factor.default.factorManager import factorManager
from concurrent.futures import ThreadPoolExecutor,ProcessPoolExecutor, wait, ALL_COMPLETED
warnings.simplefilter(action='ignore', category=pd.errors.PerformanceWarning)
import finhack.library.log as Log
 


class indicatorEngine():
    # 【数据源抽象】cn 系 1d csv 的 tushare 口径换算（手→股 ×100、千元→元 ×1000），
    # 跨市场统一为 股/元 原生口径（vwap=amount/volume 直接正确，等价 setup_factors 的 ×10）。
    UNIT_SCALE = {('cn_stock', '1d'): (100.0, 1000.0), ('cn_fund', '1d'): (100.0, 1000.0)}

    @staticmethod
    def _klines_frame(codes, market, freq, start_date, end_date, load_fields):
        """get_klines 直读 → (time, code) 帧：去重排序、单位统一、按需派生 vwap/returns、只留 load_fields。

        【F12 2026-12-20】从 _load_inputs 的回退路径抽出来，供「整窗回退」与「只补窗口前段」共用。"""
        from finhack.library.data import get_data_interface
        import numpy as _np
        di = get_data_interface()
        try:
            kl = di.get_klines(codes=codes, market=market, freq=freq,
                               start_date=start_date, end_date=end_date, use_cache=False)
        except Exception as _e:
            Log.logger.warning(f"_load_inputs get_klines 失败({market}/{freq}): {_e}")
            return None
        if kl is None or kl.empty:
            return None
        if not isinstance(kl.index, pd.MultiIndex):
            kl = kl.reset_index().set_index(['time', 'code'])
        kl = kl[~kl.index.duplicated(keep='last')].sort_index()
        vs, ascale = indicatorEngine.UNIT_SCALE.get((market, freq), (1.0, 1.0))
        if vs != 1.0 and 'volume' in kl.columns:
            kl['volume'] = kl['volume'].astype(float) * vs
        if ascale != 1.0 and 'amount' in kl.columns:
            kl['amount'] = kl['amount'].astype(float) * ascale
        # 【走查 B118 2026-12-14】vwap（零成交 bar → NaN）/ returns（每只首根 → NaN）自带缺失：调用方指定了
        # load_fields 且不要它们时就别派生——这两根列原来总会进帧，再被下游的缺失率规则当成输入列（us_stock
        # 12,784 只被误伤的直接来源）。load_fields 为空（函数自己决定要什么）时照旧派生。
        def _wanted(col):
            return (not load_fields) or (col in load_fields)
        if _wanted('vwap') and 'amount' in kl.columns and 'volume' in kl.columns:
            kl['vwap'] = kl['amount'] / kl['volume'].replace(0, _np.nan)
        if _wanted('returns') and 'close' in kl.columns:
            kl['returns'] = kl.groupby(level='code')['close'].pct_change()
        if load_fields:
            keep = [c for c in load_fields if c in kl.columns]
            kl = kl[keep]
        return None if kl.empty else kl

    @staticmethod
    def _leading_kline_fill(df, load_fields, market, freq, start_date, min_gap_days=10):
        """因子库只覆盖了窗口的后半段时，用 K 线把窗口前段补上（库里有的时间段仍以库为准）。

        【F12 2026-12-20】_load_inputs 原来是「库里只要有一条就不再回退 K 线」：us_stock 的因子库只入库了
        2026 一年，指标窗口虽然从上一年起算（预热一年），库里却没有上一年 → 预热段静默丢失，默认周期 90 的
        RSI/MA/ATR 等在 2026 开头约 90 根全是 NaN（13,060 只标的同病；对账用例 factorrsius_us_1d 自 12-13 起
        零成交的直接原因——旧 pkl 是库里为空时走 K 线直算的，带 2025 预热）。
        库最早的 bar 距窗口起点超过 min_gap_days（排除只是晚几个交易日的情况）就补 [start_date, 库最早日前一天]。
        """
        try:
            if isinstance(df.index, pd.MultiIndex) and 'time' in df.index.names:
                times = df.index.get_level_values('time')
                codes = sorted(set(df.index.get_level_values('code')))
            elif 'time' in df.columns:
                times = pd.to_datetime(df['time'])
                codes = sorted(set(df['code'])) if 'code' in df.columns else None
            else:
                return None
            tmin = pd.Timestamp(pd.to_datetime(pd.Series(times).min()))
            if tmin.tzinfo is not None:
                tmin = tmin.tz_localize(None)
            start_ts = pd.Timestamp(pd.to_datetime(str(start_date)[:10]))
            if start_ts.tzinfo is not None:
                start_ts = start_ts.tz_localize(None)
        except Exception as _e:  # noqa: BLE001 —— 判不出就不补，保持原行为
            Log.logger.debug(f"_leading_kline_fill 判定失败: {_e}")
            return None
        if (tmin.normalize() - start_ts.normalize()).days <= min_gap_days:
            return None
        end_excl = (tmin.normalize() - pd.Timedelta(days=1)).strftime('%Y%m%d')
        lead = indicatorEngine._klines_frame(codes, market, freq, start_date, end_excl, load_fields)
        if lead is None:
            Log.logger.warning(f"[F12] 因子库最早只到 {tmin.date()}，窗口前段 {start_date}~{end_excl} 的 K 线也没有数据——预热段缺失")
            return None
        Log.logger.info(f"[F12] 因子库最早只到 {tmin.date()}，窗口前段 {start_date}~{end_excl} 用 K 线补预热：{len(lead):,} 行")
        return lead

    @staticmethod
    def _load_inputs(load_fields, module_type, code_list, market, freq, start_date, end_date):
        """指标输入统一数据源（生成器）。【市场/频率适配核心】

        ① 已入库频率（1d）：优先因子库 loadFactorsAuto（前复权口径、与 alpha 因子同源）；
        ② 因子库无数据（1m 按需 / 未入库市场）→ get_klines 直读 K线并现场构造
           vwap/returns，cn 系 1d 手/千元口径统一换算为 股/元——所有指标模块
           拿到的 amount/volume/vwap 跨市场自洽，模块内无需再关心单位。
        ③ 【F12 2026-12-20】因子库只覆盖窗口后半段（上一年没入库）→ 窗口前段用 K 线补预热（见 _leading_kline_fill）。
        ④ 【F12b 2026-12-20 晚】补出来的预热段必须和因子库段**拼成一帧**再交出去：消费端对每个 yield 的帧
           独立算指标，F12 首版把补段、库段分成两帧先后 yield → 2025 段单独算一份、2026 段又单独算一份
           （开头 89 根仍 NaN，且后者落盘覆盖前者）。实测：us_stock 全市场强制重算后 AAPL RSI_0 的
           2026-01~04 仍 81/81 NaN。补段不存在时保持逐帧流式（1m 按需 / 大库不分年合并，内存不变）。"""
        first = None
        lead = None
        lib_chunks = []
        for df in factorManager.loadFactorsAuto(matrix_list=load_fields, vector_list=[],
                                                code_list=code_list, market=market, freq=freq,
                                                start_date=start_date, end_date=end_date):
            if df is None or df.empty:
                continue
            if first is None:
                first = df
                lead = indicatorEngine._leading_kline_fill(df, load_fields, market, freq, start_date)
            if lead is not None:
                lib_chunks.append(df)
                continue
            yield df
        if first is not None:
            if lead is not None:
                import pandas as _pd
                combined = _pd.concat([lead] + lib_chunks)
                if isinstance(combined.index, _pd.MultiIndex):
                    combined = combined[~combined.index.duplicated(keep='last')]   # 同一 (time, code) 以因子库为准
                    combined = combined.sort_index()
                yield combined
            return
        # 回退：get_klines 直读（1m 按需主路径；出口时区已归一）
        from finhack.library.data import get_data_interface
        di = get_data_interface()
        codes = code_list
        if not codes:
            try:
                codes = [c for c in di.get_stock_list(market=market, use_cache=False)['code'].tolist()
                         if isinstance(c, str) and c.strip()]
            except Exception:
                codes = None
        blocks = [codes[i:i + 200] for i in range(0, len(codes), 200)] if codes else [None]
        for blk in blocks:
            kl = indicatorEngine._klines_frame(blk, market, freq, start_date, end_date, load_fields)
            if kl is not None:
                yield kl

    # 基础字段名：factor init（finhack/factor/default/baseFields.py）入库的 FIELDS + HFQ_FIELDS，可带数字后缀（close_0 / open_5_0）。
    # 【B130 2026-12-24】原来不认 *_hfq（后复权副套）——它们出现在清单里会被记一条 ERROR「无法获取指标信息」。
    # volume / amount / returns 没有 *_hfq 副套，故意不认（认了就把「写了不存在的字段」变成静默跳过）。
    # pe_ttm / dv_ratio / turnover_rate 这类库里的列不是基础字段（factor init 不入库），不在其中。
    # tests/test_base_field_names_b130.py 守着这里的名单与 baseFields 一致。
    _BASE_FIELD_RE = re.compile(
        r'((open|high|low|close|vwap)_hfq|open|high|low|close|volume|amount|vwap|returns|adj_factor|'
        r'pe|pb|ps|total_mv|circ_mv|turnover)(_[0-9]+)*\Z')

    @staticmethod
    def _looks_like_base_field(name) -> bool:
        """close / close_0 / open_5_0 / close_hfq_0 这类「基础字段（可带参数后缀）」——不是指标模块里的函数；
        close_ratio_0 这种指标名不算（它只是恰好以 close 开头）。"""
        n = str(name)
        return bool(indicatorEngine._BASE_FIELD_RE.fullmatch(n)) or n in indicatorEngine.BASE_FIELD_NAMES

    @staticmethod
    def _auto_process_num():
        """process_num=auto 的统一口径（指标 / alpha 共用）：baseFields.auto_process_num（2～8，按可用内存封顶）。"""
        from finhack.factor.default.baseFields import auto_process_num
        return auto_process_num()

    @staticmethod
    def _readListLines(f):
        """清单文件里的条目：去掉首尾空白与空行；# 开头的注释行跳过。

        【2026-12-12 晚 走查 B64】原来只跳过空行，写一行 # 说明就会多一条解析不到的指标名（wrong indicator_name）。"""
        return [line.strip() for line in f if line.strip() and not line.strip().startswith('#')]

    @lru_cache(None)
    def getIndicatorList(market,freq,task_list):
        """
        获取所有的指标列表
        """
        indicator_list = []
        # 【市场适配】三个任务清单来源联合：市场专属(无 x 前缀兜底) + _common 通用库 + 市场专属(x 前缀)
        for root, dirs, files in os.walk(CONFIG_DIR + f"/factorlist/indicatorlist/{market}/{freq}/"):
            # 【CI 排障 12-14】目录遍历顺序 = 文件系统 readdir 顺序（GitHub runner 与本地不同），
            # 同一份清单在不同机器上会得到不同顺序的指标列表 → 排序后遍历，结果与文件系统无关
            dirs.sort()
            for file in sorted(files):
                if file in task_list.split(','):
                    with open(os.path.join(root, file), 'r', encoding='utf-8') as f:
                        # 【2026-12-12 走查 B53】空行跳过（原来会被补成指标名「_0」）；【B64】# 开头的注释行跳过
                        lines = indicatorEngine._readListLines(f)
                        # 对于不包含'_'的指标，在尾部添加_0
                        processed_lines = []
                        for line in lines:
                            if '_' not in line and line.strip() not in ['open', 'high', 'low', 'close', 'volume']:
                                processed_lines.append(f"{line}_0")
                            else:
                                processed_lines.append(line)
                        indicator_list.extend(processed_lines)
        for root, dirs, files in os.walk(CONFIG_DIR + f"/factorlist/indicatorlist/_common/x{freq}/"):
            dirs.sort()
            for file in sorted(files):
                if file in task_list.split(','):
                    with open(os.path.join(root, file), 'r', encoding='utf-8') as f:
                        # 【2026-12-12 走查 B53】空行跳过（原来会被补成指标名「_0」）；【B64】# 开头的注释行跳过
                        lines = indicatorEngine._readListLines(f)
                        # 对于不包含'_'的指标，在尾部添加_0
                        processed_lines = []
                        for line in lines:
                            if '_' not in line and line.strip() not in ['open', 'high', 'low', 'close', 'volume']:
                                processed_lines.append(f"{line}_0")
                            else:
                                processed_lines.append(line)
                        indicator_list.extend(processed_lines)
        for root, dirs, files in os.walk(CONFIG_DIR + f"/factorlist/indicatorlist/{market}/x{freq}/"):
            dirs.sort()
            for file in sorted(files):
                if file in task_list.split(','):
                    with open(os.path.join(root, file), 'r', encoding='utf-8') as f:
                        # 【2026-12-12 走查 B53】空行跳过（原来会被补成指标名「_0」）；【B64】# 开头的注释行跳过
                        lines = indicatorEngine._readListLines(f)
                        # 对于不包含'_'的指标，在尾部添加_0
                        processed_lines = []
                        for line in lines:
                            if '_' not in line and line.strip() not in ['open', 'high', 'low', 'close', 'volume']:
                                processed_lines.append(f"{line}_0")
                            else:
                                processed_lines.append(line)
                        indicator_list.extend(processed_lines)
        return indicator_list


    def getAllIndicatorRelation(indicator_list, market, freq):
        """
        分析指标之间的依赖关系，构建计算顺序和并行组
        
        参数:
            indicator_list: 所有需要计算的指标列表
            market: 市场类型
            freq: 频率
            
        返回:
            dict: 包含以下键值对:
                - 'dependency_graph': 每个指标的依赖关系字典
                - 'calculation_levels': 按计算层级分组的指标列表
                - 'parallel_groups': 可并行计算的指标组，按代码执行分组
                - 'base_fields': 基础数据字段列表
        """
        # 构建指标依赖图
        dependency_graph = {}
        field_producers = {}  # 记录每个字段的生产者（指标）
        field_references = {}  # 记录每个字段被哪些指标引用
        
        # 代码执行分组 - 存储相同模块和函数的指标
        execution_groups = {}
        
        # 第一步：获取每个指标的信息和依赖关系
        for indicator in indicator_list:
            indicator_field = indicator.split('_')[0]
            
            module_name, func_name, code, return_fields, referenced_fields = indicatorEngine.getIndicatorInfo(indicator, market, freq)
            if not module_name:  # 如果获取失败，跳过
                continue
            
            # 确保return_fields和referenced_fields不为空
            if not return_fields:
                return_fields = [indicator_field]
            if not referenced_fields:
                referenced_fields = []
            
            # 记录该指标的依赖字段
            dependency_graph[indicator] = {
                'module': module_name,
                'function': func_name,
                'returns': return_fields,
                'depends_on': referenced_fields,
                'dependent_indicators': [],  # 将存储依赖于该指标的其他指标
                'depends_on_indicators': [],  # 存储当前指标依赖的其他指标
                'is_base_field': False  # 标记是否为基础字段指标
            }
            
            # 记录每个字段的生产者
            for field in return_fields:
                field_producers[field] = indicator
            
            # 记录每个引用字段被哪些指标使用
            for field in referenced_fields:
                if field not in field_references:
                    field_references[field] = [indicator]
                else:
                    field_references[field].append(indicator)
            
            # 构建执行分组键
            execution_key = f"{module_name}_{func_name}"
            if execution_key not in execution_groups:
                execution_groups[execution_key] = {
                    'module': module_name,
                    'function': func_name,
                    'indicators': []
                }
            execution_groups[execution_key]['indicators'].append(indicator)
        
        # 第二步：确定所有基础字段（被引用但没有生产者的字段）
        base_fields = set()
        for field in field_references:
            if field not in field_producers:
                base_fields.add(field)
        
        # 确保常见基础字段被包含在内
        common_base_fields = {'open', 'high', 'low', 'close', 'volume'}
        for field in common_base_fields:
            base_fields.add(field)
            
        # 第三步：为所有基础字段创建虚拟指标，并设置为最高优先级
        for field in base_fields:
            base_indicator = f"{field}_0"
            dependent_indicators = field_references.get(field, [])
            
            dependency_graph[base_indicator] = {
                'module': 'base_data',
                'function': 'get_base_data',
                'returns': [field],
                'depends_on': [],
                'dependent_indicators': dependent_indicators.copy(),
                'depends_on_indicators': [],
                'is_base_field': True  # 标记为基础字段指标
            }
        
        # 第四步：构建指标之间的完整依赖关系
        # 特别处理：确保WILLR依赖于close等基础字段
        special_dependencies = {
            'WILLR': ['close', 'high', 'low']
        }
        
        for indicator, info in list(dependency_graph.items()):
            # 处理特殊指标的依赖关系
            indicator_base = indicator.split('_')[0]
            if indicator_base in special_dependencies and 'base_data' not in info['module']:
                for dep_field in special_dependencies[indicator_base]:
                    if dep_field not in info['depends_on']:
                        info['depends_on'].append(dep_field)
            
            # 对于每个依赖字段，找到其生产者并建立依赖关系
            for ref_field in info['depends_on']:
                if ref_field in field_producers:
                    # 字段有生产者，建立指标间的依赖
                    producer = field_producers[ref_field]
                    
                    if producer != indicator:  # 避免自依赖
                        # 添加依赖指标
                        if producer not in info['depends_on_indicators']:
                            info['depends_on_indicators'].append(producer)
                        
                        # 添加被依赖关系
                        if indicator not in dependency_graph[producer]['dependent_indicators']:
                            dependency_graph[producer]['dependent_indicators'].append(indicator)
                else:
                    # 字段是基础字段，建立与虚拟指标的依赖
                    base_indicator = f"{ref_field}_0"
                    
                    if base_indicator in dependency_graph:
                        # 添加依赖指标
                        if base_indicator not in info['depends_on_indicators']:
                            info['depends_on_indicators'].append(base_indicator)
                        
                        # 添加被依赖关系
                        if indicator not in dependency_graph[base_indicator]['dependent_indicators']:
                            dependency_graph[base_indicator]['dependent_indicators'].append(indicator)
        
        # 第五步：拓扑排序，构建计算层级
        # 首先处理基础字段指标，然后是一级指标，再是二级指标
        calculation_levels = []
        
        # 第一层：只处理基础字段指标
        base_indicators = [ind for ind, info in dependency_graph.items() if info['is_base_field']]
        if base_indicators:
            # 按字段名称排序以保持稳定顺序（先处理常见基础字段）
            priority_order = {field: i for i, field in enumerate(['close', 'high', 'low', 'open', 'volume'])}
            base_indicators.sort(key=lambda x: priority_order.get(x.split('_')[0], 999))
            calculation_levels.append(base_indicators)
        
        # 处理剩余指标
        remaining_indicators = {ind for ind in dependency_graph.keys() if not dependency_graph[ind]['is_base_field']}
        processed_indicators = set(base_indicators)
        
        while remaining_indicators:
            # 找出当前层可以计算的指标（所有依赖都已处理）
            current_level = set()
            
            for indicator in list(remaining_indicators):
                dependencies = dependency_graph[indicator]['depends_on_indicators']
                if all(dep in processed_indicators for dep in dependencies):
                    current_level.add(indicator)
            
            # 如果无法找到可以计算的指标但仍有剩余指标，说明存在循环依赖
            if not current_level and remaining_indicators:
                # 寻找依赖最少的指标来打破循环
                min_deps = float('inf')
                min_indicator = next(iter(remaining_indicators))
                
                for indicator in remaining_indicators:
                    unprocessed_deps = [dep for dep in dependency_graph[indicator]['depends_on_indicators'] 
                                        if dep in remaining_indicators]
                    if len(unprocessed_deps) < min_deps:
                        min_deps = len(unprocessed_deps)
                        min_indicator = indicator
                
                print(f"检测到循环依赖，强制打破循环选择指标: {min_indicator}，依赖数: {min_deps}")
                current_level = {min_indicator}
            
            # 将当前层添加到计算层级
            sorted_level = sorted(list(current_level))
            calculation_levels.append(sorted_level)
            processed_indicators.update(current_level)
            remaining_indicators -= current_level
        
        # 第六步：基于代码执行分组构建并行计算组
        parallel_groups = []
        
        # 对每个计算层级，根据相同代码执行进行分组
        for level in calculation_levels:
            level_execution_groups = {}
            
            for indicator in level:
                module_name = dependency_graph[indicator]['module']
                func_name = dependency_graph[indicator]['function']
                # 【2026-12-12 走查 B51】分组键带上指标参数（指标名 = <输出列>_<参数…>_<shift>，取中间的参数段）。
                # 原来：同一层里同一个函数的全部指标并成一组，computeIndicator 对每组只按组内第一个
                # 指标的参数算一遍、把输出列改名成第一个指标，其余变体「未找到预期的列」不产出——
                # RSI_14_0 / VAR_5_0 / VAR_15_0 / VAR_30_0 这类带周期参数的指标一个都落不了盘。
                # 现在同一函数、同一参数的指标仍在一组、只算一次（RSI_14_0 与 RSI_14_1；BBANDS 的
                # UPPER_0 / MIDDLE_0 / LOWER_0 这类多输出列参数相同），参数不同的各自成组。
                # 虚拟基础字段（base_data）没有参数，按原样分组。
                params_key = '' if module_name == 'base_data' else '_'.join(indicator.split('_')[1:-1])
                execution_key = f"{module_name}_{func_name}|{params_key}"
                
                if execution_key not in level_execution_groups:
                    level_execution_groups[execution_key] = []
                level_execution_groups[execution_key].append(indicator)
            
            # 将该层级的执行组添加到并行组
            level_parallel_groups = list(level_execution_groups.values())
            parallel_groups.append(level_parallel_groups)
        
        # 打印调试信息
        # print("\n基础字段:", base_fields)
        # print("\nWILLR和close的生产者:", {k: v for k, v in field_producers.items() if k in ['WILLR', 'close']})
        # print("\n计算层级:")
        # for i, level in enumerate(calculation_levels):
        #     print(f"层级 {i}:", level[:5], "..." if len(level) > 5 else "")
        
        return {
            'dependency_graph': dependency_graph,
            'calculation_levels': calculation_levels,
            'parallel_groups': parallel_groups,
            'execution_groups': execution_groups,
            'base_fields': list(base_fields)
        }


    @lru_cache(None)
    def getIndicatorInfo(indicator_name,market,freq):
        indicator=indicator_name.split('_')
        indicator_filed=indicator[0]
        # 【市场适配】市场专属目录 + _common 通用模块库联合扫描：
        # 纯量价模块(ts_talib/basics/extend 等)放 _common/ 供所有市场共用，
        # cn 特有模块(financial/volumeprice/mix_myfactors)只在本市场目录；
        # 无专属目录的市场(us_stock 等)不再 FileNotFoundError 硬崩。
        _seen = set()
        subfiles = []
        _cands = [INDICATORS_DIR+f"/{market}/x{freq}/", INDICATORS_DIR+f"/_common/x{freq}/"]
        if freq != '1d':
            _cands.append(INDICATORS_DIR + "/_common/x1d/")   # 模块频率无关：1m 按需回退 1d 模块库
        for _p in _cands:
            if os.path.isdir(_p):
                for _f in sorted(os.listdir(_p)):
                    if '__' not in _f and _f.endswith('.py') and _f not in _seen:
                        _seen.add(_f)
                        subfiles.append((_p, _f))
        best, best_len = None, 0      # 【走查 B63】已经找到的最长匹配（字段长度, 结果）；输出列名带下划线时后面可能有更长的
        for _dir, subfile in subfiles:
            if not '__' in subfile:
                indicators=subfile.split('.py')
                indicators=indicators[0]
                function_name=''
                indicator_code=''
                return_fileds=[]
                find=False
                hit_len = 0
                # 【2026-12-12】指标模块是带中文注释的 UTF-8 源码；不带 encoding 时按系统区域设置解码，
                # 在西文 Windows（cp1252）/ 非 UTF-8 区域设置下这里直接 UnicodeDecodeError，所有指标都解析不了。
                with open(_dir+subfile, encoding='utf-8', errors='replace') as filecontent:
                    for line in filecontent:
                        #提取当前函数名
                        if('def ' in line):
                            function_name=line.split('def ')
                            function_name=function_name[1]
                            function_name=function_name.split('(')
                            function_name=function_name[0].strip()
                            indicator_code=line
                        else:
                            indicator_code=indicator_code+"\n"+line
                        left=line.split('=')
                        left=left[0]
                        
                        #pattern = re.compile(r"df\[\'(\w*?)\'\]")   # 查找数字
                        pattern = re.compile(r"\bdf\[\'([A-Za-z0-9_\-]*?)\'\]")  # 查找数字
                        flist = pattern.findall(left)
                        return_fileds=return_fileds+flist

                        # 【2026-12-12 晚 走查 B63】这一行给哪个字段赋值、它是不是本指标的输出列（等于指标名，或者是指标名
                        # 按下划线切开的前缀）：取最长的那个。原来看的是首段 indicator_filed（第一个下划线之前）的文本匹配——
                        # 输出列名自己带下划线时（adj_factor_0 的首段是 adj），前面别的模块里先出现一个只产出 adj 列的函数就会接走它。
                        _hit = max((len(f) for f in flist if indicatorEngine._fieldMatches(indicator_name, f)), default=0)
                        if not _hit and ("df['"+indicator_filed+"_") in left or ("df['"+indicator_filed+"']") in left:
                            _hit = len(indicator_filed)      # 原来的文本匹配（正则的 \b 之外的写法，如 xxx_df['close']），保持不变
                        if _hit:
                            find=True
                            hit_len = max(hit_len, _hit)
                        if 'return ' in  line:
                            if find:
                                # 收集代码中所有出现的字段
                                all_fields_pattern = re.compile(r"\bdf\[\'([A-Za-z0-9_\-]*?)\'\]")
                                all_fields = all_fields_pattern.findall(indicator_code)
                                all_fields = list(set(all_fields))  # 去重
                                
                                # 计算引用的字段（所有字段减去返回的字段）
                                referenced_fields = list(set(all_fields) - set(return_fileds))
                                
                                if hit_len > best_len:
                                    best_len, best = hit_len, (indicators, function_name, indicator_code, return_fileds, referenced_fields)
                                # 输出列之后只剩 shift 位（close_0 / RSI_0 / adj_factor_0 对上了 adj_factor）：不会有更长的输出列名，
                                # 立即返回（与原来的行为一致）；还没对上完整的输出列名（adj_factor_0 只对上了 adj）→
                                # 后面的模块里可能有更长的（adj_factor），接着扫，最后取最长的那个
                                _rest = indicator_name[hit_len:]
                                if _rest == '' or (_rest.startswith('_') and _rest[1:].isdigit()):
                                    return best
                                # 这个函数已经记下：后面的函数各自重新匹配（与没对上的分支一样清掉累计的字段）
                                find = False
                                hit_len = 0
                                indicator_code=''
                                return_fileds=[]
                            else:
                                indicator_code=''
                                return_fileds=[]
                         

        if best is not None:      # 【走查 B63】对上过（只是输出列之后不止 shift 位、扫完了也没找到更长的）
            return best
        print('wrong indicator_name:'+indicator_name)       
        return False, False, False, [], []


    @staticmethod
    def resolveIndicatorList(indicator_list, market, freq):
        """把清单里的指标名分成「解析得到指标函数的」与「解析不到的」（去重、保持原顺序）。

        【2026-12-12 走查 B53】原来解析不到的条目只是各打印一句 wrong indicator_name 就被丢掉；
        一张清单一条都解析不到时（典型：把 alpha 公式清单放进了 indicatorlist/ 目录），指标引擎
        只算那组虚拟基础字段，命令行照样退出码 0、0 产出。"""
        resolved, unresolved = [], []
        seen = set()
        for name in (indicator_list or []):
            name = str(name).strip()
            if not name or name in seen:
                continue
            seen.add(name)
            module_name, func_name = indicatorEngine.getIndicatorInfo(name, market, freq)[:2]
            (resolved if (module_name and func_name) else unresolved).append(name)
        return resolved, unresolved


    def computeIndicatorBatch(market,freq,indicator_list,process_num="auto",start_date="",end_date="",code_list=[]):
        # 【2026-12-12 走查 B53】先分出解析得到 / 解析不到的条目，并返回一份统计（原来没有返回值）。
        # 一条都解析不到时这里不中止（函数式 API 的调用方按返回值自己判断），只提示；
        # 命令行 finhack factor run（taskRunner.runTask）会以退出码 2 结束并给出指引。
        import sys as _sys
        requested = [str(x).strip() for x in (indicator_list or []) if str(x).strip()]
        resolved, unresolved = indicatorEngine.resolveIndicatorList(requested, market, freq)
        if requested and not resolved:
            print(f"【finhack】提示：{len(unresolved)} 条指标一条都解析不到指标函数"
                  f"（前几个：{', '.join(unresolved[:8])}）——只算了引擎自带的基础字段组，没有指标产出。",
                  file=_sys.stderr, flush=True)
        indicator_relation = indicatorEngine.getAllIndicatorRelation(resolved, market, freq)
        parallel_groups=indicator_relation['parallel_groups']
        graph = indicator_relation['dependency_graph']
        skipped_base = False
        for parallel_group in parallel_groups:
            # 【2026-12-12 走查 B52】虚拟基础字段组那一层（close_0 / high_0 / …）：请求的区间内已经是最新就整层跳过，
            # 不再每次把全市场行情加载一遍；缺字段或 pkl 落后于行情（每天第一次运行、新项目……）照原来的方式算。
            if (start_date and parallel_group and not factorManager.skipDisabled()
                    # 【2026-12-12 走查 B66】清单里显式列出的基础字段组（amount_0 / adj_factor_0 / vwap_0 …）同样适用：
                    # 它们与虚拟基础字段组是同一件事，原来只有虚拟的那一层会跳过
                    and (all(graph[i]['is_base_field'] for i in [x for g in parallel_group for x in g])
                         or indicatorEngine._isBaseGroup([x for g in parallel_group for x in g]))
                    and factorManager.baseFieldsUpToDate([x for g in parallel_group for x in g], market, freq, start_date, end_date)):
                _names = sorted({str(x).rsplit('_', 1)[0] for x in [i for g in parallel_group for i in g]})
                print(f"基础字段（{', '.join(_names)}）在 {start_date} ~ {end_date or 'now'} 已是最新，跳过重算", flush=True)
                skipped_base = True
                continue
            indicatorEngine.computeIndicatorByLevelGroup(market, freq,parallel_group,process_num, start_date, end_date, code_list)
        return {'requested': len(requested), 'resolved': len(resolved), 'unresolved': unresolved,
                'levels': len(parallel_groups), 'base_fields_skipped': skipped_base}

    
    #根据批量计算当前层级组下的指标
    def computeIndicatorByLevelGroup(market, freq , parallel_group, process_num="auto", start_date="20200101",end_date="20201231",code_list=[]):
        print('计算指标组:', parallel_group)
        
        # 确定进程数量
        if process_num == "auto":
            # 【走查 B23 2026-12-14】原来取「核数 - 1」（32 核机器上 31 个进程、每个都装一份全市场帧），内存峰值无人约束；
            # 统一用 baseFields.default_process_num（2～8）并按可用内存封顶
            process_num = indicatorEngine._auto_process_num()
        else:
            # 如果指定了进程数，确保它是整数
            process_num = int(process_num)
        
        print(f"使用进程数: {process_num}")
        
        # 使用进程池执行指标计算
        with ProcessPoolExecutor(max_workers=process_num) as executor:
            futures = []
            
            # 为每个指标组提交计算任务
            for indicator_group in parallel_group:
                future = executor.submit(
                    indicatorEngine.computeIndicator,
                    market,
                    freq,
                    indicator_group,
                    1,  # 在子进程中只用单进程执行
                    start_date,
                    end_date,
                    code_list
                )
                futures.append(future)
            
            # 等待所有任务完成
            wait(futures, return_when=ALL_COMPLETED)
            
            # 检查任务是否有异常
            for future in futures:
                try:
                    future.result()  # 获取结果，如果有异常会引发
                except Exception as e:
                    print(f"指标计算出错: {str(e)}")
                    traceback.print_exc()
        
        print(f"指标组计算完成")

    # ---------------------------------------------------------------- B106：时序指标输入里的缺失值
    @staticmethod
    def nanRateMax():
        """时序指标输入里允许的最大缺失率：输出区间内「本指标用到的输入列」任一为 NaN / ±inf 的 bar 占比，超过就告警并拒绝入库。

        默认 0.30（2026-12-14 用户裁决：低于 30% 正常入库，高于 30% 告警后拒绝）；环境变量 FINHACK_INDICATOR_NAN_RATE_MAX
        可改（0 = 有一根缺失就拒绝；1 = 从不拒绝），不在 0～1 之间按边界取，写得不合法用默认值。"""
        raw = (os.environ.get('FINHACK_INDICATOR_NAN_RATE_MAX') or '').strip()
        try:
            v = float(raw) if raw else 0.30
        except ValueError:
            v = 0.30
        return min(1.0, max(0.0, v))

    @staticmethod
    def _numericFrame(code_df, need):
        """need 各列转成浮点帧（转不了的算缺失）；need 为空 → 没有列（调用方据此不做判断，不拿不相干的列去算缺失率）。"""
        cols = [c for c in (need or []) if c in code_df.columns]
        return code_df[cols].apply(pd.to_numeric, errors='coerce').astype(float), cols

    @staticmethod
    def _missingMask(code_df, need):
        """每个 bar 是否「缺失」：need 各列里任一为 NaN / ±inf（TA-Lib 把 inf 与 NaN 同样处理）。"""
        if code_df.empty:
            return pd.Series(False, index=code_df.index)
        frame, cols = indicatorEngine._numericFrame(code_df, need)
        if not cols:
            return pd.Series(False, index=code_df.index)
        return ~np.isfinite(frame.to_numpy(dtype=float)).all(axis=1)

    @staticmethod
    def _nanRate(code_df, need, range_start, range_end):
        """输出区间内的缺失率 → (缺失率, 缺失 bar 数, 区间内 bar 数)。

        区间 = bar 的时间落在 range_start ～ range_end（含两端；'YYYYMMDD' 或能被 to_datetime 解析的写法）。
        时间对不上（索引不是时间、时区不一致……）就按整个加载窗口算，不让判断本身出错。"""
        mask = indicatorEngine._missingMask(code_df, need)
        window = mask
        if not code_df.empty:
            try:
                times = pd.to_datetime(code_df.index)
                if getattr(times, 'tz', None) is not None:
                    times = times.tz_localize(None)
                start = pd.to_datetime(str(range_start)[:8])
                end = pd.to_datetime(str(range_end)[:8]) + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
                in_win = (times >= start) & (times <= end)
                window = mask[np.asarray(in_win)]
            except Exception:  # noqa: BLE001 —— 对不上时间就按整个窗口
                window = mask
        n = int(len(window))
        k = int(np.asarray(window, dtype=bool).sum())
        return (k / n if n else 0.0), k, n

    @staticmethod
    def _dropMissing(code_df, need):
        """去掉 need 各列里任一为 NaN / ±inf 的 bar（等价于那几根没行情）。"""
        return code_df[~indicatorEngine._missingMask(code_df, need)]

    @staticmethod
    def _declaredInputs(func, representative):
        """指标函数用 @factor_node(inputs=…) 声明的输入列；没声明、求不出来 → []。

        【12-14 生产预检发现】引擎按「函数体里直接读 df['列']」解析输入列，像 extend.PPSR 那样先拼子帧再算的函数解析出来是空的；
        这时缺失率不能退到「全部列」——帧里不相干的列（amount 等）有一根 NaN 就会把整组指标的 bar 剔掉、甚至把新股整只拒绝
        （生产上 PPSR 组 5,639 只全部「剔除 1 根」、920113.BJ 被拒）。先看函数自己的声明。"""
        decl = getattr(func, '__factor_node__', None)
        inp = getattr(decl, 'inputs', None)
        if not callable(inp):
            return []
        try:
            v = inp(str(representative).split('_')[:-1])
        except Exception:  # noqa: BLE001 —— 声明写得不对就当没声明
            return []
        return [str(x) for x in (v or [])]

    @staticmethod
    def _needColumns(func, representative, referenced_fields, code_df):
        """缺失率该看哪些列：解析出的输入列 → 函数声明的输入列 → 帧里有的行情列（开 / 高 / 低 / 收 / 量）；都定不了 → []（不做判断）。"""
        cols = [c for c in (referenced_fields or []) if c in code_df.columns]
        if not cols and not referenced_fields:
            cols = [c for c in indicatorEngine._declaredInputs(func, representative) if c in code_df.columns]
        if not cols and not referenced_fields:
            cols = [c for c in ('open', 'high', 'low', 'close', 'volume') if c in code_df.columns]
        return cols

    @staticmethod
    def _declaredLookback(func, representative):
        """指标函数用 @factor_node(lookback=…) 声明的预热长度（根数）；没声明、读不出、或不是正整数 → None。

        representative 是组内第一个指标名（<函数>_<参数…>_<shift>），声明的 lookback 按它的参数求值。"""
        decl = getattr(func, '__factor_node__', None)
        lb = getattr(decl, 'lookback', None)
        if not callable(lb):
            return None
        try:
            v = int(lb(str(representative).split('_')[:-1]))
        except Exception:  # noqa: BLE001 —— 声明写得不对就当没声明
            return None
        return v if v > 0 else None

    @staticmethod
    def extendStartForLookback(start_date, lookback_bars, freq):
        """日线：把加载起点再提前，保证区间起点之前至少有 lookback_bars 根的预热数据。

        【2026-12-12 走查 B54】引擎按年切区间、加载起点只提前一年（约 244 根）。TA-Lib 的多重重叠指标热身更长：
        T3(90) 要 6×(90-1)=534 根，一年的窗口算出来整年是空；TEMA / ADXR / TRIX 要 267~268 根，每年开头约 25 根是空。
        现在按指标自己声明的 lookback 再往前加载：一根日线按 1.6 个日历日估（含长假），另加 15 天余量；
        需要的不超过一年（原窗口）时保持原样；其它频率不做（保持原窗口）。
        start_date 传的是 adjustStartDateByFreq 已经提前过一年的日期，这里只在「需要的预热超过一年」时再往前。"""
        f = str(freq).lower()
        if 'd' not in f or any(c in f for c in 'whms'):      # 只处理日线（1d / d）；周 / 时 / 分 / 秒保持原窗口
            return start_date
        days = int(lookback_bars) * 1.6 + 15
        if days <= 366:
            return start_date
        try:
            dt = datetime.datetime.strptime(str(start_date)[:8], '%Y%m%d')
        except Exception:  # noqa: BLE001 —— 日期写法不对就保持原样
            return start_date
        return (dt - datetime.timedelta(days=days - 366)).strftime('%Y%m%d')

    @staticmethod
    def _fieldMatches(name, field):
        """字段 field 是不是指标名 name 的输出列：等于指标名（close），或者是指标名按下划线切开的前缀（RSI ← RSI_14_0）。"""
        name, field = str(name), str(field)
        return name == field or name.startswith(field + '_')

    @staticmethod
    def outputColumn(indicator_name, return_fields):
        """指标名 <输出列>_<参数…>_<shift> 里的「输出列」：函数写出的字段（return_fields）里，等于指标名、或者是指标名
        按下划线切开的前缀的最长一个；一个都对不上返回 None。

        【2026-12-12 晚 走查 B63】原来直接取第一个下划线之前的那一段。输出列名自己带下划线时（基础字段组的 adj_factor_0）
        切出来是 adj，在计算结果里找不到这一列，整组结果被丢弃——adj_factor_0.pkl 一个都没有，而基础字段组每天照旧
        把全市场算一遍（生产 nightly 日志里每晚一条「计算结果中未找到预期的列: adj」）。"""
        name = str(indicator_name)
        best = None
        for field in (return_fields or []):
            field = str(field)
            if indicatorEngine._fieldMatches(name, field) and (best is None or len(field) > len(best)):
                best = field
        return best

    @staticmethod
    def _nameParts(indicator_name, return_fields):
        """指标名拆成 (输出列, 参数表 p, shift 位)。p[0] 是输出列名、p[1] 起是参数——时序 / 横截面函数按这个约定取参数
        （模板里的 _n(p, 1, 90)）。输出列名不带下划线时与原来的 representative.split('_')[:-1] 完全相同；
        对不上任何输出列时退回按第一个下划线切（之后照旧报「计算结果中未找到预期的列」）。"""
        name = str(indicator_name)
        col = indicatorEngine.outputColumn(name, return_fields) or name.split('_')[0]
        if name == col:
            return col, [col], '0'
        rest = name[len(col) + 1:].split('_')
        return col, [col] + rest[:-1], rest[-1]

    BASE_FIELD_NAMES = ('open', 'high', 'low', 'close', 'volume', 'amount', 'adj_factor', 'vwap', 'returns')

    @staticmethod
    def _isBaseGroup(indicator_list):
        """一组指标是不是「基础字段组」（close_0 / high_0 / close_hfq_0 …）：它们只读行情，不依赖市场基本面数据源。
        【2026-12-12 走查 B57】mix 模块的「暂不支持 cn_stock / cn_fund 以外的市场」拦截对它们不适用。
        【B130 2026-12-24】名单与 _looks_like_base_field 用同一个判断（原来这里只认上面那份元组，*_hfq 不算）。"""
        return bool(indicator_list) and all(
            str(x).endswith('_0') and indicatorEngine._looks_like_base_field(str(x)[:-2]) for x in indicator_list)

    def computeIndicator(market, freq, indicator_list, process_num="auto", start_date="", end_date="", code_list=[], save=True):
        """
        计算指标，支持按时间分块计算
        
        参数:
            market: 市场类型，如 'cn_stock'
            freq: 频率，如 '1d', '1m', '1s' 等
            indicator_list: 需要计算的指标列表
            process_num: 进程数量，默认为 'auto'（自动确定）
            start_date: 开始日期，格式为 'YYYYMMDD'
            end_date: 结束日期，格式为 'YYYYMMDD'，如果为 'now' 则使用当前日期
            code_list: 股票代码列表，为 None 则处理所有股票
            save: 是否保存计算结果
        """
        # 理论上不应该出现空的指标列表，但为了安全起见，还是加上判断
        if not indicator_list:
            Log.logger.warning("指标列表为空，无需计算")
            return
        _ondemand_results = []   # 【按需模式】收集各区间结果
            
        try:
            Log.logger.info(f"开始计算指标: {indicator_list}")
            Log.logger.info(f"计算参数 - market: {market}, freq: {freq}, start_date: {start_date}, end_date: {end_date}")
            
            # 处理 end_date 为 'now' 的情况
            if end_date == 'now':
                end_date = datetime.datetime.now().strftime("%Y%m%d")
                Log.logger.debug(f"end_date调整为当前日期: {end_date}")
                
            # 1. 获取指标的计算函数和依赖关系
            # 【2026-12-12 走查 B51】参数以组内第一个指标为准，单独用 representative 保存：原来下面几处循环
            # （非最后区间的「已存在」检查、结果改名）也拿 indicator 当循环变量，循环结束后它变成组内最后一个
            # 指标——于是最后一个区间（日增量就是当年这一段）实际按「最后一个指标的参数」算、却挂上第一个指标的名字。
            representative = str(indicator_list[0])  # 取第一个指标作为代表
            Log.logger.debug(f"分析指标信息，代表指标: {representative}")
            
            module_name, func_name, indicator_code, return_fields, referenced_fields = indicatorEngine.getIndicatorInfo(representative, market, freq)

            if not module_name or not func_name:
                if indicatorEngine._looks_like_base_field(representative):
                    # 【走查 B22 2026-12-14】close_0 / open_0 这类基础字段本来就不是指标模块里的函数——
                    # 基础字段由 factor init 入库，这里是按级别分组时对它做的一次「找指标信息」探测，
                    # 原来每个基础字段名都记一条 ERROR（刷屏），实际是预期内的「不是指标」
                    Log.logger.debug(f"{representative} 是基础字段名，不在指标模块里（预期内，不按错误处理）")
                else:
                    Log.logger.error(f"无法获取指标信息: {representative}")
                    Log.logger.error(f"module_name: {module_name}, func_name: {func_name}")
                return
                
            Log.logger.info(f"指标计算信息 - 模块: {module_name}, 函数: {func_name}")
            Log.logger.info(f"返回字段: {return_fields}")
            Log.logger.info(f"依赖字段: {referenced_fields}")
            
            # 2. 加载指标计算函数
            try:
                # 定义文件路径（【市场适配】市场专属优先，缺失回退 _common 通用库；1m 回退 _common/x1d）
                file_path = f"{INDICATORS_DIR}/{market}/x{freq}/{module_name}.py"
                for _fb in (f"{INDICATORS_DIR}/_common/x{freq}/{module_name}.py",
                            f"{INDICATORS_DIR}/_common/x1d/{module_name}.py"):
                    if not os.path.exists(file_path) and os.path.exists(_fb):
                        file_path = _fb
                Log.logger.debug(f"尝试加载指标模块文件: {file_path}")
                
                # 使用importlib.util更精确地加载模块
                import importlib.util
                spec = importlib.util.spec_from_file_location(module_name, file_path)
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
                
                # 获取计算函数
                func = getattr(module, func_name, None)
                
                if func is None:
                    Log.logger.error(f"无法找到指标函数: {func_name} 在模块 {module_name}")
                    return
                    
                Log.logger.debug(f"成功加载指标函数: {func_name}")
            except Exception as e:
                Log.logger.error(f"加载指标模块或函数失败: {str(e)}")
                Log.logger.error(f"文件路径: {file_path}")
                traceback.print_exc()
                return

            # 【2026-12-12 走查 B54】指标函数声明的预热长度（@factor_node(lookback=…)，单位：根数）；没声明 → None
            lookback_bars = indicatorEngine._declaredLookback(func, representative)
            if lookback_bars:
                Log.logger.info(f"指标声明的预热长度: {lookback_bars} 根")

            # 3. 确定模块类型
            module_type = module_name.split('_')[0]  # mix, ts, cs等
            if module_type == 'basics':
                module_type = 'ts'  # basics.py 的 vwap/returns 是 ts 类型（单 code 时序）
            if module_type == 'extend':
                # extend.py（PPSR 支撑阻力族/EMO 等）为逐票时序计算；2026-11-01 前落入
                # 「未知指标类型」else 分支——us 链 890 次 ERROR、8 个名单指标
                # （EMO_0/PPSR_0/PPR1-3_0/PPS1-3_0）全灭却 rc=0 收链（P0-0.3）。
                module_type = 'ts'
            if module_name in ('financial', 'volumeprice', 'member'):
                # 无 mix_ 前缀的整帧 DB 对齐模块（AStock 财务/资金流/涨跌停）——2026-11-01
                # 入库时实证落入「未知指标类型: financial」；按 mix 语义执行（E1 验证）。
                module_type = 'mix'
            Log.logger.info(f"指标模块类型: {module_type}")
            # 【市场适配】mix 型依赖市场基本面数据源(如 AStock 对齐财务/资金流)，
            # 当前仅 cn_stock 有数据源——其他市场明确失败而非静默空产出
            if module_type == "mix" and market not in ('cn_stock', 'cn_fund') and not indicatorEngine._isBaseGroup(indicator_list):
                Log.logger.error(
                    f"mix 模块 {module_name} 依赖市场基本面数据源，暂不支持 {market}"
                    f"（当前仅 cn_stock/cn_fund 接入 AStock）——跳过该指标组")
                return None
            
            # 4. 使用timeSplit进行时间拆分
            time_ranges = factorManager.timeSplit(start_date, end_date, freq)
            Log.logger.info(f"时间范围拆分为 {len(time_ranges)} 个区间: {time_ranges}")
            
            # 遍历时间区间
            for i, (range_start, range_end) in enumerate(time_ranges):
                Log.logger.info(f"处理时间区间 [{i+1}/{len(time_ranges)}]: {range_start} - {range_end}")
                
                # 判断当前是否为最后一个time_ranges元素
                is_last_range = (i == len(time_ranges) - 1)
                
                # 如果不是最后一个区间，检查因子是否已存在
                # 【2026-12-12 走查 B59】最后一个区间原来不管存不存在都要重算（「可能来了新数据」）；
                # 现在库里的 pkl 已经不旧于输入字段时也跳过：同一个项目当天再跑一次不再白算一遍，
                # 非交易日（行情没有新 bar）的日更任务也不再整批重写。按需计算（save=False）永不跳过；
                # FINHACK_FACTOR_FORCE=1 时两个区间的跳过都关闭（见 factorManager.skipDisabled）。
                if not is_last_range and not factorManager.skipDisabled():
                    should_skip = True
                    for _need in indicator_list:
                        factor_info = factorManager.inspectFactor(_need, market=market, freq=freq,start_date=range_start, end_date=range_end,only_exists=True)
                        if not (factor_info or {}).get("exists"):
                            should_skip = False
                            Log.logger.debug(f"因子 {_need} 在时间区间 {range_start}-{range_end} 不存在，需要计算")
                            break
                        else:
                            Log.logger.debug(f"因子 {_need} 在时间区间 {range_start}-{range_end} 已存在")
                    
                    if should_skip:
                        Log.logger.info(f"时间区间 {range_start} - {range_end} 的所有因子已存在，跳过计算")
                        continue
                elif (save and referenced_fields and not factorManager.skipDisabled()
                      and factorManager.factorFilesUpToDate(indicator_list, referenced_fields, market, freq,
                                                            range_start, range_end, code_list=code_list)):
                    Log.logger.info(f"时间区间 {range_start} - {range_end} 的指标 {indicator_list} 已不旧于输入字段，跳过计算")
                    continue
                
                # 加载该时间区间的依赖字段数据
                # 根据频率调整起始日期，确保有足够的历史数据用于计算
                adjusted_start_date = factorManager.adjustStartDateByFreq(range_start, freq)
                # 【2026-12-12 走查 B54】指标声明的预热长度超过一年的窗口时，再往前加载（否则 T3 这类指标整年是空）
                if lookback_bars:
                    _extended = indicatorEngine.extendStartForLookback(adjusted_start_date, lookback_bars, freq)
                    if _extended != adjusted_start_date:
                        Log.logger.info(f"按指标预热长度（{lookback_bars} 根）再向前加载 - {adjusted_start_date} → {_extended}")
                        adjusted_start_date = _extended
                Log.logger.info(f"调整计算窗口 - 原始: {range_start}, 调整后: {adjusted_start_date}")

                Log.logger.info(f"开始加载依赖数据 - 字段: {referenced_fields}")
                # mix 模块（如 mix_myfactors.basic）依赖字段常为空——它们从 DB 取数，
                # 但函数内部需要以行情 (time,code) 帧为对齐基准（alignStockFactors）。
                # 空依赖时加载 OHLCV 作为基准帧，而不是喂空帧（否则对齐结果恒空、静默无产出）。
                load_fields = referenced_fields if referenced_fields else (
                    ['open', 'high', 'low', 'close', 'volume', 'amount'] if module_type == 'mix' else [])
                # 【数据源抽象】优先因子库(1d 入库口径)；空则 get_klines 直读+单位统一
                # (1m 按需/未入库市场主路径)——详见 _load_inputs
                for df_ref in indicatorEngine._load_inputs(
                        load_fields, module_type, code_list, market, freq,
                        adjusted_start_date, range_end):

                    if df_ref.empty:
                        if module_type != "mix":
                            Log.logger.warning(f"时间区间 {range_start} - {range_end} 无数据，跳过计算")
                            continue
                        else:
                            Log.logger.info("mix模块类型，为空数据添加占位符")
                            df_ref['placeholder'] = 0
                            
                    Log.logger.info(f"成功加载数据 - 数据量: {len(df_ref)}, 列数: {len(df_ref.columns)}")
                    Log.logger.debug(f"数据列名: {list(df_ref.columns)}")
                    Log.logger.debug(f"数据索引信息: {df_ref.index.names if hasattr(df_ref.index, 'names') else 'Simple Index'}")
                    
                    # 显示数据结构的样本
                    if len(df_ref) > 0:
                        Log.logger.debug(f"数据样本:\n{df_ref.head()}")
                    
                    # 根据模块类型计算指标
                    result_df = None
    
                    if module_type == "mix":
                        Log.logger.info("执行mix类型指标计算")
                        # 【2026-12-12 走查 B57】mix 函数的参数追加市场与频率（p[2] / p[3]）：基础字段组原来写死 cn_stock，
                        # 其它市场一律「暂不支持」。只用到 p[0] / p[1] 的 mix 模块不受影响。
                        try:
                            result_df = func(df_ref, [range_start, range_end, market, freq])
                            Log.logger.info(f"mix指标计算完成，结果数据量: {len(result_df) if result_df is not None else 0}")
                        except Exception as e:
                            Log.logger.error(f"mix指标计算失败: {str(e)}")
                            Log.logger.error(f"函数: {func_name}, 参数: df_ref({len(df_ref)} rows), [{range_start}, {range_end}]")
                            traceback.print_exc()
                            
                    elif module_type == "ts":
                        Log.logger.info("执行时间序列(ts)类型指标计算")
                        # 时间序列因子，对每个股票代码分别计算
                        if code_list:
                            stocks = code_list
                            Log.logger.debug(f"使用指定的股票代码列表: {len(stocks)} 只股票")
                        else:
                            # 检查df_ref是否为MultiIndex
                            if isinstance(df_ref.index, pd.MultiIndex) and 'code' in df_ref.index.names:
                                stocks = df_ref.index.get_level_values('code').unique().tolist()
                                Log.logger.debug(f"从MultiIndex中获取股票代码: {len(stocks)} 只股票")
                            else:
                                # 如果不是MultiIndex或没有code级别，检查是否有code列
                                if 'code' in df_ref.columns:
                                    stocks = df_ref['code'].unique().tolist()
                                    Log.logger.debug(f"从code列中获取股票代码: {len(stocks)} 只股票")
                                else:
                                    Log.logger.error("无法从df_ref中获取股票代码列表，数据结构不符合预期")
                                    Log.logger.error(f"索引名称: {df_ref.index.names}")
                                    Log.logger.error(f"列名: {list(df_ref.columns)}")
                                    stocks = []
                            
                        Log.logger.info(f"准备计算 {len(stocks)} 只股票的时间序列指标")
                        if len(stocks) > 0:
                            Log.logger.debug(f"股票代码样本: {stocks[:5]}{'...' if len(stocks) > 5 else ''}")
                            
                        code_results = []
                        rejected = []          # 【2026-12-14 走查 B106】输入缺失比例超过门槛、被拒绝入库的股票
                        params = indicatorEngine._nameParts(representative, return_fields)[1]   # 【走查 B63】p[0] 是完整的输出列名
                        Log.logger.debug(f"指标参数: {params}")
    
                        for idx, code in enumerate(stocks):
                            Log.logger.debug(f"计算股票 [{idx+1}/{len(stocks)}]: {code}")
                            try:
                                code_df = df_ref.xs(code, level='code')
                                Log.logger.debug(f"股票 {code} 数据量: {len(code_df)}, 列数: {len(code_df.columns)}")
                                Log.logger.debug(f"股票 {code} 可用列: {list(code_df.columns)}")
                                
                                if not code_df.empty:
                                    # 创建DataFrame的副本而非引用，避免SettingWithCopyWarning
                                    code_df_copy = code_df.copy()
                                    
                                    # 检查必需的列是否存在
                                    missing_columns = [col for col in referenced_fields if col not in code_df_copy.columns]
                                    if missing_columns:
                                        Log.logger.warning(f"股票 {code} 缺少必需的列: {missing_columns}")
                                        Log.logger.warning(f"可用的列: {list(code_df_copy.columns)}")
                                        continue
                                    
                                    # 【2026-12-14 走查 B106】输入里的缺失值（NaN / ±inf）：TA-Lib 0.8 起不再「之后全 NaN」，而是给常数
                                    # （RSI 从缺失那一根起恒为 50、ADX 冻结、STOCHRSI 100 → 0），直接喂进去落库的是看不出来的坏值。
                                    # 按缺失率处理：输出区间内「本指标用到的输入列」缺失的 bar 超过 nanRateMax()（默认 30%）→ 告警并拒绝
                                    # （不算、不落库）；不超过 → 把缺失的 bar 剔除后再算（等价于那几根没行情），结果照常落库。
                                    # 解析不出输入列的函数（先拼子帧再算的 PPSR 这类）→ 用函数声明的输入列，再不行用帧里的行情列；
                                    # 都定不了就是 []：这种情况不做缺失率判断（宁可不算这个率，也不拿不相干的列去剔除 / 拒绝）
                                    need_cols = indicatorEngine._needColumns(func, representative, referenced_fields, code_df_copy)
                                    _max_rate = indicatorEngine.nanRateMax()
                                    _rate, _n_bad, _n_win = indicatorEngine._nanRate(code_df_copy, need_cols, range_start, range_end)
                                    if _rate > _max_rate:
                                        Log.logger.warning(f"股票 {code} 指标 {indicator_list} 输入缺失比例 {_rate:.1%}"
                                                           f"（输出区间 {_n_win} 根里 {_n_bad} 根的 {need_cols} 是 NaN / inf）"
                                                           f"超过 {_max_rate:.0%}，拒绝入库")
                                        rejected.append(code)
                                        continue
                                    _mask_all = indicatorEngine._missingMask(code_df_copy, need_cols)   # 整个加载窗口（含预热段）
                                    if _n_bad or bool(_mask_all.any()):
                                        _kept = indicatorEngine._dropMissing(code_df_copy, need_cols)
                                        _n_drop = len(code_df_copy) - len(_kept)
                                        if _n_drop:
                                            Log.logger.info(f"股票 {code} 指标 {indicator_list} 输入有 {_n_drop} 根缺失 bar（NaN / inf；"
                                                            f"输出区间 {_n_win} 根里 {_n_bad} 根，缺失率 {_rate:.1%}，不超过 {_max_rate:.0%}），已剔除后计算")
                                            code_df_copy = _kept
                                            if code_df_copy.empty:
                                                Log.logger.warning(f"股票 {code} 剔除缺失 bar 后没有数据，跳过计算")
                                                continue
                                    
                                    Log.logger.debug(f"调用指标函数 {func_name} 计算股票 {code}")
                                    code_result = func(code_df_copy, params)
                                    
                                    if code_result is not None and not code_result.empty:
                                        code_result['code'] = code
                                        code_results.append(code_result)
                                        Log.logger.debug(f"股票 {code} 计算成功，结果数据量: {len(code_result)}")
                                    else:
                                        Log.logger.warning(f"股票 {code} 计算结果为空")
                                else:
                                    Log.logger.warning(f"股票 {code} 的数据为空，跳过计算")
                                    
                            except Exception as e:
                                Log.logger.error(f"计算股票 {code} 的时间序列指标失败: {str(e)}")
                                Log.logger.error(f"指标: {indicator_list}, 函数: {func_name}")
                                Log.logger.error(f"股票 {code} 数据结构:")
                                if 'code_df' in locals():
                                    Log.logger.error(f"  - 数据量: {len(code_df)}")
                                    Log.logger.error(f"  - 列名: {list(code_df.columns)}")
                                    Log.logger.error(f"  - 索引: {code_df.index.names if hasattr(code_df.index, 'names') else 'Simple Index'}")
                                    Log.logger.error(f"  - 数据类型: {code_df.dtypes.to_dict()}")
                                    if len(code_df) > 0:
                                        Log.logger.error(f"  - 样本数据:\n{code_df.head(3)}")
                                Log.logger.error(f"参数: {params}")
                                traceback.print_exc()
                            
                        if rejected:
                            # 【走查 B106】一组算完给一行汇总（告警）：拒绝了几只——只靠逐只的 WARNING，全市场跑起来看不出规模
                            Log.logger.warning(f"指标 {indicator_list} 区间 {range_start} - {range_end}：{len(rejected)} 只股票输入缺失比例"
                                               f"超过 {indicatorEngine.nanRateMax():.0%}，已拒绝入库（不算、不落库）"
                                               f"——{', '.join(str(c) for c in rejected[:10])}{'…' if len(rejected) > 10 else ''}")

                        if code_results:
                            result_df = pd.concat(code_results)
                            Log.logger.info(f"时间序列指标计算完成，成功计算 {len(code_results)} 只股票，总数据量: {len(result_df)}")
                        else:
                            Log.logger.warning("时间序列指标计算完成，但没有任何股票计算成功")
                            
                    elif module_type == "cs":
                        Log.logger.info("执行横截面(cs)类型指标计算")
                        # 横截面因子，对每个交易日分别计算
                        dates = df_ref.index.get_level_values('time').unique().tolist()
                        Log.logger.info(f"准备计算 {len(dates)} 个交易日的横截面指标")
                            
                        date_results = []
                        params = indicatorEngine._nameParts(representative, return_fields)[1]   # 【走查 B63】p[0] 是完整的输出列名
                        Log.logger.debug(f"指标参数: {params}")
                        
                        for idx, date in enumerate(dates):
                            Log.logger.debug(f"计算日期 [{idx+1}/{len(dates)}]: {date}")
                            try:
                                date_df = df_ref.xs(date, level='time')
                                if not date_df.empty:
                                    date_result = func(date_df, params)
                                    if date_result is not None and not date_result.empty:
                                        date_result['time'] = date
                                        date_results.append(date_result)
                                        Log.logger.debug(f"日期 {date} 计算成功，结果数据量: {len(date_result)}")
                                else:
                                    Log.logger.warning(f"日期 {date} 的数据为空，跳过计算")
                            except Exception as e:
                                Log.logger.error(f"计算日期 {date} 的横截面指标失败: {str(e)}")
                                Log.logger.error(f"指标: {indicator_list}, 函数: {func_name}, 参数: {params}")
                                traceback.print_exc()
                            
                        if date_results:
                            result_df = pd.concat(date_results)
                            Log.logger.info(f"横截面指标计算完成，成功计算 {len(date_results)} 个交易日，总数据量: {len(result_df)}")
                        else:
                            Log.logger.warning("横截面指标计算完成，但没有任何交易日计算成功")
                    else:
                        Log.logger.error(f"未知指标类型: {module_type}")
                        
                    # 处理指标结果 - 重命名和 shift
                    if result_df is not None and not result_df.empty:
                        Log.logger.info("开始处理指标计算结果")
                        Log.logger.debug(f"原始结果列名: {list(result_df.columns)}")
                        
                        # 处理每个指标的重命名和 shift
                        # 【2026-12-12 走查 B51】同一组里可能有多个指标共用这一次函数输出（同函数、同参数、
                        # 只是 shift 位不同，如 RSI_14_0 与 RSI_14_1）。第一个指标把原始输出列改名成自己的
                        # 指标名，之后的指标要从「改名前的原始列」取值再各自 shift——所以先留一份原始列。
                        raw_columns = {}
                        for indicator in indicator_list:
                            parts = indicator.split('_')
                            # 【2026-12-12 晚 走查 B63】输出列 = 函数写出的字段里最长的那个前缀（原来取第一个下划线之前的一段：
                            # adj_factor_0 取到 adj，计算结果里找不到这一列，整组结果被丢弃）；指标名按输出列重新拆开，
                            # parts[0] 是完整的输出列名，之后的后缀与 shift 位照旧按 parts 取
                            factor_name = indicatorEngine.outputColumn(indicator, return_fields) or parts[0]
                            if len(str(indicator)) > len(factor_name):
                                parts = [factor_name] + str(indicator)[len(factor_name) + 1:].split('_')
                            
                            if factor_name in result_df.columns:
                                # 留一份副本：后面给这列做 shift 是整列替换，不能让副本跟着变
                                raw_columns.setdefault(factor_name, result_df[factor_name].copy())
                                # 确定后缀
                                suffix = '_'.join(parts[1:]) if len(parts) > 1 else '0'
                                new_column_name = f"{factor_name}_{suffix}"
                                
                                Log.logger.debug(f"重命名列: {factor_name} -> {new_column_name}")
                                result_df.rename(columns={factor_name: new_column_name}, inplace=True)
                            elif factor_name in raw_columns:
                                # 确定后缀
                                suffix = '_'.join(parts[1:]) if len(parts) > 1 else '0'
                                new_column_name = f"{factor_name}_{suffix}"

                                Log.logger.debug(f"复用同组已算出的列: {factor_name} -> {new_column_name}")
                                result_df[new_column_name] = raw_columns[factor_name]
                            else:
                                Log.logger.warning(f"计算结果中未找到预期的列: {factor_name}")
                                Log.logger.warning(f"可用的列: {list(result_df.columns)}")
                                continue
                            
                            # 检查是否需要shift
                            if len(parts) > 1 and parts[-1] != '0':
                                shift_value = int(parts[-1])
                                Log.logger.debug(f"对列 {new_column_name} 执行shift操作，偏移量: {shift_value}")
                                # 【修复】按 code 分组 shift：原全表整体 shift 会把上一只票的
                                # 尾部值串进下一只票开头(跨票污染)——多票 concat 后必须分组。
                                result_df[new_column_name] = result_df.groupby('code')[new_column_name].shift(shift_value)
                        
                        Log.logger.info(f"结果处理完成，最终列名: {list(result_df.columns)}")
                        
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
                                        Log.logger.debug("成功将时间索引转换为datetime类型")
                                    except Exception as e:
                                        Log.logger.error(f"无法将时间索引转换为datetime: {str(e)}")
                                        Log.logger.error("跳过日期过滤，使用原始数据")
                                        raise
                                
                                # 统一时区处理
                                # 1. 先判断times是否有时区信息
                                has_tz = False
                                if hasattr(times, 'tz') and times.tz is not None:
                                    has_tz = True
                                    tz_info = times.tz
                                    Log.logger.debug(f"检测到时区信息: {tz_info}")
                                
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
                                    Log.logger.warning(f"日期过滤后没有符合范围 {current_start_date} - {current_end_date} 的数据")
                                    Log.logger.warning(f"时间范围: {start_datetime} - {end_datetime}")
                                    Log.logger.warning(f"样本时间: {times.iloc[0] if hasattr(times, 'iloc') else times[0]}")
                                else:
                                    Log.logger.info(f"日期过滤: {len(result_df)} -> {len(filtered_df)} 条记录")
                                    result_df = filtered_df
                            except Exception as e:
                                Log.logger.error(f"日期过滤过程出错: {str(e)}")
                                Log.logger.error(f"当前处理区间: {current_start_date} - {current_end_date}")
                                if 'times' in locals():
                                    Log.logger.error(f"时间数据类型: {type(times)}")
                                    Log.logger.error(f"时区信息: {getattr(times, 'tz', None)}")
                                    if len(times) > 0:
                                        Log.logger.error(f"样本时间: {times.iloc[0] if hasattr(times, 'iloc') else times[0]}")
                                Log.logger.error("跳过日期过滤，使用原始数据")
                                traceback.print_exc()
                        
                        # 整理索引结构
                        if 'time' in result_df.columns:
                            result_df = result_df.reset_index(drop=True)
                        else:
                            result_df = result_df.reset_index(drop=False)
                        result_df = result_df.sort_values(by=['time', 'code'])
                        result_df = result_df.set_index(['time', 'code'])
    
                        if save:
                            Log.logger.info("开始保存因子数据")
                            factorManager.saveFactors(result_df, indicator_list, market, freq)
                            Log.logger.info("因子数据保存完成")
                        # 【按需模式】save=False 时收集结果供调用方使用（1m 实时计算零落盘）
                        _ondemand_results.append(result_df)
                        
                        Log.logger.info(f"指标组 {indicator_list} 计算成功，最终数据量: {len(result_df)}")
                        if len(result_df) > 0:
                            Log.logger.debug(f"结果数据样本:\n{result_df.head()}")
                    else:
                        Log.logger.warning(f"指标组 {indicator_list} 计算结果为空")
                    
        except Exception as e:
            Log.logger.error(f"指标计算过程出现未预期异常: {str(e)}")
            Log.logger.error(f"指标列表: {indicator_list}")
            Log.logger.error(f"计算参数: market={market}, freq={freq}, start_date={start_date}, end_date={end_date}")
            traceback.print_exc()
        # 【按需模式】返回全部区间结果（save=True 时调用方可忽略；save=False 时为唯一产出）
        try:
            return pd.concat(_ondemand_results) if _ondemand_results else None
        except NameError:
            return None

    def computeIndicatorByCode():
        pass