import os
import traceback
import pandas as pd
from datetime import datetime
import concurrent.futures
import numpy as np
from finhack.library.db import DB
from finhack.library.config import Config
import finhack.library.log as Log
from runtime.constant import DATA_DIR

class TushareSaver:
    def __init__(self):
        # 初始化配置
        cfgTS = Config.get_config('ts')
        self.db = cfgTS['db']
        
        # 定义数据表与dataname的映射关系
        self.table_dataname_map = {
            'astock_price_daily': 'cn_stock',
            'astock_index_daily': 'cn_index',
            'cb_daily': 'cn_cb',
            'fund_daily': 'cn_fund',
            'fx_daily': 'global_fx',
            'hk_daily': 'hk_stock',
            'futures_daily': 'cn_future'
        }
        
        # 定义代码列表表名与输出映射
        self.list_tables_map = {
            'astock_basic': {'output_path': 'market/reference/cn_stock/cn_stock_list.csv', 'region': 'cn', 'type': 'stock'},
            'astock_namechange': {'output_path': 'market/reference/cn_stock/cn_stock_namechange.csv', 'region': 'cn', 'type': 'stock'},
            'astock_index_basic': {'output_path': 'market/reference/cn_index/cn_index_list.csv', 'region': 'cn', 'type': 'index'},
            'cb_basic': {'output_path': 'market/reference/cn_cb/cn_cb_list.csv', 'region': 'cn', 'type': 'cb'},
            'fund_basic': {'output_path': 'market/reference/cn_fund/cn_fund_list.csv', 'region': 'cn', 'type': 'fund'},
            'futures_basic': {'output_path': 'market/reference/cn_future/cn_futr_list.csv', 'region': 'cn', 'type': 'future'},
            'fx_basic': {'output_path': 'market/reference/global_forex/global_forex_list.csv', 'region': 'global', 'type': 'forex'},
            'hk_basic': {'output_path': 'market/reference/hk_stock/hk_stock_list.csv', 'region': 'hk', 'type': 'stock'}
        }
        
        # 定义复权因子表与输出映射
        self.adj_tables_map = {
            'astock_price_adj_factor': {'output_path': 'market/reference/cn_stock/cn_stock_adj.csv'},
            'fund_adj': {'output_path': 'market/reference/cn_fund/cn_fund_adj.csv'}
        }
        
        # 定义交易日历表与输出映射
        self.calendar_tables_map = {
            'astock_trade_cal': [
                {'output_path': 'market/reference/cn_stock/cn_stock_calendar.csv'},
                {'output_path': 'market/reference/cn_index/cn_index_calendar.csv'},
                {'output_path': 'market/reference/cn_fund/cn_fund_calendar.csv'},
                {'output_path': 'market/reference/cn_cb/cn_cb_calendar.csv'}
            ],
            'futures_trade_cal': [
                {'output_path': 'market/reference/cn_future/cn_future_calendar.csv'}
            ],
            # 【2026-12-21 提前跑 update_all 时发现】原来键写成 'hk_tradecal'，但采集器 hstock.hk_tradecal 实际写的是
            # 'hstock_tradecal' → 每晚「表 hk_tradecal 不存在，跳过」，hk_stock_calendar.csv 停在 2026-07-30。
            'hstock_tradecal': [
                {'output_path': 'market/reference/hk_stock/hk_stock_calendar.csv', 'add_exchange': 'hk'}
            ]
        }
        
        # 定义数据表与输出映射
        self.finance_tables_map = {
            'astock_finance_audit': {'output_path': 'market/reference/cn_stock/astock_finance_audit.csv'},
            'astock_finance_balancesheet': {'output_path': 'market/reference/cn_stock/astock_finance_balancesheet.csv'},
            'astock_finance_cashflow': {'output_path': 'market/reference/cn_stock/astock_finance_cashflow.csv'},
            'astock_finance_disclosure_date': {'output_path': 'market/reference/cn_stock/astock_finance_disclosure_date.csv'},
            'astock_finance_dividend': {'output_path': 'market/reference/cn_stock/astock_finance_dividend.csv'},
            'astock_finance_express': {'output_path': 'market/reference/cn_stock/astock_finance_express.csv'},
            'astock_finance_forecast': {'output_path': 'market/reference/cn_stock/astock_finance_forecast.csv'},
            'astock_finance_income': {'output_path': 'market/reference/cn_stock/astock_finance_income.csv'},
            'astock_finance_indicator': {'output_path': 'market/reference/cn_stock/astock_finance_indicator.csv'},
            'astock_finance_mainbz': {'output_path': 'market/reference/cn_stock/astock_finance_mainbz.csv'},
            'astock_price_daily_basic': {'output_path': 'market/reference/cn_stock/astock_price_daily_basic.csv'}
        }
        
        # 定义数据类型对应的时间格式
        self.time_format_map = {
            'cn_stock': '%Y-%m-%d 09:30:00+08:00',
            'cn_index': '%Y-%m-%d 09:30:00+08:00',
            'cn_cb': '%Y-%m-%d 09:30:00+08:00',
            'cn_fund': '%Y-%m-%d 09:30:00+08:00',
            'cn_future': '%Y-%m-%d 09:30:00+08:00',
            'hk_stock': '%Y-%m-%d 10:00:00+08:00',
            'global_fx': '%Y-%m-%d 00:00:00+08:00'
        }
        
        self.base_dir = DATA_DIR
        self.freq = "1d"
        self.start_year = 1998  # 历史数据开始年份
        self.current_year = datetime.now().year
        
    def save_kline_to_csv(self):
        """将数据库中的数据导出到CSV文件，优化版本"""
        try:
            Log.logger.info("开始导出K线数据到CSV文件...")
            
            # 使用线程池并行处理不同的表
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(10, len(self.table_dataname_map))) as executor:
                futures = {executor.submit(self._process_table_optimized, table_name, dataname): (table_name, dataname) 
                          for table_name, dataname in self.table_dataname_map.items()}
                
                for future in concurrent.futures.as_completed(futures):
                    table_name, dataname = futures[future]
                    try:
                        result = future.result()
                        Log.logger.info(f"表 {table_name}({dataname}) 处理完成")
                    except Exception as exc:
                        Log.logger.error(f"处理表 {table_name} 时发生错误: {str(exc)}")
            
            Log.logger.info("所有K线数据导出完成")
            return True
            
        except Exception as e:
            Log.logger.error(f"K线数据导出过程中发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False
    
    def save_lists_to_csv(self):
        """将代码列表数据导出到CSV文件"""
        try:
            Log.logger.info("开始导出代码列表数据到CSV文件...")
            
            # 使用线程池并行处理不同的表
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(10, len(self.list_tables_map))) as executor:
                futures = {executor.submit(self._process_list_table, table_name, config): table_name 
                          for table_name, config in self.list_tables_map.items()}
                
                for future in concurrent.futures.as_completed(futures):
                    table_name = futures[future]
                    try:
                        result = future.result()
                        Log.logger.info(f"代码列表表 {table_name} 处理完成")
                    except Exception as exc:
                        Log.logger.error(f"处理代码列表表 {table_name} 时发生错误: {str(exc)}")
            
            Log.logger.info("所有代码列表数据导出完成")
            return True
            
        except Exception as e:
            Log.logger.error(f"代码列表数据导出过程中发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    def save_adj_factors_to_csv(self):
        """将复权因子数据导出到CSV文件"""
        try:
            Log.logger.info("开始导出复权因子数据到CSV文件...")
            
            # 使用线程池并行处理不同的表
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(10, len(self.adj_tables_map))) as executor:
                futures = {executor.submit(self._process_adj_table, table_name, config): table_name 
                          for table_name, config in self.adj_tables_map.items()}
                
                for future in concurrent.futures.as_completed(futures):
                    table_name = futures[future]
                    try:
                        result = future.result()
                        Log.logger.info(f"复权因子表 {table_name} 处理完成")
                    except Exception as exc:
                        Log.logger.error(f"处理复权因子表 {table_name} 时发生错误: {str(exc)}")
            
            Log.logger.info("所有复权因子数据导出完成")
            return True
            
        except Exception as e:
            Log.logger.error(f"复权因子数据导出过程中发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    def save_calendars_to_csv(self):
        """将交易日历数据导出到CSV文件"""
        try:
            Log.logger.info("开始导出交易日历数据到CSV文件...")
            
            # 处理每个交易日历表
            for table_name, output_configs in self.calendar_tables_map.items():
                try:
                    self._process_calendar_table(table_name, output_configs)
                    Log.logger.info(f"交易日历表 {table_name} 处理完成")
                except Exception as exc:
                    Log.logger.error(f"处理交易日历表 {table_name} 时发生错误: {str(exc)}")
            
            Log.logger.info("所有交易日历数据导出完成")
            return True
            
        except Exception as e:
            Log.logger.error(f"交易日历数据导出过程中发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    def save_table_data_to_csv(self):
        """将数据表导出到CSV文件"""
        try:
            Log.logger.info("开始导出数据到CSV文件...")
            
            # 使用线程池并行处理不同的表
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(10, len(self.finance_tables_map))) as executor:
                futures = {executor.submit(self._process_finance_table, table_name, config): table_name 
                          for table_name, config in self.finance_tables_map.items()}
                
                for future in concurrent.futures.as_completed(futures):
                    table_name = futures[future]
                    try:
                        result = future.result()
                        Log.logger.info(f"表 {table_name} 处理完成")
                    except Exception as exc:
                        Log.logger.error(f"处理表 {table_name} 时发生错误: {str(exc)}")
            
            Log.logger.info("所有数据导出完成")
            return True
            
        except Exception as e:
            Log.logger.error(f"数据导出过程中发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    def _process_list_table(self, table_name, config):
        """处理单个代码列表表"""
        try:
            # 验证表是否存在
            if not DB.table_exists(table_name, self.db):
                Log.logger.warning(f"表 {table_name} 不存在，跳过")
                return False
                
            # 获取输出路径
            output_path = config['output_path']
            output_file = os.path.join(self.base_dir, output_path)
            
            # 确保输出目录存在
            os.makedirs(os.path.dirname(output_file), exist_ok=True)
            
            # 检查是否存在CSV文件，以及是否可以进行增量更新
            max_date = None
            condition = ""
            if os.path.exists(output_file) and os.path.getsize(output_file) > 0:
                try:
                    # 读取现有CSV文件，检查是否有trade_date列
                    existing_df = pd.read_csv(output_file)
                    if 'trade_date' in existing_df.columns and not existing_df.empty:
                        max_date = existing_df['trade_date'].max()
                        if pd.notna(max_date):
                            condition = f" WHERE trade_date > '{max_date}'"
                            Log.logger.info(f"发现现有文件 {output_file}，将只查询 {max_date} 之后的数据")
                except Exception as e:
                    Log.logger.warning(f"读取现有CSV文件时发生错误，将执行全量导出: {str(e)}")
            
            # 查询数据
            Log.logger.info(f"查询表 {table_name} 的代码列表数据...")
            
            # 查询语句，根据是否有最大日期构建不同的SQL
            sql = f"SELECT * FROM {table_name}{condition}"
            df = DB.select_to_df(sql, self.db)
            
            if df.empty:
                Log.logger.info(f"表 {table_name} 没有新数据需要更新")
                return True  # 没有新数据也算成功
            
            # 根据表名处理特定的映射逻辑
            processed_df = self._process_list_dataframe(df, table_name, config)
            
            # 保存数据到CSV
            mode = 'a' if max_date is not None else 'w'  # 如果是增量更新则追加模式，否则覆盖模式
            header = not (max_date is not None and os.path.exists(output_file))  # 增量更新不需要表头
            processed_df.to_csv(output_file, index=False, mode=mode, header=header)
            
            Log.logger.info(f"已{'追加' if mode == 'a' else '保存'}代码列表数据到 {output_file}")
            return True
            
        except Exception as e:
            Log.logger.error(f"处理代码列表表 {table_name} 时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    def _process_adj_table(self, table_name, config):
        """处理单个复权因子表"""
        try:
            # 验证表是否存在
            if not DB.table_exists(table_name, self.db):
                Log.logger.warning(f"表 {table_name} 不存在，跳过")
                return False
                
            # 获取输出路径
            output_path = config['output_path']
            output_file = os.path.join(self.base_dir, output_path)
            
            # 确保输出目录存在
            os.makedirs(os.path.dirname(output_file), exist_ok=True)
            
            # 查询数据
            Log.logger.info(f"查询表 {table_name} 的复权因子数据...")
            
            # 查询语句
            sql = f"SELECT * FROM {table_name}"
            df = DB.select_to_df(sql, self.db)
            
            if df.empty:
                Log.logger.warning(f"表 {table_name} 没有数据")
                return False
            
            # 【走查 B72 2026-12-13】库是逐日追加的，同一天重采 / 检查点恢复会留下重复行；导出前去重（只读库、不改库）
            df = self._dedup_adj_rows(df, table_name)
            
            # 重命名列
            if 'ts_code' in df.columns:
                df.rename(columns={'ts_code': 'code'}, inplace=True)
            if 'trade_date' in df.columns:
                df.rename(columns={'trade_date': 'date'}, inplace=True)
            
            # 保存数据到CSV
            self._save_csv(df, output_file, header=True)
            
            Log.logger.info(f"已保存复权因子数据到 {output_file}")
            return True
            
        except Exception as e:
            Log.logger.error(f"处理复权因子表 {table_name} 时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    @staticmethod
    def _dedup_adj_rows(df, table_name):
        """复权因子表导出前去重（【走查 B72 2026-12-13】）。

        库是逐日追加的（astockprice.getPrice），同一天重采或从检查点恢复会留下完全相同的重复行——生产库
        cn_stock 因子表有 11,009 个重复 (ts_code, trade_date)，值都相同；另一条写因子表的路径
        baseCollector.write_adj 是按 (code, date) 去重的，这里不去重的话两条路径导出的 CSV 行数不一样。
        规则：(ts_code, trade_date, adj_factor) 三者都相同的只留一行；同一天因子取值不一致的（两个口径打架）
        原样保留并告警——不替用户决定留哪个。只动导出的这份副本，库本身不改。
        列不齐（没有 ts_code / trade_date / adj_factor）就不去重，照原样导出。"""
        key = ['ts_code', 'trade_date', 'adj_factor']
        if df is None or len(df) == 0 or not all(k in df.columns for k in key):
            return df
        n0 = len(df)
        if not df.duplicated(key[:2], keep=False).any():
            return df
        n_conflict = int((df.groupby(key[:2], dropna=False)[key[2]].nunique(dropna=True) > 1).sum())
        if n_conflict:
            Log.logger.warning(f"表 {table_name} 有 {n_conflict} 个 (ts_code, trade_date) 的因子取值不一致（两个口径打架），"
                               f"导出时原样保留、不替用户取舍——请先在库里核对")
        out = df.drop_duplicates(key, keep='first')
        Log.logger.info(f"表 {table_name} 导出前去重：{n0} → {len(out)} 行（去掉 {n0 - len(out)} 行完全重复的）")
        return out

    @staticmethod
    def _dedup_calendar(df, table_name):
        """日历表导出前按 cal_date 收敛成一日期一行。

        【2026-12-21】生产 hstock_tradecal 在 2020-07-11~2026-10-01 每日约 4900 行重复（12-13 前「删除失败照常追加」
        老 bug 的产物；键名对上后 SELECT * 直出会写出 979 万行 csv）。规则：同一 cal_date 内 is_open / pretrade_date
        各取众数，且众数占比必须 > 50%；没有多数（生产有 3 个日期 is_open 两派平票）就不替用户赌——丢掉该日并 warning。
        干净表（一日期一行）原样返回。"""
        if df.empty or 'cal_date' not in df.columns or df['cal_date'].is_unique:
            return df
        def _mode(s):
            """返回 (众数, 占比)；无多数（占比 ≤ 50%）时众数为 None。"""
            vc = s.astype(str).value_counts()
            top, share = vc.index[0], vc.iloc[0] / len(s)
            return (top if share > 0.5 else None), share
        keep, dropped = [], []
        for day, g in df.groupby('cal_date', sort=True):
            row = g.iloc[0].to_dict()          # 其余列取首行（生产表只有三列，is_open/pretrade_date 之外无歧义列）
            bad = []
            for col in ('is_open', 'pretrade_date'):
                if col not in g.columns:
                    continue
                vals = g[col].astype(str)
                if vals.nunique() == 1:
                    row[col] = vals.iloc[0]
                    continue
                val, share = _mode(vals)
                if val is None:
                    bad.append(f'{col} 众数占比 {share:.0%}')
                else:
                    row[col] = g.loc[vals == val, col].iloc[0]
            if bad:
                dropped.append((day, '、'.join(bad)))
            else:
                keep.append(row)
        for day, why in dropped:
            Log.logger.warning(f"表 {table_name} 日历 {day} 同日取值打架且无多数（{why}），该日不导出——请在库里核对")
        out = pd.DataFrame(keep, columns=df.columns)
        Log.logger.info(f"表 {table_name} 日历导出前收敛：{len(df)} 行 → {len(out)} 行（{df['cal_date'].nunique()} 个日期，丢弃 {len(dropped)} 个）")
        return out

    @staticmethod
    def _merge_calendar_with_existing(new_df, output_file, table_name):
        """与磁盘上已有的日历 csv 按 cal_date 合并：本次数据优先，保留 csv 里本次没有的日期。

        存量文件读不出来 → 不合并、原样返回 new_df（照旧覆盖），并 warning。
        存量缺列（生产旧文件只有 cal_date/is_open 两列，契约 CALENDAR_COLUMNS 是四列）：只要 cal_date 还在，
        缺的列用空值补齐后合并（exchange 由调用方 add_exchange 统一补过；pretrade_date 旧段无从得知，留空），
        不能因为老文件瘦就把 2010~2020-07 这段历史丢掉——回测引擎 get_trading_calendar 只用 cal_date/is_open。
        存量有本次没有的列（口径变了）→ 不合并、覆盖，并 warning。
        合并结果按 cal_date 升序；比本次最大日期更晚的旧行也保留（日历通常含未来日期，本次取数偶发截短时不应丢）。"""
        try:
            old = pd.read_csv(output_file, dtype=str)
        except Exception as e:
            Log.logger.warning(f"表 {table_name}：存量日历 {output_file} 读取失败（{str(e)[:60]}），按本次数据覆盖")
            return new_df
        new_cols, old_cols = set(new_df.columns), set(old.columns)
        if 'cal_date' not in old_cols or not new_cols:
            Log.logger.warning(f"表 {table_name}：存量日历缺 cal_date 列（{sorted(old_cols)}），按本次数据覆盖")
            return new_df
        extra = old_cols - new_cols
        if extra:
            Log.logger.warning(f"表 {table_name}：存量日历多出本次没有的列 {sorted(extra)}（口径变了），按本次数据覆盖")
            return new_df
        missing = new_cols - old_cols
        if missing:
            Log.logger.info(f"表 {table_name}：存量日历缺列 {sorted(missing)}，旧段补齐后合并（exchange 用本次的交易所，其余留空）")
            for c in missing:
                old[c] = new_df[c].iloc[0] if c == 'exchange' and c in new_df.columns and new_df[c].nunique() == 1 else pd.NA
        new_str = new_df.astype(str)
        old = old[new_str.columns.tolist()].copy()
        old['cal_date'] = old['cal_date'].astype(str)
        keep_old = old[~old['cal_date'].isin(new_str['cal_date'])]
        merged = (pd.concat([keep_old, new_str], ignore_index=True)
                  .drop_duplicates('cal_date', keep='first')
                  .sort_values('cal_date', kind='stable')
                  .reset_index(drop=True))
        if len(merged):
            Log.logger.info(f"表 {table_name} 日历合并：本次 {len(new_str)} 行 + 存量独有 {len(keep_old)} 行 → {len(merged)} 行"
                            f"（范围 {merged['cal_date'].iloc[0]} ~ {merged['cal_date'].iloc[-1]}）")
        else:
            Log.logger.warning(f"表 {table_name} 日历合并后为空")
        return merged

    def _process_calendar_table(self, table_name, output_configs):
        """处理单个交易日历表，支持多个输出位置"""
        try:
            # 验证表是否存在
            if not DB.table_exists(table_name, self.db):
                Log.logger.warning(f"表 {table_name} 不存在，跳过")
                return False
                
            # 查询数据
            Log.logger.info(f"查询表 {table_name} 的交易日历数据...")
            
            # 查询语句
            sql = f"SELECT * FROM {table_name}"
            df = DB.select_to_df(sql, self.db)
            
            if df.empty:
                Log.logger.warning(f"表 {table_name} 没有数据")
                return False
            df = self._dedup_calendar(df, table_name)
            if df.empty:
                Log.logger.warning(f"表 {table_name} 日历收敛后为空，跳过")
                return False
            
            # 处理各个输出配置
            for config in output_configs:
                output_path = config['output_path']
                output_file = os.path.join(self.base_dir, output_path)
                
                # 确保输出目录存在
                os.makedirs(os.path.dirname(output_file), exist_ok=True)
                
                # 复制数据框以避免修改原始数据
                processed_df = df.copy()
                
                # 是否需要添加exchange列
                if 'add_exchange' in config:
                    processed_df['exchange'] = config['add_exchange']
                
                # 【2026-12-21】与磁盘上已有的日历按 cal_date 合并、本次数据优先：表的数据起点可能晚于 csv 里既有的
                # 历史段（hstock_tradecal 自 2020-07 起，旧 csv 有 2010 起），直接覆盖会让回测引擎的
                # get_trading_calendar 丢掉更早的交易日。只在存量文件列集合与本次一致（忽略列序）时合并，否则照旧覆盖。
                if os.path.exists(output_file):
                    processed_df = self._merge_calendar_with_existing(processed_df, output_file, table_name)
                
                # 保存数据到CSV
                self._save_csv(processed_df, output_file, header=True)
                
                Log.logger.info(f"已保存交易日历数据到 {output_file}")
            
            return True
        
        except Exception as e:
            Log.logger.error(f"处理交易日历表 {table_name} 时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    def _process_finance_table(self, table_name, config):
        """处理单个数据表"""
        try:
            # 验证表是否存在
            if not DB.table_exists(table_name, self.db):
                Log.logger.warning(f"表 {table_name} 不存在，跳过")
                return False
                
            # 获取输出路径
            output_path = config['output_path']
            output_file = os.path.join(self.base_dir, output_path)
            
            # 确保输出目录存在
            os.makedirs(os.path.dirname(output_file), exist_ok=True)
            
            # 查询数据
            Log.logger.info(f"查询表 {table_name} 的数据...")
            
            # 查询语句
            sql = f"SELECT * FROM {table_name}"
            df = DB.select_to_df(sql, self.db)
            
            if df.empty:
                Log.logger.warning(f"表 {table_name} 没有数据")
                return False
            
            # 如果ts_code列存在，重命名为code
            if 'ts_code' in df.columns:
                df.rename(columns={'ts_code': 'code'}, inplace=True)
            
            # 保存数据到CSV
            self._save_csv(df, output_file, header=True)
            
            Log.logger.info(f"已保存数据到 {output_file}")
            return True
            
        except Exception as e:
            Log.logger.error(f"处理表 {table_name} 时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    def _process_list_dataframe(self, df, table_name, config):
        """根据表名处理代码列表数据框的映射"""
        try:
            # 创建新的DataFrame
            new_df = pd.DataFrame()
            
            # 基础列
            new_df['code'] = df['ts_code'] if 'ts_code' in df.columns else ''
            new_df['name'] = df['name'] if 'name' in df.columns else ''
            
            # 填充固定值
            new_df['region'] = config['region']
            new_df['type'] = config['type']
            
            # 根据表名特殊处理
            if table_name == 'astock_basic':
                new_df['exchange'] = df['exchange']
                new_df['market'] = df['market']
                new_df['category'] = df['market']
                new_df['list_date'] = df['list_date']
                new_df['delist_date'] = df['delist_date']
                new_df['ext_1'] = ''
                new_df['ext_2'] = ''

            elif table_name == 'astock_namechange':
                # 名称变更历史：保留 name/start_date/end_date/change_reason（按日精确 ST 的数据源）
                new_df['start_date'] = df['start_date'] if 'start_date' in df.columns else ''
                new_df['end_date'] = df['end_date'] if 'end_date' in df.columns else ''
                new_df['change_reason'] = df['change_reason'] if 'change_reason' in df.columns else ''

            elif table_name == 'astock_index_basic':
                new_df['exchange'] = df['market']
                new_df['market'] = df['market']
                new_df['category'] = ''
                new_df['list_date'] = df['list_date'] if 'list_date' in df.columns else ''
                new_df['delist_date'] = df['exp_date'] if 'exp_date' in df.columns else ''
                new_df['ext_1'] = ''
                new_df['ext_2'] = ''
                
            elif table_name == 'cb_basic':
                new_df['exchange'] = df['exchange'].str.replace('SH', 'SSE').str.replace('SZ', 'SZSE')
                new_df['market'] = df['exchange']
                new_df['category'] = ''
                new_df['list_date'] = df['list_date']
                new_df['delist_date'] = df['delist_date']
                new_df['ext_1'] = ''
                new_df['ext_2'] = ''
                
            elif table_name == 'fund_basic':
                new_df['exchange'] = df['exchange'] if 'exchange' in df.columns else ''
                new_df['market'] = df['market'] if 'market' in df.columns else 'E'
                new_df['category'] = ''
                new_df['list_date'] = df['list_date'].fillna(df['purc_startdate']) if 'list_date' in df.columns and 'purc_startdate' in df.columns else ''
                new_df['delist_date'] = df['delist_date'] if 'delist_date' in df.columns else ''
                new_df['ext_1'] = ''
                new_df['ext_2'] = ''
                
            elif table_name == 'futures_basic':
                new_df['exchange'] = df['exchange']
                new_df['market'] = ''
                # 从code提取类别
                import re
                def extract_category(code):
                    match = re.match(r'([a-zA-Z]+)', code)
                    return match.group(1) if match else ''
                new_df['category'] = new_df['code'].apply(extract_category)
                new_df['list_date'] = df['list_date']
                new_df['delist_date'] = df['delist_date']
                new_df['ext_1'] = ''
                new_df['ext_2'] = ''
                
            elif table_name == 'fx_basic':
                new_df['exchange'] = df['exchange']
                new_df['market'] = ''
                new_df['category'] = df['classify']
                new_df['list_date'] = ''
                new_df['delist_date'] = ''
                new_df['ext_1'] = ''
                new_df['ext_2'] = ''
                
            elif table_name == 'hk_basic':
                new_df['exchange'] = 'HKEX'
                new_df['market'] = df['market']
                new_df['category'] = df['market']
                new_df['list_date'] = df['list_date']
                new_df['delist_date'] = df['delist_date']
                new_df['ext_1'] = df['isin'] if 'isin' in df.columns else ''
                new_df['ext_2'] = ''
                
            # namechange 用自己的列结构（保留 start_date/end_date/change_reason，按日精确 ST 的数据源）
            if table_name == 'astock_namechange':
                nc_cols = ['code', 'name', 'start_date', 'end_date', 'change_reason']
                for col in nc_cols:
                    if col not in new_df.columns:
                        new_df[col] = ''
                return new_df[nc_cols]

            # 确保所有必要的列都存在
            required_columns = ['code', 'name', 'region', 'exchange', 'market', 'type', 'category', 'list_date', 'delist_date', 'ext_1', 'ext_2']
            for col in required_columns:
                if col not in new_df.columns:
                    new_df[col] = ''

            # 设置列顺序
            new_df = new_df[required_columns]

            return new_df
            
        except Exception as e:
            Log.logger.error(f"处理代码列表数据框时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return pd.DataFrame()

    def _process_table_optimized(self, table_name, dataname):
        """优化的单表处理方法，分别处理codebased和timebased数据"""
        try:
            Log.logger.info(f"开始处理表 {table_name}...")
            
            # 验证表是否存在
            if not DB.table_exists(table_name, self.db):
                Log.logger.warning(f"表 {table_name} 不存在，跳过")
                return False
                
            # 获取列映射
            column_mapping = self._get_column_mapping(table_name)
            time_format = self.time_format_map.get(dataname, '%Y-%m-%d 00:00:00+08:00')
            
            # 1. 处理codebased数据 - 按年份处理
            self._process_codebased_data(table_name, dataname, column_mapping, time_format)
            
            # 2. 处理timebased数据 - 只处理最新数据
            self._process_timebased_data(table_name, dataname, column_mapping, time_format)
            
            return True
                
        except Exception as e:
            Log.logger.error(f"处理表 {table_name} 时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return False

    def _process_codebased_data(self, table_name, dataname, column_mapping, time_format):
        """按年份处理codebased数据"""
        try:
            # 确保基础目录存在
            codebased_base_dir = os.path.join(self.base_dir, 'market', 'kline', 'codebased',
                                      dataname, self.freq)
            os.makedirs(codebased_base_dir, exist_ok=True)
            
            # 处理每一年的数据
            for year in range(self.start_year, self.current_year + 1):
                year_str = str(year)
                year_dir = os.path.join(codebased_base_dir, year_str)
                
                # 如果不是当前年且目录已存在，则跳过
                if year != self.current_year and os.path.exists(year_dir):
                    Log.logger.info(f"年份 {year} 的codebased数据已存在，跳过处理")
                    continue
                    
                # 创建年份目录
                os.makedirs(year_dir, exist_ok=True)
                
                # 查询该年份的数据
                start_date = f"{year}0101"
                end_date = f"{year}1231"
                sql = f"""
                    SELECT * FROM {table_name} 
                    WHERE trade_date >= '{start_date}' AND trade_date <= '{end_date}'
                    ORDER BY ts_code, trade_date
                """
                
                Log.logger.info(f"查询 {year} 年 {table_name} 表数据...")
                df = DB.select_to_df(sql, self.db)
                
                if df.empty:
                    Log.logger.warning(f"{year} 年 {table_name} 表没有数据")
                    continue
                
                # 处理数据格式
                processed_df = self._process_dataframe_batch(df, column_mapping, dataname, time_format)
                if processed_df.empty:
                    continue
                
                # 按代码分组处理
                code_groups = processed_df.groupby('code')
                total_codes = len(code_groups)
                processed_count = 0
                
                Log.logger.info(f"开始处理 {year} 年 {total_codes} 个代码的数据...")
                
                # 并行处理不同代码
                with concurrent.futures.ThreadPoolExecutor(max_workers=min(30, total_codes)) as executor:
                    futures = []
                    
                    for code, code_df in code_groups:
                        # 构建文件路径
                        code_file = os.path.join(year_dir, f"{code}.csv")
                        # _save_csv 已改为原子 os.replace 覆盖，无需预先删除（原"先删后写"有空窗风险）

                        # 提交保存任务
                        futures.append(executor.submit(
                            self._save_csv, code_df, code_file, sort=True, sort_by=['time']))
                    
                    # 等待所有任务完成
                    for future in concurrent.futures.as_completed(futures):
                        try:
                            future.result()
                            processed_count += 1
                            if processed_count % 100 == 0:
                                Log.logger.info(f"已处理 {processed_count}/{total_codes} 个代码")
                        except Exception as e:
                            Log.logger.error(f"保存文件时发生错误: {str(e)}")
                
                Log.logger.info(f"完成 {year} 年 {table_name} 表的codebased数据处理，共处理 {processed_count} 个代码")
                
        except Exception as e:
            Log.logger.error(f"处理codebased数据时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())

    def _process_timebased_data(self, table_name, dataname, column_mapping, time_format):
        """处理timebased数据，只处理最新数据"""
        try:
            # 确定timebased基础目录
            timebased_base_dir = os.path.join(self.base_dir, 'market', 'kline', 'timebased',
                                      dataname, self.freq)
            os.makedirs(timebased_base_dir, exist_ok=True)
            
            # 获取最新日期
            latest_date = self._find_latest_date_directory(timebased_base_dir)
            
            if latest_date:
                latest_date_str = latest_date.replace('-', '')
                
                # 查询最新日期及之后的数据
                sql = f"""
                    SELECT * FROM {table_name} 
                    WHERE trade_date >= '{latest_date_str}'
                    ORDER BY trade_date
                """
            else:
                # 如果没有现有数据，则获取所有数据
                sql = f"""
                    SELECT * FROM {table_name} 
                    ORDER BY trade_date
                """
            
            Log.logger.info(f"查询 {table_name} 表最新数据...")
            df = DB.select_to_df(sql, self.db)
            
            if df.empty:
                Log.logger.warning(f"{table_name} 表没有最新数据")
                return
            
            # 处理数据格式
            processed_df = self._process_dataframe_batch(df, column_mapping, dataname, time_format)
            if processed_df.empty:
                return
                
            # 提取日期部分并按日期分组
            processed_df['date'] = pd.to_datetime(processed_df['time']).dt.strftime('%Y-%m-%d')
            date_groups = processed_df.groupby('date')
            
            for date, group in date_groups:
                year, month, day = date.split('-')
                
                # 构建目录路径
                day_dir = os.path.join(timebased_base_dir, year, month, day)
                os.makedirs(day_dir, exist_ok=True)
                
                # 构建文件路径
                source_file = os.path.join(day_dir, f"{dataname}_kline_tushare.csv")
                merged_file = os.path.join(day_dir, f"{dataname}_kline_merged.csv")
                
                # 移除辅助列
                day_df = group.drop(columns=['date'], errors='ignore')
                
                # 保存数据
                #self._save_csv(day_df, source_file)
                self._save_csv(day_df, merged_file)
                
                Log.logger.info(f"已保存 {date} 的timebased数据到 {source_file}")
                
        except Exception as e:
            Log.logger.error(f"处理timebased数据时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
    
    def _find_latest_date_directory(self, base_dir):
        """查找最新的日期目录"""
        try:
            latest_date = None
            latest_year = None
            latest_month = None
            latest_day = None
            
            # 遍历年份目录
            for year in sorted(os.listdir(base_dir), reverse=True):
                if not os.path.isdir(os.path.join(base_dir, year)) or not year.isdigit():
                    continue
                    
                year_dir = os.path.join(base_dir, year)
                
                # 遍历月份目录
                for month in sorted(os.listdir(year_dir), reverse=True):
                    if not os.path.isdir(os.path.join(year_dir, month)) or not month.isdigit():
                        continue
                        
                    month_dir = os.path.join(year_dir, month)
                    
                    # 遍历日期目录
                    for day in sorted(os.listdir(month_dir), reverse=True):
                        if not os.path.isdir(os.path.join(month_dir, day)) or not day.isdigit():
                            continue
                            
                        # 找到最新日期
                        latest_year = year
                        latest_month = month
                        latest_day = day
                        break
                        
                    if latest_day:
                        break
                        
                if latest_year:
                    break
            
            if latest_year and latest_month and latest_day:
                latest_date = f"{latest_year}-{latest_month}-{latest_day}"
                Log.logger.info(f"找到最新的数据日期: {latest_date}")
            else:
                Log.logger.info("未找到现有数据，将处理所有数据")
                
            return latest_date
            
        except Exception as e:
            Log.logger.error(f"查找最新日期时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return None

    def _get_column_mapping(self, table_name):
        """获取不同表的列映射关系"""
        base_mapping = {
            'ts_code': 'code',
            'trade_date': 'time',
            'open': 'open',
            'high': 'high',
            'low': 'low',
            'close': 'close',
            'vol': 'volume',
            'amount': 'amount'
        }
        
        if table_name == 'fx_daily':
            return {
                'ts_code': 'code',
                'trade_date': 'time',
                'bid_open': 'open',
                'bid_high': 'high',
                'bid_low': 'low',
                'bid_close': 'close',
                'tick_qty': 'volume',
                'amount': 'amount'  # FX数据可能没有amount
            }
            
        return base_mapping

    def _process_dataframe_batch(self, df, column_mapping, dataname, time_format):
        """批量处理DataFrame格式"""
        try:
            # 创建新的DataFrame
            new_df = pd.DataFrame()
            
            # 处理trade_date列为datetime格式
            df['trade_date'] = pd.to_datetime(df['trade_date'].astype(str), format='%Y%m%d')
            
            # 映射其他列
            for source_col, target_col in column_mapping.items():
                if source_col in df.columns:
                    if source_col == 'trade_date':
                        new_df['time'] = df[source_col].dt.strftime(time_format)
                    elif source_col in ['open', 'high', 'low', 'close', 'vol', 'amount',
                                    'bid_open', 'bid_high', 'bid_low', 'bid_close', 'tick_qty']:
                        # 对于FX数据，需要特殊处理bid_columns作为OHLC
                        if source_col.startswith('bid_'):
                            target_col = source_col.replace('bid_', '')
                        
                        # 确保数值正确转换
                        new_df[target_col] = pd.to_numeric(df[source_col], errors='coerce')
                    elif source_col == 'ts_code':
                        new_df['code'] = df[source_col]
            
            # 确保所有必要的列都存在
            columns = ['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount']
            for col in columns:
                if col not in new_df.columns:
                    if col in ['open', 'high', 'low', 'close', 'volume', 'amount']:
                        # 对于FX数据，如果volume列不存在，用tick_qty替代
                        if col == 'volume' and 'tick_qty' in column_mapping:
                            new_df[col] = pd.to_numeric(df['tick_qty'], errors='coerce')
                        else:
                            new_df[col] = 0.0
                    elif col == 'code':
                        # 如果没有code列，这是异常情况，尝试创建一个默认值
                        new_df[col] = 'unknown'
                    elif col == 'time':
                        # 如果没有time列，这也是异常情况
                        Log.logger.warning(f"未找到时间列，使用当前时间")
                        new_df[col] = datetime.now().strftime(time_format)
            
            # 确保列顺序正确
            new_df = new_df[columns]

            # 丢弃无 OHLC 的行：tushare 对当日无成交的合约返回 NULL OHLC(仅有结算价),
            # 这些行对 OHLCV 回测无用且会产生 NaN。对每天都有成交的市场(如A股)无影响。
            # 【M3-12 2026-12-20】空值之外，任一价格 ≤ 0 的行也丢：上游对无成交日给的是 open/high/low=0、close=昨收、
            # vol=0（不是空值，能过 dropna；cb_daily 11,732 行 / futures_daily 18,475 行实测），进了三层就是「开盘价 0」
            # 的 bar。与 build_codebased_parquet.drop_incomplete_ohlc、default_kline 同一口径。
            before = len(new_df)
            new_df = new_df.dropna(subset=['open', 'high', 'low', 'close'])
            new_df = new_df[~(new_df[['open', 'high', 'low', 'close']] <= 0).any(axis=1)]
            dropped = before - len(new_df)
            if dropped > 0:
                Log.logger.info(f"{dataname}: 丢弃 {dropped} 行无OHLC数据(无成交日, {before}→{len(new_df)})")

            return new_df
            
        except Exception as e:
            Log.logger.error(f"处理DataFrame时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
            return pd.DataFrame()
    
    def _save_csv(self, df, filepath, sort=False, sort_by=None, header=False):
        """优化的保存CSV文件方法（原子写：tmp→fsync→os.replace）"""
        import tempfile
        try:
            # 避免修改原始数据
            df = df.copy()

            # 排序
            if sort and sort_by:
                df = df.sort_values(sort_by)

            # 原子保存：临时文件同目录 → fsync → os.replace（覆盖已存在文件，无空窗）
            dirname = os.path.dirname(os.path.abspath(filepath)) or '.'
            fd, tmp = tempfile.mkstemp(dir=dirname, prefix='.awcsv_', suffix='.tmp')
            try:
                os.close(fd)
                df.to_csv(tmp, index=False, header=header)
                with open(tmp, 'rb') as f:
                    os.fsync(f.fileno())
                os.chmod(tmp, 0o644)  # mkstemp默认0600, 改0644让回测等其它用户可读
                os.replace(tmp, filepath)
            except Exception:
                try:
                    os.remove(tmp)
                except OSError:
                    pass
                raise

        except Exception as e:
            Log.logger.error(f"保存文件 {filepath} 时发生错误: {str(e)}")
            Log.logger.error(traceback.format_exc())
 
# 为了向后兼容，保留这个函数
def save_tushare_data():
    """提供给外部调用的保存函数"""
    saver = TushareSaver()
    return saver.save_kline_to_csv()