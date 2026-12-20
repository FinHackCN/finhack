import os
import re
import sys
import time
import logging
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from datetime import datetime
from pathlib import Path
import glob
import hashlib
from concurrent.futures import ProcessPoolExecutor, as_completed
import signal
from runtime.constant import *
import finhack.library.log as Log
from finhack.library.data import MarketConfig

class DefaultKline:
    # 【M3-9 2026-12-19】与 collector save 导 CSV 的 dropna(subset=...) 同一组列：这四列任一为空的行不进 parquet
    OHLC_REQUIRED = ('open', 'high', 'low', 'close')

    def __init__(self, args):
        self.args = args
        self.project_path = BASE_DIR

        # 获取参数
        self.market = getattr(args, 'market', 'all')  # 默认处理所有市场
        self.freq = getattr(args, 'freq', 'all')  # 默认处理所有频率
        self.year = getattr(args, 'year', None)
        self.force = getattr(args, 'force', False)
        self.append = getattr(args, 'append', False)
        
        # 如果year参数为空字符串，也视为None
        if self.year == '':
            self.year = None
            
        # 设置日志
        self.logger = Log.logger
        
        # 中断标志
        self.interrupted = False
        # 【M3-14】有源文件却没建成 parquet 的 (market, freq, year)：cache() 据此返回 3
        self._failed_years = []
        
        # 注册信号处理器
        self._setup_signal_handlers()
        
    def _setup_signal_handlers(self):
        """设置信号处理器，捕获中断信号"""
        def signal_handler(signum, frame):
            self.logger.warning(f"\n接收到中断信号 {signum}，正在优雅退出...")
            self.interrupted = True
            
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
    def run(self):
        """默认运行方法，执行缓存操作"""
        return self.cache()
        
    def cache(self):
        """执行K线数据缓存操作"""
        start_time = time.time()
        
        self.logger.info("=" * 80)
        self.logger.info("开始K线数据缓存操作")
        self.logger.info("=" * 80)
        self.logger.info(f"市场: {self.market}")
        self.logger.info(f"频率: {self.freq}")
        self.logger.info(f"年份: {self.year}")
        self.logger.info(f"强制重建: {self.force}")
        self.logger.info(f"追加模式: {self.append}")
        
        # 确定要处理的市场列表
        # 【2026-12-09 开箱即用修复（B10）】缺省 all 时原来读不存在的 MarketConfig.MARKET_FREQ_SUPPORT
        # → AttributeError。现在按框架的市场配置（market_context.MARKET_CONFIG）取清单，
        # 并且只处理磁盘上确实有数据目录的市场/频率。
        if self.market == 'all':
            markets_to_process = self._available_markets()
            self.logger.info(f"将处理所有市场: {markets_to_process}")
        else:
            markets_to_process = [self.market]
        # 【2026-12-21 全面测试 r2 B11，用户裁决 A】显式给错的 year / freq / market 原来只是「没有处理任何数据」的 WARNING + rc=0
        # 「缓存完成」（经 /api/run/kline_cache 触发时任务显示成功）。先校验再干活，拼错直接 UserFacingError（退出码 4）。
        self._validate_args(markets_to_process)
        
        # 遍历每个市场
        total_processed = False
        self._failed_years = []   # cache() 每次调用重新计
        for market in markets_to_process:
            self.logger.info(f"\n{'=' * 80}")
            self.logger.info(f"处理市场: {market}")
            self.logger.info(f"{'=' * 80}")
            
            # 确定该市场支持的频率
            if self.freq == 'all':
                freqs_to_process = self._available_freqs(market)
                self.logger.info(f"将处理所有频率: {freqs_to_process}")
            else:
                freqs_to_process = [self.freq]
            
            # 遍历每个频率
            for freq in freqs_to_process:
                self.logger.info(f"\n处理频率: {freq}")
                
                # 如果没有指定年份，处理所有年份
                if self.year is None:
                    years = self._get_available_years(market, freq)
                    if not years:
                        self.logger.warning(f"市场 {market}/{freq} 没有找到可用的年份数据")
                        continue
                else:
                    years = [self.year]
                
                self.logger.info(f"将处理年份: {years}")
                
                # 处理每个年份
                market_processed = False
                for year in years:
                    if self._process_year(market, freq, year):
                        market_processed = True
                        total_processed = True
                
                if not market_processed:
                    self.logger.warning(f"市场 {market}/{freq} 没有处理任何数据，请检查数据目录和参数")
                
        if not total_processed:
            self.logger.warning("没有处理任何数据，请检查数据目录和参数")
            
        elapsed = time.time() - start_time
        self.logger.info("=" * 80)
        self.logger.info(f"K线数据缓存完成，总耗时: {elapsed:.2f}秒")
        self.logger.info("=" * 80)
        # 【M3-14 2026-12-21】有源文件却没建成 parquet（写入失败 / 校验不一致 / 中断）→ 返回 3，由加载器转成退出码：
        # 调度脚本只看退出码，原来「文件没生成但 rc=0」，finhack-dc 的日志把它记成 ✅。
        # 「没事可做」（年份目录不存在 / 没有 CSV / 缓存已是最新）不算失败：仍返回 None、rc=0（B11 裁决 A 的口径不变）。
        if self._failed_years:
            self.logger.error(f"有源文件但没建成 parquet 的 (市场, 频率, 年份)：{self._failed_years}")
            return 3
        
    def _validate_args(self, markets):
        """显式给出的 market / freq / year 必须是框架认识、该市场支持的值，否则 UserFacingError（CLI 退出码 4、不出 traceback）。

        只管「参数拼错」：market=freq=year 不给或 all = 按磁盘上有什么处理什么；已登记市场但磁盘上没数据、
        该年份没数据 → 仍是 WARNING（那是「没事可做」）。用户自定义市场（磁盘上有、市场表里没有）显式指定也不拦，
        频率无从对照则跳过。（全面测试 2026-12-20 r2 B11）

        【M3-14 跟进 2026-12-24】市场表的 freq_support 只登记框架「保证支持」的频率，不是「磁盘上可以有什么」：
        us_stock / hk_stock 只登记 1d，但生产上一直有 1m 数据、finhack-dc 每晚 21:30 显式 `--freq=1m` 重建当年 parquet。
        B11 合入后这一步被当成拼错拒掉（退出码 4），而脚本先删后建 → 两个市场当年 1m parquet 自 12-21 起缺失。
        现在：磁盘上有该市场该频率的目录 = 有数据可处理，不拦；目录也没有才按市场表判定。"""
        from finhack.library.market_context import MARKET_CONFIG, get_market_config
        from finhack.library.user_error import UserFacingError
        if self.year is not None and not re.fullmatch(r'[0-9]{4}', str(self.year).strip()):
            raise UserFacingError(f"kline cache 的 year={self.year!r} 不合法：须为 4 位数字年份（如 2026）；"
                                  f"不带 year 则处理磁盘上所有年份")
        base = os.path.join(DATA_DIR, 'market/kline/codebased')
        if self.market != 'all':
            if self.market not in MARKET_CONFIG and not os.path.isdir(os.path.join(base, self.market)):
                raise UserFacingError(f"kline cache 的 market={self.market!r} 不认识：不在框架市场表里，磁盘上也没有该市场的行情目录。"
                                      f"可用: {', '.join(sorted(MARKET_CONFIG))} 或 all")
        if self.freq != 'all':
            for m in markets:
                supported = get_market_config(m).get('freq_support', []) if m in MARKET_CONFIG else None
                if supported is not None and self.freq not in supported \
                        and not os.path.isdir(os.path.join(base, m, str(self.freq))):
                    raise UserFacingError(f"kline cache 的 freq={self.freq!r} 不是市场 {m} 支持的频率（支持: {', '.join(supported) or '无'}；"
                                          f"磁盘上也没有该频率的数据目录）；不带 freq 则处理该市场所有频率")

    def _codebased_dir(self, market, freq):
        return os.path.join(DATA_DIR, f"market/kline/codebased/{market}/{freq}")

    def _available_markets(self):
        """market=all：框架已知市场里，磁盘上有 codebased 数据目录的那些（没数据的跳过，不报错）。"""
        from finhack.library.market_context import MARKET_CONFIG
        base = os.path.join(DATA_DIR, 'market/kline/codebased')
        found = []
        try:
            on_disk = {d for d in os.listdir(base) if os.path.isdir(os.path.join(base, d))}
        except OSError:
            on_disk = set()
        for m in MARKET_CONFIG:
            if m in on_disk:
                found.append(m)
        # 配置里没登记、但磁盘上有的市场也一并处理（用户自定义市场），排在后面
        return found + sorted(on_disk - set(MARKET_CONFIG))

    def _available_freqs(self, market):
        """freq=all：该市场支持的频率里，磁盘上有数据目录的那些。"""
        from finhack.library.market_context import get_market_config
        base = os.path.join(DATA_DIR, 'market/kline/codebased', market)
        try:
            on_disk = {d for d in os.listdir(base) if os.path.isdir(os.path.join(base, d))}
        except OSError:
            on_disk = set()
        return [f for f in get_market_config(market).get('freq_support', []) if f in on_disk]

    def _get_available_years(self, market=None, freq=None):
        """获取可用的年份数据"""
        if market is None:
            market = self.market
        if freq is None:
            freq = self.freq
            
        source_dir = self._codebased_dir(market, freq)
        
        if not os.path.exists(source_dir):
            self.logger.debug(f"源数据目录不存在: {source_dir}")
            return []
            
        # 获取所有年份目录
        years = []
        try:
            for item in os.listdir(source_dir):
                item_path = os.path.join(source_dir, item)
                if os.path.isdir(item_path) and item.isdigit():
                    years.append(int(item))
        except PermissionError as e:
            self.logger.error(f"无法读取目录 {source_dir}: {e}")
            return []
                
        return sorted(years)
        
    def _enumerate_all_years(self):
        """手动枚举所有可能的年份"""
        source_base_dir = os.path.join(DATA_DIR, f"market/kline/codebased/{self.market}/{self.freq}")
        
        if not os.path.exists(source_base_dir):
            self.logger.error(f"源数据目录不存在: {source_base_dir}")
            return []
            
        years = []
        for item in os.listdir(source_base_dir):
            item_path = os.path.join(source_base_dir, item)
            if os.path.isdir(item_path) and item.isdigit():
                years.append(int(item))
                
        return sorted(years)
        
    def _process_year(self, market, freq, year):
        """处理指定年份的数据，支持从中断处恢复"""
        self.logger.info(f"\n开始处理 {market}/{freq} {year} 年数据...")
        
        # 源目录和目标文件
        source_dir = os.path.join(DATA_DIR, f"market/kline/codebased/{market}/{freq}/{year}")
        target_file = os.path.join(DATA_DIR, f"market/kline/codebased/{market}/{freq}/{year}.parquet")
        recovery_file = target_file + '.recovery'
        
        # 确保目标目录存在
        os.makedirs(os.path.dirname(target_file), exist_ok=True)
        
        # 检查是否有恢复文件
        csv_files_to_process = []
        if os.path.exists(recovery_file) and not self.force:
            # 【S1 修复 2026-12-11】原「断点续传」只处理剩余文件：中断时已处理的
            # 一半数据被永久丢弃（60→10 实证），且残缺 parquet 因 mtime 变新此后
            # 永不重建。.recovery 现在只作为「上次异常中断」的信号——警告并全量重建。
            self.logger.warning(
                f"发现恢复标记 {recovery_file}（上次处理被中断），将全量重建 {year} 年数据（宁重算勿残缺）")
            try:
                os.remove(recovery_file)
            except Exception as e:
                self.logger.warning(f"删除恢复标记失败: {e}")
            try:
                csv_files_to_process = [f for f in os.listdir(source_dir) if f.endswith('.csv')]
            except OSError as e:      # 含 FileNotFoundError：该年份目录不存在（r2 B12：原来只接 PermissionError，直接 traceback）
                self.logger.warning(f"{market}/{freq} {year} 年目录不存在或读不了（{source_dir}: {e}），跳过")
                return False
            if os.path.exists(target_file):
                # 旧目标文件可能是残缺产物，删除后由本次全量重建顶替
                try:
                    os.remove(target_file)
                    self.logger.info("已删除旧目标文件（待全量重建）")
                except Exception as e:
                    self.logger.warning(f"删除旧目标文件失败: {e}")
        else:
            # 检查是否需要处理
            if not self._should_process_year(source_dir, target_file):
                self.logger.info(f"跳过 {year} 年，缓存文件已是最新")
                return False # 表示未处理
            
            # 获取所有CSV文件
            try:
                csv_files_to_process = [f for f in os.listdir(source_dir) if f.endswith('.csv')]
            except OSError as e:      # 含 FileNotFoundError：该年份目录不存在（r2 B12：原来只接 PermissionError，直接 traceback）
                self.logger.warning(f"{market}/{freq} {year} 年目录不存在或读不了（{source_dir}: {e}），跳过")
                return False
        
        if not csv_files_to_process:
            self.logger.warning(f"{year} 年没有找到CSV文件")
            return False # 表示未处理
            
        self.logger.info(f"找到 {len(csv_files_to_process)} 个CSV文件需要处理")
        
        try:
            # 处理数据
            if self.append and os.path.exists(target_file):
                # 追加模式
                if csv_files_to_process:
                    self._append_to_parquet(source_dir, target_file, csv_files_to_process)
                else:
                    self.logger.info("没有新文件需要追加")
            
            else:
                # 完整重建模式（包括从中断恢复）
                # 【M3-9 2026-12-19】_create_parquet 没产出文件（全部是不完整行 / 写入失败）时如实报「未处理」：
                # 原实现不看返回值，照样走验证并 return True——「文件没生成但 rc=0」。
                if not self._create_parquet(source_dir, target_file, csv_files_to_process):
                    self.logger.warning(f"{year} 年没有生成 parquet（原因见上方日志），原有文件保持不变")
                    self._failed_years.append((market, freq, year))
                    return False # 表示未处理
                
            # 处理成功后，删除恢复文件
            if os.path.exists(recovery_file):
                try:
                    os.remove(recovery_file)
                    self.logger.info("已删除恢复文件")
                except Exception as e:
                    self.logger.warning(f"删除恢复文件失败: {e}")
            
            # 验证结果
            self._verify_parquet(target_file, len(os.listdir(source_dir)) - 1 if os.path.exists(target_file) else len(os.listdir(source_dir)))
            
            return True # 表示已处理
            
        except KeyboardInterrupt:
            # 用户中断：_create_parquet 已清理 .tmp 并删除 .recovery（S1 修复），
            # 下次运行将全量重建，不存在「断点续传写残缺缓存」的路径。
            self.logger.warning("处理被用户中断")
            self._failed_years.append((market, freq, year))
            return False
            
        except Exception as e:
            # 其他错误，也保留恢复文件
            self.logger.error(f"处理失败: {e}")
            self._failed_years.append((market, freq, year))
            return False
        
    def _should_process_year(self, source_dir, target_file):
        """判断是否需要处理指定年份的数据"""
        # 如果强制重建，总是处理
        if self.force:
            return True
            
        # 如果目标文件不存在，需要处理
        if not os.path.exists(target_file):
            return True
            
        # 检查源目录和目标文件的时间戳
        target_mtime = os.path.getmtime(target_file)
        
        # 获取源目录中所有CSV文件的最新修改时间
        source_mtime = 0
        for file in os.listdir(source_dir):
            if file.endswith('.csv'):
                file_path = os.path.join(source_dir, file)
                file_mtime = os.path.getmtime(file_path)
                source_mtime = max(source_mtime, file_mtime)
                
        # 如果Parquet文件比所有CSV文件都新，不需要处理
        if target_mtime >= source_mtime:
            self.logger.info(f"Parquet文件({datetime.fromtimestamp(target_mtime)})比CSV文件({datetime.fromtimestamp(source_mtime)})新，跳过处理")
            return False
            
        # 否则需要处理
        return True
        
    def _create_parquet(self, source_dir, target_file, csv_files):
        """创建新的Parquet文件，支持中断恢复"""
        # 使用临时文件进行原子写入
        temp_target_file = target_file + '.tmp'
        self.logger.info(f"创建 {temp_target_file}")
        
        # 定义数据类型 - 使用更灵活的类型定义
        # 【S5 修复 2026-12-11】价格列 float64（原 float32：1m 价格精度损失，且同一
        # 数据因 code 数量不同 dtype 不同——撮合/账务运算被 float32 污染）。
        dtypes = {
            'time': 'str',
            'code': 'str',
            'open': 'float64',
            'high': 'float64',
            'low': 'float64',
            'close': 'float64',
            'volume': 'float64',
            'amount': 'float64'
        }
        
        # 分批处理CSV文件
        batch_size = 50  # 每批处理50个文件
        writer = None
        processed_files = []
        # 【S1 修复 2026-12-11】重命名前校验的基准：本次成功读取的累计行数与 code 集合
        total_rows_written = 0
        expected_codes = set()
        # 【M3-9】本次丢弃的 OHLC 不完整行数（与 collector save 的「丢弃 N 行无OHLC数据」日志对应）
        total_dropped = 0
        
        try:
            for i in range(0, len(csv_files), batch_size):
                # 检查中断标志
                if self.interrupted:
                    self.logger.warning("检测到中断信号，正在停止处理...")
                    raise KeyboardInterrupt("用户中断")
                
                batch_files = csv_files[i:i+batch_size]
                self.logger.info(f"处理批次 {i//batch_size + 1}/{(len(csv_files)-1)//batch_size + 1}，包含 {len(batch_files)} 个文件")
                
                # 读取批次中的所有CSV文件
                dfs = []
                batch_processed_files = []
                for csv_file in batch_files:
                    file_path = os.path.join(source_dir, csv_file)
                    try:
                        df = pd.read_csv(
                            file_path,
                            header=None,
                            names=['time', 'code', 'open', 'high', 'low', 'close', 'volume', 'amount'],
                            dtype=dtypes
                        )
                        dfs.append(df)
                        batch_processed_files.append(csv_file)
                    except Exception as e:
                        self.logger.error(f"读取文件失败 {csv_file}: {e}")
                        
                if not dfs:
                    continue
                    
                # 合并批次数据
                batch_df = pd.concat(dfs, ignore_index=True)

                # 【M3-9 2026-12-19】与 collector save 导 CSV 的口径对齐：open/high/low/close 任一为空的行
                # 不写进 parquet（tushare 对一批指数、无成交的期货合约只给 close；CSV 层导出时已丢，
                # 这里不丢会让 parquet 层大面积是 NaN——cn_index 1d 2026 生产实证 77%）。
                # 整批都是不完整行时直接跳过：writer 仍由第一个非空批次定 schema。
                _rows_in = len(batch_df)
                batch_df = batch_df.dropna(subset=list(self.OHLC_REQUIRED))
                # 【M3-12 2026-12-20】任一价格 ≤ 0 的行同样不写：无成交日上游给的是 open/high/low=0、close=昨收、
                # vol=0（不是空值，能过 dropna），口径同 collector save / build_codebased_parquet。按数值化后的值判定，
                # 不改动落盘的数据本身。
                _num = batch_df[list(self.OHLC_REQUIRED)].apply(pd.to_numeric, errors='coerce')
                batch_df = batch_df[(_num.notna().all(axis=1) & ~(_num <= 0).any(axis=1)).values]
                if len(batch_df) < _rows_in:
                    total_dropped += _rows_in - len(batch_df)
                if batch_df.empty:
                    self.logger.info(f"本批 {len(batch_files)} 个文件没有一行 OHLC 完整，跳过（不完整行 {_rows_in}）")
                    processed_files.extend(batch_processed_files)
                    continue
                # 【M3-14 2026-12-21】过滤丢过行的批次 index 会从 RangeIndex 变成 Int64Index，pa.Table.from_pandas 因此多带一列
                # __index_level_0__；没丢过行的批次不带。两批 schema 不一致时 pyarrow 拒写，整个年份的 parquet 建不出来
                # （finhack-dc 每晚 21:30 的 parquet_1m 自 12-20 起对 cn_stock / us_stock 就是这样失败的）。
                # 统一重排成 RangeIndex：与历史 parquet 同一格式（不带 pandas 索引列）。
                batch_df = batch_df.reset_index(drop=True)
                
                # 转换时间戳（utc=True：批内若跨冬夏令时切换日，字符串带不同偏移，
                # 不加 utc 会解析成 object 列且抛 mixed time zones 警告）
                batch_df['time'] = pd.to_datetime(batch_df['time'], utc=True)
                # 【写入端时区归一】同一年份跨冬夏令时会出现 tz=-04:00/-05:00 两种固定偏移，
                # pyarrow 同列不允许混合时区类型：首批定下 writer schema，换季后的批次写入即失败。
                # 2026-11-01 美股进入冬令时起，us 1m 当年 parquet 重建每日静默失败(文件不生成但 rc=0)。
                # 统一转市场命名时区：类型批间一致、钟面保持市场本地；映射与读端
                # data.py::_normalize_kline_time 同源(MARKET_CONFIG)，naive/UTC/任意偏移读端均可归一。
                _mkt = None
                try:
                    from finhack.library.market_context import MARKET_CONFIG
                    _mkt = self.market
                    if '/codebased/' in source_dir:
                        _mkt = source_dir.split('/codebased/')[-1].split('/')[0] or _mkt
                    _tz = MARKET_CONFIG.get(_mkt, {}).get('tz', 'UTC')
                    batch_df['time'] = batch_df['time'].dt.tz_convert(_tz)
                except Exception as e:
                    self.logger.warning(f"time 时区归一失败(保留 UTC): {e}")
                    _mkt = self.market

                # 【S5 修复 2026-12-11】volume 口径按市场区分：crypto 等以小数计量的市场
                # 保持 float64——原 round().astype('Int64') 把 BTCUSDT 0.28~0.49 的量写成 0
                # （28% 行相对误差 >1%，撮合判「成交量为 0」）；整数股数市场仍取整 Int64。
                if 'volume' in batch_df.columns and not self._decimal_volume_market(_mkt):
                    batch_df['volume'] = batch_df['volume'].fillna(0)
                    batch_df['volume'] = batch_df['volume'].round().astype('Int64')
                
                # 创建Arrow表
                table = pa.Table.from_pandas(batch_df)
                
                # 写入Parquet文件
                if writer is None:
                    # 第一批，创建writer
                    writer = pq.ParquetWriter(
                        temp_target_file,
                        table.schema,
                        compression='snappy',
                        write_statistics=True
                    )
                
                # 写入数据
                writer.write_table(table)
                
                # 【S1】累计本次成功处理的行数与 code 集合（重命名前校验基准）
                # 【M3-9】code 集合按 dropna 之后实际写入的数据取（不再按 CSV 文件名）：整份都是
                # 不完整行的 code 不进 parquet，校验基准与文件内容始终一致。
                total_rows_written += len(batch_df)
                expected_codes.update(batch_df['code'].unique().tolist())
                
                # 记录已处理的文件
                processed_files.extend(batch_processed_files)
                    
                # 释放内存
                del batch_df, dfs, table
            
            # 关闭writer
            if writer is not None:
                writer.close()
                # 【M3-9】丢弃汇总放在关闭 writer 之后：只有真正产出文件时才报
                if total_dropped:
                    self.logger.info(
                        f"丢弃 {total_dropped} 行 OHLC 不完整的数据(只有 close / 无成交等)，写入 {total_rows_written} 行")
            else:
                self.logger.warning(
                    f"没有一行数据可写入，不生成 {target_file}：读取成功 {len(processed_files)}/{len(csv_files)} 个 CSV，"
                    f"其中 OHLC 不完整 {total_dropped} 行")
            
            # 验证临时文件
            if not os.path.exists(temp_target_file):
                self.logger.error("临时文件创建失败")
                return False
            
            # 【S1 修复 2026-12-11】重命名前只读校验：行数与 code 数必须与本次成功读取
            # 完全一致。原实现无校验，任何环节丢批/丢 code 都会让残缺文件顶替目标且静默
            # （中断恢复路径 60→10 实证）。iter_batches 只读扫描，不整表载入内存。
            try:
                pq_rows, pq_codes = self._parquet_stats(temp_target_file)
            except Exception as e:
                self.logger.error(f"校验临时 parquet 失败: {e}")
                try:
                    os.remove(temp_target_file)
                except Exception:
                    pass
                return False
            if pq_rows != total_rows_written or pq_codes != expected_codes:
                self.logger.error(
                    f"临时 parquet 校验不一致，拒绝替换目标: 行数 {pq_rows} vs 累计 {total_rows_written}, "
                    f"code 数 {len(pq_codes)} vs 成功读取 {len(expected_codes)}; "
                    f"缺失 code 示例: {sorted(expected_codes - pq_codes)[:5]}")
                try:
                    os.remove(temp_target_file)
                except Exception:
                    pass
                return False
            
            # 原子性重命名：只有在完整写入后才重命名
            if os.path.exists(target_file):
                os.remove(target_file)
            os.rename(temp_target_file, target_file)
            
            # 计算文件大小
            file_size_mb = os.path.getsize(target_file) / (1024 * 1024)
            self.logger.info(f"创建完成，文件大小: {file_size_mb:.1f}MB")
            
            return True
            
        except KeyboardInterrupt:
            # 处理键盘中断
            self.logger.warning("处理被中断，正在清理临时文件...")
            if writer is not None:
                try:
                    writer.close()
                except:
                    pass
            
            # 删除不完整的临时文件
            if os.path.exists(temp_target_file):
                try:
                    os.remove(temp_target_file)
                    self.logger.info("已删除不完整的临时文件")
                except Exception as e:
                    self.logger.error(f"删除临时文件失败: {e}")
            
            # 【S1 修复 2026-12-11】不再写 .recovery 断点文件：原实现把已处理文件清单写入
            # .recovery，下次运行走「恢复分支」只处理剩余文件，生成只含剩余文件的残缺
            # parquet 并顶替目标（60→10 实证），且因 mtime 变新此后永不重建。现在删除
            # .recovery（含旧残留），下次运行自动全量重建——宁可重算，不可静默丢数据。
            recovery_file = target_file + '.recovery'
            if os.path.exists(recovery_file):
                try:
                    os.remove(recovery_file)
                    self.logger.info("已删除恢复标记文件（下次将全量重建）")
                except Exception as e:
                    self.logger.error(f"删除恢复标记失败: {e}")
            self.logger.info(
                f"中断时已处理 {len(processed_files)}/{len(csv_files)} 个文件，本次全部作废待重算")
            
            raise
            
        except Exception as e:
            # 处理其他异常
            self.logger.error(f"创建Parquet文件失败: {e}")
            if writer is not None:
                try:
                    writer.close()
                except:
                    pass
            
            # 删除临时文件
            if os.path.exists(temp_target_file):
                try:
                    os.remove(temp_target_file)
                except Exception as e2:
                    self.logger.error(f"删除临时文件失败: {e2}")
            
            return False
        
    def _append_to_parquet(self, source_dir, target_file, csv_files):
        """追加数据到现有Parquet文件"""
        # 检查目标文件是否存在
        if not os.path.exists(target_file):
            self.logger.info(f"Parquet文件不存在，直接创建 {target_file}")
            self._create_parquet(source_dir, target_file, csv_files)
            return
            
        self.logger.info(f"检查是否需要追加数据到 {target_file}")
        
        # 获取现有Parquet文件中的代码列表
        existing_codes = set()
        try:
            # 读取现有文件的代码信息
            existing_table = pq.read_table(target_file, columns=['code'])
            existing_df = existing_table.to_pandas()
            existing_codes = set(existing_df['code'].unique())
            self.logger.info(f"现有Parquet文件中包含 {len(existing_codes)} 个唯一股票代码")
                    
        except Exception as e:
            self.logger.error(f"读取现有Parquet文件失败: {e}")
            # 如果读取失败，回退到创建新文件
            self._create_parquet(source_dir, target_file, csv_files)
            return
            
        # 筛选需要追加的文件
        new_files = []
        for csv_file in csv_files:
            code = csv_file.replace('.csv', '')
            if code not in existing_codes:
                new_files.append(csv_file)
                
        if not new_files:
            self.logger.info("没有新数据需要追加，所有股票代码已存在于Parquet文件中")
            return
            
        self.logger.info(f"找到 {len(new_files)} 个新文件需要追加")
        
        # 处理新文件
        self._create_parquet(source_dir, target_file + ".tmp", new_files)

        # 【M3-9】新文件里没有一行 OHLC 完整时 _create_parquet 不产出临时文件——没有可追加的行
        if not os.path.exists(target_file + ".tmp"):
            self.logger.info(f"新增的 {len(new_files)} 个文件没有一行 OHLC 完整，无需追加")
            return
        
        # 合并现有文件和临时文件
        # 【S1 修复 2026-12-11】原实现 pq.write_table 直接覆写 target_file——中途失败
        # 会把现有缓存损坏成半截文件。改为写 .merge.tmp 后 os.replace 原子替换。
        merged_tmp_file = target_file + '.merge.tmp'
        try:
            # 读取现有文件
            existing_table = pq.read_table(target_file)
            
            # 读取临时文件
            temp_table = pq.read_table(target_file + ".tmp")
            
            # 合并表
            merged_table = pa.concat_tables([existing_table, temp_table])
            # 【M3-9 2026-12-19】旧版本缓存里遗留的 OHLC 不完整行，合并时按同一口径一并清掉
            # 【M3-12 2026-12-20】任一价格 ≤ 0 的遗留行（无成交日的 open/high/low=0）同样清掉
            _n0 = merged_table.num_rows
            merged_table = merged_table.drop_null(subset=list(self.OHLC_REQUIRED))
            _gt = [pc.greater(merged_table.column(c), 0) for c in self.OHLC_REQUIRED
                   if pa.types.is_numeric(merged_table.column(c).type)]
            if _gt:
                merged_table = merged_table.filter(pc.and_(*_gt) if len(_gt) > 1 else _gt[0])
            if _n0 - merged_table.num_rows:
                self.logger.info(f"合并时清掉 OHLC 不完整的数据 {_n0 - merged_table.num_rows} 行")
            
            # 写入合并后的临时文件，原子替换目标
            pq.write_table(
                merged_table,
                merged_tmp_file,
                compression='snappy',
                write_statistics=True
            )
            os.replace(merged_tmp_file, target_file)
            
            # 删除临时文件
            os.remove(target_file + ".tmp")
            
            # 计算文件大小
            file_size_mb = os.path.getsize(target_file) / (1024 * 1024)
            self.logger.info(f"追加完成，文件大小: {file_size_mb:.1f}MB")
            
        except Exception as e:
            self.logger.error(f"合并文件失败: {e}")
            # 清理临时文件
            for _tmp in (target_file + ".tmp", merged_tmp_file):
                if os.path.exists(_tmp):
                    try:
                        os.remove(_tmp)
                    except Exception as e2:
                        self.logger.error(f"清理临时文件失败 {_tmp}: {e2}")
            # 回退到完全重建
            self.logger.info("回退到完全重建...")
            self._create_parquet(source_dir, target_file, csv_files)
        
    @staticmethod
    def _decimal_volume_market(market):
        """【S5 配套】以小数计量成交量的市场（crypto 现货/合约），volume 不取整。"""
        return 'crypto' in str(market or '').lower()

    @staticmethod
    def _parquet_stats(path):
        """iter_batches 只读扫描：返回 (总行数, distinct code 集合)，不整表载入内存。

        【S1 配套】供重命名前校验使用：parquet 内的行数与 code 数必须与本次
        成功读取的 CSV 完全一致，否则拒绝替换目标文件。
        """
        pf = pq.ParquetFile(path)
        total = 0
        codes = set()
        for batch in pf.iter_batches(batch_size=65536, columns=['code']):
            total += batch.num_rows
            codes.update(batch.column('code').to_pylist())
        return total, codes

    def _verify_parquet(self, target_file, expected_file_count):
        """验证Parquet文件（iter_batches 取样，不整表载入内存）。

        【S18 配套 2026-12-11】原实现 `pq.read_table(target_file).slice(0, 10)`
        为取 10 行样本把整个 Parquet（cn 1m 单年可达数 GB）读进内存。
        """
        try:
            parquet_file = pq.ParquetFile(target_file)
            
            # 获取行数
            row_count = parquet_file.metadata.num_rows
            
            # 获取文件大小
            file_size_mb = os.path.getsize(target_file) / (1024 * 1024)
            
            self.logger.info(f"验证结果:")
            self.logger.info(f"  文件: {target_file}")
            self.logger.info(f"  行数: {row_count:,}")
            self.logger.info(f"  文件大小: {file_size_mb:.1f}MB")
            self.logger.info(f"  预期文件数: {expected_file_count}")
            
            # iter_batches 取首个小批量样本验证可读性（不整表读入）
            for batch in parquet_file.iter_batches(batch_size=10):
                sample_df = batch.to_pandas()
                if not sample_df.empty:
                    self.logger.info(f"  样本数据预览:")
                    self.logger.info(f"{sample_df.head()}")
                break
            
            return True
            
        except Exception as e:
            self.logger.error(f"验证Parquet文件失败: {e}")
            return False
