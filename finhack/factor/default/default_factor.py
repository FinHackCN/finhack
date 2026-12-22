import random
import sys
from runtime.constant import *
from finhack.library.config import Config
# 单股因子计算(compute)待迁移：indicatorEngine 仅提供批量接口 computeIndicator，详见 compute()
from finhack.factor.default.indicatorEngine import indicatorEngine
from finhack.factor.default.alphaEngine import alphaEngine
from finhack.factor.default.taskRunner import taskRunner
from finhack.factor.default.factorManager import factorManager
from finhack.factor.default.factorAnalyzer import factorAnalyzer
from finhack.factor.default.factorMining import factorMining
from finhack.library.db import DB
import finhack.library.log as Log


class DefaultFactor:
    def __init__(self, args):
        self.args = args

    def run(self):
        taskRunner.runTask(self.args)

    def init(self):
        """行情 → 基础字段入库（`finhack factor init`）——`factor run` 的前置步骤。

        可选参数：market(默认 cn_stock) freq(默认 1d) start_date end_date codes(逗号分隔) process_num。
        退出码：0 全部成功；1 有失败的标的；3 没有任何产出（行情/标的清单缺失）。
        """
        from finhack.factor.default.baseFields import init_base_fields
        market = getattr(self.args, 'market', None) or 'cn_stock'
        freq = getattr(self.args, 'freq', None) or '1d'
        codes = [c for c in str(getattr(self.args, 'codes', '') or '').replace(',', ' ').split() if c]
        res = init_base_fields(
            market, freq=freq,
            start_date=(getattr(self.args, 'start_date', '') or None),
            end_date=(getattr(self.args, 'end_date', '') or None),
            code_list=codes or None,
            process_num=getattr(self.args, 'process_num', 'auto'))
        if res['ok'] > 0:
            print(f"基础字段已入库：{market}/{freq} 成功 {res['ok']} 个标的"
                  f"（空行情 {res['empty']}，失败 {res['err']}），用时 {res['seconds']:.0f}s。"
                  f"\n接下来可以计算因子了：finhack factor run market={market} freq={freq} task_list=<清单名>")
        sys.exit(0 if res['err'] == 0 and res['ok'] > 0 else (3 if res['ok'] == 0 else 1))

    def test(self):
        print(self.args)

    def compute(self):
        # 旧版 indicatorCompute.computeFactorByStock 在当前版未迁移（indicatorEngine 仅提供批量接口）。
        # 如需单股计算：indicatorEngine.computeIndicator(market, freq, [factor], code_list=[code])
        # 【2026-12-22 净室走查 B11】原来直接 raise NotImplementedError → 一段 traceback、退出码 1；未实现是框架侧的事，
        # 给一句人话 + 改用 factor run（只算一只用 codes=），退出码 2（用法/没有开始），不出 traceback。
        factor = getattr(self.args, 'factor', None) or '<因子名>'
        print(f"【finhack】factor compute（单股因子计算）在当前版本没有实现。\n"
              f"  改用: finhack factor run market={getattr(self.args, 'market', 'cn_stock')} "
              f"freq={getattr(self.args, 'freq', '1d')} task_list=<清单名> codes=<代码>\n"
              f"  （清单在 data/config/factorlist/alphalist/<市场>/x<频率>/ 下；只算一只标的就加 codes=600036.SH；"
              f"要看某只股票的因子值用 finhack factor show --factor={factor}）\n"
              f"  更多: finhack factor run -h", file=sys.stderr, flush=True)
        sys.exit(2)      # 非 run 动作的返回值不构成退出码（core.do_action 约定），这里自己退出

    def todb(self):
        factor = self.args.factor

    def list(self):
        market = getattr(self.args, 'market', 'cn_stock')
        freq = getattr(self.args, 'freq', '1d')
        print(factorManager.list_factors(market=market, freq=freq))

    def show(self):
        market = getattr(self.args, 'market', 'cn_stock')
        freq = getattr(self.args, 'freq', '1d')
        factor_name = self.args.factor
        # 【走查 B17 2026-12-14】原来不传日期 → loadFactors 的默认区间是 2020 年（对新项目恒为空表）。
        # 现在读 start_date / end_date，缺省近一年（end_date='now'）；命令行 factor show factor=x start_date=20240101 可覆盖。
        import datetime as _dt
        start_date = getattr(self.args, 'start_date', '') or (_dt.date.today() - _dt.timedelta(days=365)).strftime('%Y%m%d')
        end_date = getattr(self.args, 'end_date', '') or 'now'
        factor = factorManager.loadFactors(matrix_list=[factor_name], market=market, freq=freq,
                                           start_date=str(start_date), end_date=str(end_date))
        print(factor)
        if not factor.empty:
            print(factor.describe())

    def _analys_dates(self):
        """factor analys / analys_all 的分析区间。

        【B147 2026-12-15】原来两个动作都不把 start_date / end_date 传给 factorAnalyzer.analys，
        命令行与 args.conf 给的日期被丢掉，恒用函数默认的 2010～2020（新项目的数据大多不在这段，
        alphalens 还会因样本大量丢弃直接抛异常、退出码 1）。现在：没给 = 近三年（end_date='now'），
        与 factor show（B17）同一口径；给了就原样透传。
        """
        import datetime as _dt
        start_date = str(getattr(self.args, 'start_date', '') or
                         (_dt.date.today() - _dt.timedelta(days=3 * 365)).strftime('%Y%m%d'))
        end_date = str(getattr(self.args, 'end_date', '') or 'now')
        return start_date, end_date

    def analys(self):
        market = getattr(self.args, 'market', 'cn_stock')
        freq = getattr(self.args, 'freq', '1d')
        factor_name = self.args.factor
        stock300 = self.args.stock300.split(',') if getattr(self.args, 'stock300', '') else []
        start_date, end_date = self._analys_dates()
        factorAnalyzer.analys(factor_name=factor_name, source='default', replace=True,
                              code_list=stock300, market=market, freq=freq,
                              start_date=start_date, end_date=end_date)
        factorAnalyzer.alphalens(factor_name=factor_name, market=market, freq=freq, code_list=stock300,
                                 start_date=start_date, end_date=end_date)

    @staticmethod
    def _is_not_factor(name):
        """基础字段（open / close / *_hfq / returns …）与训练产出（pred_<模型id>）也躺在因子库目录里，但它们不是因子。"""
        from finhack.factor.default.baseFields import FIELDS, HFQ_FIELDS
        return name in FIELDS or name in HFQ_FIELDS or name.startswith('pred_')

    def analys_all(self):
        market = getattr(self.args, 'market', 'cn_stock')
        freq = getattr(self.args, 'freq', '1d')
        factor_list = factorManager.list_factors(market=market, freq=freq)
        # 【v24 B183 2026-12-17】因子库目录里还有 factor init 写的基础字段（open / high / low / close / volume / amount /
        # vwap / returns 与 *_hfq）和训练产出的 pred_<模型id>。原来它们也被逐个当成因子算 IC / IR——价格水平类「因子」
        # 没有选股含义，却因为数值稳定在榜单前排霸榜。analys_all 跳过它们；要单独看用 factor analys --factor=<名>。
        skip = {f for f in factor_list if self._is_not_factor(f)}
        if skip:
            shown = ', '.join(sorted(skip)[:12]) + ('…' if len(skip) > 12 else '')
            print(f"analys_all 跳过 {len(skip)} 个非因子项（基础字段 / 预测值）：{shown}"
                  f"——要单独分析它们用 finhack factor analys --factor=<名>")
            factor_list = [f for f in factor_list if f not in skip]
        if not factor_list:
            print(f"因子库里没有可分析的因子（{market}/{freq}）：先 finhack factor run market={market} task_list=<清单名>")
            return 0
        stock300 = self.args.stock300.split(',') if getattr(self.args, 'stock300', '') else []
        start_date, end_date = self._analys_dates()
        for factor in factor_list:
            factorAnalyzer.analys(factor_name=factor, source='default', replace=False,
                                  code_list=stock300, market=market, freq=freq, ignore_error=True,
                                  start_date=start_date, end_date=end_date)

    def mining(self):
        method = self.args.method
        market = getattr(self.args, 'market', 'cn_stock')
        freq = getattr(self.args, 'freq', '1d')
        start_date = getattr(self.args, 'start_date', '20180101')
        end_date = getattr(self.args, 'end_date', '20221231')
        stock25 = self.args.stock25.split(',')
        stock300 = self.args.stock300.split(',')

        if method == "gplearn":
            # 【2026-12-22 净室走查 B21】原来 while True 无限挖（永不退出），且 min_n / max_n 没登记 → 给了 stock25/stock300
            # 也是 AttributeError 的 traceback（文档自己都写「直接进引擎会 AttributeError」）。现在默认只挖 max_rounds 轮
            # （默认 1；0 = 不限），min_n / max_n 有默认值并登记进帮助。
            max_rounds = int(getattr(self.args, 'max_rounds', 1) or 0)
            rounds = 0
            while True:
                if max_rounds and rounds >= max_rounds:
                    print(f"因子挖掘结束：gplearn 跑了 {rounds} 轮（max_rounds={max_rounds}；0 = 不限）。结果在 factors_mining 表与因子库，dashboard「因子挖掘」页可见。", flush=True)
                    break
                rounds += 1
                min_n = int(getattr(self.args, 'min_n', 5) or 5)
                max_n = int(getattr(self.args, 'max_n', 20) or 20)
                if max_n < min_n:
                    min_n, max_n = max_n, min_n
                # 已分析因子：MySQL factors_analysis；不可达则用 list_factors
                try:
                    df_a = DB.select_to_df(
                        'select factor_name from factors_analysis where factor_name not like "alpha%"', 'finhack')
                    flist = df_a['factor_name'].tolist() if not df_a.empty else []
                except Exception:
                    flist = []
                if not flist:
                    flist = factorManager.list_factors(market=market, freq=freq)
                random.shuffle(flist)
                n = random.randint(min_n, max_n)
                factor_list = flist[:n] + ['open', 'close']

                df25 = factorManager.loadFactors(matrix_list=factor_list, code_list=stock25,
                                                 market=market, freq=freq, start_date=start_date, end_date=end_date)
                if df25 is None or df25.empty:
                    print("mining: 训练数据为空，跳过本轮"); continue
                df25 = df25.reset_index()
                # 【B21】groupby.apply 在标的池只有一只时返回的是转置后的 DataFrame（pandas 2.x），赋值直接
                # 「Columns must be same length as key」；groupby.shift 保持索引，按 code 分组位移再相除。
                df25['Y'] = df25.groupby('code')['close'].shift(-10) / df25.groupby('code')['open'].shift(-1)
                df25 = df25.dropna(subset=['Y'])

                df300 = factorManager.loadFactors(matrix_list=factor_list, code_list=stock300,
                                                  market=market, freq=freq, start_date=start_date, end_date=end_date)
                if df300 is None or df300.empty:
                    continue
                df300 = df300.reset_index()
                df300['Y'] = df300.groupby('code')['close'].shift(-10) / df300.groupby('code')['open'].shift(-1)

                label = df25['Y']
                train = df25.drop(columns=['time', 'code', 'Y'])
                df_tmp = df25.set_index(['time', 'code'])
                df_check = df300.set_index(['time', 'code'])
                factorMining.gplearn(train, label, df_tmp, df_check, source='gplearn',
                                      market=market, freq=freq, start_date=start_date, end_date=end_date)

        elif method.lower() in ("gpt", "chatgpt"):
            factorMining.gpt(self.args.prompt, self.args.model, stock300,
                             market=market, freq=freq, start_date=start_date, end_date=end_date)
        elif method.lower() == "kimi":
            factorMining.kimi(self.args.prompt, self.args.model, stock300,
                              market=market, freq=freq, start_date=start_date, end_date=end_date)

    # 【v24 B182 2026-12-17】旧动作 calc 已移除：它按 formula= 临时算一个因子、把整张表 print 出来再跑 alphalens，
    # 不给 formula 时是裸 AttributeError（Namespace 没有 formula）。现在命令行按「动作不存在」处理——退出码 2、
    # 列出可用动作，并由 cli_spec.RETIRED_ACTIONS 指明改用 finhack factor run task_list=<清单名>。

    def newlist(self):
        pass
        # finhack factor newlist --listname=woldy
