# -*- coding: utf-8 -*-
"""D2-A：期货合约乘数表补全 + 表外显式报错——回归锚点。

背景（artifacts/d2-multiplier-data.md）：数据集 92 真实品种 vs 品种表 39，
表外 56 个曾静默默认乘数 10（BB 胶合板实际 500张/手错 50 倍、SC 原油 1000桶
错 100 倍、ZC 动力煤 200吨错 20 倍）。本测试固化：
  1) 数据集品种全覆盖（GN/WT 乘数待考除外——故意拦截）
  2) 错账锚点乘数
  3) 表外显式 ValueError（静默错账 → 报错）
  4) INE 交易所映射 + 最长前缀优先（BC/LU/PL 不再错配 B/L/P）
  5) validate_order 表外拒单（下单链拦截）
"""
import pytest

from finhack.trader.backtest.markets.cn_future import future_trading_rules_versions as R
from finhack.trader.backtest.markets.cn_future.cn_future_adapter import (
    CnFutureMarketAdapter,
)

# 数据集（codebased cn_future 1d+1m 全年份）真实品种，2026-10-29 盘点 = 92
DATASET_PRODUCTS = """A AD AG AO AP AU B BB BC BR BU BZ C CF CJ CS CU CY EB EC EG ER
FB FG FU GN HC I IC IF IH IM J JD JM JR L LC LG LH LR LU M MA ME NI NR OI OP P PB
PD PF PG PK PM PP PR PS PT PX RB RI RM RO RR RS RU SA SC SF SH SI SM SN SP SR SS T
TA TC TF TS UR V WH WR WS WT Y ZC ZN""".split()

# 乘数待考，故意不录（表外报错拦截，权威源到位后补）；WT 已三源定案录入（D2-B 续）
PENDING_PRODUCTS = {'GN'}


def test_dataset_products_all_in_table():
    """数据集品种（除待考）必须全部在乘数表——新数据品种上线时本测试会提醒补录。"""
    missing = [p for p in DATASET_PRODUCTS
               if p not in PENDING_PRODUCTS and p not in R.CONTRACT_SIZE_RULES]
    assert missing == [], f"数据集品种缺乘数配置: {missing}"


def test_pending_products_blocked():
    """GN 绿豆乘数待考（多源搜索无果）：必须保持表外（报错拦截），禁止静默默认值。"""
    with pytest.raises(ValueError, match='未配置合约乘数'):
        R.get_contract_size('GN2509.CZCE')
    # WT 硬麦已三源定案录入：10吨/手（→PM 普麦接替时单位重设 50）
    assert R.get_contract_size('WT209.CZCE') == 10


def test_known_multipliers():
    """错账锚点（修复前默认 10 的错账倍数实证，见 d2-multiplier-data.md）。"""
    assert R.get_contract_size('BB2509.DCE') == 500   # 胶合板 500张/手（曾错 50 倍）
    assert R.get_contract_size('SC2606.INE') == 1000  # 原油 1000桶/手（曾错 100 倍）
    assert R.get_contract_size('ZC601.CZCE') == 200   # 动力煤 200吨/手（曾错 20 倍）
    assert R.get_contract_size('EC2506.INE') == 50    # 集运指数 50元/点
    assert R.get_contract_size('LG2501.DCE') == 90    # 原木 90立方米/手
    assert R.get_contract_size('PM501.CZCE') == 50    # 普麦 50吨/手
    assert R.get_contract_size('PR509.CZCE') == 15    # 瓶片 15吨/手
    assert R.get_contract_size('SH509.CZCE') == 30    # 烧碱 30吨/手
    assert R.get_contract_size('LC601.GFEX') == 1     # 碳酸锂 1吨/手
    assert R.get_contract_size('PD2601.GFEX') == 1000  # 钯 1000克/手
    assert R.get_contract_size('SI601.GFEX') == 5     # 工业硅 5吨/手
    assert R.get_contract_size('OP601.SHF') == 40     # 胶版印刷纸 40吨/手


def test_d2b_table_recheck_anchors():
    """D2-B 表内复核锚点（2026-10-29 r search 多源交叉，≥2 源一致才改）。

    修正 7 个原表错值：AG 15千克（双源）/ PB 5吨（四源）/ JD 5吨（六源）/
    L·PP·TA 5吨（各 ≥5 源）/ MA 10吨（五源+ME 旧码换码链互证）。
    """
    assert R.get_contract_size('AG2506.SHF') == 15   # 白银 15千克/手（原 10 错）
    assert R.get_contract_size('PB2506.SHF') == 5    # 铅 5吨/手（原 25 错）
    assert R.get_contract_size('JD2509.DCE') == 5    # 鸡蛋 5吨/手（原 10 错）
    assert R.get_contract_size('L2509.DCE') == 5     # 塑料 5吨/手（原 10 错）
    assert R.get_contract_size('PP2509.DCE') == 5    # PP 5吨/手（原 10 错）
    assert R.get_contract_size('TA509.CZCE') == 5    # PTA 5吨/手（原 10 错）
    assert R.get_contract_size('MA509.CZCE') == 10   # 甲醇 10吨/手（原 20 错）
    # 换码链修复后自洽：ME 旧码 == MA 现码
    assert R.get_contract_size('ME509.CZCE') == R.get_contract_size('MA509.CZCE') == 10
    # tick_value 与新乘数自洽（同源错误连带修正）
    assert R.TICK_SIZE_RULES['AG']['tick_value'] == 15
    assert R.TICK_SIZE_RULES['PB']['tick_value'] == 25
    assert R.TICK_SIZE_RULES['L']['tick_value'] == 25
    assert R.TICK_SIZE_RULES['TA']['tick_value'] == 10
    # FU 定案 10（D2-B 续：4 源一致含 2023 修订版合约文本；50吨=交割单位混淆源）
    assert R.get_contract_size('FU2509.SHF') == 10


def test_offtable_raises_with_guidance():
    """表外品种显式报错（携带品种代码与补录指引），替代静默默认 10。"""
    with pytest.raises(ValueError, match='ZZ.*未配置合约乘数'):
        R.get_contract_size('ZZ2509.CZCE')


def test_ine_exchange_mapping():
    """INE 整所此前缺位（五品种错落 cffex 默认分支）。"""
    for sym in ('SC2606.INE', 'BC2606.INE', 'LU2606.INE', 'NR2606.INE', 'EC2506.INE'):
        assert R.get_future_exchange(sym) == 'ine', sym
    # 无后缀形态（策略侧缩写/全码）
    for sym in ('SC2606', 'BC2606', 'LU2606', 'NR2606', 'EC2606'):
        assert R.get_future_exchange(sym) == 'ine', sym
    # INE 时段配置存在（has_night_session 消费）
    assert 'ine' in R.DEFAULT_TRADING_SCHEDULES


def test_longest_prefix_matching():
    """最长前缀优先：BC/LU/PL/AD 等新码不得被 B/L/P/A 短前缀吃掉。

    修复前 get_future_exchange 裸 dict 迭代 startswith——'B' 先命中会把
    BC 归 dce（实际 ine）；'P' 会把 PL/PR/PX/PF 归 dce（实际 czce）。
    """
    cases = {
        'BC2606': 'ine', 'B2606': 'dce',        # BC≠B
        'LU2606': 'ine', 'L2606': 'dce',        # LU≠L
        'PL2607': 'czce', 'P2606': 'dce',       # PL≠P（丙烯陷阱：曾误判 P 连续合约）
        'PR2609': 'czce', 'PF2606': 'czce', 'PX2506': 'czce',
        'AD2606': 'shfe', 'A2606': 'dce',       # AD≠A
        'AO2606': 'shfe',                       # AO≠A（既有条目回归）
        'BZ2606': 'dce', 'CY2606': 'czce', 'C2606': 'dce',   # CY≠C
        'ME601.CZCE': 'czce', 'TC601.CZCE': 'czce',          # 旧码≠M/T
    }
    for sym, expect in cases.items():
        assert R.get_future_exchange(sym) == expect, sym
    # 品种提取同款语义
    assert R.get_future_product('BC2606.INE') == 'BC'
    assert R.get_future_product('PL2607.CZCE') == 'PL'


def test_historical_product_multipliers():
    """历史/换码旧码乘数（1m 历史段数据在库）；换码链乘数一致。"""
    assert R.get_contract_size('TC601.CZCE') == R.get_contract_size('ZC601.CZCE') == 200  # 动力煤
    assert R.get_contract_size('ER309.CZCE') == R.get_contract_size('RI309.CZCE') == 20   # 早籼稻
    assert R.get_contract_size('RO309.CZCE') == R.get_contract_size('OI309.CZCE') == 10   # 菜油
    assert R.get_contract_size('WS309.CZCE') == R.get_contract_size('WH309.CZCE') == 20   # 强麦
    assert R.get_contract_size('ME601.CZCE') == 10   # 甲醇旧码 10吨/手（B 级双源）
    assert R.get_contract_size('JR309.CZCE') == 20   # 粳稻
    assert R.get_contract_size('LR309.CZCE') == 20   # 晚籼稻
    # 已知矛盾记注（表内复核另列）：表内 MA=20 未复核，而甲醇权威 10吨/手（ME 旧码）——
    # 本测试不固化 MA 值，待 D2-B 表内复核定案。


def test_validate_order_offtable_rejected():
    """下单链拦截：表外品种 validate_order 明确拒单（而非成交后按错乘数记账）。"""
    adapter = CnFutureMarketAdapter()
    ok, msg = adapter.validate_order('ZZ2509.CZCE', 1, 1000.0, 'BUY')
    assert ok is False and '未配置合约乘数' in msg, msg
    # 表内品种不受影响（正常进入后续校验链；选未过期合约避开交割月禁令）
    ok2, msg2 = adapter.validate_order('SC2701.INE', 1, 500.0, 'BUY')
    assert ok2 is True, msg2


def test_get_market_info_offtable_degrades():
    """查询接口不炸：表外品种 get_market_info 返回 contract_size=None（交易仍拒单）。"""
    adapter = CnFutureMarketAdapter()
    info = adapter.get_market_info('ZZ2509.CZCE')
    assert info['contract_size'] is None
    # 表内品种照常
    assert adapter.get_market_info('SC2606.INE')['contract_size'] == 1000


# ==== D2-C：最小变动价位（tick）表补全 + tick_value 自洽（2026-10-29）====

# 鸡蛋报价单位 1元/500千克：tick_value=10 是换算特例（1元/500kg × 5吨=10×500kg）
JD_TICK_VALUE_SPECIAL = 10


def test_tick_table_covers_all_multipliers():
    """tick 表覆盖乘数表全部品种（GN 无乘数不在内）——新品种补乘数时本测试提醒同步补 tick。"""
    missing = [p for p in R.CONTRACT_SIZE_RULES if p not in R.TICK_SIZE_RULES]
    assert missing == [], f"品种缺 tick 配置: {missing}"


def test_tick_value_self_consistent():
    """tick_value 必须等于 tick_size × 合约乘数（JD 500千克报价特例除外）。

    D2-C 修正前 6 处不自洽（旧乘数时代遗留/误抄）：IC/TS/SN/JM/CF/LH。
    """
    for product, entry in R.TICK_SIZE_RULES.items():
        expected = entry['tick_size'] * R.CONTRACT_SIZE_RULES[product]
        if product == 'JD':
            expected = JD_TICK_VALUE_SPECIAL
        assert entry['tick_value'] == pytest.approx(expected), (
            f"{product}: tick_value={entry['tick_value']} != tick×size={expected}")


def test_tick_size_d2c_anchors():
    """D2-C 定案锚点（来源见 TICK_SIZE_RULES 注释：r search 两轮交叉+官方修订公告）。"""
    # EC 集运指数：INE 2026-05-11 起 0.1→0.5 点（五源公告，「跳动一下25元」互证）
    assert R.get_tick_size('EC2506.INE') == 0.5
    assert R.get_tick_value('EC2506.INE') == 25
    # TS 2年期国债：中金所合约优化 0.005→0.002（现行值，原表为上市旧值）
    assert R.get_tick_size('TS2509.CFFEX') == 0.002
    assert R.get_tick_value('TS2509.CFFEX') == 40
    # LC 碳酸锂：广期所公告 50→20
    assert R.get_tick_size('LC601.GFEX') == 20
    # OI 菜油 2018-05-16 起 2→1；RO 旧码时代约本 2（换码≠tick 继承）
    assert R.get_tick_size('OI509.CZCE') == 1
    assert R.get_tick_size('RO309.CZCE') == 2
    # V PVC 现行 1（2019-03 前 5）；V→tick_value=1×5=5
    assert R.get_tick_size('V509.DCE') == 1
    assert R.get_tick_value('V509.DCE') == 5
    # D2-C 修正的 6 处 tick_value
    assert R.get_tick_value('IC2506.CFFEX') == 40    # 原 100 不自洽
    assert R.get_tick_value('SN509.SHF') == 10       # 原 50 不自洽
    assert R.get_tick_value('JM509.DCE') == 30       # 原 60 旧乘数遗留；「盈亏30元」互证
    assert R.get_tick_value('CF509.CZCE') == 25      # 原 50 不自洽
    assert R.get_tick_value('LH509.DCE') == 80       # 原 16 误抄乘数；「一个点80元」互证
    # 典型补录值
    assert R.get_tick_size('SC2606.INE') == 0.1      # 原油 0.1元/桶
    assert R.get_tick_size('BB509.DCE') == 0.05      # 胶合板 0.05元/张
    assert R.get_tick_size('FB509.DCE') == 0.5       # 纤维板 0.5元/立方米
    assert R.get_tick_size('PL610.CZCE') == 1        # 丙烯（郑商所合约文本双源）
    assert R.get_tick_size('WT209.CZCE') == 1        # 硬麦


def test_tick_size_offtable_uses_type_default():
    """表外品种 tick 走分类型默认（不炸）——D2-C 决策：tick 错值影响粒度非账目量纲，
    且 94 数据集品种已全覆盖，默认仅作未来新品种过渡兜底（与乘数硬拦截策略的
    差异理由见 DEFAULT_TICK_SIZE 注释）。"""
    # ZZ 表外（不在前缀映射，CZCE 后缀归 czce → agricultural）：分类型默认 1
    assert R.get_tick_size('ZZ2509.CZCE') == 1
