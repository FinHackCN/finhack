# -*- coding: utf-8 -*-
"""v18（2026-12-15）：dashboard 策略中心「全部回测」时间线里，外部引擎 / 模拟盘（VendorResult）的收益单位是百分数，
native 回测是小数——混在一起显示时 vendor 行曾大 100 倍（模拟盘 −12.54% 显示成 −1254%，超额列同样错）。

  B156  hubRuns：vendor 行 total_return 统一除以 100（与 native / paper 同口径）。
"""
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HTML = os.path.join(ROOT, 'finhack', 'widgets', 'dashboard', 'dashboard.html')


def _hub_runs_src():
    src = open(HTML, encoding='utf-8').read()
    m = re.search(r"const hubRuns=computed\(\(\)=>\{(.*?)\n\}\);", src, re.S)
    assert m, 'hubRuns 计算属性不见了'
    return m.group(1)


class TestB156HubUnits:
    def test_vendor_rows_normalise_percent_to_fraction(self):
        src = _hub_runs_src()
        vendor = [l for l in src.split('\n') if "kind:'vendor'" in l]
        assert len(vendor) == 1
        assert re.search(r"ret:\s*s\.total_return\s*!=\s*null\s*\?\s*s\.total_return\s*/\s*100\s*:\s*null", vendor[0]), \
            'vendor 行的 total_return 是百分数，要除以 100 再与 native（小数）同列显示'

    def test_native_and_paper_rows_are_fractions(self):
        src = _hub_runs_src()
        native = [l for l in src.split('\n') if "kind:'native'" in l][0]
        paper = [l for l in src.split('\n') if "kind:'paper'" in l][0]
        assert 'ret:b.total_return' in native                 # 回测 pkl 里是小数
        assert 'p.ret_pct/100' in paper                       # 模拟盘 ret_pct 是百分数

    def test_vendor_rows_normalise_max_drawdown_too(self):
        """B177（2026-12-16，重拍文档截图时发现）：B156 只把 vendor 行的 total_return 除以 100，max_drawdown 漏了——
        表格那一列按小数用 pct() 渲染，模拟盘 / 外部引擎的回撤大 100 倍（−19.14% 显示成 −1914.59%）。
        VendorResult.summary 的 total_return 与 max_drawdown 都是 round(x * 100, 4)（vendor_common/base.py）。"""
        src = _hub_runs_src()
        vendor = [l for l in src.split('\n') if "kind:'vendor'" in l][0]
        assert re.search(r"dd:\s*s\.max_drawdown\s*!=\s*null\s*\?\s*s\.max_drawdown\s*/\s*100\s*:\s*null", vendor), \
            'vendor 行的 max_drawdown 也是百分数，要除以 100 再与 native（小数）同列显示'
        html = open(HTML, encoding='utf-8').read()
        cell = [l for l in html.split('\n') if 'r.dd!=null' in l]
        assert cell and 'pct(ret(r.dd))' in cell[0], 'hub 表格的回撤列按小数渲染（pct）——三类行的 dd 必须同口径'
