# -*- coding: utf-8 -*-
"""回归测试（2026-12-12 晚，走查 B64）：指标清单 / 公式清单文件支持注释行（# 开头）。

背景：indicatorEngine.getIndicatorList 与 alphaEngine.get_alpha_list 逐行读清单，只跳过空行——写一行 # 说明就会被当成
一条指标 / 一条公式：指标侧多一条解析不到的名字（wrong indicator_name），alpha 侧多出一个算不出来的因子。
生产项目里想给清单写说明只能写到调用它的脚本里。

这里守四件事：
  1. 指标清单三个目录（{market}/x{freq}、_common/x{freq}、{market}/{freq}）里的注释行都被跳过；空行照旧跳过；
     不带下划线的指标名照旧补 _0；
  2. 公式清单（两个目录）里的注释行不是公式；空行照旧占一个行号（原行为）；
  3. 公式名 = {清单名}_{物理行号}：跳过注释行不能让后面的公式改号——dashboard 新建因子按「追加到末尾的下一行」命名，
     已入库的因子名也对应物理行号；
  4. 没有注释的清单，读出来的内容与逐行读文件完全相同（回归）。

零网络、不碰生产配置：runtime 用 conftest 的桩；清单目录指到临时目录。
"""
import os

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

import finhack  # noqa: E402 —— 防呆：被测的 finhack 必须是本树
assert os.path.dirname(os.path.dirname(os.path.abspath(finhack.__file__))) == ROOT, finhack.__file__

IND_LIST = '\n'.join([
    '# 带参数的指标（说明）',
    'RSI_14_0',
    '  # 缩进的注释',
    'VAR_5_0',
    '',
    '   ',
    '\t# 前面只有空白的注释',
    'ATR',
    '',
]) + '\n'
ALPHA_LIST = '\n'.join([
    '($close + 1)',
    '# 注释：下面这条是开盘价减 1',
    '',
    '($open - 1)',
    '  # 缩进的注释',
    '#$high',          # 以 # 开头的整行都是注释，哪怕后面像公式
    '($low * 2)',
]) + '\n'


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    """指标清单与 alpha 清单目录指到临时目录；两个目录布局（带 x 前缀 / 不带）各放一份。"""
    import finhack.factor.default.indicatorEngine as E
    import finhack.factor.default.alphaEngine as A
    root = tmp_path / 'config'
    for rel in ('factorlist/indicatorlist/cn_stock/x1d', 'factorlist/indicatorlist/_common/x1d',
                'factorlist/indicatorlist/cn_stock/1d', 'factorlist/alphalist/cn_stock/x1d',
                'factorlist/alphalist/cn_stock/1d'):
        (root / rel).mkdir(parents=True)
    (root / 'factorlist/indicatorlist/cn_stock/x1d/mylist').write_text(IND_LIST, encoding='utf-8')
    (root / 'factorlist/indicatorlist/cn_stock/x1d/other').write_text('# 不在 task_list 里的文件\nMACD_0\n', encoding='utf-8')
    (root / 'factorlist/indicatorlist/cn_stock/1d/legacy').write_text(IND_LIST, encoding='utf-8')
    (root / 'factorlist/indicatorlist/_common/x1d/common').write_text(IND_LIST, encoding='utf-8')
    (root / 'factorlist/alphalist/cn_stock/x1d/alpha_t').write_text(ALPHA_LIST, encoding='utf-8')
    (root / 'factorlist/alphalist/cn_stock/1d/plain').write_text('($close + 1)\n($open - 1)\n\n($low * 2)\n', encoding='utf-8')
    monkeypatch.setattr(E, 'CONFIG_DIR', str(root) + '/')
    monkeypatch.setattr(A, 'CONFIG_DIR', str(root) + '/')
    E.indicatorEngine.getIndicatorList.cache_clear()
    yield root
    E.indicatorEngine.getIndicatorList.cache_clear()


class TestIndicatorList:

    def test_comment_lines_are_not_indicators(self, cfg):
        from finhack.factor.default.indicatorEngine import indicatorEngine as E
        assert E.getIndicatorList('cn_stock', '1d', 'mylist') == ['RSI_14_0', 'VAR_5_0', 'ATR_0']

    def test_all_three_list_directories(self, cfg):
        from finhack.factor.default.indicatorEngine import indicatorEngine as E
        # 三个目录各一份同名清单：带 x 前缀的市场目录优先，同名文件只在 _common 里出现时也能读到
        assert E.getIndicatorList('cn_stock', '1d', 'mylist,legacy,common,other') == \
            ['RSI_14_0', 'VAR_5_0', 'ATR_0'] * 3 + ['MACD_0']

    def test_order_does_not_depend_on_filesystem_readdir_order(self, cfg, monkeypatch):
        """同一目录下两个清单文件（mylist / other）：结果顺序按文件名，不按文件系统的 readdir 顺序
        （GitHub runner 上 readdir 顺序与本地不同 → CI 上这条清单顺序断言红）。"""
        import os
        import finhack.factor.default.indicatorEngine as M
        real_walk = os.walk

        def reversed_walk(top, *a, **k):
            for root, dirs, files in real_walk(top, *a, **k):
                yield root, dirs, files[::-1]
        monkeypatch.setattr(os, 'walk', reversed_walk)
        M.indicatorEngine.getIndicatorList.cache_clear()
        got = M.indicatorEngine.getIndicatorList('cn_stock', '1d', 'mylist,legacy,common,other')
        M.indicatorEngine.getIndicatorList.cache_clear()
        assert got == ['RSI_14_0', 'VAR_5_0', 'ATR_0'] * 3 + ['MACD_0']

    def test_read_helper(self, cfg):
        from finhack.factor.default.indicatorEngine import indicatorEngine as E
        assert E._readListLines(iter(['  # a', '', 'b', ' c ', '\t# t', 'd\n'])) == ['b', 'c', 'd']
        assert E._readListLines(iter([])) == []


class TestAlphaList:

    def test_comment_lines_are_skipped_and_line_numbers_keep(self, cfg):
        from finhack.factor.default.alphaEngine import alphaEngine as A
        got = A.get_alpha_list('cn_stock', '1d', 'alpha_t')
        assert [(x['name'], x['formula']) for x in got] == [
            ('alpha_t_001', '($close + 1)'),
            ('alpha_t_003', ''),                 # 空行照旧占一个行号（原行为）
            ('alpha_t_004', '($open - 1)'),
            ('alpha_t_007', '($low * 2)'),
        ]
        # 公式名里的行号 = 文件里的物理行号（dashboard 按「第 N 行」找公式、按「下一行」给新因子命名）
        raw = ALPHA_LIST.splitlines()
        for x in got:
            assert raw[int(x['name'][-3:]) - 1].strip() == x['formula'], x

    def test_list_without_comments_is_unchanged(self, cfg):
        from finhack.factor.default.alphaEngine import alphaEngine as A
        got = A.get_alpha_list('cn_stock', '1d', 'plain')
        raw = '($close + 1)\n($open - 1)\n\n($low * 2)\n'.splitlines()
        assert [(x['name'], x['formula']) for x in got] == [('plain_%03d' % i, ln.strip()) for i, ln in enumerate(raw, 1)]
