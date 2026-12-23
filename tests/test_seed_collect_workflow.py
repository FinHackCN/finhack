# -*- coding: utf-8 -*-
"""seed-collect 工作流 + script/validate_market_data.py 的守卫（S2.2）。
工作流只能静态核对（真跑在 GitHub runner 上）；校验脚本用合成的最小 market 目录实跑。"""
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WF = os.path.join(ROOT, '.github', 'workflows', 'seed-collect.yml')
SCRIPT = os.path.join(ROOT, 'script', 'validate_market_data.py')


def _yaml():
    import yaml
    return yaml.safe_load(open(WF, encoding='utf-8'))


class TestSeedCollectWorkflow:
    def test_workflow_shape(self):
        d = _yaml()
        job = d['jobs']['collect']
        assert job['runs-on'] == 'ubuntu-latest'
        trig = d.get(True, d.get('on'))            # PyYAML 把 on: 解析成布尔键 True
        # 2026-12-24 首跑实测：GitHub 托管 runner 在美国机房，东方财富的股票列表接口对它返回空（三次重试都一样）。
        # 定时 / 随采集器改动自动跑只会每次都红、白烧 runner 时间——只留手动触发；哪天有了能访问东财的 runner 再打开。
        assert set(trig) == {'workflow_dispatch'}, trig
        assert trig['workflow_dispatch']['inputs']['limit']['default'] == '30'
        steps = job['steps']
        text = '\n'.join(s.get('run', '') for s in steps)
        assert 'pip install -e ".[akshare]"' in text
        assert 'finhack collector run --vendor=akshare limit="$LIMIT" with_adj=true' in text
        assert 'script/validate_market_data.py' in text                 # 打包前按规范校验
        assert 'sha256sum' in text and 'upload-artifact' in str(steps)   # 带 sha256 上传 artifact
        assert text.count('sleep 300') == 1 and 'for i in 1 2 3' in text  # 限流重试 3 次（循环体里等 5 分钟）
        # 2026-12-24 首跑暴露的三处（实跑对照见 tests/test_seed_collect_dryrun.py）
        assert 'set -u -o pipefail' in text and '|| rc=${PIPESTATUS[0]}' in text   # 退出码紧跟命令取，且显式开 pipefail
        assert not any(l.strip().startswith('if finhack collector run') for l in text.splitlines())   # 从 if 语句后面取退出码恒为 0
        assert 'grep -q "一只都采不了"' in text                                      # 一只都采不到：立刻停，不重试
        assert 'mkdir -p "$HOME/$NAME/data"' in text                                # 包内布局 <包名>/data/market（原来少了 market 一层）

    def test_demo_init_accepts_any_package_name(self):
        """seed B 的包名是 finhack-demo-akshare30-<日期>：demo init 只看顶层目录与 data/market，不认包名。"""
        import finhack.demo.default.default_demo as D
        assert D.DEFAULT_PACKAGE.startswith('finhack-demo-')           # 只有「不写 source」时用默认包名


class TestValidateMarketData:
    def _mk(self, root, bad=False):
        k = os.path.join(root, 'data', 'market', 'kline', 'codebased', 'cn_stock', '1d', '2024')
        os.makedirs(k)
        row = 'not-a-time,600036.SH,1,1,1,1,1,1\n' if bad else '2024-01-02 09:30:00+08:00,600036.SH,10,10.5,9.5,10.2,1000,10000\n'
        open(os.path.join(k, '600036.SH.csv'), 'w').write(row)

    def test_good_market_passes(self, tmp_path):
        self._mk(tmp_path)
        r = subprocess.run([sys.executable, SCRIPT, str(tmp_path)], cwd=str(tmp_path), env={**os.environ, 'PYTHONPATH': ROOT,
                              'FINHACK_LOG_LEVEL': 'ERROR'}, capture_output=True, text=True, timeout=120)
        assert r.returncode == 0, r.stderr[-500:]
        assert '错误 0' in r.stdout

    def test_bad_market_fails_with_named_file(self, tmp_path):
        self._mk(tmp_path, bad=True)
        r = subprocess.run([sys.executable, SCRIPT, str(tmp_path)], cwd=str(tmp_path), env={**os.environ, 'PYTHONPATH': ROOT,
                              'FINHACK_LOG_LEVEL': 'ERROR'}, capture_output=True, text=True, timeout=120)
        assert r.returncode == 1 and '600036.SH.csv' in r.stdout

    def test_missing_dir(self, tmp_path):
        r = subprocess.run([sys.executable, SCRIPT, str(tmp_path / 'nope')], capture_output=True, text=True, timeout=60)
        assert r.returncode == 2 and '目录不存在' in r.stdout


class TestDocsWalkthroughWorkflow:
    WF2 = os.path.join(ROOT, '.github', 'workflows', 'docs-walkthrough.yml')

    def test_shape(self):
        import yaml
        d = yaml.safe_load(open(self.WF2, encoding='utf-8'))
        on = d.get(True, d.get('on'))
        assert {'push', 'pull_request', 'workflow_dispatch'} <= set(on)
        assert 'docs/**' in on['push']['paths'] and 'setup.py' in on['push']['paths'] and 'requirements*.txt' in on['push']['paths']
        linux = d['jobs']['quickstart-linux']
        text = '\n'.join(s.get('run', '') for s in linux['steps'])
        for cmd in ('pip install -e .', 'finhack project create', 'finhack demo init', 'finhack factor init', 'finhack factor run',
                    'finhack trainer run', 'finhack trader run --vendor=backtest strategy=buyhold', 'finhack trader run --vendor=backtest strategy=ma_cross',
                    'finhack trader show', 'finhack kline cache', 'finhack trader run --vendor=unitrader channel=paper', 'finhack server run', 'finhack check'):
            assert cmd in text, cmd                                   # 快速开始 8 步 + 体检，每步都在
        for key in ('sha256 校验通过', 'ok=100', 'Saved model', 'score(IC)=', '回测绩效 - 总收益', '回测结果已保存', 'run_id='):
            assert key in text, key                                   # 每步校验关键输出，不只看退出码
        assert 'mysql:8.0' in str(linux['services']) and 'database/finhack_structure.sql' in text   # 框架库真 MySQL + 导表结构
        slim = d['jobs']['quickstart-slim']
        assert set(slim['strategy']['matrix']['os']) == {'macos-latest', 'windows-latest'}
        assert 'finhack demo init' in '\n'.join(s.get('run', '') for s in slim['steps'])

    def test_demo_package_is_shipped_in_repo(self):
        """工作流里 finhack demo init 不带 source：靠仓库自带的包（clone 即得）。"""
        assert os.path.isfile(os.path.join(ROOT, 'examples', 'demo-data', 'finhack-demo-cn_stock-2019-2025.tar.gz.sha256'))
