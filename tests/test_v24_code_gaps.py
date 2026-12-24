# -*- coding: utf-8 -*-
"""v24（2026-12-17，开源项目自检 OSS-15）：已登记未修的功能缺陷 B176、B179～B183——修前红、修后绿。

  B176  项目模板里的 trader/rqalpha/ 是 2023 旧版宿主副本，按「项目里的文件优先」遮蔽框架自带的新版 rqalpha 宿主
        （读 strategies/{市场}/）。删掉模板里的副本：新项目直接用框架宿主；已有项目自带的副本不受影响（仍优先）。
  B179  回测中心 / 首页回测列表 / 策略中心点开一份报告时，编辑器一侧的标题与代码停在原来打开的策略上。
        现在跟随到报告所属策略（只读同步：不清报告、不动回测区间 / 引擎、不退出模型回测模式；编辑器有未保存修改时不切）。
  B180  读一个不存在的 SQLite 采集库（finhack check 后半段的 SELECT / table_exists）会把 0 表的库文件和 -shm 建出来。
        现在库文件不存在时读操作直接按「没有」返回，不落任何盘；写操作（采集入库）照旧建库。
  B181  trainer run 训练数据为空抛 ValueError（traceback、退出码 1）→ UserFacingError（退出码 4、消息写清依次检查什么）。
  B182  factor calc 是旧动作，直接跑是裸 AttributeError → 按用法错误处理（退出码 2、列出可用动作、指明用 factor run task_list=）。
  B183  factor analys_all 把 open / close / *_hfq / returns 这些基础字段与 pred_<模型id> 也当因子逐个分析 → 跳过并说明。

零网络、不碰生产；子进程用例用临时项目。B179 的行为用例用本机 node 执行 dashboard.html 里的真实函数（没有 node 就跳过）。"""
import json
import os
import re
import shutil
import subprocess
import sys
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEMPLATE = os.path.join(ROOT, 'finhack', 'widgets', 'templates', 'empty_project')
HTML = os.path.join(ROOT, 'finhack', 'widgets', 'dashboard', 'dashboard.html')


def _run(argv, cwd, timeout=240):
    env = dict(os.environ)
    env['PYTHONPATH'] = ROOT + os.pathsep + env.get('PYTHONPATH', '')
    env['FINHACK_LOG_LEVEL'] = 'ERROR'
    return subprocess.run([sys.executable, '-m', 'finhack.core.command.finhack'] + argv, cwd=str(cwd), env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout)


@pytest.fixture(scope='module')
def project(tmp_path_factory):
    """按模板新建的真实项目（子进程用例都在它里面跑）；db.conf 指到没人监听的端口，用例不写任何数据库。"""
    base = tmp_path_factory.mktemp('v24')
    p = base / 'proj'
    r = _run(['project', 'create', '-p', str(p)], base)
    assert r.returncode == 0, r.stderr[-800:]
    conf = p / 'data' / 'config' / 'db.conf'
    conf.write_text(conf.read_text(encoding='utf-8').replace('port=3307', 'port=3399').replace('port=6380', 'port=6399'),
                    encoding='utf-8')
    return p


# --------------------------------------------------------------------------- B176

class TestB176TemplateRqalpha:
    def test_template_no_longer_ships_the_legacy_rqalpha_host(self):
        legacy = os.path.join(TEMPLATE, 'trader', 'rqalpha')
        assert not os.path.exists(legacy), '模板里的 trader/rqalpha/ 会按「项目优先」遮蔽框架自带的新版 rqalpha 宿主'
        # qmt / miniqmt / sim 曾「按决定保留」（B173）；2026-12-19 用户裁决推翻：实测它们与 BaseLoader 契约不符
        # （类无 __init__(args) → TypeError 且 rc=0），模板不再带，快照在 versions/legacy-template-hosts-20261219/
        for d in ('trader/qmt', 'trader/miniqmt', 'trader/sim'):
            assert not os.path.exists(os.path.join(TEMPLATE, d)), d
        assert os.path.isdir(os.path.join(TEMPLATE, 'strategies/cn_stock'))

    def test_new_project_resolves_rqalpha_vendor_to_the_framework_host(self, project):
        """修前：新项目里 trader/rqalpha/rqalpha_trader.py 存在 → ClassLoader 加载的是读 strategy/ 的旧副本。"""
        from finhack.core.loader.class_loader import ClassLoader
        user = os.path.join(str(project), 'trader', 'rqalpha', 'rqalpha_trader.py')        # = BaseLoader.user_module_path
        mod = ClassLoader.get_module(module_path='finhack.trader.rqalpha.rqalpha_trader', user_module_path=user)
        fw = os.path.join(ROOT, 'finhack', 'trader', 'rqalpha')
        assert os.path.realpath(mod.__file__).startswith(os.path.realpath(fw) + os.sep), mod.__file__
        assert hasattr(mod, 'RqalphaTrader')
        src = open(mod.__file__, encoding='utf-8').read()
        assert "'strategies'" in src and '__strategy__' in src                               # 新版宿主读 strategies/{市场}/
        assert not os.path.exists(user)

    def test_existing_project_copy_still_takes_precedence(self, tmp_path):
        """已有项目自带的副本不受模板影响：「项目里的文件优先」这条规矩本身不变。"""
        from finhack.core.loader.class_loader import ClassLoader
        user = tmp_path / 'proj' / 'trader' / 'rqalpha' / 'rqalpha_trader.py'
        user.parent.mkdir(parents=True)
        user.write_text("class RqalphaTrader:\n    marker = 'project-copy'\n", encoding='utf-8')
        mod = ClassLoader.get_module(module_path='finhack.trader.rqalpha.rqalpha_trader', user_module_path=str(user))
        assert os.path.realpath(mod.__file__) == os.path.realpath(str(user))
        assert mod.RqalphaTrader.marker == 'project-copy'


# --------------------------------------------------------------------------- B179

_NODE_HARNESS = r"""
const fs = require('fs');
const src = fs.readFileSync(process.argv[2], 'utf8');
function grab(name) {
  const m = new RegExp('async function ' + name + '\\([^)]*\\)\\{[\\s\\S]*?\\n\\}\\n').exec(src);
  if (!m) { throw new Error('dashboard.html 里找不到函数 ' + name); }
  return m[0];
}
(async () => {
  const state = {};
  const menu = { value: 'bt_history' };
  const edDirty = { value: false };
  let bt, ed, log;
  function reset(report, opts) {
    opts = opts || {};
    bt = { strategy: opts.model ? 'AITopNStrategy' : 'buyhold', market: 'cn_stock', start: '2024-01-02', end: '2025-12-31',
           vendor: 'backtest', showModel: !!opts.model, model_id: opts.model ? 'm1' : '', report: null };
    ed = { market: 'cn_stock', name: 'buyhold', content: '# buyhold' };
    edDirty.value = !!opts.dirty;
    log = { api: [], toast: [], monaco: [], loadStrategies: 0 };
    state.report = report;
  }
  async function api(q) {
    log.api.push(q);
    if (q.indexOf('backtest/') === 0) { return state.report; }
    if (q.indexOf('strategy_file?') === 0) { return { content: '# source ' + q }; }
    return { ok: true };
  }
  function toast(m, k) { log.toast.push([k, m]); }
  async function nextTick() {}
  async function showBacktest(id) {                       // 与页面里的契约一致：报告读到 true，读不到 false
    const r = await api('backtest/' + id + '?page=1&size=50');
    if (r.error) { toast(r.error, 'error'); return false; }
    bt.report = r; return true;
  }
  async function drawBT() {}
  async function loadStrategies() { log.loadStrategies++; }
  function initMonaco() { log.monaco.push('init'); }
  function _setEditorValue(v) { log.monaco.push('set:' + v); }
  eval(grab('syncEditorToReport'));
  eval(grab('openBacktestReport'));
  const rep = (s, m) => ({ strategy: s, market: m, nav: [1, 1], dates: [], bench_nav: [], excess_nav: [], drawdown: [], trades: [] });
  const snap = () => ({ ed: { market: ed.market, name: ed.name, content: ed.content }, menu: menu.value,
    bt: { strategy: bt.strategy, market: bt.market, start: bt.start, vendor: bt.vendor, hasReport: !!bt.report,
          showModel: bt.showModel, model_id: bt.model_id },
    api: log.api.slice(), toast: log.toast.slice(), monaco: log.monaco.slice(), loadStrategies: log.loadStrategies });
  const out = {};
  reset(rep('ma_cross', 'cn_stock')); await openBacktestReport('inst-1'); out.normal = snap();
  reset(rep('ma_cross', 'cn_stock'), { dirty: true }); await openBacktestReport('inst-2'); out.dirty = snap();
  reset(rep('ma_cross', 'cn_stock'), { model: true }); await openBacktestReport('inst-3'); out.model = snap();
  reset(rep('ma_cross', 'hk_stock')); await openBacktestReport('inst-4'); out.otherMarket = snap();
  reset({ error: '回测不存在' }); await openBacktestReport('inst-5'); out.reportError = snap();
  console.log(JSON.stringify(out));
})().catch(e => { console.error(e && e.stack || e); process.exit(3); });
"""


class TestB179EditorFollowsReport:
    """回测中心点行 → 报告是 ma_cross 的，编辑器标题与代码也必须是 ma_cross（修前停在 buyhold，只有一条错位提示条）。"""

    def _src(self):
        return open(HTML, encoding='utf-8').read()

    def _scenarios(self, tmp_path):
        node = shutil.which('node')
        if not node:
            pytest.skip('本机没有 node：B179 的行为用例需要 node 执行 dashboard.html 里的真实函数')
        js = tmp_path / 'harness.js'
        js.write_text(_NODE_HARNESS, encoding='utf-8')
        r = subprocess.run([node, str(js), HTML], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=120)
        assert r.returncode == 0, r.stderr[-1500:]
        return json.loads(r.stdout.strip().splitlines()[-1])

    def test_opening_a_report_switches_the_editor_to_its_strategy(self, tmp_path):
        o = self._scenarios(tmp_path)
        n = o['normal']
        assert n['ed']['name'] == 'ma_cross' and n['ed']['market'] == 'cn_stock'
        assert n['ed']['content'] == '# source strategy_file?market=cn_stock&name=ma_cross'
        assert 'strategy_file?market=cn_stock&name=ma_cross' in n['api']
        assert any(v.startswith('set:# source strategy_file?market=cn_stock&name=ma_cross') for v in n['monaco']), n['monaco']
        assert n['menu'] == 'strategy_edit' and n['bt']['hasReport'] is True           # 报告照常显示，没有被清掉
        assert n['bt']['strategy'] == 'ma_cross' and n['bt']['market'] == 'cn_stock'    # 「运行回测」跑的就是编辑器里这个策略
        assert n['bt']['start'] == '2024-01-02' and n['bt']['vendor'] == 'backtest'     # 只读同步：区间 / 引擎不动
        assert not [t for t in n['toast'] if t[0] in ('warning', 'error')], n['toast']

    def test_unsaved_edits_are_never_discarded(self, tmp_path):
        o = self._scenarios(tmp_path)
        d = o['dirty']
        assert d['ed']['name'] == 'buyhold' and d['ed']['content'] == '# buyhold'
        assert d['bt']['hasReport'] is True
        assert any(t[0] == 'warning' and '未保存' in t[1] and 'ma_cross' in t[1] for t in d['toast']), d['toast']

    def test_model_backtest_mode_is_left_alone(self, tmp_path):
        o = self._scenarios(tmp_path)
        m = o['model']
        assert m['ed']['name'] == 'ma_cross'
        assert m['bt']['strategy'] == 'AITopNStrategy' and m['bt']['showModel'] is True and m['bt']['model_id'] == 'm1'

    def test_other_market_reloads_the_strategy_list(self, tmp_path):
        o = self._scenarios(tmp_path)
        k = o['otherMarket']
        assert k['ed']['market'] == 'hk_stock' and k['ed']['name'] == 'ma_cross'
        assert k['loadStrategies'] >= 1 and k['bt']['market'] == 'hk_stock'

    def test_report_that_cannot_be_loaded_leaves_the_editor_alone(self, tmp_path):
        o = self._scenarios(tmp_path)
        e = o['reportError']
        assert e['ed']['name'] == 'buyhold' and e['bt']['hasReport'] is False
        assert not any(q.startswith('strategy_file?') for q in e['api'])

    def test_every_list_entry_opens_through_the_shared_helper(self):
        """四个入口（首页回测列表 / 回测中心行 / 模拟盘对比跳转 / 策略中心时间线）都走 openBacktestReport。"""
        src = self._src()
        assert 'async function openBacktestReport(id)' in src
        for old in ("showBacktest(b.instance_id);menu='strategy_edit'",
                    "menu='strategy_edit';showBacktest(b.instance_id)",
                    "showBacktest(items[0].instance_id);menu.value='strategy_edit'",
                    "menu.value='strategy_edit';showBacktest(r.id)"):
            assert old not in src, old
        assert len(re.findall(r"openBacktestReport\(", src)) >= 5                # 定义 1 处 + 调用 4 处
        assert re.search(r"showBacktest,openBacktestReport,", src), 'openBacktestReport 要交给页面模板使用'
        body = re.search(r"async function showBacktest\(id\)\{([\s\S]*?)\n\}\n", src).group(1)
        assert re.search(r"toast\(r\.error,'error'\);return false;", body) and body.rstrip().endswith('return true;')


# --------------------------------------------------------------------------- B180

class TestB180SqliteReadsDoNotCreateTheDb:
    def _adapter(self, tmp_path):
        from finhack.library.db_adpter.sqlite_adapter import SQLiteAdapter
        p = tmp_path / 'data' / 'db' / 'tushare.sqlite'
        return SQLiteAdapter({'path': str(p)}), p

    def test_reads_on_a_missing_db_file_return_nothing_and_create_nothing(self, tmp_path):
        a, p = self._adapter(tmp_path)
        assert a.table_exists('astock_basic') is False
        assert a.column_exists('astock_basic', 'ts_code') is False
        assert a.select_to_list('select * from astock_basic') == []
        assert a.select('select 1') == [] and a.select_one('select 1') is None
        assert a.select_to_df('select * from astock_basic').empty
        assert a.get_table_columns('astock_basic') == []
        assert a.get_database_info() == {}
        assert not p.parent.exists(), sorted(os.listdir(tmp_path))                 # 修前：4096 字节的空库 + -shm，连 data/db/ 都建出来
        assert not os.path.exists(str(p) + '-shm') and not os.path.exists(str(p) + '-wal')

    def test_writes_still_create_the_db(self, tmp_path):
        """采集入库靠写操作建库：这条不能被上面的改动误伤。"""
        import pandas as pd
        a, p = self._adapter(tmp_path)
        assert a.exec_sql('CREATE TABLE t (x INTEGER)') is True
        assert p.exists()
        a.to_sql(pd.DataFrame({'x': [1, 2]}), 't2')
        assert a.select_to_list('select count(*) as n from t2')[0]['n'] == 2
        assert a.table_exists('t2') is True and a.column_exists('t2', 'x') is True
        assert 'journal_mode' in a.get_database_info()

    def test_check_on_a_project_without_the_collector_db_leaves_no_db_files(self, tmp_path, monkeypatch):
        """finhack check：采集库不存在 → 文件口径统计（B144）；后半段的 SELECT / table_exists 不再把库建出来。"""
        from types import SimpleNamespace
        from finhack.library.db_adpter.adapter_factory import DbAdapterFactory
        from finhack.library.db import DB
        from finhack.check.default import default_check as DC
        db = tmp_path / 'data' / 'db' / 'tushare.sqlite'
        cfg = tmp_path / 'config'
        cfg.mkdir()
        (cfg / 'db.conf').write_text(f'[tushare]\ntype=sqlite\ndb=tushare\npath={db}\n', encoding='utf-8')
        monkeypatch.setenv('FINHACK_CONFIG_DIR', str(cfg) + os.sep)
        monkeypatch.setattr(DC, 'BASE_DIR', str(tmp_path))
        monkeypatch.setattr(DC, 'DATA_DIR', str(tmp_path / 'data'))
        monkeypatch.setattr(DC, 'KLINE_DIR', str(tmp_path / 'data' / 'market' / 'kline'))
        monkeypatch.setattr(DC, 'CACHE_DIR', str(tmp_path / 'data' / 'cache'))
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()
        chk = DC.DefaultCheck(SimpleNamespace())
        chk._check_database()
        assert chk.report['data']['status'] == 'not_found' and chk.report['data']['mode'] == 'files'
        chk._check_data_coverage()
        chk._check_data_continuity()
        chk._check_csv_data_integrity()
        DbAdapterFactory._adapters.clear()
        DB._adapters.clear()
        assert not os.path.exists(str(db)) and not os.path.exists(str(db) + '-shm'), 'finhack check 把不存在的采集库建出来了'


# --------------------------------------------------------------------------- B181

class TestB181EmptyTrainingData:
    @staticmethod
    def _no_db(monkeypatch):
        import pandas as pd
        from finhack.library.db import DB
        from finhack.trainer import recorder
        monkeypatch.setattr(DB, 'select_to_df', staticmethod(lambda sql, connection='default': pd.DataFrame()))
        monkeypatch.setattr(recorder, 'ensure_tables', lambda: True)
        monkeypatch.setattr(recorder, 'new_run', lambda **kw: 'run-test')
        monkeypatch.setattr(recorder, 'finish_run', lambda *a, **k: None)
        return recorder

    def test_lightgbm_empty_training_data_is_a_user_facing_error(self, monkeypatch):
        from finhack.library.user_error import UserFacingError
        from finhack.trainer.lightgbm.lightgbm_trainer import LightgbmTrainer
        self._no_db(monkeypatch)
        t = LightgbmTrainer()
        monkeypatch.setattr(t, 'getLGBTrainData', lambda **kw: (None, None, None, None))
        with pytest.raises(UserFacingError) as ei:                                  # 修前：ValueError（traceback、退出码 1）
            t.start_train(market='cn_stock', freq='1d', start_date='20190101', valid_date='20220101',
                          end_date='20231231', matrix_list=['alpha101_001'], vector_list=[], label='abs', shift=10)
        msg = str(ei.value)
        assert ei.value.exit_code == 4 and '训练数据为空' in msg
        assert 'finhack factor init' in msg and 'finhack factor run' in msg        # 消息写清依次检查什么

    def test_sklearn_empty_training_data_is_a_user_facing_error_too(self, monkeypatch):
        from finhack.library.user_error import UserFacingError
        from finhack.trainer.sklearn.sklearn_trainer import SklearnTrainer
        self._no_db(monkeypatch)
        t = SklearnTrainer()
        monkeypatch.setattr(t, 'getTrainData', lambda **kw: (None, None, None, None, None, None))
        with pytest.raises(UserFacingError) as ei:
            t.start_train(market='cn_stock', freq='1d', start_date='20190101', valid_date='20220101',
                          end_date='20231231', matrix_list=['alpha101_001'], vector_list=[], label='abs', shift=10)
        assert ei.value.exit_code == 4 and '训练数据为空' in str(ei.value)

    def test_cli_path_exits_4_with_the_checklist_and_no_traceback(self, monkeypatch, capsys):
        """走真实的命令行分发（Core.do_action → LightgbmTrainer.run → start_train）：退出码 4、打印检查清单、无 traceback。
        在进程内做而不起子进程：子进程里 recorder / DB 对着连不上的 MySQL 逐条重试，要几分钟才走到数据检查。"""
        from types import SimpleNamespace
        from finhack.core.core import Core
        from finhack.trainer.lightgbm.lightgbm_trainer import LightgbmTrainer
        self._no_db(monkeypatch)
        monkeypatch.setattr(LightgbmTrainer, 'getLGBTrainData', lambda self, **kw: (None, None, None, None))
        ns = SimpleNamespace(module='trainer', action='run', vendor=None, background=False, market='cn_stock', freq='1d',
                             start_date='20190101', valid_date='20220101', end_date='20231231', matrix_list='alpha101_001',
                             vector_list='', label='abs', shift='10', param='', loss='l2', filter_name='', replace=False)
        core = Core.__new__(Core)
        core.args = ns
        core.action = 'run'
        core.project_path = ''
        core.module = type('M', (), {})
        core.class_name = 'L'
        monkeypatch.setattr(core.module, 'L', lambda a: LightgbmTrainer(a), raising=False)
        with pytest.raises(SystemExit) as ei:                                      # 修前：ValueError 一路冒出去（命令行 = traceback + 退出码 1）
            core.do_action()
        err = capsys.readouterr().err
        assert ei.value.code == 4, err[-600:]
        assert '训练数据为空' in err and 'finhack factor init' in err and 'finhack factor run' in err
        assert 'Traceback' not in err and 'ValueError' not in err


# --------------------------------------------------------------------------- B182

class TestB182FactorCalc:
    def test_calc_is_guided_to_factor_run_not_a_traceback(self, project):
        """修前：裸 AttributeError（Namespace 没有 formula）、退出码 1。"""
        r = _run(['factor', 'calc'], project)
        assert r.returncode == 2, (r.returncode, r.stderr[-800:])
        assert '旧版动作' in r.stderr and 'factor run' in r.stderr and 'task_list' in r.stderr and '可用动作' in r.stderr
        assert 'Traceback' not in r.stderr and 'AttributeError' not in r.stderr
        r2 = _run(['factor', 'calc', 'formula=(close-open)/open'], project)
        assert r2.returncode == 2 and 'task_list' in r2.stderr and 'Traceback' not in r2.stderr

    def test_retired_action_hint_is_registered_without_internal_ids(self):
        from finhack.core import cli_spec
        hint = cli_spec.RETIRED_ACTIONS['factor']['calc']
        assert 'factor run task_list=' in hint and not re.search(r'\bB\d{2,3}\b', hint)   # 帮助文案不泄露内部编号


# --------------------------------------------------------------------------- B183

class TestB183AnalysAllSkipsNonFactors:
    def _factor(self, monkeypatch, names):
        from finhack.factor.default import default_factor as DF, factorAnalyzer as FA, factorManager as FM
        seen = []
        monkeypatch.setattr(FA.factorAnalyzer, 'analys', staticmethod(lambda **kw: seen.append(kw['factor_name']) or True))
        monkeypatch.setattr(FM.factorManager, 'list_factors', staticmethod(lambda **kw: list(names)))
        f = DF.DefaultFactor.__new__(DF.DefaultFactor)
        f.args = types.SimpleNamespace(market='cn_stock', freq='1d', stock300='', start_date='20240101', end_date='20241231')
        return f, seen

    def test_base_fields_and_predictions_are_not_analysed(self, monkeypatch, capsys):
        f, seen = self._factor(monkeypatch, ['alpha101_001', 'alpha101_002', 'close', 'open_hfq', 'returns', 'vwap_hfq',
                                             'volume', 'pred_0123abcd'])
        f.analys_all()
        assert seen == ['alpha101_001', 'alpha101_002']                              # 修前：8 个全分析，价格类「因子」霸榜
        out = capsys.readouterr().out
        assert '跳过' in out and 'close' in out and 'pred_0123abcd' in out and 'factor analys --factor=' in out

    def test_nothing_left_to_analyse_says_so(self, monkeypatch, capsys):
        f, seen = self._factor(monkeypatch, ['close', 'pred_x'])
        f.analys_all()
        assert seen == []
        out = capsys.readouterr().out
        assert '没有可分析的因子' in out and 'factor run' in out
