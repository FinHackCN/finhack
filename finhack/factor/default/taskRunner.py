import os
import re
import sys
import time
import datetime as _dt
import pandas as pd
from filelock import FileLock  # 需要安装：pip install filelock
from runtime.constant import *
from finhack.library.config import Config
# from finhack.factor.default.preCheck import preCheck
from finhack.factor.default.indicatorEngine import indicatorEngine
from finhack.factor.default.alphaEngine import alphaEngine
from finhack.factor.default.factorManager import factorManager   # 前置检查用 inspectFactor（B06）
import finhack.library.log as Log


# ============ M4-3 因子层耗时监控（2026-11-04） ============
# 设计约束：改动只落在 taskRunner / update_all 日志链路——不修改 alphaEngine /
# factorAnalyzer 源码，运行时包装（monkeypatch）由本模块安装与还原。
# 结构化日志: <LOGS_DIR>/factor_timing/records.jsonl，每行一条：
#   {"ts","date","factor","market","year","seconds","status","full_rebuild","source","drill"}
# 消费方: demo_project/scripts/factor_timing_report.py（日汇总+top10+7天冷启动+2σ告警）。
_ORIG_COMPUTEALPHA = None     # 原始 alphaEngine.computeAlpha（install 时捕获；fork 子进程继承）
_ORIG_COMPUTEINDICATOR = None
_TIMING_CTX = {}              # {'market','year','full_rebuild','source'}——fork 继承给 worker


class factorTiming:
    """因子层耗时结构化记录。所有方法吞异常——监控链路故障不得影响计算主流程。"""

    DIR_ENV = 'FACTOR_TIMING_DIR'
    FULL_REBUILD_ENV = 'FACTOR_TIMING_FULL_REBUILD'
    _warned_fallback = False

    @staticmethod
    def dir():
        """记录目录：env FACTOR_TIMING_DIR > runtime LOGS_DIR/factor_timing > 系统临时目录。

        【2026-12-09 开箱即用修复】兜底位置原来硬编码成生产 demo_project 的日志目录（B07 同类）：
        在别的机器上不存在，在仓库旁边的项目里则会把记录写进别人的目录。"""
        d = os.environ.get(factorTiming.DIR_ENV, '').strip()
        if d:
            return d
        try:
            base = LOGS_DIR  # runtime.constant（<项目>/data/logs/）
            if base and os.path.isabs(base):
                return os.path.join(base.rstrip('/'), 'factor_timing')
        except Exception:  # noqa: BLE001
            pass
        import tempfile
        d = os.path.join(tempfile.gettempdir(), 'finhack_factor_timing')
        if not factorTiming._warned_fallback:
            factorTiming._warned_fallback = True
            print(f"[factorTiming] 不在项目目录下，因子耗时记录写到临时目录 {d}", file=sys.stderr, flush=True)
        return d

    @staticmethod
    def record(factor, market, year, seconds, status='ok', full_rebuild=False,
               source='', drill=False, date=None):
        """追加一条 JSONL 记录。多 worker 并发 append，单行 <4KB 依赖 O_APPEND 原子性。"""
        try:
            import json
            d = factorTiming.dir()
            os.makedirs(d, exist_ok=True)
            rec = {
                'ts': _dt.datetime.now().isoformat(timespec='seconds'),
                'date': date or _dt.date.today().isoformat(),
                'factor': str(factor)[:120],
                'market': str(market)[:40],
                'year': str(year)[:12],
                'seconds': round(float(seconds), 3),
                'status': str(status)[:16],
                'full_rebuild': bool(full_rebuild),
                'source': str(source)[:40],
                'drill': bool(drill),
            }
            with open(os.path.join(d, 'records.jsonl'), 'a', encoding='utf-8') as f:
                f.write(json.dumps(rec, ensure_ascii=False) + '\n')
            return True
        except Exception as e:  # noqa: BLE001
            print(f'[factorTiming] record 失败(不影响主流程): {e}', flush=True)
            return False

    @staticmethod
    def year_label(start_date, end_date='now'):
        """年标签：单年 → '2026'；跨年(全量重算) → '2010-2026'。"""
        try:
            s = str(start_date or '').replace('-', '')[:4]
            e = str(end_date or 'now').replace('-', '')
            if not e or e.lower() == 'now':
                e = _dt.date.today().strftime('%Y%m%d')
            e = e[:4]
            return s if (s and s == e) else f'{s}-{e}'
        except Exception:
            return str(start_date)[:12]

    @staticmethod
    def is_full_rebuild(start_date, end_date='now'):
        """全量回归重算判定：显式 env 优先；否则日期跨度 > 400 天(跨年全历史)视为重算。
        当年整年区间(日常增量/年初 rollover)不算——那本就是每日正常负载。"""
        if os.environ.get(factorTiming.FULL_REBUILD_ENV, '').strip().lower() in ('1', 'true', 'yes'):
            return True
        try:
            s = str(start_date or '').replace('-', '')[:8]
            e = str(end_date or 'now').replace('-', '')
            if not s:
                return False
            if not e or e.lower() == 'now':
                e = _dt.date.today().strftime('%Y%m%d')
            d0 = _dt.datetime.strptime(s, '%Y%m%d').date()
            d1 = _dt.datetime.strptime(e[:8], '%Y%m%d').date()
            return (d1 - d0).days > 400
        except Exception:
            return False

    @staticmethod
    def install(market, freq='1d', start_date='', end_date='now', source='taskRunner'):
        """安装运行时计时包装（幂等）：包装 alphaEngine.computeAlpha 与
        indicatorEngine.computeIndicator。包装函数定义在本模块（模块级可 pickle，
        mp.Pool/ProcessPoolExecutor 经引用序列化后在 worker 内可用）。
        不改 alphaEngine/indicatorEngine 源码——只在本进程（及其 fork 子进程）内生效。"""
        global _ORIG_COMPUTEALPHA, _ORIG_COMPUTEINDICATOR
        try:
            if _ORIG_COMPUTEALPHA is None:
                _ORIG_COMPUTEALPHA = alphaEngine.computeAlpha
                alphaEngine.computeAlpha = _timed_computeAlpha
            if _ORIG_COMPUTEINDICATOR is None:
                _ORIG_COMPUTEINDICATOR = indicatorEngine.computeIndicator
                indicatorEngine.computeIndicator = _timed_computeIndicator
            _TIMING_CTX.clear()
            _TIMING_CTX.update({
                'market': str(market)[:40],
                'year': factorTiming.year_label(start_date, end_date),
                'full_rebuild': factorTiming.is_full_rebuild(start_date, end_date),
                'source': str(source)[:40],
            })
            print(f"[factorTiming] installed: market={market} year={_TIMING_CTX['year']} "
                  f"full_rebuild={_TIMING_CTX['full_rebuild']} source={source}", flush=True)
        except Exception as e:  # noqa: BLE001
            print(f'[factorTiming] install 失败(不影响主流程): {e}', flush=True)


def _timed_computeAlpha(alpha_item, market="cn_stock", freq="1d", start_date='',
                        end_date='', code_list=[]):
    """alphaEngine.computeAlpha 的计时包装（worker 进程内执行）。
    原函数自身捕获异常并返回 {'status': 'error'}，故 status 从返回值取。"""
    t0 = time.time()
    try:
        orig = _ORIG_COMPUTEALPHA if _ORIG_COMPUTEALPHA is not None else alphaEngine.computeAlpha
        r = orig(alpha_item, market=market, freq=freq, start_date=start_date,
                 end_date=end_date, code_list=code_list)
        st = r.get('status', 'ok') if isinstance(r, dict) else 'ok'
        return r
    except Exception:
        st = 'error'
        raise
    finally:
        name = alpha_item.get('name', '?') if isinstance(alpha_item, dict) else str(alpha_item)[:60]
        factorTiming.record(name, _TIMING_CTX.get('market', market),
                            _TIMING_CTX.get('year', ''), time.time() - t0,
                            status=st, full_rebuild=_TIMING_CTX.get('full_rebuild', False),
                            source=_TIMING_CTX.get('source', 'taskRunner:alpha'))


def _timed_computeIndicator(market, freq, indicator_list, process_num="auto",
                            start_date="", end_date="", code_list=[], save=True):
    """indicatorEngine.computeIndicator 的计时包装（按指标组记录）。"""
    t0 = time.time()
    st = 'ok'
    try:
        orig = (_ORIG_COMPUTEINDICATOR if _ORIG_COMPUTEINDICATOR is not None
                else indicatorEngine.computeIndicator)
        return orig(market, freq, indicator_list, process_num=process_num,
                    start_date=start_date, end_date=end_date, code_list=code_list, save=save)
    except Exception:
        st = 'error'
        raise
    finally:
        name = indicator_list if isinstance(indicator_list, str) else ','.join(map(str, indicator_list or []))
        factorTiming.record(name[:120], _TIMING_CTX.get('market', market),
                            _TIMING_CTX.get('year', ''), time.time() - t0,
                            status=st, full_rebuild=_TIMING_CTX.get('full_rebuild', False),
                            source=_TIMING_CTX.get('source', 'taskRunner:indicator'))
# ============ M4-3 因子层耗时监控 end ============


# ============ 因子计算的前置检查（2026-12-09 开箱即用修复，B06） ============
# 公式类因子（alpha）的数据来源是「行情 → 基础字段入库」生成的 pkl（open/high/low/close/volume…）。
# 原实现：基础字段一个都没有时，每个因子都记一句「所有区间均无有效结果」，进程仍然 exit 0——
# 新用户以为算完了，其实什么都没产出。现在在开算之前先查一次，缺了就说明怎么做并非零退出。
BASE_FIELDS = ('open', 'high', 'low', 'close', 'volume')


def normalize_date_arg(value):
    """factor 模块内部按 YYYYMMDD 解析日期（factorManager.timeSplit 等），而 trader 模块的写法是
    'YYYY-MM-DD'。新用户照着 trader 的写法给 factor 传 '2024-01-01'，会得到一串
    "time data '2024-01-01' does not match format '%Y%m%d'" 的 traceback。
    这里在入口统一成 YYYYMMDD；'now'/空/None 原样返回。【2026-12-09 开箱即用修复】"""
    s = str(value or '').strip()
    if not s or s.lower() == 'now':
        return value
    m = re.match(r'^(\d{4})-(\d{1,2})-(\d{1,2})(?:[ T].*)?$', s)
    if m:
        return f"{m.group(1)}{int(m.group(2)):02d}{int(m.group(3)):02d}"
    return value


def missing_base_fields(market, freq='1d', start_date='', end_date='', fields=BASE_FIELDS):
    """返回在 market/freq 下完全没有 pkl 的基础字段名（任一标的的 pkl 存在即算有）。

    start_date / end_date 可为空、'now'、'YYYYMMDD' 或 'YYYY-MM-DD'（只用到年份；
    两边都给才按年份目录找，否则看全部年份）。"""
    y1 = str(start_date or '')[:4]
    y2 = str(end_date or '')[:4] if str(end_date or '').lower() != 'now' else ''
    sd = y1 if y1.isdigit() else None
    ed = y2 if y2.isdigit() else None
    if not (sd and ed):
        sd = ed = None
    missing = []
    for f in fields:
        info = None
        try:
            info = factorManager.inspectFactor(f, market=market, freq=freq,
                                               start_date=sd, end_date=ed, only_exists=True)
        except Exception as e:  # noqa: BLE001 —— 检查本身出错按「没有」处理，不影响后面给出指引
            print(f"[factor] 检查基础字段 {f} 出错: {type(e).__name__}: {e}", file=sys.stderr)
        if not (info or {}).get('exists'):
            missing.append(f)
    return missing


def base_field_years(market, freq):
    """因子库里已有基础字段（close.pkl）的年份（【v19】）：给「请求区间里没有、别的年份有」的提示用。"""
    base = os.path.join(str(FACTORS_DIR), 'matrix', str(market), str(freq))
    years = []
    if os.path.isdir(base):
        for y in sorted(os.listdir(base)):
            yd = os.path.join(base, y)
            if not (y.isdigit() and os.path.isdir(yd)):
                continue
            for code in sorted(os.listdir(yd))[:200]:
                if os.path.exists(os.path.join(yd, code, 'close.pkl')):
                    years.append(y)
                    break
    return years


def base_fields_hint(market, freq, missing, start_date='', end_date=''):
    have = base_field_years(market, freq)
    sd, ed = str(start_date or ''), str(end_date or '')
    extra = ''
    if have and sd.isdigit() and ed.isdigit():
        req = [str(y) for y in range(int(sd[:4]), int(ed[:4]) + 1)]
        if not (set(req) & set(have)):
            # 【v19 2026-12-16】模板默认区间与新项目实际采到的年份对不上时，原来只说「请先 factor init」——
            # 用户刚做完 factor init，被这句话带偏。现在写明库里有哪几年、区间该怎么改。
            extra = ("\n库里已有基础字段的年份："
                     f"{'～'.join([have[0], have[-1]]) if len(have) > 1 else have[0]}（共 {len(have)} 年），"
                     f"与请求区间 {sd}～{ed} 没有交集。两种改法：\n"
                     f"  · 只算库里有的年份：finhack factor run market={market} task_list=<清单> start_date={have[0]}0101 end_date={have[-1]}1231\n"
                     f"  · 把缺的年份先入库：finhack factor init market={market} start_date={sd} end_date={ed}"
                     "（前提是行情里有这些年份）\n"
                     "（区间默认值来自 data/config/args.conf 的 [factor-default-run]；不写 start_date / end_date = 有基础字段的年份全算）")
    return (
        f"【finhack】因子计算中止（退出码 2）：{market}/{freq} 在请求区间 {sd or '全部年份'}～{ed or '全部年份'} 内没有行情基础字段数据"
        f"（缺：{', '.join(missing)}）。\n"
        "公式类因子（alpha）依赖行情的 open/high/low/close/volume 等基础字段 pkl，"
        "请先完成「行情 → 基础字段入库」：\n"
        f"    finhack factor init market={market} freq={freq}\n"
        "（前提是行情已经在 data/market/kline/ 下：用 finhack collector run --vendor=akshare（免费）或 --vendor=tushare 采集，"
        "或拷入现成的行情文件）" + extra)


# ============ 因子计算的前置检查 end ============


def _list_dir_names(market, kind):
    """factorlist/{kind}/{market}/ 下（含 x{freq} 子目录）所有清单文件名。"""
    names = set()
    base = os.path.join(CONFIG_DIR, 'factorlist', kind, market)
    for dp, _dns, fns in os.walk(base):
        if '__pycache__' in dp:
            continue
        names.update(f for f in fns if not f.endswith(('.pyc', '.py')) and f != '__init__.py')
    return names


def task_lists_found(market, freq, task_list):
    """task_list（逗号分隔的清单名）里，在 alphalist/indicatorlist 目录中确实存在的那些。"""
    names = [t.strip() for t in str(task_list or '').split(',') if t.strip()]
    have = _list_dir_names(market, 'alphalist') | _list_dir_names(market, 'indicatorlist')
    return [n for n in names if n in have]


def task_list_hint(market, freq, task_list):
    have = sorted(_list_dir_names(market, 'alphalist') | _list_dir_names(market, 'indicatorlist'))
    where = os.path.join(CONFIG_DIR, 'factorlist')
    return (
        f"【finhack】因子计算中止（退出码 2）：{market} 下找不到清单 {task_list!r}。\n"
        f"task_list 要填 data/config/factorlist/alphalist/{market}/… 里的清单文件名（多个用逗号分隔）；"
        f"当前可用的清单有：{', '.join(have) if have else '（一个都没有）'}。\n"
        f"清单里每行一个公式，例如 alpha101 的写法；目录：{where}")


def _year_range(start_date, end_date):
    """inspectFactor 只认 YYYYMMDD（None = 不限年份）：空串 / 'now' / 其它写法一律按「不限年份」。"""
    def _ok(s):
        s = str(s or '').strip()
        return len(s) == 8 and s.isdigit()
    sd, ed = str(start_date or '').strip(), str(end_date or '').strip()
    return (sd, ed) if (_ok(sd) and _ok(ed)) else (None, None)


def indicator_unresolved_hint(market, freq, task_list, names):
    return (
        f"【finhack】因子计算中止（退出码 2）：清单 {task_list} 里 {len(names)} 条指标，一条都解析不到指标函数。\n"
        "常见原因：\n"
        f"  1) 公式清单放错了目录：alpha 公式（alpha101 那种写法）要放在 data/config/factorlist/alphalist/{market}/x{freq}/ 下，"
        "算出来的因子名是 <清单名>_<序号>；\n"
        "  2) 指标名与指标函数对不上：指标名写成 <函数名>_<参数…>_<shift>（不带参数就是 <函数名>_0），"
        "指标模块在 indicators/<市场或 _common>/x1d/ 下，函数里要有 df['<函数名>…'] = … 的赋值。\n"
        f"解析不到的条目（前 10 个）：{', '.join(names[:10])}")


def indicator_no_output_hint(market, freq, names, start_date, end_date):
    return (
        f"【finhack】因子计算中止（退出码 2）：{len(names)} 个指标都能解析，但 {market}/{freq} 在 "
        f"{start_date or '全部年份'} ~ {end_date or '全部年份'} 下一个都没有落盘。\n"
        "常见原因：①行情基础字段没有入库（先做 finhack factor init market=… freq=…）；"
        "②指标计算时缺数据或缺服务，看上面的 ERROR / WARNING 日志；③指定的日期区间里没有交易日。\n"
        f"没有产出的指标（前 10 个）：{', '.join(names[:10])}")


_ALPHA_EXC = re.compile(r'\b(NameError|SyntaxError|KeyError|TypeError|ValueError|FormulaEvalError|'
                        r'ZeroDivisionError|AttributeError|IndexError|ImportError|ModuleNotFoundError)\b')
_SELF_UNDEFINED = re.compile(r"\bname ['\"]self['\"] is not defined")     # 只认 self 本身（B127）

def classify_alpha_error(err):
    """公式失败的原因类别（给汇总用）。

    【B140 2026-12-15】运行期的报错是「公式求值失败 [名字] NameError: … | 公式: …」——异常类型不在开头，
    原来只认「以异常类型名开头」：29 条恒失败公式被截成 29 个「公式求值失败 [某某] NameError」类别，
    看不出原因。现在在整句里找异常类型；找不到的（空值、没见过的 status…）仍取冒号前的第一段。
    【B127 2026-12-24】「公式里引用了 self」只认 name 'self' is not defined（单双引号都行）——
    原来的 `'self' in e and 'not defined' in e` 会把 name 'myself' / 'self_close' 未定义也归到这一类，汇总里指错方向。"""
    e = str(err or '')
    if not e.strip():
        return '未知'
    if _SELF_UNDEFINED.search(e):
        return '公式里引用了 self'
    if 'identically-labeled' in e:
        return '带索引的 Series 直接比较（公式里要用 .values）'
    m = _ALPHA_EXC.search(e)
    kind = m.group(1) if m else ''
    if kind == 'NameError':
        m2 = re.search(r"name '(\w+)' is not defined", e)
        return f"未实现算子/未知函数({m2.group(1)})" if m2 else '未实现算子/未知函数'
    if kind == 'SyntaxError':
        return '公式语法错误'
    if kind == 'FormulaEvalError' and 'sum(x, N)' in e:
        return 'sum 单参（要写成 sum(x, N)）'
    if kind == 'TypeError' and '实参与定义不符' in e:
        return '算子参数与定义不符(TypeError)'
    if kind == 'TypeError' and '窗口参数' in e:
        return '窗口参数不是常数(TypeError)'
    if kind == 'KeyError' or '必需的列' in e or '缺少字段' in e or '缺字段' in e:
        return '缺输入列'
    if kind:
        return kind
    return (e.split(':', 1)[0] or '未知').strip()[:40]


def summarize_alpha(results, alpha_list, limit=12):
    """把 computeAlphaBatch 的返回值汇总成一段话（stderr）；返回 (退出码, 失败清单[(名字, 类别)])。

    status：ok=算出了结果 / skipped=库里的结果已是最新、这次没算（B131）/ empty、error=失败。
    退出码：有成功或「已是最新」就是 0；一条成功的都没有（全失败）才是 3。"""
    items = [r for r in (results or []) if isinstance(r, dict)]
    if not items:
        return 0, []
    ok = [r for r in items if r.get('status') == 'ok']
    # 【B131 2026-12-15】B59 的「已不旧于依赖字段，跳过计算」原来落到 status=empty，在这里被算成失败：
    # 输入没有变化的那天（周末 / 节假日 / 当天第二次运行）公式清单全是「失败」，退出码 3，还提示去 factor init。
    skipped = [r for r in items if r.get('status') == 'skipped']
    bad = [(str(r.get('name', '?')), classify_alpha_error(r.get('error'))) for r in items
           if r.get('status') not in ('ok', 'skipped')]
    skip_part = f"、已是最新跳过 {len(skipped)}" if skipped else ''
    if bad:
        by = {}
        for name, kind in bad:
            by.setdefault(kind, []).append(name)
        print(f"【finhack】alpha 公式 {len(items)} 条：成功 {len(ok)}{skip_part}、失败 {len(bad)}（失败清单按原因归类，各原因最多列 {limit} 条）：",
              file=sys.stderr, flush=True)
        for kind, names in sorted(by.items(), key=lambda kv: -len(kv[1])):
            print(f"  - {kind}：{len(names)} 条  {', '.join(names[:limit])}{'…' if len(names) > limit else ''}",
                  file=sys.stderr, flush=True)
        if not ok and not skipped:
            print("  全部失败：检查基础字段是否已入库（finhack factor init）与公式；退出码 3", file=sys.stderr, flush=True)
    elif skipped and not ok:
        print(f"【finhack】alpha 公式 {len(items)} 条都已是最新（库里的结果不旧于依赖字段），这次没有重算；"
              f"要强制重算设 FINHACK_FACTOR_FORCE=1。", file=sys.stderr, flush=True)
    return (0 if (ok or skipped) else 3), bad


class taskRunner:
    @staticmethod
    def runTask(args):
        # 【v19】去掉每次 `factor run` 都往 stdout 打的调试行（Namespace(...) / running task...）；
        # 要看解析后的参数用 FINHACK_CLI_DEBUG=1。
        # 【2026-12-09 开箱即用修复】原来直接读 args.task_list：模板 args.conf 的 [factor] 节没有这个键，
        # 不带 task_list 执行会 AttributeError；清单名写错则「什么都不算、exit 0」。
        task_list = getattr(args, 'task_list', '') or ''
        args.task_list = task_list
        if not task_list:
            print(f"【finhack】因子计算中止（退出码 2）：没有指定 task_list（要算哪张清单）。\n"
                  f"{task_list_hint(args.market if hasattr(args, 'market') else 'cn_stock', getattr(args, 'freq', '1d'), '')}",
                  file=sys.stderr, flush=True)
            sys.exit(2)
        if not task_lists_found(args.market, args.freq, task_list):
            print(task_list_hint(args.market, args.freq, task_list), file=sys.stderr, flush=True)
            sys.exit(2)
        # 日期写法归一化（见 normalize_date_arg）：带横线的 'YYYY-MM-DD' → 'YYYYMMDD'
        args.start_date = normalize_date_arg(getattr(args, 'start_date', ''))
        args.end_date = normalize_date_arg(getattr(args, 'end_date', ''))
        # 【v19 2026-12-16】不写区间 = 有基础字段的年份全算。引擎的 timeSplit 只认 YYYYMMDD，空串会让整张清单
        # 「time data '' does not match format」全失败（以前模板把区间写死成 2016～2023 才没暴露）。
        if not args.start_date or not args.end_date:
            _years = base_field_years(args.market, args.freq)
            _today = _dt.datetime.now()
            if not args.start_date:
                args.start_date = (f'{_years[0]}0101' if _years
                                   else (_today - _dt.timedelta(days=365 * 10)).strftime('%Y0101'))
            if not args.end_date or str(args.end_date).lower() == 'now':
                args.end_date = _today.strftime('%Y%m%d')
            print(f"[factor] 没指定区间：按 {args.start_date[:4]}～{args.end_date[:4]} 算"
                  f"（起点取库里最早有基础字段的年份；要限定就用 start_date= / end_date=）", flush=True)
        # M4-3: 安装每因子耗时计时（结构化日志见 factorTiming.dir()）
        factorTiming.install(
            getattr(args, 'market', 'cn_stock'), getattr(args, 'freq', '1d'),
            start_date=getattr(args, 'start_date', '') or '',
            end_date=getattr(args, 'end_date', '') or 'now',
            source='taskRunner')
        indicator_list = indicatorEngine.getIndicatorList(args.market,args.freq,task_list)
        alpha_list = alphaEngine.get_alpha_list(args.market,args.freq,task_list)

        # 【2026-12-12 走查 B53】清单里的指标一条都解析不到时，原来各打印一句 wrong indicator_name 就被丢掉，
        # 引擎只算那组虚拟基础字段，命令行照样退出码 0、0 产出（典型：把公式清单放进了 indicatorlist/ 目录）。
        # 现在开算之前先分出「解析得到 / 解析不到」：全部解析不到 → 指引并非零退出；部分解析不到 → 提示后继续。
        resolved, unresolved = indicatorEngine.resolveIndicatorList(indicator_list, args.market, args.freq)
        if indicator_list and not resolved:
            print(indicator_unresolved_hint(args.market, args.freq, task_list, unresolved), file=sys.stderr, flush=True)
            sys.exit(2)
        if unresolved:
            print(f"【finhack】提示：清单 {task_list} 里有 {len(unresolved)} 条指标解析不到指标函数，已跳过："
                  f"{', '.join(unresolved[:10])}{'…' if len(unresolved) > 10 else ''}", file=sys.stderr, flush=True)

        def _guard_base_fields():
            # B06：开算前先确认基础字段在。一个都没有（新项目还没做「行情 → 基础字段入库」的典型
            # 状态）→ 给出指引并非零退出，而不是逐因子记一句日志后 exit 0；只是部分缺失 → 告警后继续
            # （多数公式只用 close，不因个别字段缺失拦住整批计算）。
            _missing = missing_base_fields(args.market, args.freq,
                                           getattr(args, 'start_date', ''), getattr(args, 'end_date', ''))
            if len(_missing) == len(BASE_FIELDS):
                print(base_fields_hint(args.market, args.freq, _missing,
                                       getattr(args, 'start_date', ''), getattr(args, 'end_date', '')),
                      file=sys.stderr, flush=True)
                sys.exit(2)
            if _missing:
                _msg = (f"【finhack】提示：{args.market}/{args.freq} 的基础字段缺少 {', '.join(_missing)}，"
                        "用到这些字段的因子会计算失败（可用 finhack factor init 补齐）。")
                print(_msg, file=sys.stderr, flush=True)

        # 【2026-12-12】纯公式清单（清单里没有指标任务）先查基础字段、再让指标引擎动手。
        # 原因：指标引擎会把 5 个常用基础字段当成一组「虚拟指标」去算；模板指标模块的命名对齐引擎约定
        # （ta_lib→ts_ta_lib、myfactors→mix_myfactors）之后，这一组不再报「未知指标类型」，而是真的从行情
        # 把 close_0/high_0/… 按全市场现算一遍（一个季度 78 秒、每个标的一套 pkl），于是「一个都没有就中止
        # 并指引 factor init」永远轮不到触发——新项目不改配置直接 factor run 会闷头算全市场。
        # 带指标任务的清单保持原顺序（指标可能正好产出基础字段，算完再查）。
        if alpha_list and not resolved:
            _guard_base_fields()
        indicatorEngine.computeIndicatorBatch(args.market,args.freq,indicator_list,start_date=args.start_date,end_date=args.end_date,process_num=getattr(args,'process_num','auto'))
        if alpha_list and resolved:
            _guard_base_fields()

        # 【2026-12-12 走查 B53】落盘后验：指标都能解析、却一个都没落盘（没做基础字段入库、缺服务、
        # 区间内没有交易日、子进程全部出错……）同样不能退出码 0。只是部分指标没产出 → 提示后继续
        # （财务 / 资金流这类依赖外部数据源的指标，在没有数据的项目里本来就算不出来）。
        if resolved:
            _sd, _ed = _year_range(getattr(args, 'start_date', ''), getattr(args, 'end_date', ''))
            _persisted = []
            for _n in resolved:
                try:
                    _info = factorManager.inspectFactor(_n, market=args.market, freq=args.freq,
                                                        start_date=_sd, end_date=_ed, only_exists=True)
                except Exception:  # noqa: BLE001 —— 检查本身出错按「没有」处理
                    _info = None
                if (_info or {}).get('exists'):
                    _persisted.append(_n)
            if not _persisted:
                print(indicator_no_output_hint(args.market, args.freq, resolved,
                                               getattr(args, 'start_date', ''), getattr(args, 'end_date', '')),
                      file=sys.stderr, flush=True)
                sys.exit(2)
            if len(_persisted) < len(resolved):
                _miss = [n for n in resolved if n not in _persisted]
                print(f"【finhack】提示：{len(_miss)} 个指标在本次区间内没有落盘（缺数据源或计算失败，看上面的日志）："
                      f"{', '.join(_miss[:10])}{'…' if len(_miss) > 10 else ''}", file=sys.stderr, flush=True)
        # 保持原样：无条件调用（空清单由 computeAlphaBatch 自己处理）
        results = alphaEngine.computeAlphaBatch(args.market,args.freq,alpha_list,start_date=args.start_date,end_date=args.end_date,process_num=getattr(args,'process_num','auto'))
        # 【走查 B16 2026-12-14】公式失败要有汇总：原来每条失败的公式只在日志里各刷几行 ERROR、进程 exit 0——
        # 生产 29 条未实现算子的公式每次重算都失败，没人看得见。现在按原因类别汇总到 stderr；
        # 部分失败仍 exit 0（生产的 alpha 清单里长期有几条未实现公式，不 让 update_all 天天红），全部失败 exit 3。
        _code, _bad = summarize_alpha(results, alpha_list)
        if _code:
            sys.exit(_code)
