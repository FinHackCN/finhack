# -*- coding: utf-8 -*-
"""实验管理 Recorder（M5-C）。

三张存储（MySQL finhack 库，全部迁移式 DDL——旧列不动、旧记录字段允许 NULL）：
- auto_train（既有模型注册表，策略消费 model_id）：幂等加列
    run_id        本模型最近一次训练的 run 标识（同 hash 重训=新 run，历史可溯）
    config_json   完整训练配置快照
    code_version  引擎代码版本（git short hash + dirty 标记）
    metrics_json  评估指标（F 包 evaluate 后回填；训练完成先写基础指标）
    daily_pred    推理日更开关（M5-A：1=进每日 preds 链）
- train_runs（新增，run 级）：一次训练行为一条（single/rolling/search）
- train_windows（新增，窗口级）：滚动训练逐窗记录（B 包）

CLI / WebUI 对比入口：compare_runs(ids)。
所有 DB 操作失败降级打印（不阻断训练主链——与既有 auto_train 入库降级同哲学）。
"""
import json
import os
import re
import subprocess
import uuid
from datetime import datetime

from finhack.library.db import DB

_CONN = 'finhack'


def _json_sql_safe(obj) -> str:
    """JSON 序列化且 SQL 字面量安全（MySQL/SQLite/DuckDB 通用）。

    【2026-12-10 修复】旧实现 ensure_ascii=False + .replace("'", '"')：把内容里的
    单引号字符改写成双引号——数据有损且 JSON 非法。新实现：ensure_ascii=True
    （非 ASCII 转 unicode 转义）再把单引号转 u0027 转义（JSON 标准转义，json.loads
    无损还原；SQL 字面量内不再含裸单引号）。根治而非规避；参数化收口另批。
    """
    return json.dumps(obj, ensure_ascii=True, default=str).replace("'", '\\u0027')


_MODEL_ID_RE = re.compile(r'^[0-9a-f]{32}$')


def assert_model_id(model_id):
    """model_id 白名单校验（必须为 32 位小写 hex），不合法抛 ValueError。

    【2026-12 审查修复】DB 门面（MySQL/SQLite/DuckDB 适配器）均 `cursor.execute(sql)` 无参数化，
    trainer 各入口用 f-string / % 把 model_id 拼进 `hash='...'`——model_id 来自 WebUI/API 参数，
    是注入面。在所有对外入口（getPredData / score / evaluate_model / pred_daily / monitor_models）
    先过白名单，等价于参数化的防护效果且改动最小。
    """
    if not isinstance(model_id, str) or not _MODEL_ID_RE.match(model_id):
        raise ValueError(f"非法 model_id {model_id!r}：必须是 32 位小写十六进制（auto_train.hash）")
    return model_id


def assert_model_ids(model_ids):
    """批量版：列表逐个校验，返回原列表。"""
    for m in (model_ids or []):
        assert_model_id(m)
    return model_ids



def _table_exists(table):
    try:
        r = DB.select_to_df(
            f"SELECT table_name FROM information_schema.tables "
            f"WHERE table_schema=DATABASE() AND table_name='{table}'", _CONN)
        return r is not None and not r.empty
    except Exception:
        return False


def _cols(table):
    try:
        r = DB.select_to_df(
            f"SELECT column_name FROM information_schema.columns "
            f"WHERE table_schema=DATABASE() AND table_name='{table}'", _CONN)
        if r is None or r.empty:
            return set()
        col = 'column_name' if 'column_name' in r.columns else 'COLUMN_NAME'
        return set(r[col].astype(str))
    except Exception:
        return set()


def ensure_tables():
    """幂等建表/加列。返回 {'altered': [...]}（本次实际执行的 DDL）。"""
    altered = []
    try:
        # 【B146 2026-12-15】auto_train 等框架表来自 database/finhack_structure.sql——自建 MySQL 没导表结构时
        # 原来下面的 ALTER / INSERT 全部 1146、训练记录静默丢失。先把缺的表按同一份 SQL 补上。
        from finhack.library.schema import ensure_structure_tables
        res = ensure_structure_tables()
        altered += [f'create {t}' for t in res.get('created', [])]
        if not _table_exists('train_runs'):
            DB.exec("""
                CREATE TABLE IF NOT EXISTS train_runs (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    run_id VARCHAR(40) NOT NULL,
                    run_type VARCHAR(16) NOT NULL DEFAULT 'single',
                    model_id VARCHAR(40) DEFAULT NULL,
                    algorithm VARCHAR(32) DEFAULT NULL,
                    market VARCHAR(20) DEFAULT 'cn_stock',
                    freq VARCHAR(8) DEFAULT '1d',
                    config_json TEXT,
                    code_version VARCHAR(64) DEFAULT NULL,
                    status VARCHAR(16) DEFAULT 'running',
                    metrics_json TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    INDEX idx_run (run_id),
                    INDEX idx_model (model_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """, _CONN)
            altered.append('create train_runs')
        if not _table_exists('train_windows'):
            DB.exec("""
                CREATE TABLE IF NOT EXISTS train_windows (
                    id INT AUTO_INCREMENT PRIMARY KEY,
                    run_id VARCHAR(40) NOT NULL,
                    window_no INT NOT NULL,
                    train_start VARCHAR(10), train_end VARCHAR(10),
                    valid_start VARCHAR(10), valid_end VARCHAR(10),
                    test_start VARCHAR(10), test_end VARCHAR(10),
                    window_model_id VARCHAR(40),
                    valid_ic DOUBLE, n_pred INT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    INDEX idx_wrun (run_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """, _CONN)
            altered.append('create train_windows')
        # auto_train 幂等加列（只扩展不破坏：旧记录新列=NULL/默认值）
        at_cols = _cols('auto_train')
        ddl_map = [
            ('run_id', "ALTER TABLE auto_train ADD COLUMN run_id VARCHAR(40) DEFAULT NULL"),
            ('config_json', "ALTER TABLE auto_train ADD COLUMN config_json TEXT"),
            ('code_version', "ALTER TABLE auto_train ADD COLUMN code_version VARCHAR(64) DEFAULT NULL"),
            ('metrics_json', "ALTER TABLE auto_train ADD COLUMN metrics_json TEXT"),
            ('daily_pred', "ALTER TABLE auto_train ADD COLUMN daily_pred TINYINT NOT NULL DEFAULT 0"),
        ]
        for col, ddl in ddl_map:
            if col not in at_cols:
                DB.exec(ddl, _CONN)
                altered.append(f'auto_train+{col}')
    except Exception as ex:
        print(f"[recorder] ensure_tables 降级: {ex}")
    return {'altered': altered}


def code_version():
    """git short hash + dirty 标记（finhack 包仓；git 不可用回退 'unknown'）。"""
    pkg = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    try:
        h = subprocess.run(['git', '-C', pkg, 'rev-parse', '--short', 'HEAD'],
                           capture_output=True, text=True, timeout=10).stdout.strip()
        st = subprocess.run(['git', '-C', pkg, 'status', '--porcelain'],
                            capture_output=True, text=True, timeout=10).stdout.strip()
        return h + ('+dirty' if st else '')
    except Exception:
        return 'unknown'


def new_run(run_type='single', model_id=None, algorithm=None, market='cn_stock', freq='1d',
            config=None, status='running'):
    """开 run：返回 run_id。config 序列化进 config_json。"""
    run_id = uuid.uuid4().hex[:12] + datetime.now().strftime('%m%d%H%M')
    if model_id:
        assert_model_id(model_id)   # 【2026-12-20 全面测试 F2】写路径同样过白名单（原 12-19 修复只在外部入口加了 assert_model_id）
    # 【2026-12-10 修复】见 _json_sql_safe：内容无损且 SQL 字面量安全
    cfg = _json_sql_safe(config or {})
    try:
        ensure_tables()
        DB.exec(
            "INSERT INTO train_runs (run_id, run_type, model_id, algorithm, market, freq, "
            "config_json, code_version, status) VALUES ('%s','%s','%s','%s','%s','%s','%s','%s','%s')"
            % (run_id, run_type, model_id or '', algorithm or '', market, freq,
               cfg, code_version(), status), _CONN)
    except Exception as ex:
        print(f"[recorder] new_run 降级: {ex}")
    return run_id


def finish_run(run_id, model_id=None, status='ok', metrics=None):
    """收 run：状态 + 指标回填（metrics dict → metrics_json）。"""
    if model_id:
        assert_model_id(model_id)   # 【2026-12-20 全面测试 F2】写路径同样过白名单（原 12-19 修复只在外部入口加了 assert_model_id）
    try:
        sql = f"UPDATE train_runs SET status='%s'" % status
        if model_id:
            sql += f", model_id='{model_id}'"
        if metrics:
            sql += ", metrics_json='%s'" % _json_sql_safe(metrics)
        sql += f" WHERE run_id='{run_id}'"
        DB.exec(sql, _CONN)
    except Exception as ex:
        print(f"[recorder] finish_run 降级: {ex}")


def sync_model_row(model_id, run_id=None, config=None, metrics=None, code_ver=None):
    """auto_train 行回填新列（训练成功后调用；不动旧列）。"""
    assert_model_id(model_id)   # 【2026-12-20 全面测试 F2】写路径同样过白名单（原 12-19 修复只在外部入口加了 assert_model_id）
    try:
        sets = []
        if run_id:
            sets.append(f"run_id='{run_id}'")
        if config is not None:
            sets.append("config_json='%s'" % _json_sql_safe(config))
        if code_ver:
            sets.append(f"code_version='{code_ver}'")
        if metrics is not None:
            sets.append("metrics_json='%s'" % _json_sql_safe(metrics))
        if sets:
            DB.exec(f"UPDATE auto_train SET {', '.join(sets)} WHERE hash='{model_id}'", _CONN)
    except Exception as ex:
        print(f"[recorder] sync_model_row 降级: {ex}")


def record_window(run_id, window_no, train_start, train_end, valid_start, valid_end,
                  test_start, test_end, window_model_id, valid_ic=None, n_pred=None):
    if window_model_id:
        assert_model_id(window_model_id)   # 【2026-12-20 全面测试 F2】写路径同样过白名单（原 12-19 修复只在外部入口加了 assert_model_id）
    try:
        DB.exec(
            "INSERT INTO train_windows (run_id, window_no, train_start, train_end, valid_start, "
            "valid_end, test_start, test_end, window_model_id, valid_ic, n_pred) "
            "VALUES ('%s',%s,'%s','%s','%s','%s','%s','%s','%s',%s,%s)"
            % (run_id, int(window_no), train_start, train_end, valid_start, valid_end,
               test_start, test_end, window_model_id,
               ('%.6f' % valid_ic) if valid_ic is not None else 'NULL',
               int(n_pred) if n_pred is not None else 'NULL'), _CONN)
    except Exception as ex:
        print(f"[recorder] record_window 降级: {ex}")


def get_run(run_id):
    try:
        df = DB.select_to_df(f"SELECT * FROM train_runs WHERE run_id='{run_id}'", _CONN)
        return df.iloc[0].to_dict() if df is not None and not df.empty else None
    except Exception:
        return None


def compare_runs(model_ids=None, limit=20, order_by='created_at'):
    """C3：按 metrics 排序对比历史 run/模型。
    model_ids: 指定模型列表；None=最近 limit 条。
    返回行 dict 列表（model_id/algorithm/日期区间/IC 系指标/created_at/config 摘要）。"""
    try:
        ensure_tables()
        where = ""
        if model_ids:
            idlist = ",".join(f"'{m}'" for m in model_ids)
            where = f" WHERE hash IN ({idlist})"
        df = DB.select_to_df(
            f"SELECT hash, algorithm, label, shift, loss, score, start_date, valid_date, end_date, "
            f"market, freq, created_at, run_id, config_json, metrics_json, daily_pred "
            f"FROM auto_train{where} ORDER BY {order_by} DESC LIMIT {int(limit)}", _CONN)
        if df is None or df.empty:
            return []
        rows = []
        for _, r in df.iterrows():
            m = {}
            try:
                m = json.loads(r.get('metrics_json') or '{}')
            except Exception:
                pass
            rows.append({
                'model_id': r['hash'], 'algorithm': r.get('algorithm'),
                'label': r.get('label'), 'shift': r.get('shift'), 'loss': r.get('loss'),
                'score_ic': r.get('score'), 'start_date': r.get('start_date'),
                'valid_date': r.get('valid_date'), 'end_date': r.get('end_date'),
                'market': r.get('market'), 'freq': r.get('freq'),
                'created_at': str(r.get('created_at')), 'daily_pred': int(r.get('daily_pred') or 0),
                'run_id': r.get('run_id'),
                'rank_ic': m.get('rank_ic'), 'ic_ir': m.get('ic_ir'),
                'long_short_ann': m.get('long_short_ann'), 'turnover': m.get('turnover'),
                'n_days': m.get('n_days'),
            })
        return rows
    except Exception as ex:
        print(f"[recorder] compare_runs 降级: {ex}")
        return []


def _conn_is_temp(conn=_CONN):
    """【全面测试 O1 2026-12-20】连接名指向的是不是临时库：type=sqlite 且 path/db 在 /tmp 下。
    DB 门面读的是 Config.get_config('db', <连接名>)（与 DbAdapterFactory.get_adapter 同源），这里用同一口径判断，
    供 _selftest / 测试夹具做硬闸：连到的不是临时库直接抛错，绝不带着生产连接串做建表/写入/删除。"""
    try:
        from finhack.library.config import Config
        cfg = Config.get_config('db', conn) or {}
    except Exception as ex:                      # 读不到配置按「不是临时库」处理（fail-closed）
        cfg = {}
    if not isinstance(cfg, dict) or str(cfg.get('type', '')).lower() != 'sqlite':
        return False, cfg
    target = str(cfg.get('path') or cfg.get('db') or '')
    return target.startswith(('/tmp/', '/private/tmp/')), cfg


def _assert_temp_db(conn=_CONN):
    """O1 硬闸：只允许对临时库做自检。生产 db.conf 的 [finhack] 是 MySQL 时直接抛 RuntimeError。"""
    ok, cfg = _conn_is_temp(conn)
    if not ok:
        raise RuntimeError(
            f"recorder 自检拒绝运行：连接名 {conn!r} 指向非临时库（type={cfg.get('type')} host={cfg.get('host')} "
            f"db={cfg.get('db')} path={cfg.get('path')}）；自检会对该库建表/写入/删除，只允许 sqlite 临时库"
            f"（db.conf [{conn}] type=sqlite 且 path 在 /tmp 下）")


def _selftest():
    """自检（只读库+DDL 幂等+run 生命周期；不写入 auto_train 真实行）。
    【全面测试 O1 2026-12-20】先过硬闸：只对临时库跑；自检用的 model_id 改为 32 位 hex（F2 白名单生效后
    原来的 'selftest0'/'winmodel0' 会在 finish_run/record_window 处被拒）。"""
    _assert_temp_db()
    r = ensure_tables()
    assert isinstance(r['altered'], list)
    run_id = new_run(run_type='selftest', market='cn_stock',
                     config={'a': 1, 's': 'x'}, status='running')
    assert len(run_id) >= 12
    finish_run(run_id, model_id='a' * 32, status='ok', metrics={'ic': 0.01})
    row = get_run(run_id)
    assert row is not None and row['status'] == 'ok', row
    assert json.loads(row['metrics_json'])['ic'] == 0.01
    record_window(run_id, 0, '20200101', '20221231', '20230101', '20230201',
                  '20230201', '20230501', '0' * 32, valid_ic=0.02, n_pred=1200)
    wins = DB.select_to_df(f"SELECT * FROM train_windows WHERE run_id='{run_id}'", _CONN)
    assert wins is not None and len(wins) == 1
    # 清理自检行（保持库干净）
    DB.exec(f"DELETE FROM train_windows WHERE run_id='{run_id}'", _CONN)
    DB.exec(f"DELETE FROM train_runs WHERE run_id='{run_id}'", _CONN)
    assert isinstance(compare_runs(limit=3), list)
    return True


if __name__ == '__main__':
    import os, sys
    # 【H5 2026-12-14】自测块：在项目目录下运行（python -m finhack.trainer.recorder …）。原来写死作者机器上的两处路径；
    # 现在 框架源码树 = 本文件上三级目录（finhack/trainer/x.py → 仓库根），项目 = FINHACK_PROJECT_PATH 或当前目录（runtime 模块在 <项目>/data/cache）。
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    sys.path.insert(0, os.path.join(os.environ.get('FINHACK_PROJECT_PATH') or os.getcwd(), 'data', 'cache'))
    _selftest()
    print('recorder selftest OK; code_version =', code_version())
