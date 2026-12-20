from runtime.constant import *
import runtime.global_var as global_var
from finhack.core.loader.class_loader import ClassLoader
from finhack.library.utils import Utils
import threading
import json
import os
import importlib
import finhack.library.log as Log
import runtime.global_var as global_var
from finhack.library.db import DB
from finhack.trader.default.default_trader import DefaultTrader
from flask import Flask, send_from_directory,render_template,request
import re


def _is_instance_id(v):
    """回测 instance_id 白名单：非空、ASCII 字母/数字/下划线/点/连字符、UTF-8 ≤100 字节（现网形如 20260803_002612_cn_stock_ma_cross）。
    （全面测试 r3 D15 2026-12-21：/detail 的 id 此前未校验就拼进 'SELECT * FROM backtest WHERE instance_id="%s"'——dashboard 无认证）"""
    return (isinstance(v, str) and 0 < len(v.encode('utf-8')) <= 100
            and re.fullmatch(r'[A-Za-z0-9_.-]+', v) is not None)


class DefaultServer:
    def __init__(self, args):
        # BaseLoader 实例化时传 args（与 DefaultTrader 一致），存为 self.args 供 run() 用
        self.args = args

    def run(self, args=None):
        app = Flask(__name__,
                    template_folder=REPORTS_DIR,
                    static_folder=REPORTS_DIR+'static/')

        root_directory = REPORTS_DIR

        # 【2026-12-09 开箱即用修复】dashboard 页面（dashboard.html + static/）原来只存在于生产项目的
        # data/reports/ 里，框架自带的模板没有——新建项目 finhack server run 后打开 /dashboard 是 404。
        # 现在框架内置一份（finhack/widgets/dashboard/），项目里没有时回退到它；项目里有的仍优先用项目的。
        framework_web = os.path.join(Utils.get_framework_path(), 'widgets', 'dashboard')

        def _web_file(*parts):
            """按「项目 reports → 框架内置」的顺序找一个 Web 资源文件，返回 (目录, 相对路径) 或 None。"""
            rel = os.path.join(*parts)
            for root in (root_directory, framework_web):
                if root and os.path.isfile(os.path.join(root, rel)):
                    return root, rel
            return None

        # 挂载 REST API（finhack dashboard 用：/api/markets /api/factors /api/run/* 等）
        try:
            from finhack.server.default.api import api_bp
            app.register_blueprint(api_bp)
            Log.logger.info("API blueprint mounted at /api")
        except Exception as e:
            Log.logger.warning(f"API blueprint 挂载失败（dashboard 将不可用）: {e}")

        @app.route('/dashboard')
        def dashboard():
            """finhack 量化全流程 Dashboard（Vue3 + ECharts SPA）
            no-cache：HTML 每次重取（部署新版后浏览器不再用旧缓存——S2 时代实测
            缓存旧版导致 mount 空渲染白屏且难排查）；静态 js/css 自身带版本哈希可缓存。"""
            found = _web_file('dashboard.html')
            if not found:
                return ("未找到 dashboard 页面：项目 data/reports/dashboard.html 与框架内置副本都不存在。"
                        "请确认安装完整（finhack/widgets/dashboard/）。"), 404
            resp = send_from_directory(found[0], found[1])
            resp.headers['Cache-Control'] = 'no-cache, must-revalidate'
            return resp

        # /static/<file>：项目 reports/static 优先，没有再用框架内置的（Flask 自带的 static 视图只会找项目目录）
        def static_with_fallback(filename):
            if os.path.isfile(os.path.join(root_directory, 'static', filename)) or \
                    not os.path.isfile(os.path.join(framework_web, 'static', filename)):
                # 走 Flask 自己的静态文件处理（只找项目的 static 文件夹；找不到给 404）。
                # 【2026-12-09 23:23 重启前预检发现】不能去调 app.view_functions['static']：Flask 3.1 里它是个
                # 只收关键字参数的 lambda，按位置传参会 TypeError → 项目里有的静态文件全部 500、dashboard 白屏。
                return app.send_static_file(filename)
            return send_from_directory(os.path.join(framework_web, 'static'), filename)

        app.view_functions['static'] = static_with_fallback

        # @app.route('/<path:path>')
        # def static_proxy(path):
        #     # send_static_file 会猜测正确的 MIME 类型
        #     return send_from_directory(root_directory, path)

        @app.template_filter('to_json')
        def to_json_filter(s):
            # 将DictObj字符串转换为字典，然后转换为JSON字符串
            # 这里假设DictObj的格式总是像DictObj(key="value", ...)这样
            # 你可能需要根据实际情况调整正则表达式
            dict_str = re.sub(r"DictObj\((.*?)\)", r"{\1}", s)
            dict_str = re.sub(r"(\w+)=('[^']*'|\"[^\"]*\")", r'"\1": \2', dict_str)
            dict_str = dict_str.replace("'", '"')
            return dict_str

        # 确保将这个过滤器添加到Jinja的环境中
        app.jinja_env.filters['to_json'] = to_json_filter


        @app.route('/btlog')
        def btlog():
            # 原 view 无 return（Flask 返回 None → TypeError 500）。返回最近一份回测日志尾部。
            import glob as _g
            from runtime.constant import DATA_DIR
            logs = sorted(_g.glob(os.path.join(DATA_DIR, 'logs', 'trader', '*.log')), key=os.path.getmtime, reverse=True)
            if not logs:
                return '<pre>no trader logs</pre>'
            with open(logs[0], 'r', encoding='utf-8', errors='replace') as f:
                tail = f.readlines()[-500:]
            return '<pre>' + ''.join(tail) + '</pre>'

        @app.route('/detail')
        def detail():
            # 获取查询参数id的值
            id = request.args.get('id')
            
            if id:
                # 假设您有一个函数get_detail_by_id来根据id获取详细信息
                # r3 D15：id 会原样拼进 SQL（DefaultTrader.get）——先过白名单；畸形/注入形态 400 且不触达数据库。
                # 不回显输入（本响应是 text/html，回显即反射型 XSS）。
                if not _is_instance_id(id):
                    return '非法的回测 id（仅允许字母、数字、下划线、点、连字符）', 400
                # r2 D11：不存在的回测 id 原样 500（与 /api/backtest/<id> 的 404 语义不一致）
                try:
                    context=DefaultTrader.get(id)
                except Exception as _e:
                    return f'未找到回测 {id[:64]!r}：{type(_e).__name__}', 404
                # r3 D11b：get() 对不存在的 id 返回 False（不是 None）——r2 只判了 None，线上重启后实测仍 500
                if context is None or isinstance(context, bool) or not hasattr(context, 'performance'):
                    return f'未找到回测 {id[:64]!r}', 404
                detail=context
                
                
                p_df=context.performance.returns+1
                i_df=context.performance.bench_returns+1
                e_df=(p_df-i_df)+1
                try:
                    p_dates = p_df.index.strftime('%d/%m/%Y').tolist()
                except Exception as e:
                    p_dates = p_df
                p_values = (p_df.values.cumprod()-1).tolist()
                try:
                    i_dates = i_df.index.strftime('%d/%m/%Y').tolist()
                except Exception as e:
                    i_dates = i_df.index.strftime('%d/%m/%Y').tolist()
                i_values = (i_df.values.cumprod()-1).tolist()
                e_values = (e_df.values.cumprod()-1).tolist()   
                
                chart={
                    'dates':p_dates,
                    'i_values':i_values,
                    'p_values':p_values,
                    'e_values':e_values
                }

                # 渲染模板并传递详细信息
                return render_template('detail.html',detail=detail,chart=chart)
            else:
                # 如果没有id参数，则可以重定向到其他页面或返回错误信息
                return "ID is required", 400
            

        @app.route('/<path:path>')
        def static_proxy(path):
            # send_static_file 会猜测正确的 MIME 类型
            return send_from_directory(root_directory, path)

        @app.route('/')
        def redirect_to_index():
            # 原 render_template('index.html')：demo_project 无 templates 目录 → TemplateNotFound 500。
            # dashboard 是静态单页（root_directory/dashboard.html），根路径直接送它。
            idx = os.path.join(root_directory, 'index.html')
            if os.path.isfile(idx):
                return send_from_directory(root_directory, 'index.html')
            return send_from_directory(root_directory, 'dashboard.html')

        @app.route('/legacy_index')
        def legacy_index():
            strategy = request.args.get('strategy')
            # where=' where 1=1 and created_at > (NOW() - INTERVAL 1 DAY)'
            # if strategy:
            #     where=where+f" and strategy='{strategy}'"
            # 【B153 2026-12-15】SQL 不再写死库名 finhack：表名不带库前缀，按 db.conf 里该连接的 db 解析（原来带库前缀的表名在 db≠finhack 的项目里把记录写进了别的库）
            #     bt_list=DB.select_to_list(f"SELECT id, instance_id, features_list, train, model, strategy, start_date, end_date, init_cash, params, total_value, alpha, beta, annual_return, cagr, annual_volatility, info_ratio, downside_risk, R2, sharpe, sortino, calmar, omega, max_down, SQN, created_at, filter, win, server, trade_num, runtime, starttime, endtime,  roto, simulate, benchmark, strategy_code FROM `backtest` {where} order by sharpe desc LIMIT 100",'finhack')
            # else:
            #     bt_list=DB.select_to_list(f"SELECT id, instance_id, features_list, train, model, strategy, start_date, end_date, init_cash, params, total_value, alpha, beta, annual_return, cagr, annual_volatility, info_ratio, downside_risk, R2, sharpe, sortino, calmar, omega, max_down, SQN, created_at, filter, win, server, trade_num, runtime, starttime, endtime,  roto, simulate, benchmark, strategy_code FROM `backtest` {where} order by sharpe desc LIMIT 100",'finhack')   
            

            sql=""
            path=f"{BASE_DIR}/data/config/sqllist/server/bt_list.sql"
            if os.path.exists(path):
                with open(path, 'r', encoding='utf-8') as file:
                    sql= file.read()
            else:
                sql="""SELECT 
            id, a.instance_id, features_list, train, model, strategy, a.start_date, a.end_date, init_cash, params, a.total_value, a.alpha, a.beta, annual_return, cagr, annual_volatility, info_ratio, a.downside_risk, R2, a.sharpe,b.sharpe as sharpe2, a.sortino, calmar, omega, max_down, SQN, created_at, filter, win, server, trade_num, runtime, starttime, endtime,  roto, simulate, a.benchmark, strategy_code 
            FROM `backtest` a
            RIGHT JOIN rqalpha b on a.instance_id =b.instance_id
            ORDER BY b.sharpe desc limit 100"""


            bt_list=DB.select_to_list(sql,'finhack')

            return render_template('index.html', data=bt_list)

        # 不再需要检查 __name__ == '__main__'，因为这个方法将被直接调用
        # host 默认 0.0.0.0（外部可访问），可通过 host= 参数覆盖；port 默认 5000
        app.run(debug=False,
                host=getattr(self.args, 'host', '0.0.0.0') or '0.0.0.0',
                port=int(getattr(self.args, 'port', 5000) or 5000)
            )



