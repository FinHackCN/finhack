from runtime.constant import *
import runtime.global_var as global_var
from finhack.core.loader.class_loader import ClassLoader

import os
import sys
import importlib
import finhack.library.log as Log
from .calendar import Calendar
from .event import Event
from .data import Data
from .function import *
from .object import *
from .performance import Performance 
from .context import context,g
from datetime import datetime
from finhack.library.db import DB
from multiprocessing import Process,Pool,Semaphore


class DefaultTrader:
    def load_strategy(self,strategy_name):
        if os.path.exists(f"{BASE_DIR}/strategy/{strategy_name}.py"):
            module_spec = importlib.util.spec_from_file_location('strategy', f"{BASE_DIR}/strategy/{strategy_name}.py")
            strategy_module = importlib.util.module_from_spec(module_spec)
            module_spec.loader.exec_module(strategy_module)
            return strategy_module
        else:
            Log.logger.error(f"{BASE_DIR}strategy/{strategy_name}.py  NotFound")
        pass    
    
    
    def get(id):
        sql = 'SELECT * FROM backtest WHERE instance_id="%s"' % (id)
        result = DB.select_to_df(sql, 'finhack')

        if not result.empty:
            # 从查询结果中提取数据并还原到 context 变量中
            row = result.iloc[0]

            # 还原 trade 相关的字段
            context.id=id
            context.trade.model_id = row['model']
            context.params= row['params']
            context.trade.strategy = row['strategy']
            context.trade.start_time = row['start_date']
            context.trade.end_time = row['end_date']
            context.trade.benchmark = row['benchmark']
            context.trade.strategy_code = row['strategy_code']
            context.features_list=row['features_list']

            # 还原 portfolio 相关的字段
            context.portfolio.starting_cash = row['init_cash']
            context.portfolio.total_value = row['total_value']

            # 还原 performance 相关的字段
            context.performance.returns = list(map(float, row['returns'].split(',')))
            context.performance.bench_returns = list(map(float, row['benchReturns'].split(',')))
            context.performance.indicators.alpha = float(row['alpha'])
            context.performance.indicators.beta = float(row['beta'])
            context.performance.indicators.annual_return = float(row['annual_return'])
            context.performance.indicators.cagr = float(row['cagr'])
            context.performance.indicators.annual_volatility = float(row['annual_volatility'])
            context.performance.indicators.info_ratio = float(row['info_ratio'])
            context.performance.indicators.downside_risk = float(row['downside_risk'])
            context.performance.indicators.R2 = float(row['R2'])
            context.performance.indicators.sharpe = float(row['sharpe'])
            context.performance.indicators.sortino = float(row['sortino'])
            context.performance.indicators.calmar = float(row['calmar'])
            context.performance.indicators.omega = float(row['omega'])
            context.performance.indicators.max_down = float(row['max_down'])
            context.performance.indicators.sqn = float(row['SQN'])
            context.performance.win = float(row['win'])
            context.performance.trade_num = int(row['trade_num'])
            
            calendar=Calendar.get_calendar(context.trade.start_time,context.trade.end_time,market='astock')


            calendar=pd.to_datetime(calendar)
            calendar=calendar[0:len(context.performance.returns)]

            
            context.performance.returns = pd.DataFrame(context.performance.returns, index=calendar)
            context.performance.bench_returns = pd.DataFrame(context.performance.bench_returns, index=calendar)
            return context
        else:
            return False



    
    def __init__(self, args=None):
        # 【B157 2026-12-15】加载器按 klass(args) 实例化；原来没有 __init__ → `finhack trader show` 直接 TypeError
        self.args = args if args is not None else type('_NoArgs', (), {})()

    def show(self):
        """【B157 2026-12-15】finhack trader show --id=<instance_id>：打印一份已落盘回测（data/backtest/<id>.pkl）的绩效摘要与最近成交。

        原来 show 走旧的 MySQL + 弹图路径（依赖已下线的 JQ 式 context），且类无法被加载器实例化。
        """
        iid = str(getattr(self.args, 'id', '') or '').strip()
        bdir = globals().get('BACKTEST_DIR') or os.path.join(str(globals().get('DATA_DIR', '')), 'backtest')
        if not iid:
            print('用法: finhack trader show --id=<instance_id>\n'
                  '（instance_id 见 finhack trader run 结束时打印的「回测结果已保存: …/<instance_id>.pkl」，或在 Web 界面「回测中心」列表里复制）')
            sys.exit(2)
        path = os.path.join(bdir, f'{iid}.pkl')
        if not os.path.exists(path):
            recent = sorted(f[:-4] for f in os.listdir(bdir) if f.endswith('.pkl'))[-5:] if os.path.isdir(bdir) else []
            print(f'未找到回测结果: {path}' + (f'\n最近的回测: {recent}' if recent else
                  '\n（data/backtest/ 下还没有回测结果，先跑 finhack trader run --vendor=backtest …）'))
            sys.exit(2)
        import pandas as pd
        d = pd.read_pickle(path)
        hist = d.get('daily_history') or []
        trades = d.get('trades') or []
        perf = d.get('performance') or {}
        cash = float(d.get('cash') or (hist[0].get('total_assets') if hist else 0) or 0)
        last = float(hist[-1].get('total_assets')) if hist else cash
        ret = (last / cash - 1.0) if cash else 0.0
        print('=' * 72)
        print(f"回测 {d.get('instance_id')}")
        print(f"市场 / 策略 / 频率: {d.get('market')} / {d.get('strategy')} / {d.get('freq')}"
              f"    区间: {d.get('start_date')} ~ {d.get('end_date')}    创建: {d.get('create_time')}")
        print(f"初始资金: {cash:,.2f}    期末权益: {last:,.2f}    总收益: {ret * 100:+.2f}%    交易日: {len(hist)}    成交: {len(trades)} 笔")
        for k, v in (perf.get('indicators') or {}).items():
            if isinstance(v, (int, float)):
                print(f"  {k:<18} {v:.4f}")
        print(f"  {'win_ratio':<18} {perf.get('win_ratio', float('nan')):.4f}    trade_num {perf.get('trade_num')}")
        for k, v in (perf.get('benchmark') or {}).items():
            if isinstance(v, (int, float)):
                print(f"  benchmark.{k:<9} {v:.4f}")
        if trades:
            print('最近 5 笔成交:')
            for t in trades[-5:]:
                print(f"  {t.get('trade_time')}  {t.get('side'):<4} {t.get('symbol')}  {float(t.get('volume', 0)):>10.0f} 股 @ {float(t.get('price', 0)):.3f}"
                      f"  手续费 {float(t.get('commission', 0) or 0):.2f}")
        print(f"完整图表与 quantstats 报告：finhack server run 后在 Web 界面「回测中心」点开本条；文件 {path}")
    

        
    
    def run_trader(self, args):
        with self.semaphore:
            self.run(args)
    
    def auto(self):
        trader = DefaultTrader()
        self.semaphore = Semaphore(2)
        # 定义策略和模型ID的列表
        strategies = [
            ('AITopNStrategy', '4367901764ca783755ed8ccb19504bb7'),
            ('AITopNStrategy', '07b87ac507f3ab689ad3cdca75cb978c'),
            ('AITopNStrategy', '9570af1a7ddcb21663e7c402b599c554'),
            ('AITopNStrategy', '922687d0eedcb66fa43cacfb2b3faacf'),
            ('AITopNStrategy', 'e2971016152ebb19cd6c33f0d8c19765'),
            ('AITopNStrategy', 'd2f4e695254abcd539f058d63baf1074'),
            ('AITopNStrategy', '9211ba85c3a7e47e2552268bed21b15f'),
            ('AITopNStrategy', '7b80d7ccbf816068f137af3bb6861875'),
            # 更多策略和模型ID组合
        ]        
        # 创建并启动多个进程
        processes = []
        for strategy_name, model_id in strategies:
            args = self.args
            args.strategy = strategy_name
            args.model_id = model_id
            p = Process(target=self.run_trader, args=(args,))
            p.start()
            processes.append(p)

        # 等待所有进程完成
        for p in processes:
            p.join()    
    
    
    def run(self,args=None):
        if args!=None:
            self.args=args
        else:
            args=self.args.__dict__

        # 【v19 2026-12-16】default 供给侧是旧版实盘宿主：读 strategy/<策略名>.py、需要 [trader] 里的 benchmark 等完整
        # 配置。新项目（模板只有 strategies/{市场}/ 与不带 benchmark 的配置）直接 `finhack trader run` 原来是
        # KeyError: 'benchmark' 的 traceback——这里说清该用哪个 --vendor。
        _strategy = getattr(self.args, 'strategy', None)
        _need_legacy = (not _strategy
                        or not os.path.exists(os.path.join(str(globals().get('BASE_DIR', '')), 'strategy', f'{_strategy}.py'))
                        or getattr(self.args, 'benchmark', None) in (None, ''))
        if _need_legacy:
            print("【finhack】trader 不写 --vendor 时用的是旧版实盘宿主，它需要 strategy/<策略名>.py 与 args.conf [trader] 里的 "
                  "benchmark 等完整配置，当前项目没有。\n"
                  "  · 回测：    finhack trader run --vendor=backtest market=cn_stock strategy=buyhold start_time=2024-01-02 end_time=2024-06-28\n"
                  "  · 模拟盘：  finhack trader run --vendor=unitrader channel=paper market=cn_stock strategy=buyhold …\n"
                  "  · 确要用旧版宿主：把策略放到 strategy/<策略名>.py，并在 data/config/args.conf 的 [trader] 里补上 benchmark",
                  file=sys.stderr, flush=True)
            sys.exit(2)

        t1=time.time()
        starttime=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        init_context(self.args)
        
        
        Log.tlogger=Log.tLog(context.id,logs_dir=LOGS_DIR,background=self.args.background,level=self.args.log_level).logger
        log("正在初始化交易上下文")

        hassql='select id from backtest where instance_id="%s"' % (context.id)
        has=DB.select_to_df(hassql,'finhack')
        # 【2026-12-11】append_args 布尔字面量转换后 args['replace'] 可能是真 bool（conf
        # replace=false → False），旧 `.lower()` 会 AttributeError——类型兼容（bool/str 同语义）。
        _rep = args.get('replace', False) if hasattr(args, 'get') else getattr(args, 'replace', False)
        _rep_yes = _rep if isinstance(_rep, bool) else str(_rep).strip().lower()[0:1] == "t"
        if(not has.empty and not _rep_yes): 
            log("存在相同回测记录，本次回测结束！")
            return  




        start_time=context['trade']['start_time']
        end_time=context['trade']['end_time']
        market=context['trade']['market']
        
        log("正在获取交易日历")
        calendar=Calendar.get_calendar(start_time,end_time,market=market)
        
        log("正在初始化行情及市场数据")
        Data.init_data(cache=True)
        
        

        
        log("正在加载交易策略")
        strategy=self.load_strategy(context['trade']['strategy'])
        context['data']['calendar']=calendar
        event_list=Event.load_event(context,start_time,end_time)
        
        log("正在绑定交易对象")
        bind_object(strategy)
        
        log("正在绑定交易动作")
        bind_action(strategy)
        strategy.log=Log.logger
        strategy.g=g
        
        log("正在执行策略initialize函数")
        strategy.initialize(context)
        
        #这里后面放到redis里，这样就可以模拟和实盘了
        # print(context)
        # print(context.portfolio)
        
        while context.data.event_list:
            event = context.data.event_list.pop(0)
            #print(event['event_time'],event['event_name'],event['event_type'])
            event_time=datetime.strptime(event['event_time'], '%Y-%m-%d %H:%M:%S')
                # 如果 event_time 大于当前时间，退出循环
            if event_time > datetime.now():
                break
            if context.previous_date==None or context.current_dt==None:
                pass
            elif context.current_dt.date() != event_time.date():
                context.previous_date=context.current_dt.date()
            context.current_dt=event_time
       

            
            event['event_func'](context)
            
            # exit()
        
        Performance.analyse(context)
        
        

    
    
        returns_float_list = (context.performance.returns.values).tolist()
        returns_string_list = ['{:.8f}'.format(item) for item in returns_float_list]  # 保留8位小数
        returns_string = ','.join(returns_string_list)
        
        bench_float_list = (context.performance.bench_returns.values).tolist()
        bench_string_list = ['{:.8f}'.format(item) for item in bench_float_list]  # 保留8位小数
        bench_string = ','.join(bench_string_list)
        
    
        #from finhack.library.db import DB
        
        
        
        features_list=''
        train=''
        
        if context.trade.model_id!='':
            model=DB.select_to_df('select * from auto_train where hash="'+context.trade.model_id+'"','finhack')
            if(not model.empty):  
                model=model.iloc[0]
                features_list=model['features']
                train=model['algorithm']+"_"+model['loss']

        # 【B153 2026-12-15】SQL 不再写死库名 `finhack`：表名不带库前缀，按 db.conf 里该连接的 db 解析（原 `finhack`.`表` 在 db≠finhack 的项目里把记录写进了别的库）
        sql="INSERT INTO `backtest`(`instance_id`,`features_list`, `train`, `model`, `strategy`, `start_date`, `end_date`, `init_cash`, `params`, `history`, `returns`, `logs`, `total_value`, `alpha`, `beta`, `annual_return`, `cagr`, `annual_volatility`, `info_ratio`, `downside_risk`, `R2`, `sharpe`, `sortino`, `calmar`, `omega`, `max_down`, `SQN`,filter,win,server,trade_num,runtime,starttime,endtime,benchReturns,roto,benchmark,strategy_code) VALUES ( '%s','%s', '%s', '%s', '%s', '%s', '%s', %s, '%s', '%s', '%s', '%s', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,'%s',%s,'%s',%s,'%s','%s','%s','%s','%s','%s','%s')" % \
        (context.id,  \
        features_list,  \
        train,  \
        context.trade.model_id,  \
        context.trade.strategy,  \
        context.trade.start_time,  \
        context.trade.end_time,  \
        context.portfolio.starting_cash,  \
        str(context.params).replace("'",'"'),  \
        'history',  \
        returns_string,  \
        'logs',  \
        context.portfolio.total_value,  \
        str(context.performance.indicators.alpha),  \
        str(context.performance.indicators.beta),  \
        str(context.performance.indicators.annual_return),  \
        str(context.performance.indicators.cagr),
        str(context.performance.indicators.annual_volatility),  \
        str(context.performance.indicators.info_ratio),  \
        str(context.performance.indicators.downside_risk),  \
        str(context.performance.indicators.R2),  \
        str(context.performance.indicators.sharpe),  \
        str(context.performance.indicators.sortino),  \
        str(context.performance.indicators.calmar),  \
        str(context.performance.indicators.omega),  \
        str(context.performance.indicators.max_down),  \
        str(context.performance.indicators.sqn),  \
        'filters_name',  \
        str(context.performance.win),  \
        __import__('socket').gethostname(),  \
        str(context.performance.trade_num),  \
        str(time.time()-t1),  \
        str(starttime),  \
        str(datetime.now().strftime("%Y-%m-%d %H:%M:%S")),  \
        bench_string,  \
        str(context.performance.indicators.roto),  \
        context.trade.benchmark,  \
        context.trade.strategy_code.replace("'", "\\'") \
        
        ) 
        #print(sql)
        DB.exec('delete from backtest where instance_id="%s"' % (context.id),'finhack') 
        DB.exec(sql,'finhack')
        
    
