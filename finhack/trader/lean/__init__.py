# -*- coding: utf-8 -*-
"""lean vendor（Apache-2.0——本地引擎子进程模式，绕 Docker）。

Lean 装机与本地回测链路（全部实测，2026-10-27）：
1. dotnet SDK 10（源码目标 net10.0；8.0 报 NETSDK1045）用户目录安装
   （dot.net 白名单域，dotnet-install.sh --channel 10.0）。
2. lean-cli 1.0.230（pip）：lean init 离线包装器（lean_init_offline.py，
   三层坑：credentials 预置 / sys.modules 真模块 patch 绕 click 同名
   遮蔽 / _get_organization_id 占位）；lean backtest 默认 Docker 拉镜像
   被网络拦——本地引擎直跑替代。
3. 本地引擎：work/vendors/Lean 源码 `dotnet build -m:N`（入口
   QuantConnect.Lean.Launcher，非 Engine.dll——缺 runtimeconfig）。
4. lean_bridge.py：数据导出（klines→LEAN equity csv，价格×10000 定点）
   + C# buyhold 桥策略编译部署 + config（api-handler=QuantConnect.Api.Api
   等官方键名）+ 引擎调用。实测端到端 exit=0（策略装配+回测周期+
   统计产出；OnData 零单为桥细节，下一迭代）。

待完善：桥策略 OnData 数据到达语义（warmup/Resolution）、
VendorResult 回收（读 results JSON）、多标的导出。
"""
