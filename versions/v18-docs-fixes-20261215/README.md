# v18-docs-fixes-20261215 回滚快照

每个 `.before` 是改动前（HEAD 89d495b）的文件，文件名是原路径把 `/` 换成 `_`。
回滚 = 把对应 `.before` 拷回原路径，再重启 dashboard（如果在跑）。新加的文件（strategies/cn_stock/ma_cross.py、ml_topn.py、tests/test_v18_*.py、docs/）直接删除即可。

- `finhack_check_default_default_check.py.before`
- `finhack_collector_akshare_akshare_collector.py.before`
- `finhack_core_loader_collector_loader.py.before`
- `finhack_factor_default_baseFields.py.before`
- `finhack_factor_default_default_factor.py.before`
- `finhack_factor_default_factorAnalyzer.py.before`
- `finhack_factor_default_factorMining.py.before`
- `finhack_factor_default_preCheck.py.before`
- `finhack_server_default_api.py.before`
- `finhack_server_default_data_stats.py.before`
- `finhack_server_default_default_server.py.before`
- `finhack_trader_backtest_backtest_trader.py.before`
- `finhack_trader_backtest_engine_backtest_engine.py.before`
- `finhack_trader_default_default_trader.py.before`
- `finhack_trader_unitrader_host.py.before`
- `finhack_trader_unitrader_unitrader_trader.py.before`
- `finhack_trader_vendor_common_base.py.before`
- `finhack_trainer_recorder.py.before`
- `finhack_widgets_dashboard_dashboard.html.before`
- `finhack_widgets_templates_empty_project_data_config_args.conf.before`
- `finhack_widgets_templates_empty_project_data_config_constant.conf.before`
- `finhack_widgets_templates_empty_project_strategies_cn_stock_buyhold.py.before`
