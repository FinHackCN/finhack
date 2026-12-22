"""演示数据包模块（finhack demo）：把一份「只有行情 + 参考数据」的 seed 包解压进项目 data/market/。

包由 script/build_demo_seed.py（任务工作区维护，产出随 Release 发布）生成：100 只 A 股 + 8 个指数 2019～2025 日线、
股票列表 / 复权因子 / 分红送股（裁到这 100 只）与整份交易日历；tar.gz 顶层一个目录，内含 data/market/…、README.md、MANIFEST.json。
契约见 docs/数据格式.md 与 docs/数据源接入规范.md；解压前按 sha256 校验，解压后用规范里的校验器逐文件验一遍。
"""
