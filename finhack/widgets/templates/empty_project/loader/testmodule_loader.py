"""示例 Loader（可选）：给 testmodule 模块的某个动作加「动作级」前后处理。
不写这个文件也行——框架会用 BaseLoader 直接调业务类的同名方法（docs/架构与扩展.md 第 7 节）。
self.args 是解析好的命令行参数，self.klass 是已按 klass(args) 实例化的业务类（testmodule/default/default_testmodule.py）。
"""
from finhack.core.loader.base_loader import BaseLoader


class TestmoduleLoader(BaseLoader):
    def run(self):                     # 动作级前后处理；self.args / self.klass 可用
        print(f"[TestmoduleLoader] 动作 run 开始（vendor={self.vendor}）")
        self.klass.run()
        print("[TestmoduleLoader] 动作 run 结束")
