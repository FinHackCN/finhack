"""示例模块：演示怎么给自己的项目加一条命令——`finhack testmodule run`。

结构（见 docs/架构与扩展.md 第 7 节）：
  - 文件放在 {项目}/testmodule/default/ 下，文件名 = {vendor}_{module}.py（vendor 缺省是 default）；
  - 类名 = Vendor 首字母大写 + Module 首字母大写：default + testmodule → DefaultTestmodule，
    框架的 BaseLoader 按这个名字找到类、按 klass(args) 实例化，再调与动作同名的方法（run）；
  - 参数来自 data/config/args.conf 的 [testmodule] 段，命令行 testarg1=… 优先。
把 run() 换成你自己的逻辑即可；要加动作就再加一个同名方法（finhack testmodule <动作>）。
"""
import time


class DefaultTestmodule:
    def __init__(self, args):
        self.args = args

    def run(self):
        print("testarg1 =", getattr(self.args, 'testarg1', None))      # args.conf [testmodule] 或命令行 testarg1=…
        print("testarg2 =", getattr(self.args, 'testarg2', None))
        print("模块文件:", __file__)
        print("这是一个只打印参数的示例模块；换成你自己的逻辑即可（docs/架构与扩展.md 第 7 节）。")

    def tick(self):
        """一直打点直到 `finhack testmodule stop`——演示后台任务怎么写（加 --background 时框架已转到后台运行）。"""
        n = 0
        while True:
            n += 1
            print(f"tick {n} {time.strftime('%H:%M:%S')}", flush=True)
            time.sleep(1)
