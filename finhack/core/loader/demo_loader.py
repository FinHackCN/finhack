from finhack.core.loader.base_loader import BaseLoader


class DemoLoader(BaseLoader):
    """演示数据包模块：finhack demo init（下载 / 校验 / 解压到项目 data/market/）。"""

    def init(self):
        return self.klass.init()
