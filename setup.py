import os
import re

from setuptools import find_packages, setup

# 版本号只从 finhack/__init__.py 读取。
# 【2026-12-09 开箱即用修复】旧实现在安装时遍历 finhack/ 给没有 __init__.py 的目录补空文件，
# 并重写 finhack/__init__.py——等于「pip install 一次就改动用户的源码树」（模板目录因此多出
# 空 __init__.py，git status 被污染）。现在安装只读不写。
HERE = os.path.abspath(os.path.dirname(__file__))


def _read_version():
    path = os.path.join(HERE, 'finhack', '__init__.py')
    try:
        m = re.search(r"^__version__\s*=\s*['\"]([^'\"]+)['\"]",
                      open(path, encoding='utf-8').read(), re.M)
    except OSError:
        m = None
    return m.group(1) if m else '0.0.0'


def _requirements(path):
    """读依赖清单：跳过注释、空行与 pip 选项行（如 -r / --index-url）。"""
    reqs = []
    for line in open(path, encoding='utf-8'):
        line = line.strip()
        if line and not line.startswith('#') and not line.startswith('-'):
            reqs.append(line)
    return reqs


setup(
    name='finhack',
    version=_read_version(),
    author='woldy',
    license='GPL-3.0-only',
    description='A scalable quantitative financial analysis framework.',
    # tests/、examples/ 不是要装进 site-packages 的包
    packages=find_packages(exclude=('tests', 'tests.*', 'examples', 'examples.*')),
    package_data={
        'finhack': ['*.*', '**/*.*']
    },
    include_package_data=True,
    # 使用entry_points替代scripts，避免pkg_resources弃用警告
    entry_points={
        'console_scripts': [
            'finhack=finhack.core.command.finhack:main',
        ],
    },
    # 依赖锁文件 requirements.txt 由 pip-compile（Python 3.12）生成，其中 numpy==2.2.3 等要求
    # Python >= 3.10；3.11 / 3.12 / 3.13 均实测通过（安装 + 自带测试 + 全流程）。
    # 下限 3.11.5（2026-12-12 起）：pillow / filelock 的安全修复版本要求 3.11+、soupsieve 4.0.0 要求 3.11.5+，
    # 留在 3.10 上会带着已知漏洞装旧版（3.10 上复核剩 56 条公告 / 5 个包）。写明补丁号，pip 会在几秒内
    # 直接说「Python 版本不符」，而不是装到一半报错。3.10 及以下请用本提交之前的版本。
    # 上限 <3.14（2026-12-12 实测）：锁文件里 17 个带 C 扩展的包（numpy/pandas/scipy/matplotlib/
    # lightgbm 依赖等）没有 3.14 的预编译 wheel，pip 会转源码编译并在 matplotlib 处失败——
    # 装了两分半钟才报一个 meson 的错。写明上限，pip 会在几秒内直接说「Python 版本不符」。
    # 日后重新生成锁文件、补齐 3.14 的 wheel 后再放开。
    python_requires='>=3.11.5,<3.14',
    install_requires=_requirements(os.path.join(HERE, 'requirements.txt')),
    # 可选功能按需安装：pip install -e ".[dev]"（dev = 跑仓库自带测试所需的 pytest/setuptools）
    extras_require={
        'dev': ['pytest', 'setuptools'],
        'xgboost': ['xgboost'],
        'optuna': ['optuna'],
        # 免费数据源（无需任何 token），按需安装；接入规范见 docs/数据源接入规范.md
        #   pip install -e ".[akshare]"        A股行情——框架内置采集器 finhack/collector/akshare
        #   pip install -e ".[yfinance]"       美股/港股行情——供 finhack-dc 的 source/ds_yfinance.py 使用
        #   pip install -e ".[baostock]"       A股日线+复权——规范内的备选源，需按文档自写适配器
        #   pip install -e ".[datasources]"    以上全装
        # 这些库迭代快、接口常变，自身不锁版本；但它们的依赖声明没有上限——空环境里会把 pandas/numpy
        # 拉到 3.x，而本项目锁定 pandas==2.2.3（见 requirements.txt；pandas 3 下行情解析会静默出错），
        # 所以这里钉住大版本。务必在 `pip install -e .` 之后再装 extras。
        'akshare': ['akshare', 'pandas<3', 'numpy<3'],
        'yfinance': ['yfinance', 'pandas<3', 'numpy<3'],
        'baostock': ['baostock', 'pandas<3', 'numpy<3'],
        'datasources': ['akshare', 'yfinance', 'baostock', 'pandas<3', 'numpy<3'],
        # 外部回测引擎（finhack trader run --vendor=<名字>）——每个 extras 名就是 --vendor= 的名字；
        # 必须在 `pip install -e .` 之后装（同上：它们的依赖声明没有上限）。引擎包各自迭代快，这里不钉版本。
        #   pip install -e ".[rqalpha]"        rqalpha（实测可用）
        #   pip install -e ".[backtrader]"     backtrader（实测可用）
        #   pip install -e ".[zipline]"       zipline-reloaded（pip 包名与 import 名不同；实测可用：Python 3.13 + zipline-reloaded 3.2.1）
        #   pip install -e ".[veighna]"       vnpy + vnpy_portfoliostrategy（未实测）
        #   pip install -e ".[freqtrade]"     freqtrade（未实测）
        #   pip install -e ".[nautilus]"      nautilus_trader（未实测）
        #   pip install -e ".[engines]"       以上全装；lean 需要 .NET SDK，不是 pip 包，见 docs/回测与策略.md
        # 名单与 finhack/core/cli_spec.py 的 EXTERNAL_ENGINES 一致（tests/test_v27_dependencies.py 守着两处不漂移）。
        'rqalpha': ['rqalpha'],
        'backtrader': ['backtrader'],
        'zipline': ['zipline-reloaded'],
        'veighna': ['vnpy', 'vnpy_portfoliostrategy'],
        'freqtrade': ['freqtrade'],
        'nautilus': ['nautilus_trader'],
        'engines': ['rqalpha', 'backtrader', 'zipline-reloaded', 'vnpy', 'vnpy_portfoliostrategy', 'freqtrade', 'nautilus_trader'],
    },
)
