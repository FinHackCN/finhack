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
    # Python >= 3.10；实测环境为 3.13。
    python_requires='>=3.10',
    install_requires=_requirements(os.path.join(HERE, 'requirements.txt')),
    # 可选功能按需安装：pip install -e ".[dev]"（dev = 跑仓库自带测试所需的 pytest/setuptools）
    extras_require={
        'dev': ['pytest', 'setuptools'],
        'xgboost': ['xgboost'],
        'optuna': ['optuna'],
    },
)
