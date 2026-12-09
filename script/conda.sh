#!/bin/bash
# 重建 finhack 的独立 Python 环境并从源码安装。
# 用法（在本仓库根目录）：bash script/conda.sh
# 【2026-12-09 开箱即用修复】原来写的是 python=3.9，而依赖锁文件 requirements.txt 里的
# numpy==2.2.3 等要求 Python >= 3.10（实测环境 3.13），按 3.9 建环境后装不上依赖。
set -e
conda remove --name finhack --all -y 2>/dev/null || true
conda create --name finhack python=3.12 -y
# 脚本内 conda activate 对当前 shell 不生效：请在自己的终端里执行 conda activate finhack，
# 或直接用 "$(conda info --base)/envs/finhack/bin/pip"
PYBIN="$(conda info --base)/envs/finhack/bin"
"$PYBIN/python" -m pip install --upgrade pip
# 依赖按 requirements.txt 的锁定版本安装。可选项（开发/可选模型）：
#   "$PYBIN/python" -m pip install -e ".[dev]"
"$PYBIN/python" -m pip install -e .
"$PYBIN/finhack" -h | head -5
echo "安装完成。下一步：finhack project create -p <项目路径>   （详见 README「安装」一节）"
