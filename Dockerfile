# 【2026-12-09 开箱即用修复】
#   - 原来 FROM python:3.9 并 `pip install finhack`：锁文件依赖要求 Python >= 3.11.5，
#     而 PyPI 上的 finhack 是 2024-04 的旧包（依赖 codegen==1.0、empyrical==0.5.5 等），装不上也跑不了。
#     现在改为 Python 3.12 + 从本仓库源码安装。
#   - TA-Lib：PyPI 上的 ta-lib>=0.6.6 自带预编译 wheel（manylinux），不再需要源码编译 C 库。
# 构建：docker build -t finhack .
#   拉不到 docker hub 时可换基础镜像：docker build --build-arg BASE_IMAGE=<镜像地址>python:3.12-slim -t finhack .
ARG BASE_IMAGE=python:3.12-slim
FROM ${BASE_IMAGE}

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1
# 国内网络可改为镜像源：--build-arg PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
ARG PIP_INDEX_URL=https://pypi.org/simple

WORKDIR /app

# 先装依赖（利用镜像层缓存），再拷源码安装
COPY requirements.txt /app/requirements.txt
RUN python -m pip install --upgrade pip \
    && python -m pip install -i ${PIP_INDEX_URL} -r requirements.txt

COPY . /app
RUN python -m pip install --no-deps .

# 创建一个默认项目（MySQL/Redis 需另行提供，见 script/docker.sh 与 README）
RUN finhack project create -p /app/finhack_project
WORKDIR /app/finhack_project

# 当容器启动时，默认执行命令
CMD ["tail", "-f", "/dev/null"]

# docker exec -ti finhack-docker finhack collector run --vendor=tushare
