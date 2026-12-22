#!/bin/bash
# 【v19 2026-12-16】两个容器只绑定本机回环地址（127.0.0.1），不对局域网 / 公网开放：口令是公开的默认值 finhack，
# 原来 `-p 3307:3306` 等于把 root/finhack 的 MySQL 暴露在所有网卡上（云主机上就是公网）。数据目录固定在仓库根目录的
# database/mysql-data、database/redis-data（已被 .gitignore 忽略），不再跟着「当前所在目录」走。
# 确实要让别的机器访问：把下面两处 127.0.0.1: 去掉，并先改掉 MYSQL_ROOT_PASSWORD / REDIS_PASSWORD、配好防火墙。
#
# 【2026-12-22 净室走查】端口 / 口令 / 容器名 / 数据目录都可以用环境变量改（默认值与新项目 db.conf 一致，不改就不用管）：
#   FINHACK_DOCKER_MYSQL_PORT=13307   本机端口（默认 3307）——3307 被别的 MySQL 占着时改这里
#   FINHACK_DOCKER_REDIS_PORT=16380   本机端口（默认 6380）
#   FINHACK_DOCKER_MYSQL_PASSWORD=…   root 口令（默认 finhack）
#   FINHACK_DOCKER_REDIS_PASSWORD=…   Redis 口令（默认 finhack）
#   FINHACK_DOCKER_PREFIX=cr          容器名前缀（默认 finhack → finhack-mysql / finhack-redis）
#   FINHACK_DOCKER_DATA_DIR=/path     数据目录（默认仓库根目录的 database/）
#   FINHACK_DOCKER_YES=1              不询问（脚本 / CI 用）；已存在的容器直接复用，不删除
# 改了端口或口令，脚本结束时会打印要改进 data/config/db.conf 的那几行。

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"
CURRENT_DIR="$(cd "$SCRIPT_DIR/.." &>/dev/null && pwd)"

# 设置 MySQL 容器的参数（这几行保持「名字=默认值」的字面形式：tests/test_fresh_env.py 拿它对照模板 db.conf）
MYSQL_CONTAINER_NAME="finhack-mysql"
MYSQL_ROOT_PASSWORD="finhack"
MYSQL_DATABASE1="tushare"
MYSQL_DATABASE2="finhack"
MYSQL_PORT=3307
MYSQL_DATA_DIR="$CURRENT_DIR/database/mysql-data"

# 设置 Redis 容器的参数
REDIS_CONTAINER_NAME="finhack-redis"
REDIS_PASSWORD="finhack"
REDIS_PORT=6380
REDIS_DATA_DIR="$CURRENT_DIR/database/redis-data"

# 环境变量覆盖（只在显式给了且非空时生效）
PREFIX="${FINHACK_DOCKER_PREFIX:-finhack}"
[ -n "$FINHACK_DOCKER_MYSQL_PORT" ] && MYSQL_PORT="$FINHACK_DOCKER_MYSQL_PORT"
[ -n "$FINHACK_DOCKER_REDIS_PORT" ] && REDIS_PORT="$FINHACK_DOCKER_REDIS_PORT"
[ -n "$FINHACK_DOCKER_MYSQL_PASSWORD" ] && MYSQL_ROOT_PASSWORD="$FINHACK_DOCKER_MYSQL_PASSWORD"
[ -n "$FINHACK_DOCKER_REDIS_PASSWORD" ] && REDIS_PASSWORD="$FINHACK_DOCKER_REDIS_PASSWORD"
[ -n "$FINHACK_DOCKER_DATA_DIR" ] && MYSQL_DATA_DIR="$FINHACK_DOCKER_DATA_DIR/mysql-data" && REDIS_DATA_DIR="$FINHACK_DOCKER_DATA_DIR/redis-data"
MYSQL_CONTAINER_NAME="${PREFIX}-mysql"
REDIS_CONTAINER_NAME="${PREFIX}-redis"

# SQL 文件的绝对路径
FINHACK_STRUCTURE_SQL="$SCRIPT_DIR/../database/finhack_structure.sql"

YES=0
[ "${FINHACK_DOCKER_YES:-}" = "1" ] && YES=1

ask() {
    # ask <提示> ：FINHACK_DOCKER_YES=1 时一律视为 y（已存在的容器不删，见下面 ensure_*）
    if [ "$YES" = "1" ]; then REPLY=y; return 0; fi
    read -p "$1" -n 1 -r
    echo
}

if ! command -v docker >/dev/null 2>&1; then
    echo "没有找到 docker 命令。先安装 Docker（https://docs.docker.com/get-docker/），或按 docs/安装.md「方式二：自建 MySQL」自己准备 MySQL。"
    exit 1
fi

echo "将在本机 127.0.0.1 上创建 MySQL(${MYSQL_PORT}) / Redis(${REDIS_PORT}) 容器，口令为默认的 finhack（只绑定回环地址，不对公网开放）。"
ask "是否继续创建 Docker 容器？(y/n) "
if [[ $REPLY =~ ^[Yy]$ ]]
then
    # 检查并创建 MySQL 数据目录
    if [ ! -d "$MYSQL_DATA_DIR" ]; then
        echo "MySQL 数据目录不存在，正在创建..."
        mkdir -p "$MYSQL_DATA_DIR"
    fi

    # 检查并创建 Redis 数据目录
    if [ ! -d "$REDIS_DATA_DIR" ]; then
        echo "Redis 数据目录不存在，正在创建..."
        mkdir -p "$REDIS_DATA_DIR"
    fi

    # 检查 MySQL 容器是否存在
    if [ $(docker ps -aq -f name=^/${MYSQL_CONTAINER_NAME}$) ]; then
        if [ "$YES" = "1" ]; then
            echo "MySQL 容器 $MYSQL_CONTAINER_NAME 已经存在，直接复用（不删除）。"
        else
            # 如果容器存在，询问用户是否删除
            ask "MySQL 容器已经存在。是否删除并重新创建？(y/n) "
            if [[ $REPLY =~ ^[Yy]$ ]]; then
                # 删除容器
                docker rm -f $MYSQL_CONTAINER_NAME
            else
                echo "操作已取消。"
                exit 1
            fi
        fi
    fi

    if [ ! $(docker ps -q -f name=^/${MYSQL_CONTAINER_NAME}$) ]; then
        if [ ! $(docker ps -aq -f name=^/${MYSQL_CONTAINER_NAME}$) ]; then
            # 创建 MySQL 容器
            echo "正在创建 MySQL 容器..."
            docker run --name $MYSQL_CONTAINER_NAME \
                -e MYSQL_ROOT_PASSWORD=$MYSQL_ROOT_PASSWORD \
                -e MYSQL_DATABASE=$MYSQL_DATABASE2 \
                -p 127.0.0.1:${MYSQL_PORT}:3306 \
                -v $MYSQL_DATA_DIR:/var/lib/mysql \
                -d mysql:latest
        else
            echo "正在启动已停止的 MySQL 容器 $MYSQL_CONTAINER_NAME ..."
            docker start $MYSQL_CONTAINER_NAME
        fi
    else
        echo "MySQL 容器 $MYSQL_CONTAINER_NAME 已在运行。"
    fi

    # 等待 MySQL 真正可用：mysql:latest 首次启动要先初始化数据目录再重启一次，
    # 原来固定 sleep 30 在慢机器上不够（【2026-12-09 开箱即用修复】）
    echo "正在等待 MySQL 初始化..."
    MYSQL_READY=0
    for i in $(seq 1 90); do
        if docker exec -i -e MYSQL_PWD=$MYSQL_ROOT_PASSWORD $MYSQL_CONTAINER_NAME \
                mysqladmin ping -h127.0.0.1 -uroot --silent >/dev/null 2>&1; then
            MYSQL_READY=1; echo "MySQL 已就绪（第 $i 次探测）"; break
        fi
        sleep 2
    done
    if [ $MYSQL_READY -ne 1 ]; then
        echo "MySQL 在 180 秒内未就绪。请稍后重跑本脚本，或查看日志：docker logs $MYSQL_CONTAINER_NAME"
        exit 1
    fi

    # 创建数据库并导入表结构（初始化刚结束时连接偶发被拒，失败自动重试）
    TABLES=$(docker exec -i -e MYSQL_PWD=$MYSQL_ROOT_PASSWORD $MYSQL_CONTAINER_NAME \
        mysql -uroot -N -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='$MYSQL_DATABASE2';" 2>/dev/null)
    if [ -n "$TABLES" ] && [ "$TABLES" -gt 0 ] 2>/dev/null; then
        echo "数据库 $MYSQL_DATABASE2 已有 $TABLES 张表，跳过导入"
    else
    for i in $(seq 1 5); do
        echo "正在创建数据库 $MYSQL_DATABASE1..."
        docker exec -i -e MYSQL_PWD=$MYSQL_ROOT_PASSWORD $MYSQL_CONTAINER_NAME \
            mysql -uroot -e "CREATE DATABASE IF NOT EXISTS $MYSQL_DATABASE1;" >/dev/null 2>&1
        echo "正在导入表结构到 $MYSQL_DATABASE2..."
        docker exec -i -e MYSQL_PWD=$MYSQL_ROOT_PASSWORD $MYSQL_CONTAINER_NAME \
            mysql -uroot $MYSQL_DATABASE2 < "$FINHACK_STRUCTURE_SQL" >/dev/null 2>&1
        TABLES=$(docker exec -i -e MYSQL_PWD=$MYSQL_ROOT_PASSWORD $MYSQL_CONTAINER_NAME \
            mysql -uroot -N -e "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='$MYSQL_DATABASE2';" 2>/dev/null)
        if [ -n "$TABLES" ] && [ "$TABLES" -gt 0 ] 2>/dev/null; then
            echo "数据库 $MYSQL_DATABASE2 已导入 $TABLES 张表"
            break
        fi
        if [ $i -lt 5 ]; then
            echo "尚未导入成功，3 秒后重试（$i/5）..."
            sleep 3
        else
            echo "表结构导入失败，请手动执行："
            echo "  docker exec -i $MYSQL_CONTAINER_NAME mysql -uroot -p$MYSQL_ROOT_PASSWORD $MYSQL_DATABASE2 < $FINHACK_STRUCTURE_SQL"
        fi
    done
    fi

    # 检查 Redis 容器是否存在
    if [ $(docker ps -aq -f name=^/${REDIS_CONTAINER_NAME}$) ]; then
        if [ "$YES" = "1" ]; then
            echo "Redis 容器 $REDIS_CONTAINER_NAME 已经存在，直接复用（不删除）。"
        else
            # 如果容器存在，询问用户是否删除
            ask "Redis 容器已经存在。是否删除并重新创建？(y/n) "
            if [[ $REPLY =~ ^[Yy]$ ]]; then
                # 删除容器
                docker rm -f $REDIS_CONTAINER_NAME
            else
                echo "操作已取消。"
                exit 1
            fi
        fi
    fi

    if [ ! $(docker ps -q -f name=^/${REDIS_CONTAINER_NAME}$) ]; then
        if [ ! $(docker ps -aq -f name=^/${REDIS_CONTAINER_NAME}$) ]; then
            # 创建 Redis 容器
            echo "正在创建 Redis 容器..."
            docker run --name $REDIS_CONTAINER_NAME \
                -p 127.0.0.1:${REDIS_PORT}:6379 \
                -v $REDIS_DATA_DIR:/data \
                -d redis:latest redis-server --appendonly yes --requirepass $REDIS_PASSWORD
        else
            echo "正在启动已停止的 Redis 容器 $REDIS_CONTAINER_NAME ..."
            docker start $REDIS_CONTAINER_NAME
        fi
    else
        echo "Redis 容器 $REDIS_CONTAINER_NAME 已在运行。"
    fi

    echo "容器已创建并正在运行。"
    echo "MySQL: 127.0.0.1:${MYSQL_PORT}（root / ${MYSQL_ROOT_PASSWORD}）  Redis: 127.0.0.1:${REDIS_PORT}（口令 ${REDIS_PASSWORD}）"
    if [ "$MYSQL_PORT" = "3307" ] && [ "$REDIS_PORT" = "6380" ] && [ "$MYSQL_ROOT_PASSWORD" = "finhack" ] && [ "$REDIS_PASSWORD" = "finhack" ]; then
        echo "新项目 data/config/db.conf 的默认值与上面一致，无需修改。接下来：finhack project create -p <项目路径>"
    else
        echo "端口或口令不是默认值：建完项目后把 data/config/db.conf 改成上面这套，例如："
        echo "  [finhack]   port=${MYSQL_PORT}   password=${MYSQL_ROOT_PASSWORD}      （[finhackcn] 节同）"
        echo "  [redis]     port=${REDIS_PORT}   password=${REDIS_PASSWORD}"
        echo "接下来：finhack project create -p <项目路径>"
    fi

else
    # 用户输入不是 'y'，不执行命令
    echo "操作已取消。"
fi
