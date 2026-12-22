#!/bin/bash
# 【v19 2026-12-16】两个容器只绑定本机回环地址（127.0.0.1），不对局域网 / 公网开放：口令是公开的默认值 finhack，
# 原来 `-p 3307:3306` 等于把 root/finhack 的 MySQL 暴露在所有网卡上（云主机上就是公网）。数据目录固定在仓库根目录的
# database/mysql-data、database/redis-data（已被 .gitignore 忽略），不再跟着「当前所在目录」走。
# 确实要让别的机器访问：把下面两处 127.0.0.1: 去掉，并先改掉 MYSQL_ROOT_PASSWORD / REDIS_PASSWORD、配好防火墙。
echo "将在本机 127.0.0.1 上创建 MySQL(3307) / Redis(6380) 容器，口令为默认的 finhack（只绑定回环地址，不对公网开放）。"
read -p "是否继续创建 Docker 容器？(y/n) " -n 1 -r
echo    # 新行
if [[ $REPLY =~ ^[Yy]$ ]]
then
    # 获取脚本所在的目录的绝对路径（数据目录以此为锚，不随「当前所在目录」变化）
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" &>/dev/null && pwd)"
    CURRENT_DIR="$(cd "$SCRIPT_DIR/.." &>/dev/null && pwd)"
    # 设置 MySQL 容器的参数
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

    # 设置 SQL 文件的绝对路径
    FINHACK_STRUCTURE_SQL="$SCRIPT_DIR/../database/finhack_structure.sql"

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
        # 如果容器存在，询问用户是否删除
        read -p "MySQL 容器已经存在。是否删除并重新创建？(y/n) " -n 1 -r
        echo    # 新行
        if [[ $REPLY =~ ^[Yy]$ ]]; then
            # 删除容器
            docker rm -f $MYSQL_CONTAINER_NAME
        else
            echo "操作已取消。"
            exit 1
        fi
    fi

    # 创建 MySQL 容器
    echo "正在创建 MySQL 容器..."
    docker run --name $MYSQL_CONTAINER_NAME \
        -e MYSQL_ROOT_PASSWORD=$MYSQL_ROOT_PASSWORD \
        -e MYSQL_DATABASE=$MYSQL_DATABASE2 \
        -p 127.0.0.1:${MYSQL_PORT}:3306 \
        -v $MYSQL_DATA_DIR:/var/lib/mysql \
        -d mysql:latest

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





    # 检查 Redis 容器是否存在
    if [ $(docker ps -aq -f name=^/${REDIS_CONTAINER_NAME}$) ]; then
        # 如果容器存在，询问用户是否删除
        read -p "Redis 容器已经存在。是否删除并重新创建？(y/n) " -n 1 -r
        echo    # 新行
        if [[ $REPLY =~ ^[Yy]$ ]]; then
            # 删除容器
            docker rm -f $REDIS_CONTAINER_NAME
        else
            echo "操作已取消。"
            exit 1
        fi
    fi

    # 创建 Redis 容器
    echo "正在创建 Redis 容器..."
    docker run --name $REDIS_CONTAINER_NAME \
        -p 127.0.0.1:${REDIS_PORT}:6379 \
        -v $REDIS_DATA_DIR:/data \
        -d redis:latest redis-server --appendonly yes --requirepass $REDIS_PASSWORD

    echo "容器已创建并正在运行。"
    echo "MySQL: 127.0.0.1:${MYSQL_PORT}（root / ${MYSQL_ROOT_PASSWORD}）  Redis: 127.0.0.1:${REDIS_PORT}（口令 ${REDIS_PASSWORD}）"
    echo "新项目 data/config/db.conf 的默认值与上面一致，无需修改。接下来：finhack project create -p <项目路径>"

else
    # 用户输入不是 'y'，不执行命令
    echo "操作已取消。"
fi
