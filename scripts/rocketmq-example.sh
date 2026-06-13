#!/bin/bash
# ============================================================
# RocketMQ Example Topic Tool
# 前提：RocketMQ Docker 集群已启动
#
# 集群管理:
#   start / stop / status / dashboard
# 数据操作:
#   send <topic> <msg>     发送一条消息（via Docker mqadmin）
#   send-csv [topic]        发送 10 条 CSV 测试数据
#   create-topics            创建示例 topics
#   sql-demo                完整 SQL 示例流程说明
# ============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
DOCKER_DIR="$PROJECT_DIR/docker"

TOPICS=("test-source-example" "test-sink-example" "test-sql-source" "test-sql-sink")

# 示例 Consumer Groups（用于预创建重试/死信 topic）
CONSUMER_GROUPS=("flink-source-example-group" "flink-sql-source-group" "flink-example-tool-group" "flink-sink-example-group")

# ------------------------------------------------------------
# 检查 Docker
# ------------------------------------------------------------
check_docker() {
    if ! docker info >/dev/null 2>&1; then
        echo "❌ Docker 未运行，请先启动 Docker Desktop"
        exit 1
    fi
}

# ------------------------------------------------------------
# 启动 / 停止 / 状态
# ------------------------------------------------------------
start_cluster() {
    check_docker
    echo "🚀 启动 RocketMQ 5.5.0 集群..."
    cd "$DOCKER_DIR"
    docker compose up -d
    echo "⏳ 等待集群就绪（约 20 秒）..."
    sleep 20
    local s
    s=$(docker inspect --format='{{.State.Health.Status}}' rmq-proxy 2>/dev/null || echo "not found")
    if [ "$s" = "healthy" ]; then
        echo "✅ RocketMQ 集群已启动"
        echo "   Proxy gRPC:  localhost:8081"
        echo "   Dashboard:    http://localhost:18080"
        echo ""
        echo "💡 提示: 运行以下命令创建示例 topics:"
        echo "   $0 create-topics"
    else
        echo "⚠️  集群已启动但 Proxy 尚未就绪，请等待几秒"
    fi
}

stop_cluster() {
    check_docker
    echo "🛑 停止 RocketMQ 集群..."
    cd "$DOCKER_DIR"
    docker compose down
    echo "✅ 集群已停止"
}

check_status() {
    check_docker
    echo "📊 RocketMQ 集群状态"
    echo "============================================"
    docker ps --filter "name=rmq-" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" 2>/dev/null || echo "  无运行中的 RocketMQ 容器"
    echo ""
    echo "Dashboard: http://localhost:18080"
    echo "gRPC Proxy: localhost:8081"
    echo "NameServer: localhost:9876"
}

open_dashboard() {
    echo "🌐 打开 RocketMQ Dashboard..."
    echo "   URL: http://localhost:18080"
    open http://localhost:18080 2>/dev/null || xdg-open http://localhost:18080 2>/dev/null || \
        echo "  请手动打开: http://localhost:18080"
}

# ------------------------------------------------------------
# 创建示例 topics（在 Docker 容器内用 mqadmin）
# ------------------------------------------------------------
create_topics() {
    check_docker
    if ! docker ps --filter "name=rmq-broker" --format "{{.Names}}" 2>/dev/null | grep -q "rmq-broker"; then
        echo "❌ RocketMQ 集群未运行，请先运行: $0 start"
        exit 1
    fi
    echo "📝 创建示例 topics..."
    for topic in "${TOPICS[@]}"; do
        echo "   $topic"
        docker exec rmq-broker sh -c \
            "/home/rocketmq/rocketmq-5.5.0/bin/mqadmin updateTopic \
            -n namesrv:9876 -b broker:10911 -t $topic" 2>&1 | grep -v "updateTopic" || true
    done
    echo ""
    echo "📝 创建 Consumer Group 重试/死信 topics..."
    for group in "${CONSUMER_GROUPS[@]}"; do
        echo "   %RETRY%$group"
        docker exec rmq-broker sh -c \
            "/home/rocketmq/rocketmq-5.5.0/bin/mqadmin updateTopic \
            -n namesrv:9876 -b broker:10911 -t %RETRY%$group" 2>&1 | grep -v "updateTopic" || true
        echo "   %DLQ%$group"
        docker exec rmq-broker sh -c \
            "/home/rocketmq/rocketmq-5.5.0/bin/mqadmin updateTopic \
            -n namesrv:9876 -b broker:10911 -t %DLQ%$group" 2>&1 | grep -v "updateTopic" || true
    done
    echo "✅ 示例 topics 已创建"
    echo ""
    echo "验证 topics:"
    docker exec rmq-broker sh -c \
        "/home/rocketmq/rocketmq-5.5.0/bin/mqadmin topicList -n namesrv:9876" 2>&1 | grep -E "test-|%RETRY%|%DLQ%|Topic"
}

# ------------------------------------------------------------
# 发送一条消息（在 Docker 容器内用 mqadmin sendMessage）
# 说明：mqadmin sendMessage 走 remoting 协议，需在容器内执行
#        才能正确连接 broker:10911
# ------------------------------------------------------------
send_message() {
    local topic="$1"
    local body="$2"
    if [ -z "$topic" ] || [ -z "$body" ]; then
        echo "用法: $0 send <topic> <message>"
        exit 1
    fi
    check_docker
    if ! docker ps --filter "name=rmq-broker" --format "{{.Names}}" 2>/dev/null | grep -q "rmq-broker"; then
        echo "❌ RocketMQ 集群未运行，请先运行: $0 start"
        exit 1
    fi

    echo "📤 发送消息到 topic: $topic"
    echo "   内容: $body"

    docker exec rmq-broker sh -c \
        "/home/rocketmq/rocketmq-5.5.0/bin/mqadmin sendMessage \
        -n namesrv:9876 \
        -t '$topic' \
        -p '$body'" 2>&1 | grep -v "sendMessage"
    echo "✅ 发送完成"
}

# ------------------------------------------------------------
# 发送 CSV 测试数据（用于 Flink SQL 示例）
# ------------------------------------------------------------
send_csv_data() {
    local topic="${1:-test-sql-source}"
    check_docker
    if ! docker ps --filter "name=rmq-broker" --format "{{.Names}}" 2>/dev/null | grep -q "rmq-broker"; then
        echo "❌ RocketMQ 集群未运行，请先运行: $0 start"
        exit 1
    fi
    echo "📤 发送 CSV 测试数据到 topic: $topic"
    echo "   格式: id,message,ts"
    for i in $(seq 0 9); do
        local msg="$i,Hello_RocketMQ_$i,$(date +%s)000"
        echo "  发送: $msg"
        docker exec rmq-broker sh -c \
            "/home/rocketmq/rocketmq-5.5.0/bin/mqadmin sendMessage \
            -n namesrv:9876 -t '$topic' -p '$msg'" 2>&1 | grep -v "sendMessage"
    done
    echo "✅ 已发送 10 条 CSV 测试消息"
}

# ------------------------------------------------------------
# 查看 topic 消息
# 说明：mqadmin 不支持持续 consume，直接打开 Dashboard 查看
# ------------------------------------------------------------
peek_messages() {
    local topic="$1"
    if [ -z "$topic" ]; then
        echo "用法: $0 peek <topic>"
        exit 1
    fi
    check_docker
    echo "🔍 打开 Dashboard 查看 topic: $topic"
    echo "   URL: http://localhost:18080"
    echo "   进入: Topic → $topic → Message"
    open_dashboard
}

# ------------------------------------------------------------
# 完整 SQL 示例流程
# ------------------------------------------------------------
sql_demo() {
    echo "🚀 RocketMQ Flink SQL 示例流程"
    echo "============================================"
    echo ""

    echo "📤 Step1/3: 发送 CSV 测试数据到 test-sql-source"
    send_csv_data "test-sql-source"
    echo ""

    echo "📨 Step2/3: 运行 Flink SQL Example"
    echo "   在 IntelliJ 里运行："
    echo "   org.apache.flink.connector.rocketmq.examples.RocketMQSQLExample"
    echo ""
    echo "   或命令行："
    echo "   cd $PROJECT_DIR"
    echo "   mvn exec:java -pl flink-connector-rocketmq-examples \\"
    echo "       -Dexec.mainClass=org.apache.flink.connector.rocketmq.examples.RocketMQSQLExample"
    echo ""
    read -p "   运行完成后按 Enter 继续..." dummy
    echo ""

    echo "📥 Step3/3: 查看 test-sql-sink 的结果"
    echo "   请在 Dashboard 查看 topic [test-sql-sink] 的消息"
    echo "   URL: http://localhost:18080"
    open_dashboard
}

# ------------------------------------------------------------
# 主入口
# ------------------------------------------------------------
CMD="${1:-}"

case "$CMD" in
    start)
        start_cluster
        ;;
    stop)
        stop_cluster
        ;;
    status)
        check_status
        ;;
    dashboard)
        open_dashboard
        ;;
    create-topics)
        create_topics
        ;;
    send)
        send_message "$2" "$3"
        ;;
    send-csv)
        send_csv_data "${2:-test-sql-source}"
        ;;
    peek)
        peek_messages "$2"
        ;;
    sql-demo)
        sql_demo
        ;;
    *)
        echo "RocketMQ Example Topic Tool"
        echo ""
        echo "前提：RocketMQ Docker 集群已启动"
        echo ""
        echo "集群管理:"
        echo "  start           启动 RocketMQ 集群"
        echo "  stop            停止 RocketMQ 集群"
        echo "  status          查看集群状态"
        echo "  dashboard       打开 Dashboard"
        echo "  create-topics   创建示例 topics"
        echo ""
        echo "数据操作:"
        echo "  send <topic> <msg>      发送一条消息（via Docker mqadmin）"
        echo "  send-csv [topic]        发送 10 条 CSV 测试数据"
        echo "  peek <topic>             打开 Dashboard 查看 topic 消息"
        echo ""
        echo "完整示例:"
        echo "  sql-demo                完整 SQL 示例流程"
        echo ""
        echo "示例:"
        echo "  $0 start"
        echo "  $0 send test-sql-source \"1,Hello,1000\""
        echo "  $0 send-csv"
        echo "  $0 peek test-sql-sink"
        echo "  $0 sql-demo"
        ;;
esac
