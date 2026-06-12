# Flink RocketMQ Connector Examples

本模块包含 Flink RocketMQ 5 Connector 的可运行示例，所有依赖均为 `compile` scope，可直接在 IntelliJ 中运行。

## 前置准备

### 1. 启动 RocketMQ 集群

```bash
cd /path/to/flink_rocketmq
docker compose up -d
```

### 2. 创建测试 Topic

```bash
# 创建 Source 示例用的 topic
docker exec rmq-broker sh -c "cd /home/rocketmq/rocketmq-5.5.0 && \
  sh bin/mqadmin updateTopic -n namesrv:9876 -t test-source-example -c DefaultCluster && \
  sh bin/mqadmin updateTopic -n namesrv:9876 -t test-sink-example -c DefaultCluster && \
  sh bin/mqadmin updateTopic -n namesrv:9876 -t test-sql-source -c DefaultCluster && \
  sh bin/mqadmin updateTopic -n namesrv:9876 -t test-sql-sink -c DefaultCluster"
```

## 示例说明

| 示例类 | 功能 | 说明 |
|---------|------|------|
| `RocketMQSourceExample` | 从 RocketMQ 消费消息 | 使用 DataStream API，每 5 秒打印消费到的消息 |
| `RocketMQSinkExample` | 写入消息到 RocketMQ | 使用 DataStream API，生成测试数据并发送 |
| `RocketMQSQLExample` | Flink SQL ETL 管道 | 使用 Table/SQL API，从 Source 表读取并写入 Sink 表 |

## 在 IntelliJ 中运行

### 方式一：直接运行（推荐）

1. 在 IntelliJ 中右键点击示例类的 `main()` 方法
2. 选择 `Run 'RocketMQSourceExample.main()'`

**注意**：如果 IntelliJ 报 `NoClassDefFoundError`，请先执行方式二。

### 方式二：刷新 Maven 项目

1. 打开 IntelliJ 的 Maven 面板（右侧边栏）
2. 右键点击根项目 `flink-connector-rocketmq-parent`
3. 选择 `Reload Project`
4. 确保 `flink-connector-rocketmq-examples` 模块被识别

### 方式三：使用 Maven 命令行运行

```bash
# 运行 Source 示例
cd /path/to/flink_rocketmq
mvn exec:java \
  -Dexec.mainClass="org.apache.flink.connector.rocketmq.examples.RocketMQSourceExample" \
  -pl flink-connector-rocketmq-examples

# 运行 Sink 示例
mvn exec:java \
  -Dexec.mainClass="org.apache.flink.connector.rocketmq.examples.RocketMQSinkExample" \
  -pl flink-connector-rocketmq-examples

# 运行 SQL 示例
mvn exec:java \
  -Dexec.mainClass="org.apache.flink.connector.rocketmq.examples.RocketMQSQLExample" \
  -pl flink-connector-rocketmq-examples
```

## 示例详解

### RocketMQSourceExample

**功能**：从 RocketMQ 的 `test-source-example` topic 消费消息。

**关键配置**：
- `endpoints`: RocketMQ gRPC Proxy 地址（默认 `localhost:8081`）
- `topic`: 消费的 topic 名称
- `consumerGroup`: 消费者组
- `startupMode`: 启动模式（`earliest-offset` / `latest-offset`）

**测试步骤**：
1. 运行 `RocketMQSourceExample`
2. 向 `test-source-example` topic 发送消息：
   ```bash
   docker exec -it rmq-proxy bash -c "cd /home/rocketmq/rocketmq-5.5.0 && \
     sh bin/mqadmin sendMessage -n namesrv:9876 -t test-source-example -p 'Hello from RocketMQ'"
   ```
3. 观察控制台输出

### RocketMQSinkExample

**功能**：生成测试数据（自增 ID + 时间戳）并写入 `test-sink-example` topic。

**关键配置**：
- `deliveryGuarantee`: 投递保证（`AT_LEAST_ONCE` / `EXACTLY_ONCE`）
- `transactionTimeout`: 事务超时时间（毫秒）

**测试步骤**：
1. 运行 `RocketMQSinkExample`（会持续发送消息）
2. 消费 `test-sink-example` 验证消息：
   ```bash
   docker exec -it rmq-proxy bash -c "cd /home/rocketmq/rocketmq-5.5.0 && \
     sh bin/tools.sh org.apache.rocketmq.example.SimpleConsumer"
   ```

### RocketMQSQLExample

**功能**：使用 Flink SQL 从 `test-sql-source` 读取并写入 `test-sql-sink`。

**消息格式**：CSV（如 `"1,Hello RocketMQ,1000"`）

**关键配置**：
- `scan.startup.mode`: Source 启动偏移量
- `sink.exactly-once`: 是否启用 Exactly-Once 语义
- `format`: 消息格式（`csv` / `json` / `string` 等）

## 依赖说明

本模块的 `pom.xml` 将所有 Flink 依赖设为 `compile` scope，包括：

| 依赖 | 说明 |
|------|------|
| `flink-streaming-java` | DataStream API |
| `flink-table-api-java` | Table API |
| `flink-table-api-java-bridge` | DataStream 与 Table API 桥接 |
| `flink-table-planner-loader` | Flink SQL 查询计划器 |
| `flink-table-runtime` | Table 运行时 |
| `flink-connector-datagen` | 数据生成连接器（用于测试） |
| `rocketmq-client-java` | RocketMQ 5 gRPC 客户端 |

主连接器模块（`flink-connector-rocketmq`）的依赖 scope 仍为 `provided`，适合打包后部署到 Flink 集群。

## 常见问题

### Q: IntelliJ 运行报 `NoClassDefFoundError`

**A**: IntelliJ 没有正确加载 Maven 依赖。请右键点击项目根 `pom.xml` → `Maven` → `Reload Project`。

### Q: SQL 示例报 `No planner` 错误

**A**: 缺少 `flink-table-planner-loader` 依赖。本模块 `pom.xml` 已包含，请确保 Maven 依赖已下载。

### Q: 如何修改 RocketMQ 地址？

**A**: 修改示例类中的 `ENDPOINTS` 常量（默认 `localhost:8081`）。
