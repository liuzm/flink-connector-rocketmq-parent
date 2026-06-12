# Flink RocketMQ Connector 使用示例

本目录包含 Flink 2.2.1 + RocketMQ 5.5.0 Connector 的使用示例。

## 目录结构

```
examples/
├── RocketMQSourceExample.java  # Source 示例（从 RocketMQ 消费）
├── RocketMQSinkExample.java    # Sink 示例（写入 RocketMQ）
└── RocketMQSQLExample.java    # SQL 示例（Flink SQL）
```

## 前置准备

### 1. 启动 RocketMQ 集群

```bash
cd /Users/liuzm/ai/newgongzhonghao/flink_rocketmq
docker compose up -d
```

### 2. 创建测试 Topic

```bash
# 创建 Source 示例所需的 topic
docker exec rmq-broker sh -c "cd /home/rocketmq/rocketmq-5.5.0 && \
  sh bin/mqadmin updateTopic -n namesrv:9876 -t test-source-example -c DefaultCluster"

# 创建 Sink 示例所需的 topic
docker exec rmq-broker sh -c "cd /home/rocketmq/rocketmq-5.5.0 && \
  sh bin/mqadmin updateTopic -n namesrv:9876 -t test-sink-example -c DefaultCluster"

# 创建 SQL 示例所需的 topic
docker exec rmq-broker sh -c "cd /home/rocketmq/rocketmq-5.5.0 && \
  sh bin/mqadmin updateTopic -n namesrv:9876 -t test-sql-source -c DefaultCluster && \
  sh bin/mqadmin updateTopic -n namesrv:9876 -t test-sql-sink -c DefaultCluster"
```

### 3. 向 Topic 发送测试消息

使用 RocketMQ 5.x gRPC Client 发送测试消息（参考 `RocketMQSinkIntegrationTest.java` 中的方法）。

---

## 示例 1：RocketMQ Source（消费消息）

**功能**：从 RocketMQ 消费消息并打印到控制台。

**运行命令**：

```bash
cd /Users/liuzm/ai/newgongzhonghao/flink_rocketmq
mvn exec:java -Dexec.mainClass="org.apache.flink.connector.rocketmq.examples.RocketMQSourceExample" -pl flink-connector-rocketmq
```

**关键代码说明**：

```java
// 1. 创建配置
RocketMQConfig config = RocketMQConfig.builder()
        .endpoints("localhost:8081")
        .topic("test-source-example")
        .consumerGroup("flink-source-example-group")
        .tag("*")
        .tlsEnabled(false)
        .offsetResetStrategy(RocketMQConfig.OffsetResetStrategy.EARLIEST)
        .maxFetchBatchSize(32)
        .pollTimeoutMs(3000L)
        .invisibleDurationMs(30000L)
        .build();

// 2. 创建反序列化器
RocketMQSource.MessageDeserializer<String> deserializer = messageView -> {
    return new String(messageView.getBody().array(), StandardCharsets.UTF_8);
};

// 3. 创建 Source
RocketMQSource<String> source = RocketMQSource.<String>builder()
        .config(config)
        .deserializer(deserializer)
        .outputType(TypeInformation.of(String.class))
        .build();

// 4. 添加到作业
DataStream<String> stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "RocketMQ Source");
```

---

## 示例 2：RocketMQ Sink（写入消息）

**功能**：生成测试数据并写入 RocketMQ（支持 Exactly-Once）。

**运行命令**：

```bash
cd /Users/liuzm/ai/newgongzhonghao/flink_rocketmq
mvn exec:java -Dexec.mainClass="org.apache.flink.connector.rocketmq.examples.RocketMQSinkExample" -pl flink-connector-rocketmq
```

**关键代码说明**：

```java
// 1. 创建配置
RocketMQConfig config = RocketMQConfig.builder()
        .endpoints("localhost:8081")
        .topic("test-sink-example")
        .producerGroup("flink-sink-example-group")
        .messageGroup("")  // 空字符串 = 不使用 FIFO
        .build();

// 2. 创建序列化器
RocketMQSink.MessageSerializer<String> serializer = message -> 
        message.getBytes(StandardCharsets.UTF_8);

// 3. 创建 Sink（支持 Exactly-Once）
RocketMQSink<String> sink = new RocketMQSink<>(config, serializer);

// 4. 生成测试数据并写入
DataStream<String> stream = env.fromElements(
        "{\"id\": 0, \"message\": \"Hello\"}",
        "{\"id\": 1, \"message\": \"World\"}"
);
stream.addSink(sink);  // 使用 legacy API
```

**注意**：需要启用 Checkpointing 才能使用 Exactly-Once：
```java
env.enableCheckpointing(5000L);  // 5 秒一次
```

---

## 示例 3：Flink SQL（ETL 管道）

**功能**：使用 Flink SQL 从 RocketMQ 读取数据并写入另一个 Topic。

**运行命令**：

```bash
cd /Users/liuzm/ai/newgongzhonghao/flink_rocketmq
mvn exec:java -Dexec.mainClass="org.apache.flink.connector.rocketmq.examples.RocketMQSQLExample" -pl flink-connector-rocketmq
```

**关键代码说明**：

```sql
-- 1. 创建 Source 表（从 RocketMQ 读取）
CREATE TABLE rocketmq_source (
  `id` INT,
  `message` STRING,
  `timestamp` BIGINT,
  `topic` STRING METADATA VIRTUAL,  -- 元数据：topic
  `tag` STRING METADATA VIRTUAL     -- 元数据：tag
) WITH (
  'connector' = 'rocketmq',
  'topic' = 'test-sql-source',
  'endpoints' = 'localhost:8081',
  'consumer-group' = 'flink-sql-example-group',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'  -- 使用 JSON 格式解析消息
);

-- 2. 创建 Sink 表（写入 RocketMQ）
CREATE TABLE rocketmq_sink (
  `id` INT,
  `message` STRING,
  `timestamp` BIGINT
) WITH (
  'connector' = 'rocketmq',
  'topic' = 'test-sql-sink',
  'endpoints' = 'localhost:8081',
  'producer-group' = 'flink-sql-producer-group',
  'sink.exactly-once' = 'true',  -- 启用 Exactly-Once
  'format' = 'json'  -- 使用 JSON 格式写入消息
);

-- 3. 执行 ETL（数据透传）
INSERT INTO rocketmq_sink
SELECT id, message, timestamp
FROM rocketmq_source
WHERE id > 0;
```

---

## 配置参数说明

### 必填参数

| 参数 | 说明 | 示例 |
|------|------|------|
| `endpoints` | RocketMQ gRPC Proxy 地址 | `localhost:8081` |
| `topic` | Topic 名称 | `my-topic` |

### 可选参数（Source）

| 参数 | 默认值 | 说明 |
|------|---------|------|
| `consumer-group` | `flink-consumer-group` | 消费者组 |
| `tag` | `*` | Tag 过滤表达式 |
| `scan.startup.mode` | `latest-offset` | 启动模式（`earliest-offset` / `latest-offset`） |
| `scan.max-fetch-size` | `32` | 每次最多拉取消息数 |
| `scan.poll-timeout-ms` | `3000` | 拉取超时（毫秒） |
| `scan.invisible-duration-ms` | `30000` | 消息不可见时间（毫秒，必须 > checkpoint interval × 3） |
| `tls.enabled` | `false` | 是否启用 TLS |

### 可选参数（Sink）

| 参数 | 默认值 | 说明 |
|------|---------|------|
| `producer-group` | `flink-producer-group` | 生产者组 |
| `sink.exactly-once` | `true` | 是否启用 Exactly-Once（需要 Checkpointing） |
| `message-group` | `""` | 消息分组（用于 FIFO 消息） |

---

## 运行所有单元测试

```bash
cd /Users/liuzm/ai/newgongzhonghao/flink_rocketmq
mvn test -pl flink-connector-rocketmq
```

**测试结果**：
- ✅ 65 个单元测试全部通过
  - `RocketMQConnectorUnitTest`: 9 个测试
  - `RocketMQSourceUnitTest`: 5 个测试
  - `RocketMQSinkUnitTest`: 4 个测试
  - `RocketMQSQLUnitTest`: 47 个测试

---

## 常见问题

### 1. Topic 不存在

**错误信息**：`No topic route info in name server for the topic: xxx`

**解决方法**：使用 `mqadmin` 创建 topic（见"前置准备"第 2 步）。

### 2. Exactly-Once 不生效

**原因**：未启用 Checkpointing。

**解决方法**：
```java
env.enableCheckpointing(5000L);  // 必须启用
```

### 3. 消息重复消费

**原因**：`invisible-duration-ms` 小于 Checkpoint 间隔的 3 倍。

**解决方法**：
```java
// Checkpoint 间隔 5000ms，则 invisible-duration-ms 至少 15000ms
config.setInvisibleDurationMs(30000L);  // 推荐 30000ms
```

---

## 项目结构

```
flink-connector-rocketmq/
├── src/
│   ├── main/java/org/apache/flink/connector/rocketmq/
│   │   ├── common/           # RocketMQConfig 配置类
│   │   ├── source/          # RocketMQSource（FLIP-27）
│   │   ├── sink/            # RocketMQSink（2PC Exactly-Once）
│   │   ├── table/           # Flink SQL Connector（RocketMQTableFactory）
│   │   └── examples/       # 使用示例（本目录）
│   └── test/java/          # 单元测试和集成测试
├── docker-compose.yml      # RocketMQ 5.5.0 集群
└── pom.xml                # Maven 配置
```

---

## 参考文档

- [Flink 官方文档](https://flink.apache.org/docs/2.2.1/)
- [RocketMQ 5.x 官方文档](https://rocketmq.apache.org/docs/)
- [Flink Table API & SQL](https://flink.apache.org/docs/2.2.1/docs/dev/table/)
