# Flink RocketMQ 5 Connector

**Production-grade Apache Flink 2.2.x connector for Apache RocketMQ 5.5.0**

| Feature | Status |
|---|---|
| Flink Version | 2.2.x (API: 2.0.0) |
| RocketMQ Version | 5.5.0 / 5.3.2 client |
| gRPC Proxy Mode | ✅ Native support |
| Exactly-Once Source | ✅ Checkpoint-based ACK |
| Exactly-Once Sink | ✅ 2PC Transaction |
| Flink SQL Connector | ✅ `CREATE TABLE ... WITH ('connector'='rocketmq')` |
| TLS / ACL | ✅ Configurable |
| FIFO / Message Group | ✅ Configurable |

---

## Architecture

```
┌────────────────────────────────────────────────────────┐
│                   Apache Flink Job                      │
│                                                        │
│  ┌──────────────────────┐  ┌──────────────────────┐   │
│  │  RocketMQSource      │  │  RocketMQSink         │   │
│  │  (FLIP-27 Source)    │  │  (2PC TxnSink)        │   │
│  │                      │  │                      │   │
│  │  Enumerator (JM)     │  │  TwoPhaseCommit      │   │
│  │  ├─ discovers queues │  │  ├─ beginTransaction  │   │
│  │  └─ assigns splits   │  │  ├─ invoke (send msg) │   │
│  │                      │  │  ├─ preCommit         │   │
│  │  Reader (TM)         │  │  ├─ commit ✓          │   │
│  │  ├─ polls via gRPC   │  │  └─ abort ✗           │   │
│  │  └─ ACK on ckpt ✓   │  └──────────────────────┘   │
│  └──────────────────────┘                              │
└────────────────────────────────────────────────────────┘
              │                          │
              ▼ gRPC (port 8081)         ▼ gRPC (port 8081)
┌─────────────────────────────────────────────────────────┐
│              RocketMQ 5 Proxy (gRPC)                    │
└─────────────────────────────────────────────────────────┘
              │
   ┌──────────┴──────────┐
   │  RocketMQ Broker    │
   │  (stores messages)  │
   └─────────────────────┘
```

## Quick Start

### 1. Start RocketMQ with Docker Compose

```bash
docker compose up -d
# Wait ~30 seconds for cluster stabilization
docker compose ps
```

Endpoints:
- **gRPC Proxy** (for Flink): `localhost:8081`
- **Dashboard**: http://localhost:18080

### 2. Build the Connector

```bash
mvn clean package -DskipTests
# Output: flink-connector-rocketmq/target/flink-connector-rocketmq-*-jar-with-dependencies.jar
```

### 3. Deploy to Flink

Copy the shaded JAR to Flink's `lib/` directory:
```bash
cp flink-connector-rocketmq/target/flink-connector-rocketmq-*-jar-with-dependencies.jar \
   $FLINK_HOME/lib/
```

---

## DataStream API Usage

### Source (Exactly-Once)

```java
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.source.RocketMQSource;

RocketMQConfig config = RocketMQConfig.builder()
    .endpoints("proxy-host:8081")          // gRPC Proxy address
    .topic("orders")
    .consumerGroup("flink-order-consumer")
    .tag("*")                               // filter expression
    .maxFetchBatchSize(32)
    .pollTimeoutMs(3000)
    .invisibleDurationMs(30_000)            // must be > checkpoint interval
    .offsetResetStrategy(RocketMQConfig.OffsetResetStrategy.LATEST)
    // Optional TLS
    .tlsEnabled(false)
    // Optional ACL
    // .accessKey("ak").secretKey("sk")
    .build();

RocketMQSource<String> source = RocketMQSource.<String>builder()
    .config(config)
    .deserializer(msg -> {
        byte[] body = new byte[msg.getBody().remaining()];
        msg.getBody().get(body);
        return new String(body, StandardCharsets.UTF_8);
    })
    .outputType(TypeInformation.of(String.class))
    .build();

StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
// Enable checkpointing for Exactly-Once
env.enableCheckpointing(10_000L);
env.getCheckpointConfig().setCheckpointingConsistencyMode(
    CheckpointingMode.EXACTLY_ONCE);

DataStream<String> stream = env.fromSource(
    source,
    WatermarkStrategy.noWatermarks(),
    "RocketMQ Source"
);
```

### Sink (Exactly-Once, 2PC)

```java
import org.apache.flink.connector.rocketmq.sink.RocketMQSink;

RocketMQConfig sinkConfig = RocketMQConfig.builder()
    .endpoints("proxy-host:8081")
    .topic("output-topic")
    .producerGroup("flink-producer")
    .build();

RocketMQSink<String> sink = new RocketMQSink<>(
    sinkConfig,
    record -> record.getBytes(StandardCharsets.UTF_8)
);

stream.addSink(sink).name("RocketMQ Sink");
```

With message key and tag extraction:

```java
RocketMQSink<OrderEvent> sink = new RocketMQSink<>(
    sinkConfig,
    order -> JsonUtil.toBytes(order),       // serializer
    order -> order.getOrderId(),            // key extractor
    order -> order.getRegion()              // tag extractor (e.g., "CN", "US")
);
```

---

## Flink SQL Usage

### Source Table

```sql
CREATE TABLE rocketmq_orders (
    order_id    STRING,
    user_id     BIGINT,
    amount      DECIMAL(18, 2),
    region      STRING,
    create_time TIMESTAMP(3)
) WITH (
    'connector'          = 'rocketmq',
    'topic'              = 'orders',
    'endpoints'          = 'proxy-host:8081',
    'consumer-group'     = 'flink-sql-group',
    'tag'                = '*',
    'scan.startup.mode'  = 'latest-offset',  -- 'earliest-offset' | 'latest-offset'
    'format'             = 'json',
    'json.fail-on-missing-field' = 'false',
    'json.ignore-parse-errors'   = 'true'
);
```

### Sink Table

```sql
CREATE TABLE rocketmq_results (
    order_id  STRING,
    total     DECIMAL(18, 2),
    region    STRING
) WITH (
    'connector'          = 'rocketmq',
    'topic'              = 'order-results',
    'endpoints'          = 'proxy-host:8081',
    'producer-group'     = 'flink-sql-producer',
    'sink.exactly-once'  = 'true',
    'format'             = 'json'
);
```

### Example Query

```sql
-- Aggregate orders per region
INSERT INTO rocketmq_results
SELECT
    CONCAT('batch-', CAST(TUMBLE_START(create_time, INTERVAL '1' MINUTE) AS STRING)) AS order_id,
    SUM(amount) AS total,
    region
FROM rocketmq_orders
GROUP BY
    region,
    TUMBLE(create_time, INTERVAL '1' MINUTE);
```

### With ACL Authentication

```sql
CREATE TABLE rocketmq_secure_source (
    msg STRING
) WITH (
    'connector'      = 'rocketmq',
    'topic'          = 'secure-topic',
    'endpoints'      = 'proxy-host:8081',
    'consumer-group' = 'secure-group',
    'tls.enabled'    = 'true',
    'access-key'     = 'your-access-key',
    'secret-key'     = 'your-secret-key',
    'format'         = 'raw'
);
```

---

## Exactly-Once Guarantee

### Source Exactly-Once

```
Timeline:
  t0: Flink checkpoint N begins
  t1: Source reader polls messages M1..M10 (invisible for 30s)
  t2: Checkpoint N completes globally
  t3: Reader ACKs M1..M10 → messages permanently consumed

  On failure before t3:
  t4: Flink restores from checkpoint N-1
  t5: M1..M10 become visible again after invisible timeout
  t6: Source re-reads M1..M10 without duplication
```

**Critical configuration:**
```
invisibleDurationMs > checkpoint interval + network/processing latency
```
Recommended: `invisibleDurationMs = checkpoint_interval * 3`

### Sink Exactly-Once (2PC)

```
Flink Checkpoint Protocol:
  1. beginTransaction()  → start RocketMQ transaction
  2. invoke()            → send half-messages (not visible to consumers)
  3. preCommit()         → snapshot transaction state
  4. commit()            → commit transaction (messages visible)
     OR
  4. abort()             → rollback (messages discarded)

Guarantee:
  - If commit() succeeds → messages delivered exactly once
  - If job fails before commit() → transaction auto-expires → no duplicates
  - On recovery → Flink retries commit() for checkpointed transactions
```

---

## Configuration Reference

### Common Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `endpoints` | String | **required** | gRPC Proxy address (host:port) |
| `topic` | String | **required** | RocketMQ topic name |
| `tls.enabled` | Boolean | `false` | Enable TLS for gRPC |
| `access-key` | String | `""` | ACL access key |
| `secret-key` | String | `""` | ACL secret key |
| `message-group` | String | `""` | FIFO message group |

### Source Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `consumer-group` | String | `flink-consumer-group` | Consumer group |
| `tag` | String | `*` | Tag filter |
| `scan.startup.mode` | String | `latest-offset` | `earliest-offset` or `latest-offset` |
| `scan.max-fetch-size` | Integer | `32` | Max messages per poll |
| `scan.poll-timeout-ms` | Long | `3000` | Poll timeout (ms) |
| `scan.invisible-duration-ms` | Long | `30000` | Invisible duration (ms) |

### Sink Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `producer-group` | String | `flink-producer-group` | Producer group |
| `sink.exactly-once` | Boolean | `true` | Enable 2PC Exactly-Once |
| `sink.message-key-field` | String | `""` | Column for message key |
| `sink.message-tag-field` | String | `""` | Column for message tag |

---

## Production Checklist

- [ ] Set `invisibleDurationMs` ≥ 3× checkpoint interval
- [ ] Configure appropriate `consumer-group` per job
- [ ] Use `tls.enabled=true` in production
- [ ] Configure ACL with least-privilege keys
- [ ] Set Flink checkpoint interval ≤ RocketMQ transaction TTL (default: 60s)
- [ ] Monitor consumer group lag in RocketMQ Dashboard
- [ ] Deploy RocketMQ with replication factor ≥ 2 for HA
- [ ] Use dedicated proxy instances per Flink cluster

---

## Building from Source

```bash
# Build (skip tests for quick build)
mvn clean package -DskipTests

# Build with tests (requires Docker for integration tests)
mvn clean verify

# Run unit tests only
mvn test -pl flink-connector-rocketmq

# Build shaded JAR
mvn clean package -DskipTests -P shade
```

## Compatibility Matrix

| Flink | RocketMQ | Client Lib | Java |
|-------|----------|-----------|------|
| 2.0.x | 5.3.x | 5.3.2 | 11+ |
| 2.0.x | 5.5.x | 5.3.2 | 11+ |

> Note: RocketMQ 5 client `5.3.2` is compatible with RocketMQ server `5.5.0` via gRPC Proxy protocol.
