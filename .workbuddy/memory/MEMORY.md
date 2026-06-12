# Flink RocketMQ Connector 项目记忆

## 项目概述
生产级 Flink 2.2.1 + RocketMQ 5.5.0 Connector，位于 `/Users/liuzm/ai/newgongzhonghao/flink_rocketmq/`

## 技术栈
- Flink: `2.2.1`
- RocketMQ Client Java: `5.2.0`（Maven Central 最新，兼容 RocketMQ Server 5.5.0 gRPC 协议）
- RocketMQ Server Docker: `5.5.0`
- Java 11, Maven 多模块

## RocketMQ Client Java 5.2.0 API 关键点（已验证 jar）
- `ClientConfigurationBuilder` 是独立类（`org.apache.rocketmq.client.apis.ClientConfigurationBuilder`），不是 `ClientConfiguration.Builder`
- `SimpleConsumerBuilder` 是独立类（`org.apache.rocketmq.client.apis.consumer.SimpleConsumerBuilder`）
- `ProducerBuilder` 是独立类（`org.apache.rocketmq.client.apis.producer.ProducerBuilder`）
- `StaticSessionCredentialsProvider` 在 `org.apache.rocketmq.client.apis` 包（非 credential 子包）
- `enableSsl()` 无参方法（不是 `enableSsl(boolean)`）
- `setCredentialProvider()` 在 Builder 上调用（build 后的 ClientConfiguration 不可修改）

## Flink 2.2.1 API 关键点
- `TwoPhaseCommitSinkFunction` 构造函数需要 `TypeSerializer`（非 `SimpleVersionedSerializer`）
- `SourceProvider` 在 `flink-table-common` 包的 `org.apache.flink.table.connector.source`
- `SinkFunctionProvider` 在 `flink-table-api-java-bridge` 包的 `org.apache.flink.table.connector.sink.legacy`

## 核心设计原则
1. Source Exactly-Once: Invisible 期间不 ACK，Checkpoint complete 后 ACK
2. Sink Exactly-Once: RocketMQ 事务消息 2PC（String txnId + transient Map 存 Transaction）
3. gRPC Proxy 统一入口：`:8081`，屏蔽 Broker 拓扑
4. Flink SQL：SPI 注册 `RocketMQTableFactory`

## 关键配置约束
- `invisibleDurationMs` 必须 > checkpoint interval × 3（否则消息会在 ACK 前重新可见）
- Sink 事务 TTL 默认 60s，Flink checkpoint interval 必须 ≤ 60s
