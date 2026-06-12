package org.apache.flink.connector.rocketmq.examples;

import org.apache.flink.table.api.*;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

/**
 * RocketMQ SQL 示例
 * 
 * 功能：使用 Flink SQL 从 RocketMQ 读取数据并写入另一个 topic
 * 
 * 运行前准备：
 * 1. 启动 RocketMQ 5.5.0 集群（gRPC Proxy 端口 8081）
 * 2. 创建 source topic：test-sql-source
 * 3. 创建 sink topic：test-sql-sink
 * 4. 向 source topic 发送一些 JSON 格式的消息
 * 
 * 运行命令：
 * mvn exec:java -Dexec.mainClass="org.apache.flink.connector.rocketmq.examples.RocketMQSQLExample"
 */
public class RocketMQSQLExample {

    private static final String ENDPOINTS = "localhost:8081";

    public static void main(String[] args) throws Exception {
        // Step 1: 创建 Table 执行环境
        EnvironmentSettings settings = EnvironmentSettings
                .newInstance()
                .inStreamingMode() // 流模式
                .build();

        TableEnvironment tableEnv = TableEnvironment.create(settings);

        // Step 2: 创建 Source 表（从 RocketMQ 读取）
        // 注意：需要提前向 source topic 发送 JSON 格式的消息
        String sourceDDL = "CREATE TABLE rocketmq_source (" +
                "  id INT," +
                "  message STRING," +
                "  timestamp BIGINT," +
                "  topic STRING METADATA VIRTUAL," +  // 元数据：topic
                "  tag STRING METADATA VIRTUAL" +     // 元数据：tag
                ") WITH (" +
                "  'connector' = 'rocketmq'," +
                "  'topic' = 'test-sql-source'," +
                "  'endpoints' = '" + ENDPOINTS + "'," +
                "  'consumer-group' = 'flink-sql-example-group'," +
                "  'scan.startup.mode' = 'earliest-offset'," +  // 从最早开始消费
                "  'scan.max-fetch-size' = '32'," +
                "  'scan.poll-timeout-ms' = '3000'," +
                "  'scan.invisible-duration-ms' = '30000'," +  // 必须 > checkpoint interval * 3
                "  'tls.enabled' = 'false'," +
                "  'format' = 'json'" +  // 使用 JSON 格式解析消息
                ")";

        // Step 3: 创建 Sink 表（写入 RocketMQ）
        String sinkDDL = "CREATE TABLE rocketmq_sink (" +
                "  id INT," +
                "  message STRING," +
                "  timestamp BIGINT" +
                ") WITH (" +
                "  'connector' = 'rocketmq'," +
                "  'topic' = 'test-sql-sink'," +
                "  'endpoints' = '" + ENDPOINTS + "'," +
                "  'producer-group' = 'flink-sql-producer-group'," +
                "  'sink.exactly-once' = 'true'," +  // 启用 Exactly-Once
                "  'tls.enabled' = 'false'," +
                "  'format' = 'json'" +  // 使用 JSON 格式写入消息
                ")";

        // Step 4: 执行 DDL
        System.out.println("Creating source table...");
        tableEnv.executeSql(sourceDDL);

        System.out.println("Creating sink table...");
        tableEnv.executeSql(sinkDDL);

        // Step 5: 执行 SQL 查询（ETL）
        // 示例：简单的数据透传
        String insertSQL = "INSERT INTO rocketmq_sink " +
                "SELECT id, message, timestamp " +
                "FROM rocketmq_source " +
                "WHERE id > 0";  // 简单的过滤条件

        System.out.println("Executing SQL: " + insertSQL);
        tableEnv.executeSql(insertSQL);

        System.out.println("Flink SQL job started successfully!");
        System.out.println("Waiting for messages from topic: test-sql-source");
        System.out.println("Output will be written to topic: test-sql-sink");
    }
}
