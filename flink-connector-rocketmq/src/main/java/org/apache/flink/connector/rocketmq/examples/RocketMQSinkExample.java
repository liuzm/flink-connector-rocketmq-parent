package org.apache.flink.connector.rocketmq.examples;

import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.sink.RocketMQSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.nio.charset.StandardCharsets;

/**
 * RocketMQ Sink 示例（简化版）
 * 
 * 功能：生成测试数据并写入 RocketMQ
 * 
 * 运行前准备：
 * 1. 启动 RocketMQ 5.5.0 集群（gRPC Proxy 端口 8081）
 * 2. 创建 topic：test-sink-example
 * 
 * 运行命令：
 * mvn exec:java -Dexec.mainClass="org.apache.flink.connector.rocketmq.examples.RocketMQSinkExample"
 */
public class RocketMQSinkExample {

    private static final String ENDPOINTS = "localhost:8081";
    private static final String TOPIC = "test-sink-example";
    private static final String PRODUCER_GROUP = "flink-sink-example-group";

    public static void main(String[] args) throws Exception {
        // Step 1: 创建 Flink 执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // 便于观察输出
        env.enableCheckpointing(5000L); // 5秒一次 checkpoint（Exactly-Once 需要）

        // Step 2: 创建 RocketMQ 配置
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(ENDPOINTS)
                .topic(TOPIC)
                .producerGroup(PRODUCER_GROUP)
                .messageGroup("") // 空字符串表示不使用 FIFO
                .build();

        // Step 3: 创建消息序列化器
        RocketMQSink.MessageSerializer<String> serializer = message -> 
                message.getBytes(StandardCharsets.UTF_8);

        // Step 4: 创建 RocketMQ Sink（支持 Exactly-Once）
        RocketMQSink<String> sink = new RocketMQSink<>(
                config,
                serializer);

        // Step 5: 生成测试数据流（使用 fromElements 简化）
        DataStream<String> stream = env.fromElements(
                "{\"id\": 0, \"message\": \"Hello RocketMQ\", \"timestamp\": " + System.currentTimeMillis() + "}",
                "{\"id\": 1, \"message\": \"Test Message 1\", \"timestamp\": " + System.currentTimeMillis() + "}",
                "{\"id\": 2, \"message\": \"Test Message 2\", \"timestamp\": " + System.currentTimeMillis() + "}",
                "{\"id\": 3, \"message\": \"Test Message 3\", \"timestamp\": " + System.currentTimeMillis() + "}",
                "{\"id\": 4, \"message\": \"Test Message 4\", \"timestamp\": " + System.currentTimeMillis() + "}"
        );

        // Step 6: 将数据流写入 RocketMQ（使用 addSink 兼容旧 API）
        stream.addSink(sink);

        // Step 7: 同时打印到控制台（便于调试）
        stream.print();

        // Step 8: 执行作业
        System.out.println("Starting Flink job: RocketMQ Sink Example (AT_LEAST_ONCE)");
        System.out.println("Checkpointing enabled: 5000ms");
        env.execute("RocketMQ Sink Example");
    }
}
