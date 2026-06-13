package org.apache.flink.connector.rocketmq.examples;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.source.RocketMQSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.rocketmq.client.apis.message.MessageView;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * RocketMQ Source 示例
 * 
 * 功能：从 RocketMQ 消费消息并打印到控制台
 * 
 * 运行前准备：
 * 1. 启动 RocketMQ 5.5.0 集群（gRPC Proxy 端口 8081）
 * 2. 创建 topic：test-source-example
 * 3. 向 topic 发送一些测试消息
 * 
 * 运行命令：
 * mvn exec:java -Dexec.mainClass="org.apache.flink.connector.rocketmq.examples.RocketMQSourceExample"
 */
public class RocketMQSourceExample {

    private static final String ENDPOINTS = "localhost:8081";
    private static final String TOPIC = "test-source-example";
    private static final String CONSUMER_GROUP = "flink-source-example-group";

    public static void main(String[] args) throws Exception {
        // Step 1: 创建 Flink 执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // 便于观察输出
        env.enableCheckpointing(5000);

        // Step 2: 创建 RocketMQ 配置
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(ENDPOINTS)
                .topic(TOPIC)
                .consumerGroup(CONSUMER_GROUP)
                .tag("*") // 消费所有 tag
                .tlsEnabled(false)
                .offsetResetStrategy(RocketMQConfig.OffsetResetStrategy.EARLIEST)
                .maxFetchBatchSize(32)
                .pollTimeoutMs(3000L)
                .invisibleDurationMs(30000L)
                .build();

        // Step 3: 创建消息反序列化器
        // MessageDeserializer 是 RocketMQSource 的内部接口
        RocketMQSource.MessageDeserializer<String> deserializer = messageView -> {
            ByteBuffer bodyBuf = messageView.getBody();
            byte[] bodyBytes = new byte[bodyBuf.remaining()];
            bodyBuf.get(bodyBytes);
            String body = new String(bodyBytes, StandardCharsets.UTF_8);
            System.out.println("[Deserializer] Received message: " +
                    "topic=" + messageView.getTopic() +
                    ", tag=" + messageView.getTag().orElse("") +
                    ", body=" + body);
            return body;
        };

        // Step 4: 使用 RocketMQSource.builder() 创建 Source
        RocketMQSource<String> source = RocketMQSource.<String>builder()
                .config(config)
                .deserializer(deserializer)
                .outputType(TypeInformation.of(String.class))
                .build();

        // Step 5: 将 Source 添加到 Flink 作业
        // 注意：由于类型擦除，必须显式指定输出类型
        DataStream<String> stream = env.fromSource(
                        source,
                        WatermarkStrategy.noWatermarks(),
                        "RocketMQ Source")
                .returns(TypeInformation.of(String.class));

        // Step 6: 处理消息（这里只是打印）
        stream.map(message -> {
            System.out.println("[Process] " + message);
            return message;
        }).print();

        // Step 7: 执行作业
        System.out.println("Starting Flink job: RocketMQ Source Example");
        env.execute("RocketMQ Source Example");
    }
}
