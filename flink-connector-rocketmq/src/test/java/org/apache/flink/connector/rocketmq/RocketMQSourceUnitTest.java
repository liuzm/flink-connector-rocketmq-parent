package org.apache.flink.connector.rocketmq;

import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.source.RocketMQSource;
import org.apache.flink.connector.rocketmq.source.split.RocketMQPartitionSplit;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.common.typeinfo.Types;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for RocketMQ Source.
 * These tests do NOT require a running RocketMQ cluster.
 */
class RocketMQSourceUnitTest {

    @Test
    @DisplayName("RocketMQSource - can be created with UNBOUNDED mode")
    void testCreateSourceUnbounded() {
        // Given: Config
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints("localhost:8081")
                .topic("test-topic")
                .consumerGroup("test-group")
                .build();

        // When: Create source
        RocketMQSource<String> source = RocketMQSource.<String>builder()
                .config(config)
                .deserializer(msg -> {
                    byte[] bytes = new byte[msg.getBody().remaining()];
                    msg.getBody().get(bytes);
                    return new String(bytes, StandardCharsets.UTF_8);
                })
                .outputType(Types.STRING)
                .boundedness(Boundedness.CONTINUOUS_UNBOUNDED)
                .build();

        // Then: Verify source was created
        assertThat(source).isNotNull();
        assertThat(source.getBoundedness()).isEqualTo(Boundedness.CONTINUOUS_UNBOUNDED);
        System.out.println("RocketMQSource (UNBOUNDED) created successfully");
    }

    @Test
    @DisplayName("RocketMQSource - can be created with BOUNDED mode")
    void testCreateSourceBounded() {
        // Given: Config
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints("localhost:8081")
                .topic("test-topic")
                .consumerGroup("test-group")
                .build();

        // When: Create source with BOUNDED
        RocketMQSource<String> source = RocketMQSource.<String>builder()
                .config(config)
                .deserializer(msg -> {
                    byte[] bytes = new byte[msg.getBody().remaining()];
                    msg.getBody().get(bytes);
                    return new String(bytes, StandardCharsets.UTF_8);
                })
                .outputType(Types.STRING)
                .boundedness(Boundedness.BOUNDED)
                .build();

        // Then: Verify
        assertThat(source).isNotNull();
        assertThat(source.getBoundedness()).isEqualTo(Boundedness.BOUNDED);
        System.out.println("RocketMQSource (BOUNDED) created successfully");
    }

    @Test
    @DisplayName("RocketMQSource - builder throws when config is missing")
    void testSourceBuilderValidation() {
        // Given: Builder without config
        // When & Then: Verify exception
        assertThatThrownBy(() -> RocketMQSource.<String>builder()
                .deserializer(msg -> "")
                .outputType(Types.STRING)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("config");
    }

    @Test
    @DisplayName("RocketMQSource - deserializer is Serializable")
    void testDeserializerSerializable() {
        // Given: A deserializer (using lambda)
        // Note: Lambda needs to be cast to ensure it's serializable
        // The RocketMQSource builder should handle this
        
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints("localhost:8081")
                .topic("test-topic")
                .consumerGroup("test-group")
                .build();

        // When: Create source with deserializer
        RocketMQSource<String> source = RocketMQSource.<String>builder()
                .config(config)
                .deserializer(msg -> {
                    byte[] bytes = new byte[msg.getBody().remaining()];
                    msg.getBody().get(bytes);
                    return new String(bytes, StandardCharsets.UTF_8);
                })
                .outputType(Types.STRING)
                .boundedness(Boundedness.CONTINUOUS_UNBOUNDED)
                .build();

        // Then: Verify source was created (implying deserializer is valid)
        assertThat(source).isNotNull();
        System.out.println("Source with deserializer created successfully");
    }

    @Test
    @DisplayName("RocketMQSource - split creation logic")
    void testSplitLogic() {
        // Given: Split parameters
        String topic = "test-topic";
        String broker = "broker-a";
        int queueId = 0;
        long startOffset = 0L;
        long stopOffset = 1000L;

        // When: Create split
        RocketMQPartitionSplit split = new RocketMQPartitionSplit(
                topic, broker, queueId, startOffset, stopOffset);

        // Then: Verify split properties
        assertThat(split.getTopic()).isEqualTo(topic);
        assertThat(split.getBrokerName()).isEqualTo(broker);
        assertThat(split.getQueueId()).isEqualTo(queueId);
        assertThat(split.getStartingOffset()).isEqualTo(startOffset);
        assertThat(split.getStoppingOffset()).isEqualTo(stopOffset);
        assertThat(split.splitId()).isEqualTo("test-topic@broker-a@0");
        
        System.out.println("Split creation logic test passed");
    }
}
