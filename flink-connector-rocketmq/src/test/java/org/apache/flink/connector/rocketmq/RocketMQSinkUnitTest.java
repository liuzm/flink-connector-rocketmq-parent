package org.apache.flink.connector.rocketmq;

import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.sink.RocketMQSink;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.base.DeliveryGuarantee;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for RocketMQ Sink.
 * These tests do NOT require a running RocketMQ cluster.
 */
class RocketMQSinkUnitTest {

    @Test
    @DisplayName("RocketMQSink - can be created with AT_LEAST_ONCE guarantee")
    void testCreateSinkAtLeastOnce() {
        // Given: Config and serializer
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints("localhost:8081")
                .topic("test-topic")
                .consumerGroup("test-group")
                .build();

        RocketMQSink.MessageSerializer<String> serializer = (msg) -> 
                msg.getBytes(java.nio.charset.StandardCharsets.UTF_8);

        // When: Create sink
        RocketMQSink<String> sink = new RocketMQSink<>(config, serializer);

        // Then: Verify sink was created
        assertThat(sink).isNotNull();
        System.out.println("RocketMQSink (AT_LEAST_ONCE) created successfully");
    }

    @Test
    @DisplayName("RocketMQSink - serializer interface is Serializable")
    void testSerializerSerializable() {
        // Given: A serializer implementation
        RocketMQSink.MessageSerializer<String> serializer = (msg) -> 
                msg.getBytes(java.nio.charset.StandardCharsets.UTF_8);

        // When & Then: Verify it's Serializable
        assertThat(serializer).isInstanceOf(java.io.Serializable.class);
        System.out.println("MessageSerializer is Serializable - can be shipped to TaskManager");
    }

    @Test
    @DisplayName("RocketMQSink - config validation")
    void testConfigValidation() {
        // Given: Valid config
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints("localhost:8081")
                .topic("test-topic")
                .consumerGroup("test-group")
                .build();

        // When & Then: Verify config
        assertThat(config.getEndpoints()).isEqualTo("localhost:8081");
        assertThat(config.getTopic()).isEqualTo("test-topic");
        assertThat(config.getConsumerGroup()).isEqualTo("test-group");
        
        System.out.println("Sink configuration validated successfully");
    }

    @Test
    @DisplayName("RocketMQSink - serializer converts message to bytes")
    void testSerializerConversion() throws Exception {
        // Given: Serializer and test message
        RocketMQSink.MessageSerializer<String> serializer = (msg) -> 
                msg.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        String message = "Hello RocketMQ";

        // When: Serialize
        byte[] bytes = serializer.serialize(message);

        // Then: Verify
        assertThat(bytes).isNotNull();
        assertThat(bytes).isEqualTo(message.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertThat(new String(bytes, java.nio.charset.StandardCharsets.UTF_8)).isEqualTo(message);
        
        System.out.println("Serializer conversion test passed");
    }
}
