package org.apache.flink.connector.rocketmq;

import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.source.RocketMQSource;
import org.apache.flink.connector.rocketmq.source.split.RocketMQPartitionSplit;
import org.apache.flink.connector.rocketmq.source.split.RocketMQPartitionSplitSerializer;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for RocketMQ Connector components.
 * These tests do NOT require a running RocketMQ cluster.
 */
class RocketMQConnectorUnitTest {

    // -----------------------------------------------------------------------
    // RocketMQConfig tests
    // -----------------------------------------------------------------------

    @Test
    @DisplayName("RocketMQConfig - defaults are applied correctly")
    void testConfigDefaults() {
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints("localhost:8081")
                .topic("test-topic")
                .consumerGroup("test-group")
                .build();

        assertThat(config.getEndpoints()).isEqualTo("localhost:8081");
        assertThat(config.getTopic()).isEqualTo("test-topic");
        assertThat(config.getTag()).isEqualTo("*");
        assertThat(config.getMaxFetchBatchSize()).isEqualTo(32);
        assertThat(config.getPollTimeoutMs()).isEqualTo(3000L);
        assertThat(config.getInvisibleDurationMs()).isEqualTo(30_000L);
        assertThat(config.isTlsEnabled()).isFalse();
        assertThat(config.isAclEnabled()).isFalse();
        assertThat(config.getOffsetResetStrategy())
                .isEqualTo(RocketMQConfig.OffsetResetStrategy.LATEST);
    }

    @Test
    @DisplayName("RocketMQConfig - ACL detection works correctly")
    void testConfigAclDetection() {
        RocketMQConfig withAcl = RocketMQConfig.builder()
                .endpoints("host:8081")
                .topic("t")
                .consumerGroup("g")
                .accessKey("ak")
                .secretKey("sk")
                .build();
        assertThat(withAcl.isAclEnabled()).isTrue();

        RocketMQConfig withoutAcl = RocketMQConfig.builder()
                .endpoints("host:8081")
                .topic("t")
                .consumerGroup("g")
                .build();
        assertThat(withoutAcl.isAclEnabled()).isFalse();
    }

    @Test
    @DisplayName("RocketMQConfig - null endpoints throws NPE")
    void testConfigValidation() {
        assertThatThrownBy(() -> RocketMQConfig.builder()
                .topic("t")
                .consumerGroup("g")
                .build())
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("endpoints");
    }

    // -----------------------------------------------------------------------
    // RocketMQPartitionSplit serialization tests
    // -----------------------------------------------------------------------

    @Test
    @DisplayName("RocketMQPartitionSplit - splitId format is correct")
    void testSplitId() {
        RocketMQPartitionSplit split = new RocketMQPartitionSplit(
                "my-topic", "broker-a", 3, 100L, Long.MAX_VALUE);
        assertThat(split.splitId()).isEqualTo("my-topic@broker-a@3");
    }

    @Test
    @DisplayName("RocketMQPartitionSplit - round-trip serialization")
    void testSplitSerialization() throws IOException {
        RocketMQPartitionSplit original = new RocketMQPartitionSplit(
                "topic-abc", "broker-01", 7, 999L, Long.MAX_VALUE);

        SimpleVersionedSerializer<RocketMQPartitionSplit> serializer =
                RocketMQPartitionSplitSerializer.INSTANCE;

        byte[] bytes = serializer.serialize(original);
        assertThat(bytes).isNotEmpty();

        RocketMQPartitionSplit deserialized = serializer.deserialize(
                serializer.getVersion(), bytes);

        assertThat(deserialized.getTopic()).isEqualTo(original.getTopic());
        assertThat(deserialized.getBrokerName()).isEqualTo(original.getBrokerName());
        assertThat(deserialized.getQueueId()).isEqualTo(original.getQueueId());
        assertThat(deserialized.getStartingOffset()).isEqualTo(original.getStartingOffset());
        assertThat(deserialized.getStoppingOffset()).isEqualTo(original.getStoppingOffset());
    }

    @Test
    @DisplayName("RocketMQPartitionSplit - isUnbounded returns true for streaming source")
    void testSplitUnbounded() {
        RocketMQPartitionSplit unbounded = new RocketMQPartitionSplit(
                "t", "b", 0, 0L, RocketMQPartitionSplit.NO_STOPPING_OFFSET);
        assertThat(unbounded.isUnbounded()).isTrue();

        RocketMQPartitionSplit bounded = new RocketMQPartitionSplit(
                "t", "b", 0, 0L, 1000L);
        assertThat(bounded.isUnbounded()).isFalse();
    }

    @Test
    @DisplayName("RocketMQPartitionSplit - serialization handles Unicode topic names")
    void testSplitSerializationUnicode() throws IOException {
        RocketMQPartitionSplit original = new RocketMQPartitionSplit(
                "订单-topic-测试", "broker-主", 0, 0L, Long.MAX_VALUE);

        SimpleVersionedSerializer<RocketMQPartitionSplit> serializer =
                RocketMQPartitionSplitSerializer.INSTANCE;
        byte[] bytes = serializer.serialize(original);
        RocketMQPartitionSplit deserialized = serializer.deserialize(
                serializer.getVersion(), bytes);

        assertThat(deserialized.getTopic()).isEqualTo("订单-topic-测试");
        assertThat(deserialized.getBrokerName()).isEqualTo("broker-主");
    }

    // -----------------------------------------------------------------------
    // RocketMQSource builder tests
    // -----------------------------------------------------------------------

    @Test
    @DisplayName("RocketMQSource - builder creates source with correct boundedness")
    void testSourceBuilder() {
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints("localhost:8081")
                .topic("test-topic")
                .consumerGroup("test-group")
                .build();

        RocketMQSource<String> source = RocketMQSource.<String>builder()
                .config(config)
                .deserializer(msg -> {
                    byte[] bytes = new byte[msg.getBody().remaining()];
                    msg.getBody().get(bytes);
                    return new String(bytes, StandardCharsets.UTF_8);
                })
                .outputType(org.apache.flink.api.common.typeinfo.Types.STRING)
                .boundedness(Boundedness.CONTINUOUS_UNBOUNDED)
                .build();

        assertThat(source).isNotNull();
        assertThat(source.getBoundedness()).isEqualTo(Boundedness.CONTINUOUS_UNBOUNDED);
    }

    @Test
    @DisplayName("RocketMQSource - builder throws when config is missing")
    void testSourceBuilderValidation() {
        assertThatThrownBy(() -> RocketMQSource.<String>builder()
                .deserializer(msg -> "")
                .outputType(org.apache.flink.api.common.typeinfo.Types.STRING)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("config");
    }
}
