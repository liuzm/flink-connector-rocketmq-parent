package org.apache.flink.connector.rocketmq.common;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;

/**
 * RocketMQ connection configuration.
 * Supports both gRPC Proxy mode (RocketMQ 5.x) and legacy Remoting mode.
 */
public class RocketMQConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    /** RocketMQ 5 Proxy gRPC endpoint, e.g. "localhost:8081" */
    private final String endpoints;

    /** Consumer group name */
    private final String consumerGroup;

    /** Topic name */
    private final String topic;

    /** Optional tag filter expression, default "*" */
    private final String tag;

    /** Optional message group for FIFO ordering */
    private final String messageGroup;

    /** Producer group name (for sink) */
    private final String producerGroup;

    /** Whether to use TLS for gRPC connection */
    private final boolean tlsEnabled;

    /** Access key for ACL authentication */
    private final String accessKey;

    /** Secret key for ACL authentication */
    private final String secretKey;

    /** Namespace for topic isolation */
    private final String namespace;

    /** Max message batch size for source polling */
    private final int maxFetchBatchSize;

    /** Poll timeout in milliseconds */
    private final long pollTimeoutMs;

    /** Invisible duration for message acknowledgment (ms) */
    private final long invisibleDurationMs;

    /** Max retry attempts for transient errors */
    private final int maxRetries;

    /** Initial offset reset strategy: EARLIEST or LATEST */
    private final OffsetResetStrategy offsetResetStrategy;

    private RocketMQConfig(Builder builder) {
        this.endpoints = Objects.requireNonNull(builder.endpoints, "endpoints must not be null");
        this.consumerGroup = builder.consumerGroup;
        this.topic = Objects.requireNonNull(builder.topic, "topic must not be null");
        this.tag = builder.tag == null ? "*" : builder.tag;
        this.messageGroup = builder.messageGroup;
        this.producerGroup = builder.producerGroup;
        this.tlsEnabled = builder.tlsEnabled;
        this.accessKey = builder.accessKey;
        this.secretKey = builder.secretKey;
        this.namespace = builder.namespace;
        this.maxFetchBatchSize = builder.maxFetchBatchSize <= 0 ? 32 : builder.maxFetchBatchSize;
        this.pollTimeoutMs = builder.pollTimeoutMs <= 0 ? 3000L : builder.pollTimeoutMs;
        this.invisibleDurationMs = builder.invisibleDurationMs <= 0 ? 30_000L : builder.invisibleDurationMs;
        this.maxRetries = builder.maxRetries <= 0 ? 3 : builder.maxRetries;
        this.offsetResetStrategy = builder.offsetResetStrategy == null
                ? OffsetResetStrategy.LATEST : builder.offsetResetStrategy;
    }

    public String getEndpoints() { return endpoints; }
    public String getConsumerGroup() { return consumerGroup; }
    public String getTopic() { return topic; }
    public String getTag() { return tag; }
    public String getMessageGroup() { return messageGroup; }
    public String getProducerGroup() { return producerGroup; }
    public boolean isTlsEnabled() { return tlsEnabled; }
    public String getAccessKey() { return accessKey; }
    public String getSecretKey() { return secretKey; }
    public String getNamespace() { return namespace; }
    public int getMaxFetchBatchSize() { return maxFetchBatchSize; }
    public long getPollTimeoutMs() { return pollTimeoutMs; }
    public long getInvisibleDurationMs() { return invisibleDurationMs; }
    public int getMaxRetries() { return maxRetries; }
    public OffsetResetStrategy getOffsetResetStrategy() { return offsetResetStrategy; }

    /** Whether ACL is configured */
    public boolean isAclEnabled() {
        return accessKey != null && !accessKey.isEmpty()
                && secretKey != null && !secretKey.isEmpty();
    }

    public enum OffsetResetStrategy {
        EARLIEST, LATEST
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String endpoints;
        private String consumerGroup;
        private String topic;
        private String tag;
        private String messageGroup;
        private String producerGroup;
        private boolean tlsEnabled = false;
        private String accessKey;
        private String secretKey;
        private String namespace;
        private int maxFetchBatchSize = 32;
        private long pollTimeoutMs = 3000L;
        private long invisibleDurationMs = 30_000L;
        private int maxRetries = 3;
        private OffsetResetStrategy offsetResetStrategy = OffsetResetStrategy.LATEST;

        public Builder endpoints(String endpoints) { this.endpoints = endpoints; return this; }
        public Builder consumerGroup(String consumerGroup) { this.consumerGroup = consumerGroup; return this; }
        public Builder topic(String topic) { this.topic = topic; return this; }
        public Builder tag(String tag) { this.tag = tag; return this; }
        public Builder messageGroup(String messageGroup) { this.messageGroup = messageGroup; return this; }
        public Builder producerGroup(String producerGroup) { this.producerGroup = producerGroup; return this; }
        public Builder tlsEnabled(boolean tlsEnabled) { this.tlsEnabled = tlsEnabled; return this; }
        public Builder accessKey(String accessKey) { this.accessKey = accessKey; return this; }
        public Builder secretKey(String secretKey) { this.secretKey = secretKey; return this; }
        public Builder namespace(String namespace) { this.namespace = namespace; return this; }
        public Builder maxFetchBatchSize(int maxFetchBatchSize) { this.maxFetchBatchSize = maxFetchBatchSize; return this; }
        public Builder pollTimeoutMs(long pollTimeoutMs) { this.pollTimeoutMs = pollTimeoutMs; return this; }
        public Builder invisibleDurationMs(long invisibleDurationMs) { this.invisibleDurationMs = invisibleDurationMs; return this; }
        public Builder maxRetries(int maxRetries) { this.maxRetries = maxRetries; return this; }
        public Builder offsetResetStrategy(OffsetResetStrategy strategy) { this.offsetResetStrategy = strategy; return this; }

        public RocketMQConfig build() { return new RocketMQConfig(this); }
    }
}
