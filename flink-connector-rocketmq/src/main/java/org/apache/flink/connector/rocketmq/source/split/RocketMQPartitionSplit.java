package org.apache.flink.connector.rocketmq.source.split;

import org.apache.flink.api.connector.source.SourceSplit;

import java.io.Serializable;
import java.util.Objects;

/**
 * Represents one RocketMQ MessageQueue split.
 * Format: topic@brokerName@queueId
 */
public class RocketMQPartitionSplit implements SourceSplit, Serializable {

    private static final long serialVersionUID = 1L;

    public static final long NO_STOPPING_OFFSET = Long.MAX_VALUE;
    public static final long EARLIEST_OFFSET = -1L;
    public static final long LATEST_OFFSET = -2L;

    private final String topic;
    private final String brokerName;
    private final int queueId;

    /** The next offset to consume. Updated after checkpoint. */
    private long startingOffset;

    /** The stopping offset (exclusive). Long.MAX_VALUE means unbounded. */
    private final long stoppingOffset;

    public RocketMQPartitionSplit(
            String topic,
            String brokerName,
            int queueId,
            long startingOffset,
            long stoppingOffset) {
        this.topic = Objects.requireNonNull(topic);
        this.brokerName = Objects.requireNonNull(brokerName);
        this.queueId = queueId;
        this.startingOffset = startingOffset;
        this.stoppingOffset = stoppingOffset;
    }

    @Override
    public String splitId() {
        return topic + "@" + brokerName + "@" + queueId;
    }

    public String getTopic() { return topic; }
    public String getBrokerName() { return brokerName; }
    public int getQueueId() { return queueId; }
    public long getStartingOffset() { return startingOffset; }
    public long getStoppingOffset() { return stoppingOffset; }

    public void setStartingOffset(long offset) {
        this.startingOffset = offset;
    }

    public boolean isUnbounded() {
        return stoppingOffset == NO_STOPPING_OFFSET;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof RocketMQPartitionSplit)) return false;
        RocketMQPartitionSplit that = (RocketMQPartitionSplit) o;
        return queueId == that.queueId
                && startingOffset == that.startingOffset
                && stoppingOffset == that.stoppingOffset
                && Objects.equals(topic, that.topic)
                && Objects.equals(brokerName, that.brokerName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, brokerName, queueId, startingOffset, stoppingOffset);
    }

    @Override
    public String toString() {
        return String.format("RocketMQPartitionSplit{topic=%s, broker=%s, queueId=%d, start=%d, stop=%d}",
                topic, brokerName, queueId, startingOffset, stoppingOffset);
    }
}
