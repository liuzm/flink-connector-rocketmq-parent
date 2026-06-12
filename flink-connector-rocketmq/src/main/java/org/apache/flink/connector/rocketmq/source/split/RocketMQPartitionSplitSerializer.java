package org.apache.flink.connector.rocketmq.source.split;

import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

/**
 * Serializer for {@link RocketMQPartitionSplit}.
 * Encodes topic, brokerName, queueId, startingOffset, stoppingOffset.
 */
public class RocketMQPartitionSplitSerializer
        implements SimpleVersionedSerializer<RocketMQPartitionSplit> {

    public static final RocketMQPartitionSplitSerializer INSTANCE =
            new RocketMQPartitionSplitSerializer();

    private static final int VERSION = 1;

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(RocketMQPartitionSplit split) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            byte[] topicBytes = split.getTopic().getBytes(StandardCharsets.UTF_8);
            out.writeInt(topicBytes.length);
            out.write(topicBytes);
            byte[] brokerBytes = split.getBrokerName().getBytes(StandardCharsets.UTF_8);
            out.writeInt(brokerBytes.length);
            out.write(brokerBytes);
            out.writeInt(split.getQueueId());
            out.writeLong(split.getStartingOffset());
            out.writeLong(split.getStoppingOffset());
            return baos.toByteArray();
        }
    }

    @Override
    public RocketMQPartitionSplit deserialize(int version, byte[] serialized) throws IOException {
        if (version != VERSION) {
            throw new IOException("Unsupported version: " + version);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized))) {
            int topicLen = in.readInt();
            String topic = new String(in.readNBytes(topicLen), StandardCharsets.UTF_8);
            int brokerLen = in.readInt();
            String brokerName = new String(in.readNBytes(brokerLen), StandardCharsets.UTF_8);
            int queueId = in.readInt();
            long startOffset = in.readLong();
            long stopOffset = in.readLong();
            return new RocketMQPartitionSplit(topic, brokerName, queueId, startOffset, stopOffset);
        }
    }
}
