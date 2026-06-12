package org.apache.flink.connector.rocketmq.source.enumerator;

import org.apache.flink.connector.rocketmq.source.split.RocketMQPartitionSplit;
import org.apache.flink.connector.rocketmq.source.split.RocketMQPartitionSplitSerializer;
import org.apache.flink.core.io.SimpleVersionedSerializer;

import java.io.*;
import java.util.*;

/**
 * Serializer for {@link RocketMQSourceEnumState}.
 */
public class RocketMQSourceEnumStateSerializer
        implements SimpleVersionedSerializer<RocketMQSourceEnumState> {

    public static final RocketMQSourceEnumStateSerializer INSTANCE =
            new RocketMQSourceEnumStateSerializer();

    private static final int VERSION = 1;
    private final RocketMQPartitionSplitSerializer splitSerializer =
            RocketMQPartitionSplitSerializer.INSTANCE;

    @Override
    public int getVersion() { return VERSION; }

    @Override
    public byte[] serialize(RocketMQSourceEnumState state) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {

            // Serialize assigned splits
            Map<String, RocketMQPartitionSplit> assigned = state.getAssignedSplits();
            out.writeInt(assigned.size());
            for (RocketMQPartitionSplit split : assigned.values()) {
                byte[] splitBytes = splitSerializer.serialize(split);
                out.writeInt(splitBytes.length);
                out.write(splitBytes);
            }

            // Serialize unassigned splits
            List<RocketMQPartitionSplit> unassigned = state.getUnassignedSplits();
            out.writeInt(unassigned.size());
            for (RocketMQPartitionSplit split : unassigned) {
                byte[] splitBytes = splitSerializer.serialize(split);
                out.writeInt(splitBytes.length);
                out.write(splitBytes);
            }

            return baos.toByteArray();
        }
    }

    @Override
    public RocketMQSourceEnumState deserialize(int version, byte[] serialized) throws IOException {
        if (version != VERSION) {
            throw new IOException("Unsupported version: " + version);
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized))) {
            int assignedCount = in.readInt();
            Map<String, RocketMQPartitionSplit> assigned = new HashMap<>(assignedCount);
            for (int i = 0; i < assignedCount; i++) {
                int len = in.readInt();
                RocketMQPartitionSplit split = splitSerializer.deserialize(
                        splitSerializer.getVersion(), in.readNBytes(len));
                assigned.put(split.splitId(), split);
            }

            int unassignedCount = in.readInt();
            List<RocketMQPartitionSplit> unassigned = new ArrayList<>(unassignedCount);
            for (int i = 0; i < unassignedCount; i++) {
                int len = in.readInt();
                RocketMQPartitionSplit split = splitSerializer.deserialize(
                        splitSerializer.getVersion(), in.readNBytes(len));
                unassigned.add(split);
            }

            return new RocketMQSourceEnumState(assigned, unassigned);
        }
    }
}
