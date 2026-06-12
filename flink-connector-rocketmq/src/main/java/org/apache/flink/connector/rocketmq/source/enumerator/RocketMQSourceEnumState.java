package org.apache.flink.connector.rocketmq.source.enumerator;

import org.apache.flink.connector.rocketmq.source.split.RocketMQPartitionSplit;

import java.io.Serializable;
import java.util.*;

/**
 * Checkpoint state for {@link RocketMQSourceEnumerator}.
 * Tracks all known splits and their current offsets.
 */
public class RocketMQSourceEnumState implements Serializable {

    private static final long serialVersionUID = 1L;

    /** All splits discovered so far, keyed by splitId */
    private final Map<String, RocketMQPartitionSplit> assignedSplits;

    /** Splits pending assignment (not yet sent to readers) */
    private final List<RocketMQPartitionSplit> unassignedSplits;

    public RocketMQSourceEnumState(
            Map<String, RocketMQPartitionSplit> assignedSplits,
            List<RocketMQPartitionSplit> unassignedSplits) {
        this.assignedSplits = new HashMap<>(assignedSplits);
        this.unassignedSplits = new ArrayList<>(unassignedSplits);
    }

    public Map<String, RocketMQPartitionSplit> getAssignedSplits() {
        return Collections.unmodifiableMap(assignedSplits);
    }

    public List<RocketMQPartitionSplit> getUnassignedSplits() {
        return Collections.unmodifiableList(unassignedSplits);
    }

    @Override
    public String toString() {
        return "RocketMQSourceEnumState{assigned=" + assignedSplits.size()
                + ", unassigned=" + unassignedSplits.size() + "}";
    }
}
