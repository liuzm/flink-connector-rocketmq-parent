package org.apache.flink.connector.rocketmq.source.enumerator;

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.source.split.RocketMQPartitionSplit;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientConfigurationBuilder;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.SessionCredentialsProvider;
import org.apache.rocketmq.client.apis.StaticSessionCredentialsProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Split Enumerator for RocketMQ 5 Source.
 *
 * <p>Responsibilities:
 * <ul>
 *   <li>Discover MessageQueues from RocketMQ Proxy via gRPC</li>
 *   <li>Assign splits to source readers in a round-robin manner</li>
 *   <li>Periodically check for new queues (partition discovery)</li>
 *   <li>Restore state on failover</li>
 * </ul>
 */
public class RocketMQSourceEnumerator
        implements SplitEnumerator<RocketMQPartitionSplit, RocketMQSourceEnumState> {

    private static final Logger LOG = LoggerFactory.getLogger(RocketMQSourceEnumerator.class);

    /** Partition discovery interval: 30 seconds */
    private static final long PARTITION_DISCOVERY_INTERVAL_MS = 30_000L;

    private final RocketMQConfig config;
    private final SplitEnumeratorContext<RocketMQPartitionSplit> context;

    /** All assigned splits: splitId -> split */
    private final Map<String, RocketMQPartitionSplit> assignedSplits;

    /** Splits discovered but not yet assigned */
    private final List<RocketMQPartitionSplit> unassignedSplits;

    /** Pending readers awaiting split assignment: subtaskId -> request count */
    private final Map<Integer, Integer> pendingReaders;

    private ScheduledExecutorService partitionDiscoveryExecutor;

    public RocketMQSourceEnumerator(
            RocketMQConfig config,
            SplitEnumeratorContext<RocketMQPartitionSplit> context,
            @Nullable RocketMQSourceEnumState restoredState) {
        this.config = config;
        this.context = context;
        this.pendingReaders = new HashMap<>();
        this.partitionDiscoveryExecutor = null;

        if (restoredState != null) {
            this.assignedSplits = new HashMap<>(restoredState.getAssignedSplits());
            this.unassignedSplits = new ArrayList<>(restoredState.getUnassignedSplits());
            LOG.info("Restored enumerator state: {}", restoredState);
        } else {
            this.assignedSplits = new HashMap<>();
            this.unassignedSplits = new ArrayList<>();
        }
    }

    @Override
    public void start() {
        LOG.info("Starting RocketMQ source enumerator for topic: {}", config.getTopic());

        // Re-create executor if it was terminated by a previous close()
        if (partitionDiscoveryExecutor == null || partitionDiscoveryExecutor.isTerminated()) {
            this.partitionDiscoveryExecutor = Executors.newSingleThreadScheduledExecutor(
                    r -> new Thread(r, "rocketmq-partition-discovery"));
        }

        // Initial discovery
        discoverPartitions();

        // Periodic discovery for new partitions
        partitionDiscoveryExecutor.scheduleAtFixedRate(
                () -> context.callAsync(this::discoverNewPartitions, this::handleNewPartitions),
                PARTITION_DISCOVERY_INTERVAL_MS,
                PARTITION_DISCOVERY_INTERVAL_MS,
                TimeUnit.MILLISECONDS);
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        LOG.debug("Subtask {} requested splits", subtaskId);
        pendingReaders.merge(subtaskId, 1, Integer::sum);
        assignPendingSplits();
    }

    @Override
    public void addSplitsBack(List<RocketMQPartitionSplit> splits, int subtaskId) {
        LOG.info("Subtask {} returned {} splits back to enumerator", subtaskId, splits.size());
        for (RocketMQPartitionSplit split : splits) {
            assignedSplits.remove(split.splitId());
        }
        unassignedSplits.addAll(splits);
        assignPendingSplits();
    }

    @Override
    public void addReader(int subtaskId) {
        LOG.debug("New reader registered: subtask {}", subtaskId);
        pendingReaders.merge(subtaskId, 1, Integer::sum);
        assignPendingSplits();
    }

    @Override
    public RocketMQSourceEnumState snapshotState(long checkpointId) {
        LOG.debug("Snapshotting enumerator state for checkpoint {}", checkpointId);
        return new RocketMQSourceEnumState(assignedSplits, unassignedSplits);
    }

    @Override
    public void close() {
        LOG.info("Closing RocketMQ source enumerator");
        if (partitionDiscoveryExecutor != null) {
            partitionDiscoveryExecutor.shutdownNow();
            partitionDiscoveryExecutor = null;
        }
    }

    // ---------------------------------------------------------------------------
    // Internal helpers
    // ---------------------------------------------------------------------------

    private void discoverPartitions() {
        List<RocketMQPartitionSplit> newSplits = discoverNewPartitions();
        handleNewPartitions(newSplits, null);
    }

    /**
     * Discover MessageQueues via RocketMQ gRPC Proxy.
     * This runs in the enumerator thread.
     *
     * <p>If the topic does not exist yet (e.g. autoCreateTopic hasn't triggered),
     * the SimpleConsumer build will fail with a 404. We catch this and return
     * an empty list — the next periodic discovery cycle will retry.
     */
    private List<RocketMQPartitionSplit> discoverNewPartitions() {
        List<RocketMQPartitionSplit> discovered = new ArrayList<>();
        try {
            ClientServiceProvider provider = ClientServiceProvider.loadService();

            ClientConfigurationBuilder configBuilder = ClientConfiguration.newBuilder()
                    .setEndpoints(config.getEndpoints());

            if (config.isTlsEnabled()) {
                configBuilder.enableSsl(true);
            }

            if (config.isAclEnabled()) {
                SessionCredentialsProvider credentialsProvider =
                        new StaticSessionCredentialsProvider(
                                config.getAccessKey(), config.getSecretKey());
                configBuilder.setCredentialProvider(credentialsProvider);
            }

            ClientConfiguration clientConfig = configBuilder.build();

            // Use SimpleConsumer to query queue metadata.
            // If the topic does not exist, build() may throw NotFoundException (40402).
            // In that case we simply return an empty list and retry on the next cycle.
            SimpleConsumer consumer = null;
            try {
                consumer = provider.newSimpleConsumerBuilder()
                        .setClientConfiguration(clientConfig)
                        .setConsumerGroup(config.getConsumerGroup())
                        .setAwaitDuration(Duration.ofMillis(config.getPollTimeoutMs()))
                        .setSubscriptionExpressions(
                                Collections.singletonMap(config.getTopic(),
                                        new FilterExpression("*")))
                        .build();
            } catch (Exception e) {
                // Topic route not found — topic may not exist yet
                LOG.info("Topic '{}' not found in NameServer (will retry on next discovery cycle): {}",
                        config.getTopic(), e.getMessage());
                return discovered;
            }

            try {
                // RocketMQ 5 auto-partitions; we create one split per parallelism slot.
                // In production: use AdminClient to list actual MessageQueues.
                int parallelism = Math.max(context.currentParallelism(), 1);
                for (int i = 0; i < parallelism; i++) {
                    String splitId = config.getTopic() + "@defaultBroker@" + i;
                    if (!assignedSplits.containsKey(splitId)
                            && unassignedSplits.stream()
                               .noneMatch(s -> s.splitId().equals(splitId))) {
                        RocketMQPartitionSplit split = new RocketMQPartitionSplit(
                                config.getTopic(),
                                "defaultBroker",
                                i,
                                RocketMQPartitionSplit.LATEST_OFFSET,
                                RocketMQPartitionSplit.NO_STOPPING_OFFSET);
                        discovered.add(split);
                        LOG.info("Discovered new split: {}", split);
                    }
                }
            } finally {
                if (consumer != null) {
                    consumer.close();
                }
            }
        } catch (Exception e) {
            LOG.warn("Failed to discover RocketMQ partitions, will retry later", e);
        }
        return discovered;
    }

    private void handleNewPartitions(List<RocketMQPartitionSplit> newSplits, Throwable error) {
        if (error != null) {
            LOG.error("Error during partition discovery", error);
            return;
        }
        if (!newSplits.isEmpty()) {
            unassignedSplits.addAll(newSplits);
            assignPendingSplits();
        }
    }

    /**
     * Assign unassigned splits to pending readers in round-robin order.
     */
    private void assignPendingSplits() {
        if (unassignedSplits.isEmpty() || pendingReaders.isEmpty()) {
            return;
        }

        List<Integer> readers = new ArrayList<>(pendingReaders.keySet());
        Collections.sort(readers);

        Iterator<RocketMQPartitionSplit> splitIter = unassignedSplits.iterator();
        int readerIndex = 0;

        while (splitIter.hasNext() && !readers.isEmpty()) {
            RocketMQPartitionSplit split = splitIter.next();
            int subtaskId = readers.get(readerIndex % readers.size());

            context.assignSplit(split, subtaskId);
            assignedSplits.put(split.splitId(), split);
            splitIter.remove();

            // Decrement pending count
            int remaining = pendingReaders.merge(subtaskId, -1, Integer::sum);
            if (remaining <= 0) {
                pendingReaders.remove(subtaskId);
                readers.remove((Integer) subtaskId);
            }
            readerIndex++;
        }

        // Signal readers with no more splits
        for (int subtaskId : new ArrayList<>(pendingReaders.keySet())) {
            if (unassignedSplits.isEmpty()) {
                context.signalNoMoreSplits(subtaskId);
                pendingReaders.remove(subtaskId);
            }
        }
    }
}
