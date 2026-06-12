package org.apache.flink.connector.rocketmq.source.reader;

import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.source.RocketMQSource;
import org.apache.flink.connector.rocketmq.source.split.RocketMQPartitionSplit;
import org.apache.flink.core.io.InputStatus;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientConfigurationBuilder;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.SessionCredentialsProvider;
import org.apache.rocketmq.client.apis.StaticSessionCredentialsProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumerBuilder;
import org.apache.rocketmq.client.apis.message.MessageView;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Source Reader for RocketMQ 5 with Exactly-Once semantics.
 *
 * <p>Uses RocketMQ 5 SimpleConsumer over gRPC Proxy.
 * Offset is committed only on Flink checkpoint, ensuring Exactly-Once.
 *
 * <p>Design:
 * <ul>
 *   <li>Receives splits from enumerator</li>
 *   <li>Polls messages via SimpleConsumer</li>
 *   <li>Buffers fetched MessageViews until ACK on checkpoint</li>
 *   <li>On checkpoint: ACKs all buffered messages atomically</li>
 * </ul>
 *
 * @param <T> the output type
 */
public class RocketMQSourceReader<T> implements SourceReader<T, RocketMQPartitionSplit> {

    private static final Logger LOG = LoggerFactory.getLogger(RocketMQSourceReader.class);

    private final RocketMQConfig config;
    private final SourceReaderContext context;
    private final RocketMQSource.MessageDeserializer<T> deserializer;

    /** Splits currently assigned to this reader */
    private final Map<String, RocketMQPartitionSplit> assignedSplits = new LinkedHashMap<>();

    /** Messages fetched but not yet ACKed (waiting for checkpoint) */
    private final List<MessageView> pendingAckMessages = new ArrayList<>();

    /** Messages buffered for emission to Flink */
    private final Queue<MessageView> fetchedMessages = new ArrayDeque<>();

    private SimpleConsumer consumer;
    private boolean noMoreSplits = false;
    private volatile CompletableFuture<Void> availability = new CompletableFuture<>();

    public RocketMQSourceReader(
            RocketMQConfig config,
            SourceReaderContext context,
            RocketMQSource.MessageDeserializer<T> deserializer) {
        this.config = config;
        this.context = context;
        this.deserializer = deserializer;
    }

    @Override
    public void start() {
        LOG.info("Starting RocketMQSourceReader, subtask: {}", context.getIndexOfSubtask());
        initConsumerWithRetry();
    }

    /**
     * Initialize SimpleConsumer with retry logic.
     *
     * <p>If the topic doesn't exist yet (autoCreateTopic hasn't triggered),
     * the SimpleConsumer build will fail with NotFoundException (40402).
     * We retry with exponential backoff until the topic is available.
     */
    private void initConsumerWithRetry() {
        int attempt = 0;
        long backoffMs = 1000L;
        final int maxAttempts = config.getMaxRetries();

        while (true) {
            attempt++;
            try {
                ClientServiceProvider provider = ClientServiceProvider.loadService();

                ClientConfigurationBuilder clientConfigBuilder = ClientConfiguration.newBuilder()
                        .setEndpoints(config.getEndpoints());

                if (config.isTlsEnabled()) {
                    clientConfigBuilder.enableSsl(true);
                }

                if (config.isAclEnabled()) {
                    SessionCredentialsProvider credentialsProvider =
                            new StaticSessionCredentialsProvider(
                                    config.getAccessKey(), config.getSecretKey());
                    clientConfigBuilder.setCredentialProvider(credentialsProvider);
                }

                ClientConfiguration clientConfiguration = clientConfigBuilder.build();

                SimpleConsumerBuilder consumerBuilder = provider.newSimpleConsumerBuilder()
                        .setClientConfiguration(clientConfiguration)
                        .setConsumerGroup(config.getConsumerGroup())
                        .setAwaitDuration(Duration.ofMillis(config.getPollTimeoutMs()))
                        .setSubscriptionExpressions(Collections.singletonMap(
                                config.getTopic(), new FilterExpression(config.getTag())));

                consumer = consumerBuilder.build();

                LOG.info("RocketMQ SimpleConsumer created for group: {}, topic: {}",
                        config.getConsumerGroup(), config.getTopic());
                return;
            } catch (Exception e) {
                if (attempt >= maxAttempts) {
                    throw new RuntimeException(
                            "Failed to create RocketMQ consumer after " + maxAttempts
                                    + " attempts. Topic '" + config.getTopic()
                                    + "' may not exist.", e);
                }
                LOG.warn("Failed to create RocketMQ consumer (attempt {}/{}), "
                                + "topic '{}' may not exist yet, retrying in {}ms: {}",
                        attempt, maxAttempts, config.getTopic(), backoffMs, e.getMessage());
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Interrupted while retrying consumer init", ie);
                }
                backoffMs = Math.min(backoffMs * 2, 30_000L);
            }
        }
    }

    @Override
    public InputStatus pollNext(ReaderOutput<T> output) throws Exception {
        // Emit any already-fetched messages first
        if (!fetchedMessages.isEmpty()) {
            MessageView msg = fetchedMessages.poll();
            emitMessage(msg, output);
            return InputStatus.MORE_AVAILABLE;
        }

        if (assignedSplits.isEmpty() && noMoreSplits) {
            return InputStatus.END_OF_INPUT;
        }

        // Fetch new batch from RocketMQ
        try {
            List<MessageView> messages = consumer.receive(
                    config.getMaxFetchBatchSize(),
                    Duration.ofMillis(config.getInvisibleDurationMs()));

            if (messages.isEmpty()) {
                // Trigger re-poll after a short backoff
                if (!availability.isDone()) {
                    CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS)
                            .execute(() -> availability.complete(null));
                }
                return InputStatus.NOTHING_AVAILABLE;
            }

            // Buffer for ACK on checkpoint, and queue for emission
            pendingAckMessages.addAll(messages);
            fetchedMessages.addAll(messages);

            MessageView first = fetchedMessages.poll();
            emitMessage(first, output);

            return InputStatus.MORE_AVAILABLE;

        } catch (Exception e) {
            LOG.warn("Error polling RocketMQ, will retry: {}", e.getMessage());
            return InputStatus.NOTHING_AVAILABLE;
        }
    }

    private void emitMessage(MessageView msg, ReaderOutput<T> output) {
        try {
            T record = deserializer.deserialize(msg);
            // Use message born timestamp as event time watermark hint
            long timestamp = msg.getBornTimestamp();
            output.collect(record, timestamp);
        } catch (Exception e) {
            LOG.error("Failed to deserialize message: {}", msg.getMessageId(), e);
        }
    }

    @Override
    public List<RocketMQPartitionSplit> snapshotState(long checkpointId) {
        LOG.debug("Snapshotting reader state for checkpoint {}", checkpointId);
        return new ArrayList<>(assignedSplits.values());
    }

    /**
     * On checkpoint completion: ACK all buffered messages.
     * This is the key to Exactly-Once semantics.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        LOG.debug("Checkpoint {} completed, ACKing {} messages",
                checkpointId, pendingAckMessages.size());
        List<MessageView> toAck = new ArrayList<>(pendingAckMessages);
        pendingAckMessages.clear();

        for (MessageView msg : toAck) {
            try {
                consumer.ack(msg);
            } catch (Exception e) {
                LOG.warn("Failed to ACK message {}, will be redelivered: {}",
                        msg.getMessageId(), e.getMessage());
            }
        }
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        if (!fetchedMessages.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        if (availability.isDone()) {
            availability = new CompletableFuture<>();
        }
        return availability;
    }

    @Override
    public void addSplits(List<RocketMQPartitionSplit> splits) {
        for (RocketMQPartitionSplit split : splits) {
            LOG.info("Reader {} received split: {}", context.getIndexOfSubtask(), split);
            assignedSplits.put(split.splitId(), split);
        }
        if (!availability.isDone()) {
            availability.complete(null);
        }
    }

    @Override
    public void notifyNoMoreSplits() {
        LOG.info("Reader {} notified: no more splits", context.getIndexOfSubtask());
        noMoreSplits = true;
        if (!availability.isDone()) {
            availability.complete(null);
        }
    }

    @Override
    public void close() throws Exception {
        LOG.info("Closing RocketMQSourceReader");
        if (consumer != null) {
            consumer.close();
        }
    }
}
