package org.apache.flink.connector.rocketmq.sink;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.streaming.api.functions.sink.legacy.TwoPhaseCommitSinkFunction;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientConfigurationBuilder;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.SessionCredentialsProvider;
import org.apache.rocketmq.client.apis.StaticSessionCredentialsProvider;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageBuilder;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.ProducerBuilder;
import org.apache.rocketmq.client.apis.producer.Transaction;
import org.apache.rocketmq.client.java.message.MessageBuilderImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Exactly-Once RocketMQ Sink using Two-Phase Commit (2PC).
 *
 * <p>Design:
 * <ul>
 *   <li>The Flink 2PC type parameters are both {@code String} (transaction IDs),
 *       since live {@link Transaction} objects are not serializable.</li>
 *   <li>Active transactions are held in a transient {@link ConcurrentHashMap} keyed by txn ID.</li>
 *   <li>{@code beginTransaction()} → create RocketMQ transaction, store in map, return ID</li>
 *   <li>{@code invoke()} → send half-message within the transaction</li>
 *   <li>{@code commit()} → commit transaction → messages become visible</li>
 *   <li>{@code abort()} → rollback transaction → messages are discarded</li>
 * </ul>
 *
 * <p>Serialization safety:
 * <ul>
 *   <li>{@code MessageSerializer} is a {@code Serializable} functional interface —
 *       implementations must be serializable (e.g. wrapping a Flink {@link SerializationSchema}
 *       that is itself serializable).</li>
 *   <li>Non-serializable objects (Producer, Transaction maps) are transient, initialized in {@code open()}.</li>
 * </ul>
 *
 * @param <T> input record type
 */
public class RocketMQSink<T> extends TwoPhaseCommitSinkFunction<T, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(RocketMQSink.class);
    private static final long serialVersionUID = 1L;

    // -----------------------------------------------------------------------
    // Serializable fields (shipped to TaskManager)
    // -----------------------------------------------------------------------

    private final RocketMQConfig config;
    private final MessageSerializer<T> serializer;
    private final SerializableFunction<T, String> keyExtractor;
    private final SerializableFunction<T, String> tagExtractor;

    // -----------------------------------------------------------------------
    // Transient fields (initialized on TaskManager in open())
    // -----------------------------------------------------------------------

    private transient Producer producer;
    private transient Map<String, Transaction> activeTransactions;
    private transient Map<String, List<Message>> transactionMessages;

    // -----------------------------------------------------------------------
    // Serializable functional interfaces
    // -----------------------------------------------------------------------

    /**
     * Serializable function that converts a record to bytes.
     * Implementations MUST be serializable (Flink ships this to TaskManagers).
     */
    @FunctionalInterface
    public interface MessageSerializer<T> extends Serializable {
        byte[] serialize(T value) throws Exception;
    }

    /**
     * Serializable function that extracts a String key/tag from a record.
     */
    @FunctionalInterface
    public interface SerializableFunction<T, R> extends Serializable {
        R apply(T value);
    }

    // -----------------------------------------------------------------------
    // Constructors
    // -----------------------------------------------------------------------

    public RocketMQSink(RocketMQConfig config, MessageSerializer<T> serializer) {
        this(config, serializer, null, null);
    }

    public RocketMQSink(
            RocketMQConfig config,
            MessageSerializer<T> serializer,
            SerializableFunction<T, String> keyExtractor,
            SerializableFunction<T, String> tagExtractor) {
        super(StringSerializer.INSTANCE, StringSerializer.INSTANCE);
        this.config = config;
        this.serializer = serializer;
        this.keyExtractor = keyExtractor;
        this.tagExtractor = tagExtractor;
    }

    // -----------------------------------------------------------------------
    // Lifecycle
    // -----------------------------------------------------------------------

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        ensureInitialized();
    }

    /**
     * Lazy-initialize the producer and supporting maps.
     *
     * <p>Flink's {@code TwoPhaseCommitSinkFunction} lifecycle calls
     * {@code initializeState()} before {@code open()}, and
     * {@code initializeState()} triggers {@code beginTransaction()}.
     * Therefore the producer MUST be initialized lazily on first use,
     * not solely in {@code open()}.
     */
    private void ensureInitialized() throws Exception {
        if (activeTransactions == null) {
            activeTransactions = new ConcurrentHashMap<>();
        }
        if (transactionMessages == null) {
            transactionMessages = new ConcurrentHashMap<>();
        }
        if (producer == null) {
            initProducer();
        }
    }

    private void initProducer() throws Exception {
        ClientServiceProvider provider = ClientServiceProvider.loadService();

        ClientConfigurationBuilder cfgBuilder = ClientConfiguration.newBuilder()
                .setEndpoints(config.getEndpoints());

        if (config.isTlsEnabled()) {
            cfgBuilder.enableSsl(true);
        }

        if (config.isAclEnabled()) {
            SessionCredentialsProvider credentialsProvider =
                    new StaticSessionCredentialsProvider(
                            config.getAccessKey(), config.getSecretKey());
            cfgBuilder.setCredentialProvider(credentialsProvider);
        }

        // NOTE: Do NOT call setTopics() here — it forces an immediate route lookup
        // on the NameServer and fails with 404 if the topic doesn't exist yet.
        // With autoCreateTopicEnable=true on the broker, the topic will be
        // auto-created on the first send, and the route is discovered lazily.
        ProducerBuilder producerBuilder = provider.newProducerBuilder()
                .setClientConfiguration(cfgBuilder.build());

        producer = producerBuilder.build();

        LOG.info("RocketMQ producer initialized, endpoint: {}", config.getEndpoints());
    }

    // -----------------------------------------------------------------------
    // TwoPhaseCommitSinkFunction overrides
    // -----------------------------------------------------------------------

    @Override
    protected String beginTransaction() throws Exception {
        ensureInitialized();
        Transaction txn = producer.beginTransaction();
        String txnId = UUID.randomUUID().toString();
        activeTransactions.put(txnId, txn);
        transactionMessages.put(txnId, new ArrayList<>());
        LOG.debug("Began RocketMQ transaction: {}", txnId);
        return txnId;
    }

    @Override
    protected void invoke(String txnId, T value, Context context) throws Exception {
        byte[] body = serializer.serialize(value);

        MessageBuilder builder = new MessageBuilderImpl()
                .setTopic(config.getTopic())
                .setBody(body);

        if (keyExtractor != null) {
            String key = keyExtractor.apply(value);
            if (key != null) {
                builder.setKeys(key);
            }
        }
        if (tagExtractor != null) {
            String tag = tagExtractor.apply(value);
            if (tag != null) {
                builder.setTag(tag);
            }
        }
        if (config.getMessageGroup() != null) {
            builder.setMessageGroup(config.getMessageGroup());
        }

        Message message = builder.build();
        Transaction txn = activeTransactions.get(txnId);
        if (txn == null) {
            throw new IllegalStateException("Transaction not found: " + txnId
                    + ". This may indicate an expired or already-committed transaction.");
        }
        producer.send(message, txn);
        transactionMessages.get(txnId).add(message);
        LOG.trace("Sent message within transaction {}, body size: {}", txnId, body.length);
    }

    @Override
    protected void preCommit(String txnId) throws Exception {
        List<Message> messages = transactionMessages.get(txnId);
        LOG.debug("Pre-commit for transaction {} with {} messages",
                txnId, messages != null ? messages.size() : 0);
    }

    @Override
    protected void commit(String txnId) {
        try {
            Transaction txn = activeTransactions.remove(txnId);
            List<Message> messages = transactionMessages.remove(txnId);
            if (txn != null) {
                txn.commit();
                LOG.info("Transaction {} committed, {} messages published",
                        txnId, messages != null ? messages.size() : 0);
            } else {
                LOG.warn("Transaction {} not found (already expired or committed)", txnId);
            }
        } catch (Exception e) {
            LOG.error("Failed to commit RocketMQ transaction {}", txnId, e);
        }
    }

    @Override
    protected void abort(String txnId) {
        try {
            Transaction txn = activeTransactions.remove(txnId);
            List<Message> messages = transactionMessages.remove(txnId);
            if (txn != null) {
                txn.rollback();
                LOG.info("Transaction {} rolled back, {} messages discarded",
                        txnId, messages != null ? messages.size() : 0);
            } else {
                LOG.warn("Transaction {} not found for abort (already expired?)", txnId);
            }
        } catch (Exception e) {
            LOG.warn("Failed to rollback RocketMQ transaction {} (already expired?)", txnId, e);
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        if (producer != null) {
            producer.close();
        }
    }
}
