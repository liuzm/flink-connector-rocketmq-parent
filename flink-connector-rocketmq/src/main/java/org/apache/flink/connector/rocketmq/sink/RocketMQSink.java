package org.apache.flink.connector.rocketmq.sink;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;

import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientConfigurationBuilder;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.SessionCredentialsProvider;
import org.apache.rocketmq.client.apis.StaticSessionCredentialsProvider;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.message.MessageBuilder;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.ProducerBuilder;
import org.apache.rocketmq.client.java.message.MessageBuilderImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

/**
 * RocketMQ Sink with At-Least-Once semantics.
 *
 * <p>Uses non-transactional {@link Producer#send(Message)} — compatible with
 * RocketMQ 5.x Proxy mode. Each record is sent individually on {@link #invoke(Object, Context)}.
 *
 * <p>For Exactly-Once semantics, upgrade to the transactional variant (RocketMQ 5.x
 * broker required, proxy mode not supported).
 *
 * <p>Serialization safety:
 * <ul>
 *   <li>{@code MessageSerializer} is a {@code Serializable} functional interface —
 *       implementations must be serializable (e.g. wrapping a Flink
 *       {@link SerializationSchema} that is itself serializable).</li>
 *   <li>The {@link Producer} is transient, initialized in {@link #open(OpenContext)}.</li>
 * </ul>
 *
 * @param <T> input record type
 */
public class RocketMQSink<T> extends RichSinkFunction<T> {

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
    // Sink function
    // -----------------------------------------------------------------------

    @Override
    public void invoke(T value, Context context) throws Exception {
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
        if (config.getMessageGroup() != null && !config.getMessageGroup().isEmpty()) {
            builder.setMessageGroup(config.getMessageGroup());
        }

        Message message = builder.build();
        producer.send(message);

        LOG.trace("Sent message to topic {}, body size: {}", config.getTopic(), body.length);
    }

    @Override
    public void close() throws Exception {
        if (producer != null) {
            producer.close();
        }
    }
}
