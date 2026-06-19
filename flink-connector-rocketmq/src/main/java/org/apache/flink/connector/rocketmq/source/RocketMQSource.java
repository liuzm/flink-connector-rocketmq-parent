package org.apache.flink.connector.rocketmq.source;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.*;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.source.enumerator.*;
import org.apache.flink.connector.rocketmq.source.reader.RocketMQSourceReader;
import org.apache.flink.connector.rocketmq.source.split.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.rocketmq.client.apis.message.MessageView;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;

/**
 * RocketMQ 5 Source for Flink 2.2.x with Exactly-Once semantics.
 *
 * <p>Architecture:
 * <pre>
 *  JobManager:  RocketMQSourceEnumerator  (discovers &amp; assigns splits)
 *  TaskManager: RocketMQSourceReader      (polls messages, ACKs on checkpoint)
 * </pre>
 *
 * <p>Exactly-Once guarantee:
 * <ul>
 *   <li>Messages are consumed but NOT ACKed until Flink checkpoint completes</li>
 *   <li>On recovery, un-ACKed messages become visible again (invisible timeout)</li>
 *   <li>Combined with Flink's checkpoint barrier → Exactly-Once end-to-end</li>
 * </ul>
 *
 * <p>Serialization safety:
 * <ul>
 *   <li>{@link MessageDeserializer} extends {@code Serializable} — all implementations
 *       must be serializable so Flink can ship the Source to TaskManagers.</li>
 *   <li>{@link DeserializationSchemaAdapter} wraps a Flink {@link DeserializationSchema},
 *       which is itself serializable (guaranteed by Flink's format SPI).</li>
 * </ul>
 *
 * @param <T> output record type
 */
public class RocketMQSource<T> implements Source<T, RocketMQPartitionSplit, RocketMQSourceEnumState> {

    private static final long serialVersionUID = 1L;

    private final RocketMQConfig config;
    private final MessageDeserializer<T> deserializer;
    private final TypeInformation<T> outputType;
    private final Boundedness boundedness;

    private RocketMQSource(Builder<T> builder) {
        this.config = builder.config;
        this.deserializer = builder.deserializer;
        this.outputType = builder.outputType;
        this.boundedness = builder.boundedness;
    }

    @Override
    public Boundedness getBoundedness() {
        return boundedness;
    }

    @Override
    public SourceReader<T, RocketMQPartitionSplit> createReader(SourceReaderContext readerContext) {
        return new RocketMQSourceReader<>(config, readerContext, deserializer);
    }

    @Override
    public SplitEnumerator<RocketMQPartitionSplit, RocketMQSourceEnumState> createEnumerator(
            SplitEnumeratorContext<RocketMQPartitionSplit> enumContext) {
        return new RocketMQSourceEnumerator(config, enumContext, null);
    }

    @Override
    public SplitEnumerator<RocketMQPartitionSplit, RocketMQSourceEnumState> restoreEnumerator(
            SplitEnumeratorContext<RocketMQPartitionSplit> enumContext,
            RocketMQSourceEnumState checkpoint) {
        return new RocketMQSourceEnumerator(config, enumContext, checkpoint);
    }

    @Override
    public SimpleVersionedSerializer<RocketMQPartitionSplit> getSplitSerializer() {
        return RocketMQPartitionSplitSerializer.INSTANCE;
    }

    @Override
    public SimpleVersionedSerializer<RocketMQSourceEnumState> getEnumeratorCheckpointSerializer() {
        return RocketMQSourceEnumStateSerializer.INSTANCE;
    }

    public TypeInformation<T> getProducedType() {
        return outputType;
    }

    // ---------------------------------------------------------------------------
    // Serializable deserializer interface
    // ---------------------------------------------------------------------------

    /**
     * Serializable function that deserializes a RocketMQ {@link MessageView} into
     * a typed record. Implementations MUST be serializable because Flink ships
     * the Source (including this deserializer) from JobManager to TaskManagers.
     *
     * <p>Lifecycle: {@link #open()} is called once before the first
     * {@link #deserialize(MessageView)} call. Override it when the implementation
     * needs initialization (e.g. Flink's {@link DeserializationSchema} subclasses
     * allocate internal state in {@code open()}).
     *
     * @param <T> output type
     */
    public interface MessageDeserializer<T> extends Serializable {

        /**
         * Called once when the reader is started. Override to initialize state.
         * Default is a no-op so that lambda implementations are unaffected.
         */
        default void open() throws IOException {}

        T deserialize(MessageView message) throws Exception;
    }

    /**
     * Adapter that wraps a Flink {@link DeserializationSchema} into a
     * {@link MessageDeserializer}.
     *
     * <p>Calls {@link DeserializationSchema#open} during {@link #open()} so that
     * JSON / Avro / Protobuf schemas can allocate their internal state (e.g.
     * {@code reusableCollectList}) before the first {@link #deserialize} call.
     */
    public static final class DeserializationSchemaAdapter<T>
            implements MessageDeserializer<T> {

        private static final long serialVersionUID = 1L;

        private final DeserializationSchema<T> schema;

        public DeserializationSchemaAdapter(DeserializationSchema<T> schema) {
            this.schema = schema;
        }

        @Override
        public void open() throws IOException {
            try {
                schema.open(new DeserializationSchema.InitializationContext() {
                    @Override
                    public org.apache.flink.metrics.MetricGroup getMetricGroup() {
                        return new org.apache.flink.metrics.groups.UnregisteredMetricsGroup();
                    }
                    @Override
                    public org.apache.flink.util.UserCodeClassLoader getUserCodeClassLoader() {
                        ClassLoader cl = Thread.currentThread().getContextClassLoader();
                        return new org.apache.flink.util.UserCodeClassLoader() {
                            @Override
                            public ClassLoader asClassLoader() { return cl; }
                            @Override
                            public void registerReleaseHookIfAbsent(String token, Runnable hook) {}
                        };
                    }
                });
            } catch (Exception e) {
                throw new IOException("Failed to open DeserializationSchema: " + e.getMessage(), e);
            }
        }

        @Override
        public T deserialize(MessageView message) throws Exception {
            ByteBuffer body = message.getBody();
            byte[] bytes = new byte[body.remaining()];
            body.get(bytes);
            return schema.deserialize(bytes);
        }
    }

    // ---------------------------------------------------------------------------
    // Builder
    // ---------------------------------------------------------------------------

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    public static final class Builder<T> {
        private RocketMQConfig config;
        private MessageDeserializer<T> deserializer;
        private TypeInformation<T> outputType;
        private Boundedness boundedness = Boundedness.CONTINUOUS_UNBOUNDED;

        public Builder<T> config(RocketMQConfig config) {
            this.config = config;
            return this;
        }

        public Builder<T> deserializer(MessageDeserializer<T> deserializer) {
            this.deserializer = deserializer;
            return this;
        }

        /**
         * Use a Flink DeserializationSchema for bytes → record deserialization.
         * The schema is wrapped in a serializable adapter.
         */
        public Builder<T> deserializationSchema(DeserializationSchema<T> schema,
                                                 TypeInformation<T> typeInfo) {
            this.deserializer = new DeserializationSchemaAdapter<>(schema);
            this.outputType = typeInfo;
            return this;
        }

        public Builder<T> outputType(TypeInformation<T> outputType) {
            this.outputType = outputType;
            return this;
        }

        public Builder<T> boundedness(Boundedness boundedness) {
            this.boundedness = boundedness;
            return this;
        }

        public RocketMQSource<T> build() {
            if (config == null) throw new IllegalStateException("config must be set");
            if (deserializer == null) throw new IllegalStateException("deserializer must be set");
            if (outputType == null) throw new IllegalStateException("outputType must be set");
            return new RocketMQSource<>(this);
        }
    }
}
