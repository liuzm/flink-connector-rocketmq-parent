package org.apache.flink.connector.rocketmq.table;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.sink.RocketMQSink;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.format.EncodingFormat;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.legacy.SinkFunctionProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.RowKind;

/**
 * Dynamic Table Sink for RocketMQ.
 * Bridges Flink Table API to {@link RocketMQSink}.
 *
 * <p>Serialization safety: Flink requires {@code SinkFunction} to be Java-serializable
 * because it is shipped from the JobManager to TaskManagers. The {@link SerializationSchema}
 * returned by the encoding format is itself serializable (Flink guarantees this), so we
 * wrap it in a {@link RocketMQSink.MessageSerializer} lambda that is also serializable.
 */
public class RocketMQDynamicTableSink implements DynamicTableSink {

    private final RocketMQConfig config;
    private final DataType physicalDataType;
    private final EncodingFormat<SerializationSchema<RowData>> encodingFormat;
    private final boolean exactlyOnce;

    public RocketMQDynamicTableSink(
            RocketMQConfig config,
            DataType physicalDataType,
            EncodingFormat<SerializationSchema<RowData>> encodingFormat,
            boolean exactlyOnce) {
        this.config = config;
        this.physicalDataType = physicalDataType;
        this.encodingFormat = encodingFormat;
        this.exactlyOnce = exactlyOnce;
    }

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        // RocketMQ sink only handles INSERT rows
        return ChangelogMode.newBuilder()
                .addContainedKind(RowKind.INSERT)
                .build();
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
        // Create the serializer at planning time — Flink guarantees that
        // SerializationSchema implementations are Java-Serializable.
        SerializationSchema<RowData> serializer =
                encodingFormat.createRuntimeEncoder(context, physicalDataType);

        // The lambda captures only `serializer` which IS serializable.
        // RocketMQSink.MessageSerializer extends Serializable, so this is safe.
        RocketMQSink<RowData> sink = new RocketMQSink<>(
                config,
                serializer::serialize);

        return SinkFunctionProvider.of(sink, /*parallelism=*/ null);
    }

    @Override
    public DynamicTableSink copy() {
        return new RocketMQDynamicTableSink(
                config, physicalDataType, encodingFormat, exactlyOnce);
    }

    @Override
    public String asSummaryString() {
        return "RocketMQ 5 Sink[topic=" + config.getTopic()
                + ", exactlyOnce=" + exactlyOnce + "]";
    }
}
