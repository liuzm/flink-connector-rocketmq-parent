package org.apache.flink.connector.rocketmq.table;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.source.RocketMQSource;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.SourceProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.DataType;

/**
 * Dynamic Table Source for RocketMQ.
 * Bridges Flink Table API to {@link RocketMQSource}.
 *
 * <p>Serialization safety: The {@link DeserializationSchema} produced by the
 * decoding format is guaranteed serializable by Flink's format SPI contract.
 * We wrap it in {@link RocketMQSource.DeserializationSchemaAdapter} which is
 * also serializable, so the resulting {@link RocketMQSource} can be shipped
 * from JobManager to TaskManagers without serialization errors.
 */
public class RocketMQDynamicTableSource implements ScanTableSource {

    private final RocketMQConfig config;
    private final DataType physicalDataType;
    private final DecodingFormat<DeserializationSchema<RowData>> decodingFormat;

    public RocketMQDynamicTableSource(
            RocketMQConfig config,
            DataType physicalDataType,
            DecodingFormat<DeserializationSchema<RowData>> decodingFormat) {
        this.config = config;
        this.physicalDataType = physicalDataType;
        this.decodingFormat = decodingFormat;
    }

    @Override
    public ChangelogMode getChangelogMode() {
        return decodingFormat.getChangelogMode();
    }

    @Override
    public ScanRuntimeProvider getScanRuntimeProvider(ScanContext scanContext) {
        // Create at planning time — Flink guarantees DeserializationSchema is serializable
        DeserializationSchema<RowData> deserSchema =
                decodingFormat.createRuntimeDecoder(scanContext, physicalDataType);

        TypeInformation<RowData> typeInfo = scanContext.createTypeInformation(physicalDataType);

        // Use the serializable adapter instead of a capturing lambda
        RocketMQSource<RowData> source = RocketMQSource.<RowData>builder()
                .config(config)
                .deserializationSchema(deserSchema, typeInfo)
                .outputType(typeInfo)
                .build();

        return SourceProvider.of(source);
    }

    @Override
    public DynamicTableSource copy() {
        return new RocketMQDynamicTableSource(config, physicalDataType, decodingFormat);
    }

    @Override
    public String asSummaryString() {
        return "RocketMQ 5 Source[topic=" + config.getTopic()
                + ", endpoints=" + config.getEndpoints() + "]";
    }
}
