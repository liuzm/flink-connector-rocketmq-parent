package org.apache.flink.connector.rocketmq.table;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.format.DecodingFormat;
import org.apache.flink.table.connector.format.EncodingFormat;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.factories.DeserializationFormatFactory;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;

import java.util.HashSet;
import java.util.Set;

import static org.apache.flink.connector.rocketmq.table.RocketMQConnectorOptions.*;

/**
 * Flink SQL Table Factory for RocketMQ 5.
 *
 * <p>Registered via SPI in:
 * {@code META-INF/services/org.apache.flink.table.factories.Factory}
 *
 * <p>Supports CREATE TABLE ... WITH ('connector' = 'rocketmq', ...)
 */
public class RocketMQTableFactory
        implements DynamicTableSourceFactory, DynamicTableSinkFactory {

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        final FactoryUtil.TableFactoryHelper helper =
                FactoryUtil.createTableFactoryHelper(this, context);

        // Validate & discover format (default: json)
        final DecodingFormat<DeserializationSchema<RowData>> decodingFormat =
                helper.discoverDecodingFormat(
                        DeserializationFormatFactory.class,
                        FactoryUtil.FORMAT);

        helper.validate();

        ReadableConfig tableOptions = helper.getOptions();
        RocketMQConfig config = buildConfig(tableOptions, false);
        DataType physicalDataType = context.getCatalogTable().getResolvedSchema()
                .toPhysicalRowDataType();

        return new RocketMQDynamicTableSource(config, physicalDataType, decodingFormat);
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        final FactoryUtil.TableFactoryHelper helper =
                FactoryUtil.createTableFactoryHelper(this, context);

        final EncodingFormat<SerializationSchema<RowData>> encodingFormat =
                helper.discoverEncodingFormat(
                        org.apache.flink.table.factories.SerializationFormatFactory.class,
                        FactoryUtil.FORMAT);

        helper.validate();

        ReadableConfig tableOptions = helper.getOptions();
        RocketMQConfig config = buildConfig(tableOptions, true);
        boolean exactlyOnce = tableOptions.get(SINK_EXACTLY_ONCE);
        DataType physicalDataType = context.getCatalogTable().getResolvedSchema()
                .toPhysicalRowDataType();

        return new RocketMQDynamicTableSink(config, physicalDataType, encodingFormat, exactlyOnce);
    }

    private RocketMQConfig buildConfig(ReadableConfig options, boolean isSink) {
        RocketMQConfig.Builder builder = RocketMQConfig.builder()
                .endpoints(options.get(ENDPOINTS))
                .topic(options.get(TOPIC))
                .tlsEnabled(options.get(TLS_ENABLED))
                .tag(options.get(TAG))
                .maxFetchBatchSize(options.get(MAX_FETCH_SIZE))
                .pollTimeoutMs(options.get(POLL_TIMEOUT_MS))
                .invisibleDurationMs(options.get(INVISIBLE_DURATION_MS));

        String accessKey = options.get(ACCESS_KEY);
        String secretKey = options.get(SECRET_KEY);
        if (!accessKey.isEmpty()) {
            builder.accessKey(accessKey).secretKey(secretKey);
        }

        String msgGroup = options.get(MESSAGE_GROUP);
        if (!msgGroup.isEmpty()) {
            builder.messageGroup(msgGroup);
        }

        if (isSink) {
            builder.producerGroup(options.get(PRODUCER_GROUP));
        } else {
            builder.consumerGroup(options.get(CONSUMER_GROUP));
            String startupMode = options.get(SCAN_STARTUP_MODE);
            if ("earliest-offset".equalsIgnoreCase(startupMode)) {
                builder.offsetResetStrategy(RocketMQConfig.OffsetResetStrategy.EARLIEST);
            } else {
                builder.offsetResetStrategy(RocketMQConfig.OffsetResetStrategy.LATEST);
            }
        }

        return builder.build();
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(ENDPOINTS);
        options.add(TOPIC);
        return options;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(TLS_ENABLED);
        options.add(ACCESS_KEY);
        options.add(SECRET_KEY);
        options.add(CONSUMER_GROUP);
        options.add(TAG);
        options.add(SCAN_STARTUP_MODE);
        options.add(MAX_FETCH_SIZE);
        options.add(POLL_TIMEOUT_MS);
        options.add(INVISIBLE_DURATION_MS);
        options.add(PRODUCER_GROUP);
        options.add(SINK_EXACTLY_ONCE);
        options.add(SINK_KEY_FIELD);
        options.add(SINK_TAG_FIELD);
        options.add(MESSAGE_GROUP);
        options.add(FactoryUtil.FORMAT);
        return options;
    }
}
