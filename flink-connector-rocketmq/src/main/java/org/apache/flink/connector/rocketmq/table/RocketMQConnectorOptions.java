package org.apache.flink.connector.rocketmq.table;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

/**
 * All configuration options for the RocketMQ Flink SQL Connector.
 *
 * <p>Example DDL:
 * <pre>{@code
 * CREATE TABLE rocketmq_source (
 *   `body`      STRING,
 *   `topic`     STRING METADATA VIRTUAL,
 *   `tag`       STRING METADATA VIRTUAL,
 *   `keys`      STRING METADATA VIRTUAL,
 *   `born_ts`   TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
 *   `msg_id`    STRING METADATA FROM 'message-id' VIRTUAL
 * ) WITH (
 *   'connector'        = 'rocketmq',
 *   'topic'            = 'my-topic',
 *   'endpoints'        = 'proxy-host:8081',
 *   'consumer-group'   = 'flink-group',
 *   'tag'              = '*',
 *   'scan.startup.mode'= 'latest-offset',
 *   'tls.enabled'      = 'false'
 * );
 *
 * CREATE TABLE rocketmq_sink (
 *   `body`  STRING,
 *   `tag`   STRING
 * ) WITH (
 *   'connector'      = 'rocketmq',
 *   'topic'          = 'output-topic',
 *   'endpoints'      = 'proxy-host:8081',
 *   'producer-group' = 'flink-producer',
 *   'sink.exactly-once' = 'true'
 * );
 * }</pre>
 */
public class RocketMQConnectorOptions {

    public static final String IDENTIFIER = "rocketmq";

    // ---- Connection ----

    public static final ConfigOption<String> ENDPOINTS = ConfigOptions
            .key("endpoints")
            .stringType()
            .noDefaultValue()
            .withDescription("RocketMQ 5 Proxy gRPC endpoint, e.g. 'host:8081'.");

    public static final ConfigOption<String> TOPIC = ConfigOptions
            .key("topic")
            .stringType()
            .noDefaultValue()
            .withDescription("RocketMQ topic name.");

    public static final ConfigOption<Boolean> TLS_ENABLED = ConfigOptions
            .key("tls.enabled")
            .booleanType()
            .defaultValue(false)
            .withDescription("Whether to enable TLS for gRPC connection.");

    // ---- Authentication ----

    public static final ConfigOption<String> ACCESS_KEY = ConfigOptions
            .key("access-key")
            .stringType()
            .defaultValue("")
            .withDescription("RocketMQ ACL access key.");

    public static final ConfigOption<String> SECRET_KEY = ConfigOptions
            .key("secret-key")
            .stringType()
            .defaultValue("")
            .withDescription("RocketMQ ACL secret key.");

    // ---- Consumer ----

    public static final ConfigOption<String> CONSUMER_GROUP = ConfigOptions
            .key("consumer-group")
            .stringType()
            .defaultValue("flink-consumer-group")
            .withDescription("Consumer group name.");

    public static final ConfigOption<String> TAG = ConfigOptions
            .key("tag")
            .stringType()
            .defaultValue("*")
            .withDescription("Tag filter expression.");

    public static final ConfigOption<String> SCAN_STARTUP_MODE = ConfigOptions
            .key("scan.startup.mode")
            .stringType()
            .defaultValue("latest-offset")
            .withDescription("Startup mode: 'earliest-offset' or 'latest-offset'.");

    public static final ConfigOption<Integer> MAX_FETCH_SIZE = ConfigOptions
            .key("scan.max-fetch-size")
            .intType()
            .defaultValue(32)
            .withDescription("Max number of messages to fetch per poll.");

    public static final ConfigOption<Long> POLL_TIMEOUT_MS = ConfigOptions
            .key("scan.poll-timeout-ms")
            .longType()
            .defaultValue(3000L)
            .withDescription("Poll timeout in milliseconds.");

    public static final ConfigOption<Long> INVISIBLE_DURATION_MS = ConfigOptions
            .key("scan.invisible-duration-ms")
            .longType()
            .defaultValue(30000L)
            .withDescription("Invisible duration for message acknowledgment (ms).");

    // ---- Producer ----

    public static final ConfigOption<String> PRODUCER_GROUP = ConfigOptions
            .key("producer-group")
            .stringType()
            .defaultValue("flink-producer-group")
            .withDescription("Producer group name.");

    public static final ConfigOption<Boolean> SINK_EXACTLY_ONCE = ConfigOptions
            .key("sink.exactly-once")
            .booleanType()
            .defaultValue(true)
            .withDescription("Enable Exactly-Once for sink via 2PC transactions.");

    public static final ConfigOption<String> SINK_KEY_FIELD = ConfigOptions
            .key("sink.message-key-field")
            .stringType()
            .defaultValue("")
            .withDescription("Column name to use as RocketMQ message key.");

    public static final ConfigOption<String> SINK_TAG_FIELD = ConfigOptions
            .key("sink.message-tag-field")
            .stringType()
            .defaultValue("")
            .withDescription("Column name to use as RocketMQ message tag.");

    public static final ConfigOption<String> MESSAGE_GROUP = ConfigOptions
            .key("message-group")
            .stringType()
            .defaultValue("")
            .withDescription("Message group for FIFO ordered messages.");

    private RocketMQConnectorOptions() {}
}
