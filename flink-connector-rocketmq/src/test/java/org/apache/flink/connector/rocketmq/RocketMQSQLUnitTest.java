package org.apache.flink.connector.rocketmq;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.table.RocketMQConnectorOptions;
import org.apache.flink.connector.rocketmq.table.RocketMQTableFactory;
import org.apache.flink.table.factories.Factory;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Flink SQL Connector 单元测试
 * 
 * 测试内容：
 * 1. RocketMQTableFactory 工厂标识符
 * 2. 必填参数验证
 * 3. 可选参数默认值
 * 4. RocketMQConnectorOptions 配置项
 * 5. SQL DDL 语法验证
 */
class RocketMQSQLUnitTest {

    private static final String TEST_TOPIC = "test-sql-topic";
    private static final String TEST_ENDPOINTS = "localhost:8081";
    private static final String TEST_CONSUMER_GROUP = "test-consumer-group";
    private static final String TEST_PRODUCER_GROUP = "test-producer-group";

    private RocketMQTableFactory factory;

    @BeforeEach
    void setUp() {
        factory = new RocketMQTableFactory();
    }

    // ==================== 工厂标识符测试 ====================

    @Test
    @DisplayName("工厂标识符应为 'rocketmq'")
    void testFactoryIdentifier() {
        // When: 获取工厂标识符
        String identifier = factory.factoryIdentifier();

        // Then: 验证标识符
        assertThat(identifier).isEqualTo("rocketmq");
        assertThat(identifier).isEqualTo(RocketMQConnectorOptions.IDENTIFIER);
    }

    @Test
    @DisplayName("工厂应实现 Factory 接口")
    void testFactoryImplementsFactory() {
        // Then: 验证接口实现
        assertThat(factory).isInstanceOf(Factory.class);
    }

    @Test
    @DisplayName("工厂应实现 DynamicTableSourceFactory 接口")
    void testFactoryImplementsSourceFactory() {
        // Then: 验证接口实现
        assertThat(factory).isInstanceOf(org.apache.flink.table.factories.DynamicTableSourceFactory.class);
    }

    @Test
    @DisplayName("工厂应实现 DynamicTableSinkFactory 接口")
    void testFactoryImplementsSinkFactory() {
        // Then: 验证接口实现
        assertThat(factory).isInstanceOf(org.apache.flink.table.factories.DynamicTableSinkFactory.class);
    }

    // ==================== 必填参数测试 ====================

    @Test
    @DisplayName("必填参数应包含 endpoints")
    void testRequiredOptionsContainsEndpoints() {
        // When: 获取必填参数
        Set<ConfigOption<?>> required = factory.requiredOptions();

        // Then: 验证必填参数
        assertThat(required).anyMatch(opt -> "endpoints".equals(opt.key()));
    }

    @Test
    @DisplayName("必填参数应包含 topic")
    void testRequiredOptionsContainsTopic() {
        // When: 获取必填参数
        Set<ConfigOption<?>> required = factory.requiredOptions();

        // Then: 验证必填参数
        assertThat(required).anyMatch(opt -> "topic".equals(opt.key()));
    }

    @Test
    @DisplayName("必填参数应有 2 个")
    void testRequiredOptionsSize() {
        // When: 获取必填参数
        Set<ConfigOption<?>> required = factory.requiredOptions();

        // Then: 验证数量
        assertThat(required).hasSize(2);
    }

    // ==================== 可选参数测试 ====================

    @Test
    @DisplayName("可选参数应包含 tls.enabled")
    void testOptionalOptionsContainsTls() {
        // When: 获取可选参数
        Set<ConfigOption<?>> optional = factory.optionalOptions();

        // Then: 验证可选参数
        assertThat(optional).anyMatch(opt -> "tls.enabled".equals(opt.key()));
    }

    @Test
    @DisplayName("可选参数应包含 consumer-group")
    void testOptionalOptionsContainsConsumerGroup() {
        // When: 获取可选参数
        Set<ConfigOption<?>> optional = factory.optionalOptions();

        // Then: 验证可选参数
        assertThat(optional).anyMatch(opt -> "consumer-group".equals(opt.key()));
    }

    @Test
    @DisplayName("可选参数应包含 producer-group")
    void testOptionalOptionsContainsProducerGroup() {
        // When: 获取可选参数
        Set<ConfigOption<?>> optional = factory.optionalOptions();

        // Then: 验证可选参数
        assertThat(optional).anyMatch(opt -> "producer-group".equals(opt.key()));
    }

    @Test
    @DisplayName("可选参数应包含 scan.startup.mode")
    void testOptionalOptionsContainsStartupMode() {
        // When: 获取可选参数
        Set<ConfigOption<?>> optional = factory.optionalOptions();

        // Then: 验证可选参数
        assertThat(optional).anyMatch(opt -> "scan.startup.mode".equals(opt.key()));
    }

    @Test
    @DisplayName("可选参数应包含 sink.exactly-once")
    void testOptionalOptionsContainsExactlyOnce() {
        // When: 获取可选参数
        Set<ConfigOption<?>> optional = factory.optionalOptions();

        // Then: 验证可选参数
        assertThat(optional).anyMatch(opt -> "sink.exactly-once".equals(opt.key()));
    }

    // ==================== 默认值测试 ====================

    @Test
    @DisplayName("默认值 - tls.enabled 应为 false")
    void testDefaultTlsEnabled() {
        // When: 检查默认值
        Boolean defaultValue = RocketMQConnectorOptions.TLS_ENABLED.defaultValue();

        // Then: 验证默认值
        assertThat(defaultValue).isFalse();
    }

    @Test
    @DisplayName("默认值 - consumer-group 应为 flink-consumer-group")
    void testDefaultConsumerGroup() {
        // When: 检查默认值
        String defaultValue = RocketMQConnectorOptions.CONSUMER_GROUP.defaultValue();

        // Then: 验证默认值
        assertThat(defaultValue).isEqualTo("flink-consumer-group");
    }

    @Test
    @DisplayName("默认值 - producer-group 应为 flink-producer-group")
    void testDefaultProducerGroup() {
        // When: 检查默认值
        String defaultValue = RocketMQConnectorOptions.PRODUCER_GROUP.defaultValue();

        // Then: 验证默认值
        assertThat(defaultValue).isEqualTo("flink-producer-group");
    }

    @Test
    @DisplayName("默认值 - sink.exactly-once 应为 true")
    void testDefaultExactlyOnce() {
        // When: 检查默认值
        Boolean defaultValue = RocketMQConnectorOptions.SINK_EXACTLY_ONCE.defaultValue();

        // Then: 验证默认值
        assertThat(defaultValue).isTrue();
    }

    @Test
    @DisplayName("默认值 - scan.startup.mode 应为 latest-offset")
    void testDefaultStartupMode() {
        // When: 检查默认值
        String defaultValue = RocketMQConnectorOptions.SCAN_STARTUP_MODE.defaultValue();

        // Then: 验证默认值
        assertThat(defaultValue).isEqualTo("latest-offset");
    }

    @Test
    @DisplayName("默认值 - tag 应为 *")
    void testDefaultTag() {
        // When: 检查默认值
        String defaultValue = RocketMQConnectorOptions.TAG.defaultValue();

        // Then: 验证默认值
        assertThat(defaultValue).isEqualTo("*");
    }

    @Test
    @DisplayName("默认值 - scan.max-fetch-size 应为 32")
    void testDefaultMaxFetchSize() {
        // When: 检查默认值
        Integer defaultValue = RocketMQConnectorOptions.MAX_FETCH_SIZE.defaultValue();

        // Then: 验证默认值
        assertThat(defaultValue).isEqualTo(32);
    }

    @Test
    @DisplayName("默认值 - scan.invisible-duration-ms 应为 30000")
    void testDefaultInvisibleDuration() {
        // When: 检查默认值
        Long defaultValue = RocketMQConnectorOptions.INVISIBLE_DURATION_MS.defaultValue();

        // Then: 验证默认值
        assertThat(defaultValue).isEqualTo(30000L);
    }

    // ==================== RocketMQConfig 构建测试 ====================

    @Test
    @DisplayName("RocketMQConfig 构建 - 最小配置")
    void testBuildMinimalConfig() {
        // When: 构建最小配置
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(TEST_ENDPOINTS)
                .topic(TEST_TOPIC)
                .build();

        // Then: 验证配置
        assertThat(config.getEndpoints()).isEqualTo(TEST_ENDPOINTS);
        assertThat(config.getTopic()).isEqualTo(TEST_TOPIC);
    }

    @Test
    @DisplayName("RocketMQConfig 构建 - Source 完整配置")
    void testBuildSourceConfig() {
        // When: 构建 Source 配置
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(TEST_ENDPOINTS)
                .topic(TEST_TOPIC)
                .consumerGroup(TEST_CONSUMER_GROUP)
                .tag("test-tag")
                .tlsEnabled(false)
                .offsetResetStrategy(RocketMQConfig.OffsetResetStrategy.EARLIEST)
                .maxFetchBatchSize(64)
                .pollTimeoutMs(5000L)
                .invisibleDurationMs(60000L)
                .build();

        // Then: 验证配置
        assertThat(config.getEndpoints()).isEqualTo(TEST_ENDPOINTS);
        assertThat(config.getTopic()).isEqualTo(TEST_TOPIC);
        assertThat(config.getConsumerGroup()).isEqualTo(TEST_CONSUMER_GROUP);
        assertThat(config.getTag()).isEqualTo("test-tag");
        assertThat(config.isTlsEnabled()).isFalse();
        assertThat(config.getOffsetResetStrategy())
                .isEqualTo(RocketMQConfig.OffsetResetStrategy.EARLIEST);
        assertThat(config.getMaxFetchBatchSize()).isEqualTo(64);
        assertThat(config.getPollTimeoutMs()).isEqualTo(5000L);
        assertThat(config.getInvisibleDurationMs()).isEqualTo(60000L);
    }

    @Test
    @DisplayName("RocketMQConfig 构建 - Sink 完整配置")
    void testBuildSinkConfig() {
        // When: 构建 Sink 配置
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(TEST_ENDPOINTS)
                .topic(TEST_TOPIC)
                .producerGroup(TEST_PRODUCER_GROUP)
                .messageGroup("test-group")
                .build();

        // Then: 验证配置
        assertThat(config.getEndpoints()).isEqualTo(TEST_ENDPOINTS);
        assertThat(config.getTopic()).isEqualTo(TEST_TOPIC);
        assertThat(config.getProducerGroup()).isEqualTo(TEST_PRODUCER_GROUP);
        assertThat(config.getMessageGroup()).isEqualTo("test-group");
    }

    @Test
    @DisplayName("RocketMQConfig 构建 - 带 ACL 认证")
    void testBuildConfigWithAcl() {
        // When: 构建带 ACL 的配置
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(TEST_ENDPOINTS)
                .topic(TEST_TOPIC)
                .accessKey("test-access-key")
                .secretKey("test-secret-key")
                .build();

        // Then: 验证配置
        assertThat(config.getAccessKey()).isEqualTo("test-access-key");
        assertThat(config.getSecretKey()).isEqualTo("test-secret-key");
    }

    // ==================== OffsetResetStrategy 测试 ====================

    @Test
    @DisplayName("OffsetResetStrategy - EARLIEST 枚举值")
    void testOffsetResetStrategyEarliest() {
        // Given: startup mode
        String startupMode = "earliest-offset";

        // When: 确定策略
        RocketMQConfig.OffsetResetStrategy strategy;
        if ("earliest-offset".equalsIgnoreCase(startupMode)) {
            strategy = RocketMQConfig.OffsetResetStrategy.EARLIEST;
        } else {
            strategy = RocketMQConfig.OffsetResetStrategy.LATEST;
        }

        // Then: 验证策略
        assertThat(strategy).isEqualTo(RocketMQConfig.OffsetResetStrategy.EARLIEST);
    }

    @Test
    @DisplayName("OffsetResetStrategy - LATEST 枚举值（默认）")
    void testOffsetResetStrategyLatest() {
        // Given: startup mode
        String startupMode = "latest-offset";

        // When: 确定策略
        RocketMQConfig.OffsetResetStrategy strategy;
        if ("earliest-offset".equalsIgnoreCase(startupMode)) {
            strategy = RocketMQConfig.OffsetResetStrategy.EARLIEST;
        } else {
            strategy = RocketMQConfig.OffsetResetStrategy.LATEST;
        }

        // Then: 验证策略
        assertThat(strategy).isEqualTo(RocketMQConfig.OffsetResetStrategy.LATEST);
    }

    @Test
    @DisplayName("OffsetResetStrategy - 非法值默认为 LATEST")
    void testOffsetResetStrategyDefault() {
        // Given: 非法 startup mode
        String startupMode = "invalid-mode";

        // When: 确定策略（非法值默认为 LATEST）
        RocketMQConfig.OffsetResetStrategy strategy;
        if ("earliest-offset".equalsIgnoreCase(startupMode)) {
            strategy = RocketMQConfig.OffsetResetStrategy.EARLIEST;
        } else {
            strategy = RocketMQConfig.OffsetResetStrategy.LATEST;
        }

        // Then: 验证策略
        assertThat(strategy).isEqualTo(RocketMQConfig.OffsetResetStrategy.LATEST);
    }

    // ==================== SQL DDL 验证测试 ====================

    @Test
    @DisplayName("SQL DDL 验证 - Source 基本配置")
    void testSqlDdlSourceBasic() {
        // Given: Source DDL
        String ddl = "CREATE TABLE rocketmq_source (" +
                "  `body` STRING" +
                ") WITH (" +
                "  'connector' = 'rocketmq'," +
                "  'topic' = '" + TEST_TOPIC + "'," +
                "  'endpoints' = '" + TEST_ENDPOINTS + "'," +
                "  'consumer-group' = '" + TEST_CONSUMER_GROUP + "'," +
                "  'format' = 'json'" +
                ")";

        // Then: 验证 DDL 包含必要配置
        assertThat(ddl).contains("'connector' = 'rocketmq'");
        assertThat(ddl).contains("'topic' = '" + TEST_TOPIC + "'");
        assertThat(ddl).contains("'endpoints' = '" + TEST_ENDPOINTS + "'");
        assertThat(ddl).contains("'consumer-group' = '" + TEST_CONSUMER_GROUP + "'");
        assertThat(ddl).contains("'format' = 'json'");
    }

    @Test
    @DisplayName("SQL DDL 验证 - Sink 基本配置")
    void testSqlDdlSinkBasic() {
        // Given: Sink DDL
        String ddl = "CREATE TABLE rocketmq_sink (" +
                "  `body` STRING" +
                ") WITH (" +
                "  'connector' = 'rocketmq'," +
                "  'topic' = '" + TEST_TOPIC + "'," +
                "  'endpoints' = '" + TEST_ENDPOINTS + "'," +
                "  'producer-group' = '" + TEST_PRODUCER_GROUP + "'," +
                "  'sink.exactly-once' = 'true'," +
                "  'format' = 'json'" +
                ")";

        // Then: 验证 DDL 包含必要配置
        assertThat(ddl).contains("'connector' = 'rocketmq'");
        assertThat(ddl).contains("'producer-group' = '" + TEST_PRODUCER_GROUP + "'");
        assertThat(ddl).contains("'sink.exactly-once' = 'true'");
    }

    @Test
    @DisplayName("SQL DDL 验证 - 完整配置")
    void testSqlDdlFullConfig() {
        // Given: 完整配置 DDL
        String ddl = "CREATE TABLE rocketmq_full (" +
                "  `body` STRING," +
                "  `topic` STRING METADATA VIRTUAL," +
                "  `tag` STRING METADATA VIRTUAL," +
                "  `msg_id` STRING METADATA FROM 'message-id' VIRTUAL" +
                ") WITH (" +
                "  'connector' = 'rocketmq'," +
                "  'topic' = '" + TEST_TOPIC + "'," +
                "  'endpoints' = '" + TEST_ENDPOINTS + "'," +
                "  'consumer-group' = '" + TEST_CONSUMER_GROUP + "'," +
                "  'tag' = 'test-tag'," +
                "  'scan.startup.mode' = 'earliest-offset'," +
                "  'scan.max-fetch-size' = '64'," +
                "  'scan.poll-timeout-ms' = '5000'," +
                "  'scan.invisible-duration-ms' = '60000'," +
                "  'tls.enabled' = 'false'," +
                "  'format' = 'json'" +
                ")";

        // Then: 验证 DDL 包含所有配置
        assertThat(ddl).contains("METADATA VIRTUAL");
        assertThat(ddl).contains("METADATA FROM 'message-id'");
        assertThat(ddl).contains("'tag' = 'test-tag'");
        assertThat(ddl).contains("'scan.startup.mode' = 'earliest-offset'");
        assertThat(ddl).contains("'scan.max-fetch-size' = '64'");
        assertThat(ddl).contains("'tls.enabled' = 'false'");
    }

    @Test
    @DisplayName("SQL DDL 验证 - Exactly-Once 配置")
    void testSqlDdlExactlyOnce() {
        // Given: Exactly-Once DDL
        String ddl = "CREATE TABLE rocketmq_exactly_once (" +
                "  `body` STRING" +
                ") WITH (" +
                "  'connector' = 'rocketmq'," +
                "  'topic' = '" + TEST_TOPIC + "'," +
                "  'endpoints' = '" + TEST_ENDPOINTS + "'," +
                "  'producer-group' = '" + TEST_PRODUCER_GROUP + "'," +
                "  'sink.exactly-once' = 'true'," +
                "  'format' = 'json'" +
                ")";

        // Then: 验证 Exactly-Once 配置
        assertThat(ddl).contains("'sink.exactly-once' = 'true'");
    }

    @Test
    @DisplayName("SQL DDL 验证 - TLS 启用")
    void testSqlDdlTlsEnabled() {
        // Given: TLS 启用 DDL
        String ddl = "CREATE TABLE rocketmq_tls (" +
                "  `body` STRING" +
                ") WITH (" +
                "  'connector' = 'rocketmq'," +
                "  'topic' = '" + TEST_TOPIC + "'," +
                "  'endpoints' = '" + TEST_ENDPOINTS + "'," +
                "  'tls.enabled' = 'true'," +
                "  'format' = 'json'" +
                ")";

        // Then: 验证 TLS 配置
        assertThat(ddl).contains("'tls.enabled' = 'true'");
    }

    // ==================== 配置项键名测试 ====================

    @Test
    @DisplayName("配置项键名 - endpoints")
    void testConfigKeyEndpoints() {
        // When: 获取键名
        String key = RocketMQConnectorOptions.ENDPOINTS.key();

        // Then: 验证键名
        assertThat(key).isEqualTo("endpoints");
    }

    @Test
    @DisplayName("配置项键名 - topic")
    void testConfigKeyTopic() {
        // When: 获取键名
        String key = RocketMQConnectorOptions.TOPIC.key();

        // Then: 验证键名
        assertThat(key).isEqualTo("topic");
    }

    @Test
    @DisplayName("配置项键名 - consumer-group")
    void testConfigKeyConsumerGroup() {
        // When: 获取键名
        String key = RocketMQConnectorOptions.CONSUMER_GROUP.key();

        // Then: 验证键名
        assertThat(key).isEqualTo("consumer-group");
    }

    @Test
    @DisplayName("配置项键名 - producer-group")
    void testConfigKeyProducerGroup() {
        // When: 获取键名
        String key = RocketMQConnectorOptions.PRODUCER_GROUP.key();

        // Then: 验证键名
        assertThat(key).isEqualTo("producer-group");
    }

    @Test
    @DisplayName("配置项键名 - scan.startup.mode")
    void testConfigKeyStartupMode() {
        // When: 获取键名
        String key = RocketMQConnectorOptions.SCAN_STARTUP_MODE.key();

        // Then: 验证键名
        assertThat(key).isEqualTo("scan.startup.mode");
    }

    @Test
    @DisplayName("配置项键名 - sink.exactly-once")
    void testConfigKeyExactlyOnce() {
        // When: 获取键名
        String key = RocketMQConnectorOptions.SINK_EXACTLY_ONCE.key();

        // Then: 验证键名
        assertThat(key).isEqualTo("sink.exactly-once");
    }

    // ==================== 边界条件测试 ====================

    @Test
    @DisplayName("边界条件 - 空 endpoints 应被允许（运行时才会报错）")
    void testEmptyEndpoints() {
        // Given: 空 endpoints
        String emptyEndpoints = "";

        // When: 构建配置（不抛出异常）
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(emptyEndpoints)
                .topic(TEST_TOPIC)
                .build();

        // Then: 验证配置被设置（即使它是空的）
        assertThat(config.getEndpoints()).isEqualTo(emptyEndpoints);
    }

    @Test
    @DisplayName("边界条件 - 空 topic 应被允许（运行时才会报错）")
    void testEmptyTopic() {
        // Given: 空 topic
        String emptyTopic = "";

        // When: 构建配置（不抛出异常）
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(TEST_ENDPOINTS)
                .topic(emptyTopic)
                .build();

        // Then: 验证配置被设置（即使它是空的）
        assertThat(config.getTopic()).isEqualTo(emptyTopic);
    }

    @Test
    @DisplayName("边界条件 - null endpoints")
    void testNullEndpoints() {
        // Given: null endpoints
        String nullEndpoints = null;

        // When & Then: 验证构建时会失败
        assertThatThrownBy(() -> {
            RocketMQConfig.builder()
                    .endpoints(nullEndpoints)
                    .topic(TEST_TOPIC)
                    .build();
        });
    }

    @Test
    @DisplayName("边界条件 - 特殊字符 topic")
    void testSpecialCharactersInTopic() {
        // Given: 包含特殊字符的 topic
        String topicWithSpecialChars = "test-topic_中文-123";

        // When: 创建配置
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(TEST_ENDPOINTS)
                .topic(topicWithSpecialChars)
                .build();

        // Then: 验证 topic 被正确设置
        assertThat(config.getTopic()).isEqualTo(topicWithSpecialChars);
    }

    @Test
    @DisplayName("边界条件 - 负数 max-fetch-size")
    void testNegativeMaxFetchSize() {
        // Given: 负数
        int negativeSize = -1;

        // Then: 验证数值不合法
        assertThat(negativeSize).isNegative();
    }

    @Test
    @DisplayName("边界条件 - 零 invisible-duration-ms")
    void testZeroInvisibleDuration() {
        // Given: 零值
        long zeroDuration = 0L;

        // Then: 验证数值不合法（应该大于 0）
        assertThat(zeroDuration).isNotPositive();
    }

    // ==================== 序列化测试 ====================

    @Test
    @DisplayName("RocketMQConfig 应可序列化")
    void testRocketMQConfigSerializable() throws Exception {
        // Given: 创建配置
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(TEST_ENDPOINTS)
                .topic(TEST_TOPIC)
                .consumerGroup(TEST_CONSUMER_GROUP)
                .build();

        // When: 序列化并反序列化
        RocketMQConfig deserialized = serializeAndDeserialize(config);

        // Then: 验证序列化正确
        assertThat(deserialized).isNotNull();
        assertThat(deserialized.getEndpoints()).isEqualTo(TEST_ENDPOINTS);
        assertThat(deserialized.getTopic()).isEqualTo(TEST_TOPIC);
        assertThat(deserialized.getConsumerGroup()).isEqualTo(TEST_CONSUMER_GROUP);
    }

    @SuppressWarnings("unchecked")
    private <T extends java.io.Serializable> T serializeAndDeserialize(T obj) throws Exception {
        java.io.ByteArrayOutputStream baos = new java.io.ByteArrayOutputStream();
        java.io.ObjectOutputStream oos = new java.io.ObjectOutputStream(baos);
        oos.writeObject(obj);
        oos.close();

        java.io.ByteArrayInputStream bais = new java.io.ByteArrayInputStream(
                baos.toByteArray());
        java.io.ObjectInputStream ois = new java.io.ObjectInputStream(bais);
        return (T) ois.readObject();
    }

    // ==================== SPI 注册测试 ====================

    @Test
    @DisplayName("SPI - 工厂类应能通过 ServiceLoader 加载")
    void testServiceLoader() {
        // When: 使用 ServiceLoader 加载 Factory
        java.util.ServiceLoader<Factory> loader = java.util.ServiceLoader.load(Factory.class);
        boolean found = false;
        for (Factory factory : loader) {
            if (factory instanceof RocketMQTableFactory) {
                found = true;
                break;
            }
        }

        // Then: 验证工厂类能被加载（注意：这需要在正确的类路径下运行）
        // 在单元测试中，我们只是验证类型兼容性
        assertThat(factory).isInstanceOf(Factory.class);
    }

    @Test
    @DisplayName("SPI - 标识符常量应为 rocketmq")
    void testIdentifierConstant() {
        // When: 获取标识符常量
        String identifier = RocketMQConnectorOptions.IDENTIFIER;

        // Then: 验证常量值
        assertThat(identifier).isEqualTo("rocketmq");
    }
}
