package org.apache.flink.connector.rocketmq;

import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.rocketmq.client.apis.*;
import org.apache.rocketmq.client.apis.producer.*;
import org.apache.rocketmq.client.apis.message.*;
import org.apache.rocketmq.client.apis.consumer.*;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

/**
 * Integration tests for RocketMQ Source (consumer).
 * These tests require a running RocketMQ 5.x cluster at localhost:8081.
 * 
 * Set environment variable to enable: RUN_INTEGRATION_TESTS=true
 */
@EnabledIfEnvironmentVariable(named = "RUN_INTEGRATION_TESTS", matches = "true")
class RocketMQSourceIntegrationTest {

    private static final String ENDPOINTS = "localhost:8081";
    private static final String TOPIC = "test-integration-source";
    private static final String CONSUMER_GROUP = "test-integration-group";
    
    private ClientServiceProvider provider;
    private Producer producer;
    private SimpleConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        provider = ClientServiceProvider.loadService();
        
        // Create producer without setTopics() to avoid eager route lookup
        // Topic will be auto-created on first send()
        ClientConfiguration clientConfig = ClientConfiguration.newBuilder()
                .setEndpoints(ENDPOINTS)
                .enableSsl(false)
                .build();
        
        producer = provider.newProducerBuilder()
                .setClientConfiguration(clientConfig)
                .build();
        
        // Send a dummy message to trigger topic auto-creation
        Message dummyMessage = provider.newMessageBuilder()
                .setTopic(TOPIC)
                .setBody("dummy".getBytes(StandardCharsets.UTF_8))
                .build();
        producer.send(dummyMessage);
        System.out.println("Topic auto-created: " + TOPIC);
        
        // Now create consumer (topic should exist now)
        consumer = provider.newSimpleConsumerBuilder()
                .setClientConfiguration(clientConfig)
                .setConsumerGroup(CONSUMER_GROUP)
                .setAwaitDuration(Duration.ofSeconds(3))
                .setSubscriptionExpressions(Collections.singletonMap(
                        TOPIC, new FilterExpression("*")))
                .build();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (producer != null) {
            producer.close();
        }
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    @DisplayName("Integration Test - Send messages to topic")
    void testSendMessages() throws Exception {
        // Given: Test messages
        List<String> messages = Arrays.asList("Hello", "World", "Flink", "RocketMQ");

        // When: Send messages
        List<SendReceipt> receipts = new ArrayList<>();
        for (String msg : messages) {
            Message message = provider.newMessageBuilder()
                    .setTopic(TOPIC)
                    .setBody(msg.getBytes(StandardCharsets.UTF_8))
                    .build();
            SendReceipt receipt = producer.send(message);
            receipts.add(receipt);
            System.out.println("Sent: " + msg + " -> " + receipt.getMessageId());
        }

        // Then: Verify all sent successfully
        assertThat(receipts).hasSize(4);
        assertThat(receipts).allSatisfy(receipt -> {
            assertThat(receipt.getMessageId()).isNotNull();
        });
    }

    @Test
    @DisplayName("Integration Test - Consume messages using SimpleConsumer")
    void testConsumeMessages() throws Exception {
        // Given: Send a test message first
        String testMessage = "Integration Test Message " + UUID.randomUUID();
        Message message = provider.newMessageBuilder()
                .setTopic(TOPIC)
                .setBody(testMessage.getBytes(StandardCharsets.UTF_8))
                .build();
        SendReceipt receipt = producer.send(message);
        assertThat(receipt.getMessageId()).isNotNull();
        System.out.println("Sent test message: " + testMessage);

        // Give some time for the message to be available
        Thread.sleep(2000);

        // When: Receive messages
        List<MessageView> messages = consumer.receive(10, Duration.ofSeconds(30));
        
        // Then: Verify we received at least one message
        assertThat(messages).isNotEmpty();
        
        // Find our test message
        boolean found = false;
        for (MessageView msgView : messages) {
            byte[] body = new byte[msgView.getBody().remaining()];
            msgView.getBody().get(body);
            String msg = new String(body, StandardCharsets.UTF_8);
            System.out.println("Received: " + msg);
            if (testMessage.equals(msg)) {
                found = true;
                // Acknowledge the message
                consumer.ack(msgView);
            }
        }
        
        assertThat(found).isTrue();
        System.out.println("Successfully consumed and acknowledged test message");
    }

    @Test
    @DisplayName("Integration Test - Create RocketMQConfig for Source")
    void testCreateSourceConfig() {
        // Given: Config for source
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(ENDPOINTS)
                .topic(TOPIC)
                .consumerGroup(CONSUMER_GROUP)
                .tag("*")
                .invisibleDurationMs(30000L)
                .pollTimeoutMs(3000L)
                .maxFetchBatchSize(32)
                .offsetResetStrategy(RocketMQConfig.OffsetResetStrategy.LATEST)
                .build();

        // Then: Verify config
        assertThat(config.getEndpoints()).isEqualTo(ENDPOINTS);
        assertThat(config.getTopic()).isEqualTo(TOPIC);
        assertThat(config.getConsumerGroup()).isEqualTo(CONSUMER_GROUP);
        assertThat(config.getInvisibleDurationMs()).isEqualTo(30000L);
        
        System.out.println("Source configuration created successfully");
    }
}
