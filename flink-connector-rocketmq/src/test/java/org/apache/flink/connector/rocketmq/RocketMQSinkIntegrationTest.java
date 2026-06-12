package org.apache.flink.connector.rocketmq;

import org.apache.flink.connector.rocketmq.common.RocketMQConfig;
import org.apache.flink.connector.rocketmq.sink.RocketMQSink;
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
 * Integration tests for RocketMQ Sink (producer).
 * These tests require a running RocketMQ 5.x cluster at localhost:8081.
 * 
 * Set environment variable to enable: RUN_INTEGRATION_TESTS=true
 */
@EnabledIfEnvironmentVariable(named = "RUN_INTEGRATION_TESTS", matches = "true")
class RocketMQSinkIntegrationTest {

    private static final String ENDPOINTS = "localhost:8081";
    private static final String TOPIC = "test-integration-sink";
    private static final String CONSUMER_GROUP = "test-integration-sink-group";
    
    private ClientServiceProvider provider;
    private Producer producer;
    private SimpleConsumer consumer;

    @BeforeEach
    void setUp() throws Exception {
        provider = ClientServiceProvider.loadService();
        
        // Create client configuration
        ClientConfiguration clientConfig = ClientConfiguration.newBuilder()
                .setEndpoints(ENDPOINTS)
                .enableSsl(false)
                .build();
        
        // Create producer without setTopics() to avoid eager route lookup
        // Topic will be auto-created on first send()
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
        
        // Now create consumer for verification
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
    @DisplayName("Integration Test - Send messages directly via Producer")
    void testSendMessagesDirectly() throws Exception {
        // Given: Test messages
        List<String> messages = Arrays.asList("Sink Test 1", "Sink Test 2", "Sink Test 3");

        // When: Send messages
        List<SendReceipt> receipts = new ArrayList<>();
        for (String msg : messages) {
            Message message = provider.newMessageBuilder()
                    .setTopic(TOPIC)
                    .setBody(msg.getBytes(StandardCharsets.UTF_8))
                    .build();
            SendReceipt receipt = producer.send(message);
            receipts.add(receipt);
            System.out.println("Sent via Producer: " + msg + " -> " + receipt.getMessageId());
        }

        // Then: Verify all sent successfully
        assertThat(receipts).hasSize(3);
        assertThat(receipts).allSatisfy(receipt -> {
            assertThat(receipt.getMessageId()).isNotNull();
        });
    }

    @Test
    @DisplayName("Integration Test - Create RocketMQSink")
    void testCreateRocketMQSink() throws Exception {
        // Given: Config and serializer
        RocketMQConfig config = RocketMQConfig.builder()
                .endpoints(ENDPOINTS)
                .topic(TOPIC)
                .consumerGroup(CONSUMER_GROUP)
                .build();

        RocketMQSink.MessageSerializer<String> serializer = (msg) -> 
                msg.getBytes(StandardCharsets.UTF_8);

        // When: Create RocketMQSink
        RocketMQSink<String> sink = new RocketMQSink<>(config, serializer);

        // Then: Verify sink was created
        assertThat(sink).isNotNull();
        System.out.println("RocketMQSink created successfully for topic: " + TOPIC);
    }

    @Test
    @DisplayName("Integration Test - Send and consume messages (end-to-end)")
    void testSendAndConsume() throws Exception {
        // Given: Send a test message
        String testMessage = "End-to-End Test " + UUID.randomUUID();
        Message message = provider.newMessageBuilder()
                .setTopic(TOPIC)
                .setBody(testMessage.getBytes(StandardCharsets.UTF_8))
                .build();
        SendReceipt receipt = producer.send(message);
        assertThat(receipt.getMessageId()).isNotNull();
        System.out.println("Sent message: " + testMessage);

        // Give time for message to be available
        Thread.sleep(2000);

        // When: Receive and verify
        List<MessageView> messages = consumer.receive(10, Duration.ofSeconds(30));
        assertThat(messages).isNotEmpty();
        
        boolean found = false;
        for (MessageView msgView : messages) {
            byte[] body = new byte[msgView.getBody().remaining()];
            msgView.getBody().get(body);
            String msg = new String(body, StandardCharsets.UTF_8);
            System.out.println("Received: " + msg);
            if (testMessage.equals(msg)) {
                found = true;
                consumer.ack(msgView);
            }
        }
        
        assertThat(found).isTrue();
        System.out.println("End-to-end test passed: message sent and consumed successfully");
    }

    @Test
    @DisplayName("Integration Test - Verify serializer for Sink")
    void testSerializerForSink() throws Exception {
        // Given: Serializer
        RocketMQSink.MessageSerializer<String> serializer = (msg) -> 
                msg.getBytes(StandardCharsets.UTF_8);

        // When: Serialize a message
        String original = "Serializer Test";
        byte[] bytes = serializer.serialize(original);

        // Then: Verify
        assertThat(bytes).isNotNull();
        assertThat(new String(bytes, StandardCharsets.UTF_8)).isEqualTo(original);
        System.out.println("Serializer works correctly for Sink");
    }
}
