package com.tutorial.pulsar.consumer;

import org.apache.pulsar.client.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * Subscription Types Demo
 * 
 * This example demonstrates different Pulsar subscription types:
 * - Exclusive: Only one consumer can be active
 * - Shared: Multiple consumers share messages round-robin
 * - Failover: One active consumer, others are backups
 * - Key_Shared: Messages with same key go to same consumer
 */
public class SubscriptionTypesDemo {
    private static final Logger logger = LoggerFactory.getLogger(SubscriptionTypesDemo.class);
    
    private static final String PULSAR_SERVICE_URL = "pulsar://localhost:6650";
    private static final String TOPIC_NAME = "persistent://public/default/subscription-demo-topic";
    
    public static void main(String[] args) {
        if (args.length == 0) {
            logger.info("Usage: java SubscriptionTypesDemo <subscription-type>");
            logger.info("Available types: exclusive, shared, failover, key_shared");
            return;
        }
        
        String subscriptionType = args[0].toLowerCase();
        SubscriptionTypesDemo demo = new SubscriptionTypesDemo();
        
        switch (subscriptionType) {
            case "exclusive":
                demo.runExclusiveConsumer();
                break;
            case "shared":
                demo.runSharedConsumer();
                break;
            case "failover":
                demo.runFailoverConsumer();
                break;
            case "key_shared":
                demo.runKeySharedConsumer();
                break;
            default:
                logger.error("Unknown subscription type: {}", subscriptionType);
                break;
        }
    }
    
    /**
     * Exclusive Subscription: Only one consumer can be active at a time
     * Best for: Ordered message processing
     */
    public void runExclusiveConsumer() {
        logger.info("=== EXCLUSIVE SUBSCRIPTION DEMO ===");
        logger.info("Only ONE consumer can be active. If another consumer tries to subscribe, it will fail.");
        
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            try (Consumer<byte[]> consumer = client.newConsumer()
                    .topic(TOPIC_NAME)
                    .subscriptionName("exclusive-subscription")
                    .subscriptionType(SubscriptionType.Exclusive)
                    .consumerName("exclusive-consumer-1")
                    .subscribe()) {
                
                logger.info("Exclusive consumer created successfully");
                consumeMessages(consumer, "Exclusive");
                
            }
        } catch (PulsarClientException e) {
            logger.error("Error in exclusive consumer", e);
        }
    }
    
    /**
     * Shared Subscription: Multiple consumers share messages in round-robin fashion
     * Best for: Parallel processing without ordering requirements
     */
    public void runSharedConsumer() {
        logger.info("=== SHARED SUBSCRIPTION DEMO ===");
        logger.info("Multiple consumers can share messages. Run multiple instances to see load balancing.");
        
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            String consumerName = "shared-consumer-" + System.currentTimeMillis();
            
            try (Consumer<byte[]> consumer = client.newConsumer()
                    .topic(TOPIC_NAME)
                    .subscriptionName("shared-subscription")
                    .subscriptionType(SubscriptionType.Shared)
                    .consumerName(consumerName)
                    .subscribe()) {
                
                logger.info("Shared consumer '{}' created successfully", consumerName);
                consumeMessages(consumer, "Shared");
                
            }
        } catch (PulsarClientException e) {
            logger.error("Error in shared consumer", e);
        }
    }
    
    /**
     * Failover Subscription: One active consumer, others are standby
     * Best for: High availability with ordered processing
     */
    public void runFailoverConsumer() {
        logger.info("=== FAILOVER SUBSCRIPTION DEMO ===");
        logger.info("Primary consumer is active. If it fails, backup takes over.");
        
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            String consumerName = "failover-consumer-" + System.currentTimeMillis();
            
            try (Consumer<byte[]> consumer = client.newConsumer()
                    .topic(TOPIC_NAME)
                    .subscriptionName("failover-subscription")
                    .subscriptionType(SubscriptionType.Failover)
                    .consumerName(consumerName)
                    .subscribe()) {
                
                logger.info("Failover consumer '{}' created successfully", consumerName);
                consumeMessages(consumer, "Failover");
                
            }
        } catch (PulsarClientException e) {
            logger.error("Error in failover consumer", e);
        }
    }
    
    /**
     * Key_Shared Subscription: Messages with the same key go to the same consumer
     * Best for: Partitioned processing while maintaining key-based ordering
     */
    public void runKeySharedConsumer() {
        logger.info("=== KEY_SHARED SUBSCRIPTION DEMO ===");
        logger.info("Messages with same key always go to same consumer instance.");
        
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            String consumerName = "key-shared-consumer-" + System.currentTimeMillis();
            
            try (Consumer<byte[]> consumer = client.newConsumer()
                    .topic(TOPIC_NAME)
                    .subscriptionName("key-shared-subscription")
                    .subscriptionType(SubscriptionType.Key_Shared)
                    .consumerName(consumerName)
                    .subscribe()) {
                
                logger.info("Key_Shared consumer '{}' created successfully", consumerName);
                consumeMessages(consumer, "Key_Shared");
                
            }
        } catch (PulsarClientException e) {
            logger.error("Error in key_shared consumer", e);
        }
    }
    
    private void consumeMessages(Consumer<byte[]> consumer, String subscriptionTypeName) {
        try {
            logger.info("Starting to consume messages with {} subscription...", subscriptionTypeName);
            
            int messageCount = 0;
            long startTime = System.currentTimeMillis();
            
            // Consume for 60 seconds or until 15 messages
            while (messageCount < 15 && (System.currentTimeMillis() - startTime) < 60000) {
                try {
                    Message<byte[]> message = consumer.receive(3, TimeUnit.SECONDS);
                    
                    if (message != null) {
                        messageCount++;
                        String content = new String(message.getData());
                        
                        logger.info("[{}] Received message #{}: '{}' (MessageId: {})", 
                                   subscriptionTypeName, messageCount, content, message.getMessageId());
                        
                        // Show message key if present (important for Key_Shared)
                        if (message.hasKey()) {
                            logger.info("[{}] Message key: {}", subscriptionTypeName, message.getKey());
                        }
                        
                        // Simulate processing
                        Thread.sleep(500);
                        
                        // Acknowledge the message
                        consumer.acknowledge(message);
                        logger.info("[{}] Message #{} acknowledged", subscriptionTypeName, messageCount);
                        
                    } else {
                        logger.debug("[{}] No message received within timeout", subscriptionTypeName);
                    }
                    
                } catch (PulsarClientException e) {
                    logger.error("Error receiving message", e);
                    break;
                }
            }
            
            logger.info("[{}] Finished consuming. Total messages: {}", subscriptionTypeName, messageCount);
            
        } catch (InterruptedException e) {
            logger.error("Consumer interrupted", e);
            Thread.currentThread().interrupt();
        }
    }
}




