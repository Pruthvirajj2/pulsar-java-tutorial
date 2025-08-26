package com.tutorial.pulsar.consumer;

import org.apache.pulsar.client.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * Simple Pulsar Consumer Example
 * 
 * This example demonstrates:
 * - Creating a Pulsar consumer
 * - Subscribing to a topic with different subscription types
 * - Receiving and acknowledging messages
 * - Handling different message scenarios
 */
public class SimpleConsumer {
    private static final Logger logger = LoggerFactory.getLogger(SimpleConsumer.class);
    
    private static final String PULSAR_SERVICE_URL = "pulsar://localhost:6650";
    private static final String TOPIC_NAME = "persistent://public/default/tutorial-topic";
    private static final String SUBSCRIPTION_NAME = "tutorial-subscription";
    
    public static void main(String[] args) {
        SimpleConsumer consumer = new SimpleConsumer();
        consumer.runExample();
    }
    
    public void runExample() {
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            logger.info("Connected to Pulsar at: {}", PULSAR_SERVICE_URL);
            
            // Create consumer with Exclusive subscription (default)
            try (Consumer<byte[]> consumer = client.newConsumer()
                    .topic(TOPIC_NAME)
                    .subscriptionName(SUBSCRIPTION_NAME)
                    .subscriptionType(SubscriptionType.Exclusive)
                    .consumerName("simple-consumer")
                    .subscribe()) {
                
                logger.info("Created consumer for topic: {} with subscription: {}", 
                           TOPIC_NAME, SUBSCRIPTION_NAME);
                
                // Consume messages
                consumeMessages(consumer);
                
            } catch (PulsarClientException e) {
                logger.error("Failed to create consumer", e);
            }
            
        } catch (PulsarClientException e) {
            logger.error("Failed to create Pulsar client", e);
        }
    }
    
    private void consumeMessages(Consumer<byte[]> consumer) {
        try {
            logger.info("Starting to consume messages. Press Ctrl+C to stop...");
            
            int messageCount = 0;
            long startTime = System.currentTimeMillis();
            
            // Consume messages for 30 seconds or until 20 messages received
            while (messageCount < 20 && (System.currentTimeMillis() - startTime) < 30000) {
                try {
                    // Receive message with timeout
                    Message<byte[]> message = consumer.receive(5, TimeUnit.SECONDS);
                    
                    if (message != null) {
                        messageCount++;
                        processMessage(message, messageCount);
                        
                        // Acknowledge the message
                        consumer.acknowledge(message);
                        logger.info("Message #{} acknowledged successfully", messageCount);
                        
                    } else {
                        logger.info("No message received within timeout, continuing...");
                    }
                    
                } catch (PulsarClientException e) {
                    logger.error("Error receiving message", e);
                    break;
                }
            }
            
            logger.info("Finished consuming. Total messages processed: {}", messageCount);
            
        } catch (Exception e) {
            logger.error("Error in message consumption", e);
        }
    }
    
    private void processMessage(Message<byte[]> message, int messageNumber) {
        // Extract message content
        String content = new String(message.getData());
        
        // Extract message metadata
        MessageId messageId = message.getMessageId();
        long publishTime = message.getPublishTime();
        String producerName = message.getProducerName();
        
        logger.info("=== Message #{} ===", messageNumber);
        logger.info("Content: {}", content);
        logger.info("Message ID: {}", messageId);
        logger.info("Producer: {}", producerName);
        logger.info("Publish Time: {}", new java.util.Date(publishTime));
        
        // Process message properties if any
        if (message.getProperties() != null && !message.getProperties().isEmpty()) {
            logger.info("Properties:");
            message.getProperties().forEach((key, value) -> 
                logger.info("  {}: {}", key, value));
        }
        
        // Check if message has key
        if (message.hasKey()) {
            logger.info("Message Key: {}", message.getKey());
        }
        
        // Simulate message processing
        simulateProcessing(content);
        
        logger.info("=== End Message #{} ===\n", messageNumber);
    }
    
    private void simulateProcessing(String content) {
        try {
            // Simulate some processing time
            Thread.sleep(100);
            
            // Simulate different processing scenarios
            if (content.contains("error")) {
                logger.warn("Detected error content, handling specially");
            } else if (content.contains("priority")) {
                logger.info("High priority message, processing immediately");
            } else {
                logger.debug("Standard message processing completed");
            }
            
        } catch (InterruptedException e) {
            logger.error("Processing interrupted", e);
            Thread.currentThread().interrupt();
        }
    }
}




