package com.tutorial.pulsar.advanced;

import org.apache.pulsar.client.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * Dead Letter Queue (DLQ) Example
 * 
 * This example demonstrates:
 * - Setting up dead letter topics
 * - Handling message processing failures
 * - Configuring retry policies
 * - Processing messages from DLQ
 */
public class DeadLetterQueueExample {
    private static final Logger logger = LoggerFactory.getLogger(DeadLetterQueueExample.class);
    
    private static final String PULSAR_SERVICE_URL = "pulsar://localhost:6650";
    private static final String MAIN_TOPIC = "persistent://public/default/orders-topic";
    private static final String DLQ_TOPIC = "persistent://public/default/orders-dlq";
    private static final String RETRY_TOPIC = "persistent://public/default/orders-retry";
    private static final String SUBSCRIPTION_NAME = "orders-processing";
    
    public static void main(String[] args) {
        DeadLetterQueueExample example = new DeadLetterQueueExample();
        
        if (args.length > 0 && "producer".equals(args[0])) {
            example.runProducer();
        } else if (args.length > 0 && "dlq-consumer".equals(args[0])) {
            example.runDLQConsumer();
        } else {
            example.runConsumerWithDLQ();
        }
    }
    
    public void runProducer() {
        logger.info("=== DLQ PRODUCER EXAMPLE ===");
        
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            try (Producer<byte[]> producer = client.newProducer()
                    .topic(MAIN_TOPIC)
                    .producerName("order-producer")
                    .create()) {
                
                logger.info("Created producer for orders");
                
                // Send mix of good and bad orders
                sendOrders(producer);
                
            } catch (PulsarClientException e) {
                logger.error("Error creating producer", e);
            }
            
        } catch (PulsarClientException e) {
            logger.error("Failed to create Pulsar client", e);
        }
    }
    
    public void runConsumerWithDLQ() {
        logger.info("=== DLQ CONSUMER EXAMPLE ===");
        
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            // Configure dead letter policy
            DeadLetterPolicy deadLetterPolicy = DeadLetterPolicy.builder()
                    .maxRedeliverCount(3)              // Try 3 times before sending to DLQ
                    .deadLetterTopic(DLQ_TOPIC)        // Dead letter topic
                    .retryLetterTopic(RETRY_TOPIC)     // Retry topic (optional)
                    .build();
            
            try (Consumer<byte[]> consumer = client.newConsumer()
                    .topic(MAIN_TOPIC)
                    .subscriptionName(SUBSCRIPTION_NAME)
                    .subscriptionType(SubscriptionType.Shared)
                    .consumerName("order-processor")
                    .deadLetterPolicy(deadLetterPolicy)
                    .ackTimeout(10, TimeUnit.SECONDS)   // Ack timeout
                    .subscribe()) {
                
                logger.info("Created consumer with DLQ policy: maxRedeliverCount=3, DLQ={}", DLQ_TOPIC);
                
                // Process orders with potential failures
                processOrdersWithRetry(consumer);
                
            } catch (PulsarClientException e) {
                logger.error("Error creating consumer", e);
            }
            
        } catch (PulsarClientException e) {
            logger.error("Failed to create Pulsar client", e);
        }
    }
    
    public void runDLQConsumer() {
        logger.info("=== DLQ CONSUMER (Processing Dead Letters) ===");
        
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            try (Consumer<byte[]> dlqConsumer = client.newConsumer()
                    .topic(DLQ_TOPIC)
                    .subscriptionName("dlq-processor")
                    .subscriptionType(SubscriptionType.Shared)
                    .consumerName("dlq-handler")
                    .subscribe()) {
                
                logger.info("Created DLQ consumer for topic: {}", DLQ_TOPIC);
                
                // Process messages from dead letter queue
                processDLQMessages(dlqConsumer);
                
            } catch (PulsarClientException e) {
                logger.error("Error creating DLQ consumer", e);
            }
            
        } catch (PulsarClientException e) {
            logger.error("Failed to create Pulsar client", e);
        }
    }
    
    private void sendOrders(Producer<byte[]> producer) {
        try {
            String[] orders = {
                "ORDER-001:valid:laptop:1500",
                "ORDER-002:invalid:phone:800",    // This will cause processing failure
                "ORDER-003:valid:tablet:600",
                "ORDER-004:error:mouse:25",       // This will cause processing failure
                "ORDER-005:valid:keyboard:75",
                "ORDER-006:corrupt:data",         // This will cause processing failure
                "ORDER-007:valid:monitor:300",
                "ORDER-008:timeout:server:2000",  // This will cause processing failure
                "ORDER-009:valid:chair:150",
                "ORDER-010:valid:desk:400"
            };
            
            for (String order : orders) {
                MessageId messageId = producer.send(order.getBytes());
                logger.info("Sent order: {} with MessageId: {}", order, messageId);
                Thread.sleep(500);
            }
            
            logger.info("All orders sent");
            
        } catch (PulsarClientException | InterruptedException e) {
            logger.error("Error sending orders", e);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }
    
    private void processOrdersWithRetry(Consumer<byte[]> consumer) {
        try {
            logger.info("Starting order processing with DLQ support...");
            
            int processedCount = 0;
            int failedCount = 0;
            long startTime = System.currentTimeMillis();
            
            // Process for 60 seconds or until 20 messages
            while (processedCount + failedCount < 20 && (System.currentTimeMillis() - startTime) < 60000) {
                try {
                    Message<byte[]> message = consumer.receive(5, TimeUnit.SECONDS);
                    
                    if (message != null) {
                        String orderData = new String(message.getData());
                        
                        logger.info("Processing order: {}", orderData);
                        
                        try {
                            // Simulate order processing
                            boolean success = processOrder(orderData);
                            
                            if (success) {
                                consumer.acknowledge(message);
                                processedCount++;
                                logger.info("✓ Order processed successfully: {}", orderData);
                            } else {
                                // Don't acknowledge - this will trigger retry
                                failedCount++;
                                logger.error("✗ Order processing failed: {}", orderData);
                                // Message will be redelivered up to maxRedeliverCount times
                            }
                            
                        } catch (Exception e) {
                            // Processing exception - don't acknowledge
                            failedCount++;
                            logger.error("✗ Exception processing order: {} - {}", orderData, e.getMessage());
                            // Message will be redelivered
                        }
                        
                    } else {
                        logger.debug("No message received within timeout");
                    }
                    
                } catch (PulsarClientException e) {
                    logger.error("Error receiving message", e);
                    break;
                }
            }
            
            logger.info("Order processing completed. Processed: {}, Failed: {}", processedCount, failedCount);
            
        } catch (Exception e) {
            logger.error("Error in order processing", e);
        }
    }
    
    private boolean processOrder(String orderData) throws Exception {
        // Simulate different order processing scenarios
        if (orderData.contains("invalid")) {
            throw new IllegalArgumentException("Invalid order format");
        } else if (orderData.contains("error")) {
            throw new RuntimeException("Processing error occurred");
        } else if (orderData.contains("corrupt")) {
            throw new Exception("Corrupted order data");
        } else if (orderData.contains("timeout")) {
            // Simulate timeout - take longer than ack timeout
            Thread.sleep(15000);
            return true;
        } else if (orderData.contains("valid")) {
            // Simulate successful processing
            Thread.sleep(100);
            return true;
        }
        
        return false;
    }
    
    private void processDLQMessages(Consumer<byte[]> dlqConsumer) {
        try {
            logger.info("Starting DLQ message processing...");
            
            int dlqCount = 0;
            long startTime = System.currentTimeMillis();
            
            // Process DLQ for 30 seconds or until 10 messages
            while (dlqCount < 10 && (System.currentTimeMillis() - startTime) < 30000) {
                try {
                    Message<byte[]> message = dlqConsumer.receive(5, TimeUnit.SECONDS);
                    
                    if (message != null) {
                        dlqCount++;
                        String orderData = new String(message.getData());
                        
                        logger.info("=== DLQ Message #{} ===", dlqCount);
                        logger.info("Dead letter order: {}", orderData);
                        logger.info("Original MessageId: {}", message.getMessageId());
                        logger.info("Redelivery count: {}", message.getRedeliveryCount());
                        
                        // Handle dead letter - could be:
                        // 1. Manual correction and reprocessing
                        // 2. Logging for investigation
                        // 3. Alerting administrators
                        // 4. Moving to another system
                        
                        handleDeadLetter(orderData);
                        
                        // Acknowledge the DLQ message
                        dlqConsumer.acknowledge(message);
                        logger.info("DLQ message #{} handled and acknowledged\n", dlqCount);
                        
                    } else {
                        logger.debug("No DLQ message received within timeout");
                    }
                    
                } catch (PulsarClientException e) {
                    logger.error("Error receiving DLQ message", e);
                    break;
                }
            }
            
            logger.info("DLQ processing completed. Handled {} dead letters", dlqCount);
            
        } catch (Exception e) {
            logger.error("Error in DLQ processing", e);
        }
    }
    
    private void handleDeadLetter(String orderData) {
        // Simulate dead letter handling strategies
        logger.info("Handling dead letter order: {}", orderData);
        
        if (orderData.contains("invalid")) {
            logger.warn("Invalid order format - sending alert to operations team");
        } else if (orderData.contains("error")) {
            logger.warn("Processing error - logging for investigation");
        } else if (orderData.contains("corrupt")) {
            logger.error("Corrupted data - escalating to data team");
        } else if (orderData.contains("timeout")) {
            logger.info("Timeout issue - could retry with longer timeout");
        }
        
        // Could implement:
        // - Save to database for manual review
        // - Send to monitoring/alerting system
        // - Forward to different processing pipeline
        // - Generate metrics for failure analysis
    }
}




