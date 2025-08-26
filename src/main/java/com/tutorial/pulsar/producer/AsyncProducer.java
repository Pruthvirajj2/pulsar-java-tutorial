package com.tutorial.pulsar.producer;

import org.apache.pulsar.client.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Asynchronous Pulsar Producer Example
 * 
 * This example demonstrates:
 * - Sending messages asynchronously for better throughput
 * - Handling success/failure callbacks
 * - Managing concurrent operations
 * - Using CompletableFuture for async processing
 */
public class AsyncProducer {
    private static final Logger logger = LoggerFactory.getLogger(AsyncProducer.class);
    
    private static final String PULSAR_SERVICE_URL = "pulsar://localhost:6650";
    private static final String TOPIC_NAME = "persistent://public/default/async-topic";
    
    public static void main(String[] args) {
        AsyncProducer producer = new AsyncProducer();
        producer.runExample();
    }
    
    public void runExample() {
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            logger.info("Connected to Pulsar at: {}", PULSAR_SERVICE_URL);
            
            try (Producer<byte[]> producer = client.newProducer()
                    .topic(TOPIC_NAME)
                    .producerName("async-producer")
                    .sendTimeout(30, TimeUnit.SECONDS)
                    .enableBatching(true)  // Enable batching for better performance
                    .batchingMaxMessages(10)
                    .batchingMaxPublishDelay(1, TimeUnit.SECONDS)
                    .create()) {
                
                logger.info("Created async producer for topic: {}", TOPIC_NAME);
                
                // Send messages asynchronously
                sendAsyncMessages(producer);
                
                // Wait a bit for async operations to complete
                Thread.sleep(5000);
                
            } catch (PulsarClientException | InterruptedException e) {
                logger.error("Error in producer operations", e);
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
            }
            
        } catch (PulsarClientException e) {
            logger.error("Failed to create Pulsar client", e);
        }
    }
    
    private void sendAsyncMessages(Producer<byte[]> producer) {
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        
        // Send 20 messages asynchronously
        for (int i = 1; i <= 20; i++) {
            String message = String.format("Async message #%d", i);
            
            // Send message asynchronously and handle the result
            CompletableFuture<MessageId> future = producer.sendAsync(message.getBytes());
            
            future.whenComplete((messageId, throwable) -> {
                if (throwable == null) {
                    // Success
                    int count = successCount.incrementAndGet();
                    logger.info("✓ Successfully sent async message: '{}' with MessageId: {} (Success count: {})", 
                               message, messageId, count);
                } else {
                    // Failure
                    int count = failureCount.incrementAndGet();
                    logger.error("✗ Failed to send async message: '{}' (Failure count: {})", 
                                message, count, throwable);
                }
            });
        }
        
        // Send messages with different callbacks
        sendWithCustomCallbacks(producer);
        
        logger.info("Initiated sending of async messages. Total success: {}, Total failures: {}", 
                   successCount.get(), failureCount.get());
    }
    
    private void sendWithCustomCallbacks(Producer<byte[]> producer) {
        // Example 1: Chain multiple async operations
        String message1 = "Chained async message";
        producer.sendAsync(message1.getBytes())
                .thenCompose(messageId -> {
                    logger.info("First message sent: {}", messageId);
                    // Send a follow-up message
                    return producer.sendAsync("Follow-up message".getBytes());
                })
                .thenAccept(messageId -> {
                    logger.info("Follow-up message sent: {}", messageId);
                })
                .exceptionally(throwable -> {
                    logger.error("Failed in chained operations", throwable);
                    return null;
                });
        
        // Example 2: Parallel async sends with CompletableFuture.allOf
        CompletableFuture<MessageId>[] futures = new CompletableFuture[5];
        for (int i = 0; i < 5; i++) {
            String msg = "Parallel message " + (i + 1);
            futures[i] = producer.sendAsync(msg.getBytes());
        }
        
        // Wait for all parallel sends to complete
        CompletableFuture.allOf(futures)
                .thenRun(() -> {
                    logger.info("All parallel messages sent successfully!");
                })
                .exceptionally(throwable -> {
                    logger.error("Some parallel messages failed", throwable);
                    return null;
                });
    }
}




