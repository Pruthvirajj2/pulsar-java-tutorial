package com.tutorial.pulsar.producer;

import org.apache.pulsar.client.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * Simple Pulsar Producer Example
 * 
 * This example demonstrates:
 * - Creating a Pulsar client
 * - Creating a producer for a topic
 * - Sending synchronous messages
 * - Proper resource cleanup
 */
public class SimpleProducer {
    private static final Logger logger = LoggerFactory.getLogger(SimpleProducer.class);
    
    // Pulsar configuration
    private static final String PULSAR_SERVICE_URL = "pulsar://localhost:6650";
    private static final String TOPIC_NAME = "persistent://public/default/tutorial-topic";
    
    public static void main(String[] args) {
        SimpleProducer producer = new SimpleProducer();
        producer.runExample();
    }
    
    public void runExample() {
        // Create Pulsar client
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            logger.info("Connected to Pulsar at: {}", PULSAR_SERVICE_URL);
            
            // Create producer
            try (Producer<byte[]> producer = client.newProducer()
                    .topic(TOPIC_NAME)
                    .producerName("simple-producer")
                    .sendTimeout(30, TimeUnit.SECONDS)
                    .create()) {
                
                logger.info("Created producer for topic: {}", TOPIC_NAME);
                
                // Send messages
                sendMessages(producer);
                
            } catch (PulsarClientException e) {
                logger.error("Failed to create producer", e);
            }
            
        } catch (PulsarClientException e) {
            logger.error("Failed to create Pulsar client", e);
        }
    }
    
    private void sendMessages(Producer<byte[]> producer) {
        try {
            // Send 10 simple messages
            for (int i = 1; i <= 10; i++) {
                String message = String.format("Hello Pulsar! Message #%d from SimpleProducer", i);
                
                // Send message synchronously
                MessageId messageId = producer.send(message.getBytes());
                
                logger.info("Successfully sent message #{}: '{}' with MessageId: {}", 
                           i, message, messageId);
                
                // Small delay between messages for demonstration
                Thread.sleep(1000);
            }
            
            // Send a message with properties (metadata)
            sendMessageWithProperties(producer);
            
        } catch (PulsarClientException e) {
            logger.error("Failed to send message", e);
        } catch (InterruptedException e) {
            logger.error("Thread interrupted", e);
            Thread.currentThread().interrupt();
        }
    }
    
    private void sendMessageWithProperties(Producer<byte[]> producer) throws PulsarClientException {
        String message = "Message with custom properties";
        
        // Create message with properties
        MessageId messageId = producer.newMessage()
                .value(message.getBytes())
                .property("sender", "SimpleProducer")
                .property("priority", "high")
                .property("timestamp", String.valueOf(System.currentTimeMillis()))
                .send();
        
        logger.info("Sent message with properties: '{}' with MessageId: {}", message, messageId);
    }
}




