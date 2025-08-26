package com.tutorial.pulsar.advanced;

import org.apache.pulsar.client.api.*;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.client.api.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * Schema Example
 * 
 * This example demonstrates:
 * - Using typed schemas with Pulsar
 * - JSON schema for POJOs
 * - Type-safe message production and consumption
 * - Schema evolution capabilities
 */
public class SchemaExample {
    private static final Logger logger = LoggerFactory.getLogger(SchemaExample.class);
    
    private static final String PULSAR_SERVICE_URL = "pulsar://localhost:6650";
    private static final String TOPIC_NAME = "persistent://public/default/user-events";
    private static final String SUBSCRIPTION_NAME = "user-events-subscription";
    
    public static void main(String[] args) {
        SchemaExample example = new SchemaExample();
        
        // Run producer and consumer in sequence
        example.runProducer();
        example.runConsumer();
    }
    
    public void runProducer() {
        logger.info("=== SCHEMA PRODUCER EXAMPLE ===");
        
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            // Create producer with JSON schema for User objects
            try (Producer<User> producer = client.newProducer(Schema.JSON(User.class))
                    .topic(TOPIC_NAME)
                    .producerName("user-producer")
                    .create()) {
                
                logger.info("Created producer with JSON schema for User class");
                
                // Send typed messages
                sendUserMessages(producer);
                
            } catch (PulsarClientException e) {
                logger.error("Error creating schema producer", e);
            }
            
        } catch (PulsarClientException e) {
            logger.error("Failed to create Pulsar client", e);
        }
    }
    
    public void runConsumer() {
        logger.info("=== SCHEMA CONSUMER EXAMPLE ===");
        
        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl(PULSAR_SERVICE_URL)
                .build()) {
            
            // Create consumer with JSON schema for User objects
            try (Consumer<User> consumer = client.newConsumer(Schema.JSON(User.class))
                    .topic(TOPIC_NAME)
                    .subscriptionName(SUBSCRIPTION_NAME)
                    .subscriptionType(SubscriptionType.Shared)
                    .consumerName("user-consumer")
                    .subscribe()) {
                
                logger.info("Created consumer with JSON schema for User class");
                
                // Consume typed messages
                consumeUserMessages(consumer);
                
            } catch (PulsarClientException e) {
                logger.error("Error creating schema consumer", e);
            }
            
        } catch (PulsarClientException e) {
            logger.error("Failed to create Pulsar client", e);
        }
    }
    
    private void sendUserMessages(Producer<User> producer) {
        try {
            // Create sample users
            User[] users = {
                new User("1", "Alice Johnson", "alice@example.com", 28),
                new User("2", "Bob Smith", "bob@example.com", 35),
                new User("3", "Carol Davis", "carol@example.com", 42),
                new User("4", "David Wilson", "david@example.com", 31),
                new User("5", "Eve Brown", "eve@example.com", 26)
            };
            
            for (User user : users) {
                // Send typed message with key for partitioning
                MessageId messageId = producer.newMessage()
                        .key(user.getId())  // Use user ID as message key
                        .value(user)        // Type-safe: User object
                        .property("userType", "standard")
                        .property("source", "schema-example")
                        .send();
                
                logger.info("Sent user: {} with MessageId: {}", user, messageId);
                
                Thread.sleep(1000);
            }
            
            logger.info("All user messages sent successfully");
            
        } catch (PulsarClientException | InterruptedException e) {
            logger.error("Error sending user messages", e);
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
    }
    
    private void consumeUserMessages(Consumer<User> consumer) {
        try {
            logger.info("Starting to consume User messages...");
            
            int messageCount = 0;
            long startTime = System.currentTimeMillis();
            
            // Consume for 30 seconds or until 10 messages
            while (messageCount < 10 && (System.currentTimeMillis() - startTime) < 30000) {
                try {
                    Message<User> message = consumer.receive(5, TimeUnit.SECONDS);
                    
                    if (message != null) {
                        messageCount++;
                        
                        // Type-safe access to User object
                        User user = message.getValue();
                        
                        logger.info("=== Received User Message #{} ===", messageCount);
                        logger.info("User: {}", user);
                        logger.info("Message Key: {}", message.getKey());
                        logger.info("Message ID: {}", message.getMessageId());
                        
                        // Access message properties
                        if (message.getProperties() != null && !message.getProperties().isEmpty()) {
                            logger.info("Properties:");
                            message.getProperties().forEach((key, value) -> 
                                logger.info("  {}: {}", key, value));
                        }
                        
                        // Process the user data
                        processUser(user);
                        
                        // Acknowledge the message
                        consumer.acknowledge(message);
                        logger.info("User message #{} acknowledged\n", messageCount);
                        
                    } else {
                        logger.debug("No message received within timeout");
                    }
                    
                } catch (PulsarClientException e) {
                    logger.error("Error receiving message", e);
                    break;
                }
            }
            
            logger.info("Finished consuming user messages. Total processed: {}", messageCount);
            
        } catch (Exception e) {
            logger.error("Error in user message consumption", e);
        }
    }
    
    private void processUser(User user) {
        // Simulate business logic processing
        try {
            logger.debug("Processing user: {}", user.getName());
            
            // Example business logic
            if (user.getAge() < 18) {
                logger.warn("Minor user detected: {}", user.getName());
            } else if (user.getAge() > 65) {
                logger.info("Senior user: {}", user.getName());
            }
            
            // Validate email
            if (user.getEmail() != null && user.getEmail().contains("@")) {
                logger.debug("Valid email for user: {}", user.getName());
            } else {
                logger.warn("Invalid email for user: {}", user.getName());
            }
            
            Thread.sleep(100); // Simulate processing time
            
        } catch (InterruptedException e) {
            logger.error("User processing interrupted", e);
            Thread.currentThread().interrupt();
        }
    }
}
