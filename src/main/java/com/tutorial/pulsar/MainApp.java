package com.tutorial.pulsar;

import com.tutorial.pulsar.advanced.DeadLetterQueueExample;
import com.tutorial.pulsar.advanced.SchemaExample;
import com.tutorial.pulsar.consumer.SimpleConsumer;
import com.tutorial.pulsar.consumer.SubscriptionTypesDemo;
import com.tutorial.pulsar.producer.AsyncProducer;
import com.tutorial.pulsar.producer.SimpleProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Scanner;

/**
 * Main Application Runner for Pulsar Tutorial
 * 
 * Interactive menu to run different Pulsar examples:
 * 1. Basic Producer/Consumer
 * 2. Async Producer
 * 3. Subscription Types Demo
 * 4. Schema Example
 * 5. Dead Letter Queue Example
 */
public class MainApp {
    private static final Logger logger = LoggerFactory.getLogger(MainApp.class);
    
    public static void main(String[] args) {
        MainApp app = new MainApp();
        
        if (args.length > 0) {
            // Run specific example based on command line argument
            app.runExample(args[0]);
        } else {
            // Interactive mode
            app.runInteractiveMode();
        }
    }
    
    public void runInteractiveMode() {
        Scanner scanner = new Scanner(System.in);
        
        logger.info("=== Apache Pulsar Java Tutorial ===");
        logger.info("Welcome to the interactive Pulsar learning experience!");
        logger.info("");
        
        while (true) {
            printMenu();
            System.out.print("Enter your choice (1-7): ");
            
            try {
                int choice = scanner.nextInt();
                
                if (choice == 7) {
                    logger.info("Thanks for learning Pulsar! Goodbye!");
                    break;
                }
                
                runExampleByChoice(choice);
                
                System.out.println("\nPress Enter to continue...");
                scanner.nextLine(); // consume newline
                scanner.nextLine(); // wait for user input
                
            } catch (Exception e) {
                logger.error("Invalid input. Please enter a number between 1-7.");
                scanner.nextLine(); // consume invalid input
            }
        }
        
        scanner.close();
    }
    
    public void runExample(String exampleName) {
        switch (exampleName.toLowerCase()) {
            case "simple-producer":
                new SimpleProducer().runExample();
                break;
            case "simple-consumer":
                new SimpleConsumer().runExample();
                break;
            case "async-producer":
                new AsyncProducer().runExample();
                break;
            case "subscription-demo":
                logger.info("Usage: java MainApp subscription-demo <type>");
                logger.info("Types: exclusive, shared, failover, key_shared");
                break;
            case "schema":
                new SchemaExample().runProducer();
                new SchemaExample().runConsumer();
                break;
            case "dlq":
                new DeadLetterQueueExample().runConsumerWithDLQ();
                break;
            default:
                logger.error("Unknown example: {}", exampleName);
                printUsage();
                break;
        }
    }
    
    private void printMenu() {
        System.out.println("\n" + "=".repeat(50));
        System.out.println("         PULSAR TUTORIAL MENU");
        System.out.println("=".repeat(50));
        System.out.println("1. Simple Producer & Consumer");
        System.out.println("2. Async Producer");
        System.out.println("3. Subscription Types Demo");
        System.out.println("4. Schema Example (JSON)");
        System.out.println("5. Dead Letter Queue Example");
        System.out.println("6. Run All Examples");
        System.out.println("7. Exit");
        System.out.println("=".repeat(50));
    }
    
    private void runExampleByChoice(int choice) {
        switch (choice) {
            case 1:
                runSimpleProducerConsumer();
                break;
            case 2:
                runAsyncProducer();
                break;
            case 3:
                runSubscriptionDemo();
                break;
            case 4:
                runSchemaExample();
                break;
            case 5:
                runDLQExample();
                break;
            case 6:
                runAllExamples();
                break;
            default:
                logger.error("Invalid choice. Please select 1-7.");
                break;
        }
    }
    
    private void runSimpleProducerConsumer() {
        logger.info("\n🚀 Running Simple Producer & Consumer Example...");
        logger.info("This demonstrates basic message publishing and consuming.");
        
        // First run producer
        logger.info("\n--- Starting Producer ---");
        new SimpleProducer().runExample();
        
        // Then run consumer
        logger.info("\n--- Starting Consumer ---");
        new SimpleConsumer().runExample();
    }
    
    private void runAsyncProducer() {
        logger.info("\n🚀 Running Async Producer Example...");
        logger.info("This demonstrates asynchronous message publishing for better throughput.");
        
        new AsyncProducer().runExample();
    }
    
    private void runSubscriptionDemo() {
        logger.info("\n🚀 Running Subscription Types Demo...");
        logger.info("This demonstrates different subscription types in Pulsar.");
        
        Scanner scanner = new Scanner(System.in);
        
        System.out.println("\nAvailable subscription types:");
        System.out.println("1. Exclusive");
        System.out.println("2. Shared");
        System.out.println("3. Failover");
        System.out.println("4. Key_Shared");
        System.out.print("Choose subscription type (1-4): ");
        
        try {
            int choice = scanner.nextInt();
            String[] types = {"exclusive", "shared", "failover", "key_shared"};
            
            if (choice >= 1 && choice <= 4) {
                String type = types[choice - 1];
                logger.info("Running {} subscription demo...", type);
                
                SubscriptionTypesDemo demo = new SubscriptionTypesDemo();
                switch (type) {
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
                }
            } else {
                logger.error("Invalid choice. Please select 1-4.");
            }
        } catch (Exception e) {
            logger.error("Invalid input for subscription type.");
        }
    }
    
    private void runSchemaExample() {
        logger.info("\n🚀 Running Schema Example...");
        logger.info("This demonstrates type-safe messaging with JSON schemas.");
        
        SchemaExample example = new SchemaExample();
        
        logger.info("\n--- Running Schema Producer ---");
        example.runProducer();
        
        logger.info("\n--- Running Schema Consumer ---");
        example.runConsumer();
    }
    
    private void runDLQExample() {
        logger.info("\n🚀 Running Dead Letter Queue Example...");
        logger.info("This demonstrates handling failed messages with DLQ.");
        
        Scanner scanner = new Scanner(System.in);
        
        System.out.println("\nDLQ Example options:");
        System.out.println("1. Run Producer (send test orders)");
        System.out.println("2. Run Consumer with DLQ (process orders)");
        System.out.println("3. Run DLQ Consumer (handle dead letters)");
        System.out.print("Choose option (1-3): ");
        
        try {
            int choice = scanner.nextInt();
            DeadLetterQueueExample example = new DeadLetterQueueExample();
            
            switch (choice) {
                case 1:
                    example.runProducer();
                    break;
                case 2:
                    example.runConsumerWithDLQ();
                    break;
                case 3:
                    example.runDLQConsumer();
                    break;
                default:
                    logger.error("Invalid choice. Please select 1-3.");
                    break;
            }
        } catch (Exception e) {
            logger.error("Invalid input for DLQ option.");
        }
    }
    
    private void runAllExamples() {
        logger.info("\n🚀 Running All Examples...");
        logger.info("This will run all examples in sequence. Please wait...");
        
        try {
            runSimpleProducerConsumer();
            Thread.sleep(2000);
            
            runAsyncProducer();
            Thread.sleep(2000);
            
            runSchemaExample();
            Thread.sleep(2000);
            
            logger.info("\n✅ All examples completed!");
            logger.info("Note: Subscription and DLQ demos require specific configurations and are skipped in 'run all' mode.");
            
        } catch (InterruptedException e) {
            logger.error("Examples interrupted", e);
            Thread.currentThread().interrupt();
        }
    }
    
    private void printUsage() {
        System.out.println("Usage: java -cp target/classes com.tutorial.pulsar.MainApp [example-name]");
        System.out.println("Available examples:");
        System.out.println("  simple-producer   - Basic message producer");
        System.out.println("  simple-consumer   - Basic message consumer");
        System.out.println("  async-producer    - Asynchronous producer");
        System.out.println("  schema            - Schema example");
        System.out.println("  dlq               - Dead letter queue example");
        System.out.println("");
        System.out.println("Run without arguments for interactive mode.");
    }
}




