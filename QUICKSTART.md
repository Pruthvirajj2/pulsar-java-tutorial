# Quick Start Guide - Apache Pulsar Java Tutorial

## 🚀 Get Started in 5 Minutes

### 1. Prerequisites Check
```bash
# Check Java (Java 11+ required)
java -version

# Check Maven
mvn -version

# Check Docker
docker --version
```

### 2. Start Pulsar Server
```bash
# Start Pulsar with Docker Compose
docker-compose up -d

# Wait 30 seconds for startup, then verify
curl http://localhost:8080/admin/v2/clusters
```

### 3. Run Your First Example
```bash
# Make script executable
chmod +x run-example.sh

# Interactive tutorial
./run-example.sh
```

## 🎯 Example Scenarios

### Scenario 1: Basic Producer → Consumer
```bash
# Terminal 1: Start consumer
./run-example.sh simple-consumer

# Terminal 2: Send messages
./run-example.sh simple-producer
```

### Scenario 2: Load Balancing with Shared Subscription
```bash
# Terminal 1: Consumer 1
./run-example.sh subscription-shared

# Terminal 2: Consumer 2
./run-example.sh subscription-shared

# Terminal 3: Send messages (watch load balancing)
./run-example.sh simple-producer
```

### Scenario 3: Type-Safe Messaging with Schemas
```bash
./run-example.sh schema
```

### Scenario 4: Error Handling with Dead Letter Queue
```bash
# Terminal 1: Main consumer (will retry failed messages)
./run-example.sh dlq-consumer

# Terminal 2: Send test orders (some will fail)
./run-example.sh dlq-producer

# Terminal 3: Handle dead letters
./run-example.sh dlq-handler
```

## 🛠️ Troubleshooting

### Pulsar Not Starting?
```bash
# Check logs
docker-compose logs pulsar

# Restart if needed
docker-compose restart pulsar
```

### Connection Errors?
```bash
# Verify Pulsar is accessible
curl http://localhost:8080/admin/v2/clusters

# Check if ports are free
lsof -i :6650
lsof -i :8080
```

### Compilation Issues?
```bash
# Set JAVA_HOME (Mac)
export JAVA_HOME=$(/usr/libexec/java_home)

# Clean and recompile
mvn clean compile
```

## 📚 Learn More

1. **Basic Concepts**: Start with `SimpleProducer` and `SimpleConsumer`
2. **Performance**: Try `AsyncProducer` for high throughput
3. **Reliability**: Explore subscription types for different delivery guarantees
4. **Type Safety**: Use schemas for structured data
5. **Error Handling**: Implement dead letter queues for robust systems

## 🎮 Interactive Learning

Run `./run-example.sh` without arguments for a guided menu-driven experience!

Each example includes detailed logging to help you understand what's happening under the hood.

Happy learning! 🎉




