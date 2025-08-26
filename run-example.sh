#!/bin/bash

# Pulsar Tutorial Example Runner Script
# Usage: ./run-example.sh [example-name]

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to print colored output
print_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check if Maven is installed
if ! command -v mvn &> /dev/null; then
    print_error "Maven is required but not installed. Please install Maven first."
    exit 1
fi

# Check if Docker is running (for Pulsar)
if ! docker info &> /dev/null; then
    print_warning "Docker is not running. You'll need to start Pulsar manually or run 'docker-compose up -d' first."
fi

# Compile the project
print_info "Compiling the project..."
mvn clean compile -q

if [ $? -ne 0 ]; then
    print_error "Compilation failed. Please check your code."
    exit 1
fi

print_success "Project compiled successfully"

# Check Pulsar connectivity
print_info "Checking Pulsar connectivity..."
if curl -s http://localhost:8080/admin/v2/clusters &> /dev/null; then
    print_success "Pulsar is running and accessible"
else
    print_warning "Pulsar might not be running. Starting with Docker Compose..."
    docker-compose up -d
    print_info "Waiting for Pulsar to start..."
    sleep 10
    
    # Check again
    if curl -s http://localhost:8080/admin/v2/clusters &> /dev/null; then
        print_success "Pulsar started successfully"
    else
        print_error "Failed to start Pulsar. Please check Docker logs: docker-compose logs"
        exit 1
    fi
fi

# Run the specified example or interactive mode
if [ $# -eq 0 ]; then
    print_info "Starting interactive mode..."
    mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.MainApp" -q
else
    EXAMPLE=$1
    print_info "Running example: $EXAMPLE"
    
    case $EXAMPLE in
        "simple-producer")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.producer.SimpleProducer" -q
            ;;
        "simple-consumer")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.consumer.SimpleConsumer" -q
            ;;
        "async-producer")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.producer.AsyncProducer" -q
            ;;
        "schema")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.advanced.SchemaExample" -q
            ;;
        "dlq-producer")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.advanced.DeadLetterQueueExample" -Dexec.args="producer" -q
            ;;
        "dlq-consumer")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.advanced.DeadLetterQueueExample" -q
            ;;
        "dlq-handler")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.advanced.DeadLetterQueueExample" -Dexec.args="dlq-consumer" -q
            ;;
        "subscription-exclusive")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.consumer.SubscriptionTypesDemo" -Dexec.args="exclusive" -q
            ;;
        "subscription-shared")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.consumer.SubscriptionTypesDemo" -Dexec.args="shared" -q
            ;;
        "subscription-failover")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.consumer.SubscriptionTypesDemo" -Dexec.args="failover" -q
            ;;
        "subscription-key-shared")
            mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.consumer.SubscriptionTypesDemo" -Dexec.args="key_shared" -q
            ;;
        *)
            print_error "Unknown example: $EXAMPLE"
            print_info "Available examples:"
            echo "  simple-producer      - Basic message producer"
            echo "  simple-consumer      - Basic message consumer"
            echo "  async-producer       - Asynchronous producer"
            echo "  schema               - Schema example with typed messages"
            echo "  dlq-producer         - DLQ producer (sends test orders)"
            echo "  dlq-consumer         - DLQ consumer (processes orders with retry)"
            echo "  dlq-handler          - DLQ handler (processes dead letters)"
            echo "  subscription-*       - Subscription type demos (exclusive, shared, failover, key-shared)"
            echo ""
            echo "Run without arguments for interactive mode."
            exit 1
            ;;
    esac
fi

print_success "Example completed!"




