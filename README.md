# Apache Pulsar Java Tutorial

A comprehensive tutorial for learning Apache Pulsar messaging system from the ground up.

## What is Apache Pulsar?

Apache Pulsar is a distributed messaging and streaming platform designed for high-throughput, low-latency messaging. It was originally developed at Yahoo and is now an Apache Software Foundation project.

### Key Features:
- **Multi-tenancy**: Native support for multiple tenants
- **Geo-replication**: Built-in geo-replication across data centers
- **Durability**: Messages are persistently stored and replicated
- **Scalability**: Horizontally scalable architecture
- **Low latency**: Optimized for real-time messaging
- **Schema evolution**: Built-in schema registry and evolution support

## Core Concepts

### 1. **Messages**
- The basic unit of data in Pulsar
- Contains payload (data) and metadata (properties, timestamp, etc.)
- Immutable once published

### 2. **Topics**
- Named channels for organizing messages
- Format: `persistent://tenant/namespace/topic-name`
- Can be partitioned for higher throughput

### 3. **Producers**
- Applications that publish messages to topics
- Can publish synchronously or asynchronously
- Support batching for better throughput

### 4. **Consumers**
- Applications that subscribe to topics and process messages
- Support different subscription types (Exclusive, Shared, Failover, Key_Shared)
- Provide acknowledgment mechanisms

### 5. **Subscriptions**
- Named cursors that track consumer progress
- Multiple subscription types:
  - **Exclusive**: Only one consumer can be active
  - **Shared**: Multiple consumers share messages round-robin
  - **Failover**: One active consumer, others are backups
  - **Key_Shared**: Messages with same key go to same consumer

### 6. **Brokers**
- Stateless service layer that handles producer/consumer connections
- Route messages between producers and consumers
- Don't store message data (that's in BookKeeper)

### 7. **BookKeeper**
- Distributed log storage system
- Stores message data persistently
- Provides durability and replication

### 8. **ZooKeeper**
- Configuration and coordination service
- Manages cluster metadata
- Handles service discovery

## Architecture Overview

```
┌─────────────┐    ┌─────────────┐    ┌─────────────┐
│  Producer   │───▶│   Broker    │───▶│  Consumer   │
└─────────────┘    └─────────────┘    └─────────────┘
                           │
                           ▼
                   ┌─────────────┐
                   │ BookKeeper  │
                   │  (Storage)  │
                   └─────────────┘
```

## Project Structure

```
src/main/java/com/tutorial/pulsar/
├── producer/           # Producer examples
├── consumer/           # Consumer examples
├── advanced/           # Advanced features
└── MainApp.java        # Main application runner
```

## System Requirements

### Minimum Requirements
- **Operating System**: Windows 10+, macOS 10.14+, or Linux (Ubuntu 18.04+, CentOS 7+, RHEL 7+)
- **Java**: OpenJDK or Oracle JDK 11 or higher (recommended: OpenJDK 17)
- **Memory**: 4GB RAM minimum (8GB recommended for development)
- **Disk Space**: 2GB free space for dependencies and Pulsar data
- **Network**: Internet connection for downloading dependencies

### Required Software
- **Java Development Kit (JDK)**: 11+ 
- **Apache Maven**: 3.6+ (for dependency management and building)
- **Docker**: 20.10+ (for running Pulsar locally)
- **Docker Compose**: 1.29+ (for orchestrating Pulsar services)

### Optional Tools
- **Git**: For version control and cloning repositories
- **IDE**: IntelliJ IDEA, Eclipse, or VS Code with Java extensions
- **cURL**: For testing HTTP endpoints (usually pre-installed)

## Installation Guide

### Java Installation

#### Windows
```bash
# Option 1: Using Chocolatey (recommended)
choco install openjdk11

# Option 2: Using Scoop
scoop install openjdk11

# Option 3: Manual installation
# Download from https://adoptium.net/
# Install the .msi file and add to PATH
# Verify installation
java -version
javac -version
```

#### macOS
```bash
# Option 1: Using Homebrew (recommended)
brew install openjdk@11

# Add to PATH (add to ~/.zshrc or ~/.bash_profile)
echo 'export PATH="/opt/homebrew/opt/openjdk@11/bin:$PATH"' >> ~/.zshrc

# Option 2: Using SDKMAN
curl -s "https://get.sdkman.io" | bash
sdk install java 11.0.19-tem

# Verify installation
java -version
javac -version
```

#### Linux (Ubuntu/Debian)
```bash
# Update package list
sudo apt update

# Install OpenJDK 11
sudo apt install openjdk-11-jdk

# Set JAVA_HOME (add to ~/.bashrc)
echo 'export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64' >> ~/.bashrc
echo 'export PATH=$JAVA_HOME/bin:$PATH' >> ~/.bashrc

# Reload environment
source ~/.bashrc

# Verify installation
java -version
javac -version
```

#### Linux (CentOS/RHEL/Fedora)
```bash
# CentOS/RHEL 7/8
sudo yum install java-11-openjdk-devel

# Fedora
sudo dnf install java-11-openjdk-devel

# Set JAVA_HOME
echo 'export JAVA_HOME=/usr/lib/jvm/java-11-openjdk' >> ~/.bashrc
echo 'export PATH=$JAVA_HOME/bin:$PATH' >> ~/.bashrc

# Reload environment
source ~/.bashrc

# Verify installation
java -version
javac -version
```

### Maven Installation

#### Windows
```bash
# Option 1: Using Chocolatey
choco install maven

# Option 2: Manual installation
# Download from https://maven.apache.org/download.cgi
# Extract to C:\Program Files\Apache\maven
# Add C:\Program Files\Apache\maven\bin to PATH

# Verify installation
mvn -version
```

#### macOS
```bash
# Using Homebrew
brew install maven

# Verify installation
mvn -version
```

#### Linux
```bash
# Ubuntu/Debian
sudo apt install maven

# CentOS/RHEL
sudo yum install maven

# Fedora
sudo dnf install maven

# Verify installation
mvn -version
```

### Docker Installation

#### Windows
```bash
# Download Docker Desktop from https://www.docker.com/products/docker-desktop/
# Install the .exe file
# Start Docker Desktop

# Verify installation
docker --version
docker-compose --version
```

#### macOS
```bash
# Option 1: Docker Desktop (recommended for beginners)
# Download from https://www.docker.com/products/docker-desktop/

# Option 2: Using Homebrew
brew install --cask docker

# Start Docker Desktop application

# Verify installation
docker --version
docker-compose --version
```

#### Linux
```bash
# Ubuntu/Debian
sudo apt update
sudo apt install docker.io docker-compose

# Start and enable Docker
sudo systemctl start docker
sudo systemctl enable docker

# Add user to docker group (optional, allows running docker without sudo)
sudo usermod -aG docker $USER
# Log out and log back in for group changes to take effect

# CentOS/RHEL/Fedora
sudo yum install docker docker-compose  # CentOS/RHEL
sudo dnf install docker docker-compose  # Fedora

# Start and enable Docker
sudo systemctl start docker
sudo systemctl enable docker

# Verify installation
docker --version
docker-compose --version
```

## Environment Setup

### Environment Variables

#### Windows (PowerShell)
```powershell
# Set environment variables (permanent)
[Environment]::SetEnvironmentVariable("JAVA_HOME", "C:\Program Files\Eclipse Adoptium\jdk-11.0.19.7-hotspot", "Machine")
[Environment]::SetEnvironmentVariable("MAVEN_HOME", "C:\Program Files\Apache\maven", "Machine")
[Environment]::SetEnvironmentVariable("PATH", $env:PATH + ";$env:JAVA_HOME\bin;$env:MAVEN_HOME\bin", "Machine")

# Temporary for current session
$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-11.0.19.7-hotspot"
$env:MAVEN_HOME = "C:\Program Files\Apache\maven"
$env:PATH += ";$env:JAVA_HOME\bin;$env:MAVEN_HOME\bin"
```

#### macOS/Linux (Bash/Zsh)
```bash
# Add to ~/.bashrc, ~/.zshrc, or ~/.profile
export JAVA_HOME=/path/to/java
export MAVEN_HOME=/path/to/maven
export PATH=$JAVA_HOME/bin:$MAVEN_HOME/bin:$PATH

# Pulsar-specific settings (optional)
export PULSAR_CLIENT_CONF_PATH=./conf
export PULSAR_LOG_LEVEL=INFO

# Memory settings for large message processing
export JAVA_OPTS="-Xmx2g -Xms1g"

# Reload environment
source ~/.bashrc  # or ~/.zshrc
```

### Network Configuration

#### Firewall Settings
```bash
# Windows Firewall (run as Administrator)
netsh advfirewall firewall add rule name="Pulsar Broker" dir=in action=allow protocol=TCP localport=6650
netsh advfirewall firewall add rule name="Pulsar Admin" dir=in action=allow protocol=TCP localport=8080
netsh advfirewall firewall add rule name="Pulsar Manager" dir=in action=allow protocol=TCP localport=9527

# Linux (UFW)
sudo ufw allow 6650/tcp   # Pulsar broker
sudo ufw allow 8080/tcp   # Pulsar admin REST API
sudo ufw allow 9527/tcp   # Pulsar Manager UI

# Linux (iptables)
sudo iptables -A INPUT -p tcp --dport 6650 -j ACCEPT
sudo iptables -A INPUT -p tcp --dport 8080 -j ACCEPT
sudo iptables -A INPUT -p tcp --dport 9527 -j ACCEPT

# macOS (automatically handled by Docker Desktop)
```

#### Port Availability Check
```bash
# Check if required ports are available
# Windows
netstat -an | findstr ":6650 :8080 :9527"

# macOS/Linux
netstat -an | grep -E ":6650|:8080|:9527"

# Alternative using lsof (macOS/Linux)
lsof -i :6650 -i :8080 -i :9527
```

## Setup Verification

After completing the installation, verify your setup with these commands:

### System Verification
```bash
# Verify Java installation
java -version
# Expected output: openjdk version "11.x.x" or higher

javac -version
# Expected output: javac 11.x.x or higher

# Verify Maven installation
mvn -version
# Expected output: Apache Maven 3.6.x or higher

# Verify Docker installation
docker --version
# Expected output: Docker version 20.10.x or higher

docker-compose --version
# Expected output: docker-compose version 1.29.x or higher

# Check Docker daemon status
docker info
# Should show Docker server information without errors
```

### Environment Variables Check
```bash
# Windows (PowerShell)
echo $env:JAVA_HOME
echo $env:MAVEN_HOME
echo $env:PATH

# macOS/Linux (Bash/Zsh)
echo $JAVA_HOME
echo $MAVEN_HOME
echo $PATH
```

### Complete Setup Test
```bash
# 1. Clone or navigate to the project directory
cd pulsar-java-tutorial

# 2. Verify Maven can resolve dependencies
mvn clean compile
# Should complete without errors

# 3. Start Pulsar services
docker-compose up -d

# 4. Wait for services to start (30-60 seconds)
sleep 30

# 5. Verify Pulsar is running
curl http://localhost:8080/admin/v2/clusters
# Expected output: ["standalone"]

# 6. Verify Pulsar Manager is accessible
curl -I http://localhost:9527
# Expected: HTTP/1.1 200 OK

# 7. Run a simple test
./run-example.sh simple-producer
# Should run without connection errors

# 8. Clean up
docker-compose down
```

### Troubleshoot Failed Verification
```bash
# If Java verification fails:
# - Check PATH includes Java bin directory
# - Verify JAVA_HOME is set correctly
# - Reinstall Java if necessary

# If Maven verification fails:
# - Check PATH includes Maven bin directory
# - Verify Maven installation
# - Check internet connectivity for dependency downloads

# If Docker verification fails:
# - Start Docker Desktop (Windows/macOS)
# - Start Docker daemon (Linux): sudo systemctl start docker
# - Check Docker has sufficient resources allocated

# If Pulsar connection fails:
# - Check Docker containers are running: docker-compose ps
# - Check port availability: netstat -an | grep 8080
# - Review Docker logs: docker-compose logs pulsar
```

### IDE Setup

#### IntelliJ IDEA
```bash
# 1. Open the project
File -> Open -> Select the pulsar-java-tutorial directory

# 2. Import Maven project (if not auto-detected)
Maven -> Reload project

# 3. Set JDK version
File -> Project Structure -> Project -> Project SDK -> Select JDK 11+

# 4. Configure Maven
File -> Settings -> Build -> Build Tools -> Maven
- Maven home path: /path/to/maven
- User settings file: ~/.m2/settings.xml

# 5. Enable annotation processing (if using any)
File -> Settings -> Build -> Compiler -> Annotation Processors
- Enable annotation processing: ✓

# 6. Install useful plugins
File -> Settings -> Plugins
- Maven Helper
- Docker
- YAML/Ansible Support
```

#### Visual Studio Code
```bash
# 1. Install Java extensions
# Extension Pack for Java (includes multiple Java tools)
code --install-extension vscjava.vscode-java-pack

# 2. Install additional helpful extensions
code --install-extension ms-vscode.vscode-json
code --install-extension redhat.vscode-yaml
code --install-extension ms-azuretools.vscode-docker

# 3. Configure Java settings (in .vscode/settings.json)
{
    "java.home": "/path/to/java",
    "java.configuration.maven.userSettings": "~/.m2/settings.xml",
    "java.compile.nullAnalysis.mode": "automatic",
    "java.format.settings.url": "https://raw.githubusercontent.com/google/styleguide/gh-pages/eclipse-java-google-style.xml"
}

# 4. Create launch configuration (.vscode/launch.json)
{
    "version": "0.2.0",
    "configurations": [
        {
            "type": "java",
            "name": "Run MainApp",
            "request": "launch",
            "mainClass": "com.tutorial.pulsar.MainApp",
            "projectName": "pulsar-java-tutorial"
        }
    ]
}
```

#### Eclipse
```bash
# 1. Import project
File -> Import -> Existing Maven Projects -> Select root directory

# 2. Set JDK compliance level
Project -> Properties -> Java Build Path -> Libraries
- Remove old JRE
- Add Library -> JRE System Library -> Select JDK 11+

# 3. Configure Maven
Help -> Eclipse Marketplace -> Search "m2e"
Install Maven Integration for Eclipse

# 4. Configure Docker (optional)
Help -> Eclipse Marketplace -> Search "Docker"
Install Docker Tooling for Eclipse
```

## Quick Start Checklist

Follow this checklist to get up and running quickly:

### ✅ Prerequisites Checklist
- [ ] Java 11+ installed and in PATH (`java -version`)
- [ ] Maven 3.6+ installed and in PATH (`mvn -version`)
- [ ] Docker 20.10+ installed and running (`docker info`)
- [ ] Docker Compose 1.29+ available (`docker-compose --version`)
- [ ] Ports 6650, 8080, 9527 available
- [ ] At least 4GB RAM available for development
- [ ] Internet connection for downloading dependencies

### ✅ Installation Steps
- [ ] Install Java (OpenJDK 11+ recommended)
- [ ] Install Maven (via package manager or download)
- [ ] Install Docker Desktop (Windows/macOS) or Docker Engine (Linux)
- [ ] Set JAVA_HOME environment variable
- [ ] Add Java and Maven to PATH
- [ ] Configure firewall if necessary

### ✅ Project Setup
- [ ] Clone the repository
- [ ] Navigate to project directory (`cd pulsar-java-tutorial`)
- [ ] Compile the project (`mvn clean compile`)
- [ ] Start Pulsar services (`docker-compose up -d`)
- [ ] Wait for services to start (30-60 seconds)
- [ ] Verify Pulsar is running (`curl http://localhost:8080/admin/v2/clusters`)

### ✅ First Run
- [ ] Make run script executable (`chmod +x run-example.sh`)
- [ ] Run interactive tutorial (`./run-example.sh`)
- [ ] Or run simple producer (`./run-example.sh simple-producer`)
- [ ] Open another terminal and run consumer (`./run-example.sh simple-consumer`)
- [ ] Verify messages are flowing between producer and consumer

### ✅ Cleanup
- [ ] Stop examples (Ctrl+C in terminals)
- [ ] Stop Pulsar services (`docker-compose down`)

## Getting Started

### Quick Start

1. **Clone and setup the project:**
```bash
git clone <your-repo-url>
cd pulsar-java-tutorial
```

2. **Start Pulsar using Docker Compose:**
```bash
# Start Pulsar and Pulsar Manager
docker-compose up -d

# Check if Pulsar is running
curl http://localhost:8080/admin/v2/clusters
```

3. **Run the tutorial:**
```bash
# Make script executable (Unix/Mac)
chmod +x run-example.sh

# Run interactive tutorial
./run-example.sh

# Or run specific examples
./run-example.sh simple-producer
./run-example.sh simple-consumer
```

### Manual Setup (Alternative)

If you prefer not to use Docker Compose:

1. **Download and start Pulsar standalone:**
```bash
# Download Pulsar
wget https://archive.apache.org/dist/pulsar/pulsar-3.1.0/apache-pulsar-3.1.0-bin.tar.gz
tar xvfz apache-pulsar-3.1.0-bin.tar.gz
cd apache-pulsar-3.1.0

# Start standalone mode
bin/pulsar standalone
```

2. **Build and run examples:**
```bash
# Compile the project
mvn clean compile

# Run interactive mode
mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.MainApp"

# Or run specific examples
mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.producer.SimpleProducer"
```

### Pulsar Admin UI

Once Pulsar is running, you can access:
- **Pulsar Manager**: http://localhost:9527 (Web UI for cluster management)
- **Admin REST API**: http://localhost:8080/admin/v2/

Initial setup for Pulsar Manager:
```bash
# Create admin user (first time only)
curl -X PUT http://localhost:9527/pulsar-manager/users/superuser \
  -H "Content-Type: application/json" \
  -d '{"name": "admin", "password": "apachepulsar", "description": "test", "email": "username@test.org"}'
```

## Examples Included

### 1. Basic Producer/Consumer (`SimpleProducer`, `SimpleConsumer`)
- Basic message publishing and consuming
- Synchronous operations
- Message properties and metadata
- Resource management

### 2. Asynchronous Producer (`AsyncProducer`)
- Asynchronous message publishing
- CompletableFuture handling
- Batch operations
- Performance optimization

### 3. Subscription Types Demo (`SubscriptionTypesDemo`)
- **Exclusive**: Single active consumer
- **Shared**: Load balancing across consumers
- **Failover**: High availability with backup consumers
- **Key_Shared**: Partitioned processing by message key

### 4. Schema Example (`SchemaExample`, `User`)
- Type-safe messaging with JSON schemas
- POJO serialization/deserialization
- Schema evolution support
- Metadata preservation

### 5. Dead Letter Queue (`DeadLetterQueueExample`)
- Handling failed message processing
- Automatic retry mechanisms
- Dead letter topic configuration
- Error handling strategies

### 6. Interactive Tutorial (`MainApp`)
- Menu-driven learning experience
- All examples integrated
- Step-by-step guidance

## Running Examples

### Using the Script (Recommended)
```bash
# Interactive mode with menu
./run-example.sh

# Specific examples
./run-example.sh simple-producer
./run-example.sh simple-consumer
./run-example.sh async-producer
./run-example.sh schema
./run-example.sh dlq-producer
./run-example.sh dlq-consumer
./run-example.sh subscription-shared
```

### Using Maven Directly
```bash
# Interactive mode
mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.MainApp"

# Specific examples
mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.producer.SimpleProducer"
mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.consumer.SimpleConsumer"
mvn exec:java -Dexec.mainClass="com.tutorial.pulsar.advanced.SchemaExample"
```

## Learning Path

### Beginner Level
1. **Start with Simple Producer/Consumer**
   - Understanding basic concepts
   - Message lifecycle
   - Client connections

2. **Explore Subscription Types**
   - Different consumption patterns
   - Load balancing strategies
   - Ordering guarantees

### Intermediate Level
3. **Asynchronous Operations**
   - Performance optimization
   - Throughput vs latency
   - Error handling

4. **Schema Support**
   - Type safety
   - Schema evolution
   - Backward compatibility

### Advanced Level
5. **Dead Letter Queues**
   - Error handling strategies
   - Retry mechanisms
   - Monitoring failed messages

6. **Production Considerations**
   - Performance tuning
   - Monitoring and alerting
   - Cluster management

## Message Flow Example

```java
// Producer sends message
producer.send("Hello Pulsar!".getBytes());

// Message flows through Pulsar cluster
Topic → Broker → BookKeeper (storage) → Broker → Consumer

// Consumer receives and acknowledges
Message msg = consumer.receive();
consumer.acknowledge(msg);
```

## Best Practices

1. **Always close resources** - Use try-with-resources or explicit close()
2. **Handle acknowledgments properly** - Acknowledge messages after processing
3. **Use async operations** - For better throughput in high-volume scenarios
4. **Monitor consumer lag** - Track how far behind consumers are
5. **Use schemas** - For type safety and evolution support
6. **Configure retention** - Set appropriate message retention policies

## Common Scenarios and Solutions

### Producer-Consumer Flow
```bash
# Terminal 1: Start consumer first
./run-example.sh simple-consumer

# Terminal 2: Send messages
./run-example.sh simple-producer
```

### Testing Different Subscription Types
```bash
# Terminal 1: Shared consumer 1
./run-example.sh subscription-shared

# Terminal 2: Shared consumer 2 (will share load)
./run-example.sh subscription-shared

# Terminal 3: Send messages to see load balancing
./run-example.sh simple-producer
```

### Dead Letter Queue Testing
```bash
# Terminal 1: Start DLQ consumer
./run-example.sh dlq-consumer

# Terminal 2: Send test orders (some will fail)
./run-example.sh dlq-producer

# Terminal 3: Handle dead letters
./run-example.sh dlq-handler
```

## Key Pulsar Concepts Explained

### Message Ordering
- **Exclusive/Failover**: Global ordering maintained
- **Shared**: No ordering guarantees
- **Key_Shared**: Per-key ordering maintained

### Acknowledgment Types
```java
// Individual ack (default)
consumer.acknowledge(message);

// Cumulative ack (all messages up to this one)
consumer.acknowledgeCumulative(message);

// Negative ack (mark for redelivery)
consumer.negativeAcknowledge(message);
```

### Batching Configuration
```java
producer.newProducer()
    .enableBatching(true)
    .batchingMaxMessages(100)
    .batchingMaxPublishDelay(1, TimeUnit.SECONDS)
    .create();
```

## Performance Tips

1. **Use Async Operations**: Better throughput with `sendAsync()`
2. **Enable Batching**: Reduces network overhead
3. **Tune Ack Timeout**: Balance between latency and reliability
4. **Use Partitioned Topics**: Horizontal scalability
5. **Configure Memory Settings**: Adjust JVM heap for large messages

## Troubleshooting

### Common Installation Issues

#### Java Issues
```bash
# Issue: "java: command not found"
# Solution: Java not in PATH
# Windows
echo $env:PATH  # Check if Java bin directory is in PATH
# Add to PATH: System Properties -> Environment Variables

# macOS/Linux
echo $PATH  # Check if Java bin directory is in PATH
export PATH=$JAVA_HOME/bin:$PATH  # Add to ~/.bashrc or ~/.zshrc

# Issue: "JAVA_HOME not set"
# Solution: Set JAVA_HOME environment variable
# Find Java installation path
which java
/usr/libexec/java_home  # macOS only

# Issue: Wrong Java version
# Solution: Check and switch Java version
java -version
# Use alternatives (Linux)
sudo update-alternatives --config java
# Use SDKMAN (cross-platform)
sdk list java
sdk use java 11.0.19-tem
```

#### Maven Issues
```bash
# Issue: "mvn: command not found"
# Solution: Maven not installed or not in PATH
# Check Maven installation
which mvn
mvn -version

# Issue: "No compiler is provided in this environment"
# Solution: Using JRE instead of JDK
# Ensure JAVA_HOME points to JDK, not JRE
echo $JAVA_HOME
# Should end with 'jdk', not 'jre'

# Issue: Maven build fails with SSL errors
# Solution: Update Maven settings or use HTTP
# Edit ~/.m2/settings.xml
<mirrors>
  <mirror>
    <id>central-mirror</id>
    <name>Central Mirror</name>
    <url>http://repo1.maven.org/maven2</url>
    <mirrorOf>central</mirrorOf>
  </mirror>
</mirrors>
```

#### Docker Issues
```bash
# Issue: "Cannot connect to the Docker daemon"
# Solution: Docker service not running
# Windows: Start Docker Desktop
# macOS: Start Docker Desktop
# Linux:
sudo systemctl start docker
sudo systemctl status docker

# Issue: "Permission denied" when running docker commands
# Solution: User not in docker group (Linux)
sudo usermod -aG docker $USER
# Log out and log back in

# Issue: "Port already in use"
# Solution: Check what's using the port
# Windows
netstat -ano | findstr :6650
# Kill process if needed
taskkill /PID <pid> /F

# macOS/Linux
lsof -i :6650
sudo kill -9 <pid>

# Issue: Docker out of memory
# Solution: Increase Docker memory limit
# Docker Desktop -> Preferences -> Resources -> Memory
# Increase to at least 4GB for Pulsar
```

### Runtime Issues

#### Pulsar Connection Issues
```bash
# Issue: "Connection refused to localhost:6650"
# Solutions:
# 1. Check if Pulsar is running
curl http://localhost:8080/admin/v2/clusters
docker-compose ps
docker-compose logs pulsar

# 2. Check if port is accessible
telnet localhost 6650
nc -zv localhost 6650

# 3. Try connecting to Pulsar admin API
curl -v http://localhost:8080/admin/v2/namespaces/public

# 4. Check Docker network
docker network ls
docker network inspect pulsar-network

# Issue: "PulsarClientException: Topic does not exist"
# Solution: Enable auto-topic creation or create manually
# Using Pulsar admin
curl -X PUT http://localhost:8080/admin/v2/persistent/public/default/my-topic
```

#### Application Runtime Issues
```bash
# Issue: "OutOfMemoryError: Java heap space"
# Solutions:
# 1. Increase JVM heap size
export JAVA_OPTS="-Xmx4g -Xms2g"
mvn exec:java -Dexec.mainClass="..." -Dexec.args="$JAVA_OPTS"

# 2. Reduce batch size in producer
# Edit producer configuration

# Issue: "ClassNotFoundException"
# Solution: Maven dependencies not resolved
mvn clean compile
mvn dependency:resolve

# Issue: Slow message processing
# Solutions:
# 1. Enable async operations
# 2. Increase consumer receive queue size
# 3. Use multiple consumers
# 4. Enable batching in producer

# Issue: "Consumer lag is increasing"
# Solution: Check consumer performance
curl http://localhost:8080/admin/v2/persistent/public/default/your-topic/stats
```

### Platform-Specific Issues

#### Windows-Specific
```bash
# Issue: PowerShell execution policy
# Solution: Allow script execution
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser

# Issue: Windows Defender blocking ports
# Solution: Add firewall exceptions
netsh advfirewall firewall add rule name="Pulsar" dir=in action=allow protocol=TCP localport=6650,8080,9527

# Issue: Long path names
# Solution: Enable long path support
# Run as Administrator
New-ItemProperty -Path "HKLM:\SYSTEM\CurrentControlSet\Control\FileSystem" -Name "LongPathsEnabled" -Value 1 -PropertyType DWORD -Force
```

#### macOS-Specific
```bash
# Issue: "Operation not permitted" on macOS Catalina+
# Solution: Grant Terminal/IDE full disk access
# System Preferences -> Security & Privacy -> Privacy -> Full Disk Access

# Issue: Homebrew not found
# Solution: Install Homebrew
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"

# Issue: Java installation not recognized
# Solution: Update shell profile
echo 'export PATH="/opt/homebrew/opt/openjdk@11/bin:$PATH"' >> ~/.zshrc
source ~/.zshrc
```

#### Linux-Specific
```bash
# Issue: "E: Unable to locate package" (Ubuntu/Debian)
# Solution: Update package lists
sudo apt update
sudo apt upgrade

# Issue: SELinux blocking connections (CentOS/RHEL)
# Solution: Configure SELinux or disable temporarily
# Check SELinux status
sestatus
# Temporarily disable (not recommended for production)
sudo setenforce 0
# Or configure proper SELinux policies

# Issue: Firewall blocking connections
# Solution: Configure firewall
# UFW (Ubuntu)
sudo ufw allow 6650,8080,9527/tcp
# Firewalld (CentOS/RHEL)
sudo firewall-cmd --permanent --add-port=6650/tcp
sudo firewall-cmd --permanent --add-port=8080/tcp
sudo firewall-cmd --permanent --add-port=9527/tcp
sudo firewall-cmd --reload
```

### Debugging Commands

#### System Information
```bash
# Check system resources
# Windows
systeminfo
wmic cpu get name
wmic memorychip get capacity

# macOS
system_profiler SPHardwareDataType
sysctl -n hw.memsize
sysctl -n hw.ncpu

# Linux
cat /proc/cpuinfo
cat /proc/meminfo
df -h
```

#### Network Debugging
```bash
# Test network connectivity
ping localhost
telnet localhost 6650
curl -v http://localhost:8080/admin/v2/clusters

# Check listening ports
# Windows
netstat -an | findstr LISTEN

# macOS/Linux
netstat -tlnp
ss -tlnp
```

#### Pulsar-Specific Debugging
```bash
# Check Pulsar cluster health
curl http://localhost:8080/admin/v2/clusters

# List namespaces
curl http://localhost:8080/admin/v2/namespaces/public

# Check topic information
curl http://localhost:8080/admin/v2/persistent/public/default/my-topic

# View topic statistics
curl http://localhost:8080/admin/v2/persistent/public/default/my-topic/stats

# Check consumer groups
curl http://localhost:8080/admin/v2/persistent/public/default/my-topic/subscriptions

# View broker stats
curl http://localhost:8080/admin/v2/broker-stats/metrics

# Docker container logs
docker logs pulsar-standalone
docker logs pulsar-manager

# Container resource usage
docker stats pulsar-standalone
```

### Performance Tuning

#### JVM Optimization
```bash
# For development (4GB+ RAM systems)
export JAVA_OPTS="-Xmx2g -Xms1g -XX:+UseG1GC"

# For production workloads
export JAVA_OPTS="-Xmx8g -Xms4g -XX:+UseG1GC -XX:MaxGCPauseMillis=200"

# Enable GC logging for debugging
export JAVA_OPTS="$JAVA_OPTS -XX:+PrintGC -XX:+PrintGCDetails"
```

#### Pulsar Configuration
```bash
# Increase message size limits (if needed)
# Edit pulsar configuration or use client settings

# Producer optimization
# - Enable batching
# - Use async operations
# - Adjust compression

# Consumer optimization
# - Increase receive queue size
# - Use multiple consumers
# - Adjust acknowledgment settings
```

### Getting Help

#### Log Files Location
```bash
# Application logs
# Check Maven output for application logs

# Docker logs
docker-compose logs pulsar
docker-compose logs pulsar-manager

# System logs
# Windows: Event Viewer
# macOS: Console app or /var/log/
# Linux: /var/log/ or journalctl
```

#### Useful Resources
- [Pulsar Troubleshooting Guide](https://pulsar.apache.org/docs/admin-api-overview/)
- [Docker Troubleshooting](https://docs.docker.com/engine/troubleshooting/)
- [Java Memory Analysis](https://docs.oracle.com/javase/8/docs/technotes/guides/troubleshoot/)

### Emergency Recovery
```bash
# Reset Docker environment
docker-compose down -v
docker system prune -f
docker-compose up -d

# Clear Maven cache
rm -rf ~/.m2/repository
mvn clean compile

# Reset project state
git clean -fdx  # Warning: removes all untracked files
mvn clean compile
```

## Project Structure Details

```
pulsar-java-tutorial/
├── src/main/java/com/tutorial/pulsar/
│   ├── producer/
│   │   ├── SimpleProducer.java          # Basic sync producer
│   │   └── AsyncProducer.java           # Async producer with batching
│   ├── consumer/
│   │   ├── SimpleConsumer.java          # Basic consumer
│   │   └── SubscriptionTypesDemo.java   # Different subscription types
│   ├── advanced/
│   │   ├── User.java                    # POJO for schema example
│   │   ├── SchemaExample.java           # JSON schema demo
│   │   └── DeadLetterQueueExample.java  # DLQ and retry logic
│   └── MainApp.java                     # Interactive tutorial runner
├── docker-compose.yml                   # Pulsar + Manager setup
├── run-example.sh                       # Convenience script
├── pom.xml                             # Maven dependencies
└── README.md                           # This file
```

## Next Steps

After mastering this tutorial, explore:

### Advanced Pulsar Features
- **Pulsar Functions**: Serverless stream processing
- **Pulsar IO**: Connectors for external systems
- **Geo-replication**: Multi-region message replication
- **Tiered Storage**: Offload old data to cheaper storage

### Production Deployment
- **Cluster Setup**: Multi-broker production deployment
- **Security**: Authentication and authorization
- **Monitoring**: Prometheus, Grafana, and alerting
- **Performance Tuning**: Optimizing for your use case

### Integration Patterns
- **Event Sourcing**: Using Pulsar as event store
- **CQRS**: Command Query Responsibility Segregation
- **Microservices**: Service-to-service communication
- **Real-time Analytics**: Stream processing pipelines

## Resources

- [Apache Pulsar Documentation](https://pulsar.apache.org/docs/)
- [Pulsar Java Client API](https://pulsar.apache.org/api/client/)
- [Pulsar Concepts](https://pulsar.apache.org/docs/concepts-overview/)
- [Performance Tuning Guide](https://pulsar.apache.org/docs/performance-pulsar-perf/)

## Contributing

Feel free to submit issues and enhancement requests! This tutorial is designed to be a comprehensive learning resource for Apache Pulsar.
