# Real-Time Brute Force Attack Detector with Apache Kafka

## Detailed Functional Description
This project is an event-driven cybersecurity monitoring platform designed to detect brute-force authentication attacks in real time using Apache Kafka and Java multithreading.

The application simulates a high-throughput enterprise web authentication gateway by publishing real-time user login events (`LoginEvent`) to a dedicated Kafka topic (`auth-logs-stream`). A stateful analysis consumer engine (`BruteForceConsumer`) processes the event stream concurrently, maintaining an in-memory sliding state of consecutive authentication failures per IP address.

### Key Features & Architectural Highlights:
- **Strict Event Ordering**: Messages are partitioned by source IP address (`ProducerRecord` key = `ipAddress`), guaranteeing that all login attempts originating from the same IP arrive at the same Kafka partition in strict chronological sequence.
- **Stateful Stream Processing**: The consumer tracks consecutive authentication failures per IP address. Successful logins immediately reset the failure counter to prevent false positives.
- **Automated Threat Detection & Thresholding**: When consecutive failures from a single IP reach or exceed the threshold (`BLOCK_THRESHOLD = 10`), the system triggers a critical threat alert and simulates an automated network firewall IP block.
- **Resilient & Reliable Messaging**: Producer configured with `acks=all` and automatic retry policies (`retries=3`) to ensure zero data loss during network hiccups. Consumer operates within a designated consumer group (`security-analysis-group`) to support horizontal scaling across partitions.
- **Graceful Lifecycle Management**: Integrated JVM shutdown hooks ensure thread interruption and clean termination of Kafka producer/consumer resources without connection leakage or uncommitted offsets.

---

## Prerequisites
- **Java Development Kit (JDK)**: Version 11 or higher (JDK 17 recommended).
- **Apache Maven**: Version 3.6+ (for building and dependency management).
- **Apache Kafka & Zookeeper**: Active cluster running locally on `localhost:9092` (or via Docker).
- **Docker & Docker Compose** *(Optional)*: For containerized Kafka broker deployment.

---

## Project Execution

### Running Kafka Infrastructure via Docker
To quickly spin up local Kafka and Zookeeper instances using Docker:

```bash
docker run -d --name zookeeper -p 2181:2181 zookeeper:3.8
docker run -d --name kafka -p 9092:9092   -e KAFKA_ZOOKEEPER_CONNECT=localhost:2181   -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092   -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1   confluentinc/cp-kafka:7.4.0
```

### Executing the Java Application
Run the orchestrator application with Java / Maven:

```bash
# Package the application
mvn clean package

# Run the executable JAR file
java -jar target/cybersecurity-detector-1.0-SNAPSHOT.jar

# Alternatively, execute directly using Maven
mvn exec:java -Dexec.mainClass="com.cybersecurity.detector.App"
```

---

## Endpoints / Communication Interface

> **Architecture Note**: As a pure Event-Driven Streaming Application, this project does not expose HTTP REST endpoints. Communication occurs asynchronously over Apache Kafka topics using JSON payload contracts.

### Kafka Topic Specifications

| Topic Name | Message Key | Value Payload Format | Description |
| :--- | :--- | :--- | :--- |
| `auth-logs-stream` | `ipAddress` (String) | JSON (`LoginEvent`) | Stream of user login attempts used for real-time threat correlation |

### Data Model Schema (`LoginEvent`)

| Field Name | Type | Description | Example |
| :--- | :--- | :--- | :--- |
| `ipAddress` | `String` | Source IP address of the authentication request | `"203.0.113.42"` |
| `username` | `String` | Targeted user account handle | `"admin"` |
| `isSuccess` | `boolean` | Outcome of authentication (`true` = Granted, `false` = Denied) | `false` |
| `timestamp` | `long` | Epoch timestamp in milliseconds | `1700000000000` |

---

## Usage & Common Scripts

### Maven Build & Testing Scripts
```bash
# Clean build and compile source code
mvn clean compile

# Execute test suite
mvn test

# Package application JAR file
mvn clean package -DskipTests=false
```

### Kafka CLI Diagnostics & Monitoring
Commands for inspecting topics and consuming streaming messages during testing:

```bash
# Create the topic manually (if auto-creation is disabled on Kafka broker)
kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 3 --topic auth-logs-stream

# Monitor real-time streaming records from the terminal
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic auth-logs-stream --from-beginning --property print.key=true
```

---

## Architecture & Project Structure

```
.
├── pom.xml
├── README.md
└── src
    └── main
        └── java
            └── com
                └── cybersecurity
                    └── detector
                        ├── App.java                 # Main entry point and thread orchestrator
                        ├── BruteForceConsumer.java  # Stateful threat engine & event consumer
                        ├── LoginEvent.java          # Event data payload domain model
                        └── LoginProducer.java       # Traffic simulator & event producer
```

### Execution & Flow Topology
1. **`App`**: Spawns concurrent threads for `LoginProducer` and `BruteForceConsumer`. Registers JVM shutdown hooks for graceful termination.
2. **`LoginProducer`**: Simulates legitimate traffic alongside sudden brute-force attack bursts. Serializes `LoginEvent` into JSON and publishes to `auth-logs-stream` keyed by `ipAddress`.
3. **`auth-logs-stream`**: Kafka topic serving as the distributed immutable event log. Partitioning by IP guarantees strict chronological ordering.
4. **`BruteForceConsumer`**: Deserializes JSON, updates state tracking in `failureMap`. Triggers firewall alert upon reaching 10 consecutive failures.
