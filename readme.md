# Real-Time Brute Force Threat Detector (Apache Kafka)

## Overview
This project implements an Event-Driven Architecture (EDA) to process real-time authentication logs and detect cybersecurity anomalies. It serves as a simulation of a security perimeter engine that correlates incoming data streams to identify and mitigate brute-force attacks instantly.

## Architecture
The system is built entirely on **Apache Kafka** and demonstrates stateful stream processing:
* **The Producer:** Simulates an entry point of a web application. It generates synthetic JSON authentication events, blending legitimate user traffic with sporadic, high-velocity malicious attack bursts.
* **The Consumer:** Acts as the threat analysis engine. It continuously polls the topic, maintaining an in-memory state of consecutive failed login attempts mapped by IP addresses.

## Business Rules & Logic
| Event Type | Condition | Action |
| :--- | :--- | :--- |
| **Success Login** | User logs in successfully. | Resets the failure counter for that specific IP to 0. |
| **Failed Login** | User inputs wrong credentials. | Increments the failure counter for the IP. |
| **Threat Detected** | IP reaches 10 consecutive failures. | Triggers a critical alert and simulates a firewall block. |

## Tech Stack
* **Java 17** (Records, Modern Switch Expressions)
* **Apache Kafka Clients 3.4.0**
* **Jackson Databind** (JSON Serialization/Deserialization)
* **SLF4J** (Logging)
* **Maven** (Dependency Management)

## What this demonstrates
1. **Partitioning by Key:** Ensuring all events from the same IP are routed to the same partition to maintain strict chronological order.
2. **Stateful Processing:** Correlating events over time rather than processing them in isolation.
3. **Resilience:** Utilizing Kafka configurations like `acks=all` to prevent data loss in critical security environments.
