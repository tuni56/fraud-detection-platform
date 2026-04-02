# Real-Time Multicloud Fraud Detection Platform

This platform implements a high-throughput, low-latency fraud detection pipeline using an **Event-Driven Architecture**. 

## ⚙️ Architectural Decisions
- **Multicloud Ingress:** Decoupled producers using stable endpoints to ensure business continuity.
- **Durable Ingestion:** Apache Kafka (Confluent Cloud) acts as a persistent message log.
- **Stateful Processing:** Apache Flink performs real-time windowing and velocity checks.
- **AI-Driven Inference:** AWS Bedrock (Claude 3.5 Sonnet) analyzes flagged transactions for behavioral patterns.

## 🛠 Tech Stack
- **Language:** Python 3.12 (Managed with `uv`)
- **Streaming:** Confluent Cloud (Kafka + Flink)
- **IA/Compute:** AWS Lambda & Amazon Bedrock
- **Infrastructure:** Schema Registry (Avro), Terraform (Planned)

## 📂 Repository Structure
- `src/`: Production code for producers and consumers.
- `schemas/`: Avro contracts for data governance.
- `infra/`: Infrastructure as Code (Terraform).