# **Real-Time Financial Log Analyzer & Fraud Engine**

This project is a localized prototype of an event-driven streaming data pipeline designed for financial systems. It simulates the ingestion, real-time processing, security masking, and anomaly detection of financial transaction logs using an ELK stack coupled with Apache Kafka.

## **🏗️ Architecture & Data Flow**

This pipeline handles data through a decoupled, asynchronous architecture, prioritizing **High Availability** for the ingestion endpoints and **Consistency/Security** during processing.

1. **Ingestion (Producer):** A mock Python service generates high-velocity JSON transaction payloads (simulating payment gateways) and pushes them to a distributed message queue.  
2. **Buffering (Kafka):** Apache Kafka acts as the resilient buffer, decoupling the application layer from the analytical database to prevent backpressure.  
3. **Stream Processing (Consumer):** A Python consumer service acts as a security and analysis middleware:  
   * **Data Masking:** Enforces edge-level PCI-DSS compliance by identifying and redacting Primary Account Numbers (PAN / Credit Cards) before permanent storage.  
   * **Stateful Fraud Detection:** Maintains in-memory user transaction history to calculate velocity metrics (e.g., flagging \>3 transactions within a rolling 60-second window).  
   * **Resilience (DLQ):** Implements a Dead Letter Queue pattern to safely route malformed JSON payloads, preventing consumer crashes.  
4. **Hot Storage (Elasticsearch):** Processed, secure logs are indexed into Elasticsearch for rapid $O(\\log n)$ searchability.  
5. **Observability (Kibana):** A frontend visualization layer for real-time monitoring of transaction volume, fraud alerts, and pipeline health.

## **⚙️ Technology Stack**

* **Infrastructure:** Docker & Docker Compose  
* **Message Broker:** Apache Kafka (KRaft mode)  
* **Stream Processing:** Python (`confluent-kafka` client)  
* **Search & Storage:** Elasticsearch (NoSQL, Inverted Index)  
* **Visualization:** Kibana

## **🚀 How to Run Locally**

### **Prerequisites**

* [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running.  
* Python 3.9+ installed.

### **1\. Spin up the Infrastructure**

This will start Kafka, Elasticsearch, and Kibana in detached mode.

docker compose up \-d

*Wait \~60 seconds for Elasticsearch to fully initialize and pass its health checks.*

### **2\. Install Python Dependencies**

pip install confluent-kafka elasticsearch

### **3\. Start the Pipeline**

You will need two separate terminal windows.

**Terminal A: Start the Consumer (The Processor)** Run the consumer first so it is ready and listening on the Kafka topic.

python masking\_consumer.py

**Terminal B: Start the Producer (The Financial App)** Start generating the simulated financial transactions.

python mock\_producer.py

### **4\. Observe the Results**

Watch the output in **Terminal A** (`masking_consumer.py`). You will see:

* `✅ Processed`: Standard transactions with securely masked credit card numbers.  
* `🚨 FRAUD ALERT!`: Transactions flagged by the stateful velocity engine.  
* `☠️ POISON MESSAGE ROUTED TO DLQ`: Malformed payloads caught and diverted to the Dead Letter Queue.

### **5\. Visualize in Kibana**

1. Open your browser and navigate to `http://localhost:5601`.  
2. Go to **Stack Management \-\> Data Views** (or Index Patterns).  
3. Create a data view matching the index name: `secure-transactions-log`.  
4. Use the **Discover** tab to search and filter your processed logs in real-time.

## **🛑 Clean Up**

To safely shut down and remove the containers and network:

docker compose down

## **🧠 Core CS Trade-offs Demonstrated**

* **Availability over Strict Consistency at Ingestion:** By using Kafka, the system ensures that the mock financial application is never blocked, even if the downstream database goes offline.  
* **Idempotency:** Elasticsearch document IDs (`event_id`) are used to prevent duplicate log entries in the event of consumer retries or network partition failures.  
* **Edge-Level Compliance:** Processing raw data *before* storage ensures that sensitive PII never hits a permanent disk in plain text.

