# Real-Time Social Media Streaming Lakehouse

A hands-on data engineering project exploring real-time streaming ingestion, transformation, and lakehouse storage using **Apache Kafka**, **Apache Spark Structured Streaming**, and **Delta Lake** on **Databricks**.

[![Apache Kafka](https://img.shields.io/badge/Streaming-Apache%20Kafka-black?logo=apachekafka)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Engine-Apache%20Spark-E25A1C?logo=apachespark)](https://spark.apache.org/)
[![Databricks](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks)](https://databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Storage-Delta%20Lake-00ADD8?logo=delta)](https://delta.io/)
[![AWS](https://img.shields.io/badge/Cloud-AWS-232F3E?logo=amazon-aws)](https://aws.amazon.com/)

---

## 1. Project Overview

During major national events such as elections, public social media activity surges rapidly. Ingesting and analyzing these discussions in real time requires a distributed streaming architecture rather than traditional daily batch jobs.

This is an MSc Big Data Analytics student project built to get hands-on practice with real-time data streaming. It simulates a live stream of social media posts discussing the **2025 Philippine Elections**, sends them through Apache Kafka, cleans and processes them with PySpark Structured Streaming on Databricks, saves them in three Delta tables (Bronze ➔ Silver ➔ Gold), and shows live results on a Databricks dashboard.

### Key Highlights:
- **Stream Volume:** Processed **640,000+ simulated election posts** and **27.9M+ engagement points**.
- **Top Trending Topics:** Tracked trending hashtags in real time, led by **`#halalan2025`** (439,000+ posts) and **`#eleksyon2025`**.
- **Kafka Partitioning:** Split incoming events across 3 partitions with UTC timestamps and sentiment scores.
- **3-Layer Delta Tables:** Built Bronze, Silver, and Gold tables to store raw data, clean/deduplicate records, and calculate summary counts.

---

### 📊 Databricks Dashboard

![Real-Time Philippine Election Social Media Intelligence Dashboard](assets/databricks_dashboard.png)

---

## 2. Tools Used

- **Apache Kafka:** Receives and buffers live JSON posts (`social-media-posts` topic, 3 partitions) using internal and external listeners via NodePort `30094`.
- **Apache Spark / PySpark:** Reads Kafka in micro-batches (`AvailableNow`), parses JSON columns, computes engagement scores, and uses a 10-minute watermark when removing duplicates.
- **Delta Lake (Bronze ➔ Silver ➔ Gold):** Stores raw posts in Bronze, cleaned posts in Silver, and hashtag/user totals in Gold.
- **AWS EC2 & Kubernetes:** Runs Kafka and Zookeeper inside Docker containers using Minikube on an Amazon EC2 Linux server with a static Elastic IP.
- **Databricks & SQL:** Runs serverless PySpark notebooks, stores streaming checkpoints in a Unity Catalog Volume, and powers the live dashboard.
- **Python & Shell Scripts:** Python script (`kafka-python`) for streaming posts plus helper shell scripts to restart the stream on EC2.

---

## 3. System Architecture

```mermaid
flowchart TD
    subgraph AWS ["AWS Infrastructure (EC2 + Elastic IP)"]
        PROD["Python Event Stream Producer<br/>(Dynamic Timestamps & Sentiment)"]
        KAFKA["Apache Kafka & Zookeeper<br/>(Topic: 'social-media-posts', 3 Partitions)"]
        PROD -->|"JSON Stream"| KAFKA
    end

    subgraph Databricks ["Databricks Lakehouse Platform"]
        KAFKA -->|"NodePort 30094"| BRONZE_INGEST["01_kafka_bronze_ingest<br/>(Trigger.AvailableNow)"]
        
        subgraph Medallion ["Delta Lake Medallion Architecture"]
            BRONZE_INGEST -->|"Append-Only"| BRONZE[("Bronze Layer<br/>bronze_social_media_raw")]
            
            BRONZE -->|"Structured Streaming"| SILVER_INGEST["02_silver_transformations<br/>(Watermarking & Deduplication)"]
            SILVER_INGEST -->|"Clean Records"| SILVER[("Silver Layer<br/>silver_social_media_posts")]
            SILVER_INGEST -.->|"Corrupted JSON"| DLQ[("Dead-Letter Queue<br/>quarantine_corrupt_events")]
            
            SILVER -->|"Aggregation"| GOLD_INGEST["03_gold_aggregations"]
            GOLD_INGEST -->|"Hashtag Metrics"| GOLD_HASH[("Gold Layer<br/>gold_trending_hashtags")]
            GOLD_INGEST -->|"User Engagement"| GOLD_USER[("Gold Layer<br/>gold_active_users")]
        end

        subgraph Lakeview ["Databricks Lakeview Dashboard"]
            GOLD_HASH --> DASH["Analytics Dashboard<br/>(Trending Hashtags & User Metrics)"]
            GOLD_USER --> DASH
        end
    end
```

---

## 4. Medallion Pipeline Architecture

| Layer | Delta Table | Role & Purpose | Key Operations |
| :--- | :--- | :--- | :--- |
| **Bronze** | `bronze_social_media_raw` | Raw Ingestion | Stores raw JSON messages from Kafka with topic metadata (`partition`, `offset`, `timestamp`) for replayability. |
| **Silver** | `silver_social_media_posts` | Cleaning & Standardization | Parses JSON schema, filters malformed payloads to a Dead-Letter Queue (DLQ), calculates engagement score, and applies watermarked deduplication. |
| **Gold** | `gold_trending_hashtags`<br/>`gold_active_users` | Business Aggregations | Explodes hashtags, calculates total post counts and engagement, and tracks active users for dashboarding. |

---

## 5. What I Learned & Challenges Solved

### 1. Connecting Databricks to Kafka Inside Kubernetes
- **Challenge:** Databricks runs in the cloud and needs to connect to Kafka running inside Minikube on EC2. By default, Kafka only shares its internal cluster address, and normal EC2 public IPs change after a restart.
- **What I Did:** Attached a static **AWS Elastic IP** to EC2 and set up two Kafka listeners:
  ```yaml
  KAFKA_LISTENERS: "INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9094"
  KAFKA_ADVERTISED_LISTENERS: "INTERNAL://kafka-service:9092,EXTERNAL://<EC2_ELASTIC_IP>:30094"
  ```
  This kept local pods talking on `9092` while allowing Databricks to read from NodePort `30094`.

### 2. Avoiding Memory Errors When Removing Duplicates
- **Challenge:** Using `.dropDuplicates(["event_id"])` on a stream forces Spark to remember every ID it has ever seen in memory, which can eventually cause Out-Of-Memory (OOM) errors.
- **What I Did:** Added a 10-minute watermark before removing duplicates so Spark clears old IDs safely:
  ```python
  deduped_silver_df = (
      valid_events_df
      .withWatermark("event_timestamp", "10 minutes")
      .dropDuplicates(["event_id", "event_timestamp"])
  )
  ```

### 3. Handling Broken JSON Records
- **Challenge:** If a message has invalid JSON, a streaming job can fail unless bad records are separated.
- **What I Did:** Checked `data.isNull` after parsing JSON. Valid posts go to the Silver table, while broken records are saved separately into `quarantine_corrupt_events` so the pipeline keeps running.

### 4. Saving Streaming Checkpoints in Unity Catalog
- **Challenge:** Databricks Free/Serverless restricts older root `/tmp/` and `dbfs:/` folders.
- **What I Did:** Stored checkpoint folders inside a **Unity Catalog Volume**:
  ```python
  CHECKPOINT_PATH = f"/Volumes/{curr_cat}/{curr_sch}/lakehouse_checkpoints/bronze_stream"
  ```

---

## 6. Repository Structure

```text
├── assets/                             # Real-time dashboard screenshots and architecture assets
│   └── databricks_dashboard.png        # Live Databricks Lakeview executive dashboard
├── dashboard/                          # Databricks SQL Queries for Lakeview
│   └── queries.sql                     # Aggregation queries for dashboard charts
├── databricks/                         # PySpark Lakehouse Notebooks
│   ├── 01_kafka_bronze_ingest.py       # Ingests raw Kafka stream into Delta Bronze
│   ├── 02_silver_transformations.py    # Schema enforcement, DLQ & deduplication
│   └── 03_gold_aggregations.py         # Business aggregations for Gold tables
├── infra/                              # AWS Cloud Setup & Stream Scripts
│   ├── 01_aws_infra_setup.sh           # VPC, Subnet, EC2, and Security Group setup
│   ├── start_lakehouse_stream.sh       # Automated EC2 streaming restart script
│   └── teardown.sh                     # Cleanup script to terminate resources
├── kubernetes/                         # Kubernetes Manifests
│   ├── kafka/                          # Kafka & Zookeeper deployments and service
│   └── producer/                       # Event streamer ConfigMap and deployment
├── producer/                           # Python Event Streamer
│   ├── Dockerfile                      # Container file for the streamer
│   ├── producer.py                     # Streaming producer script with sentiment logic
│   └── requirements.txt                # Python dependencies (kafka-python, requests)
└── README.md                           # Project Documentation
```

---

## 7. How to Run the Project

### Prerequisites
- AWS Account with an EC2 instance (`t3.small` or larger)
- Docker and Minikube installed on the EC2 instance
- A Databricks workspace (Free Community / Serverless Edition)

### Step 1: Start Kafka on Kubernetes (EC2)
```bash
minikube start --driver=docker
kubectl apply -f kubernetes/kafka/kafka-deployment.yaml
kubectl apply -f kubernetes/kafka/kafka-service.yaml
nohup kubectl port-forward --address 0.0.0.0 svc/kafka-service 30094:9094 > /dev/null 2>&1 &
```

### Step 2: Start the Event Stream Producer
```bash
python3 -m venv venv && source venv/bin/activate
pip install -r producer/requirements.txt
python3 producer/producer.py
```

### Step 3: Run the Databricks Lakehouse Pipeline
1. Import the notebooks from `databricks/` into your Databricks workspace.
2. In `01_kafka_bronze_ingest.py`, set your EC2 public IP address:
   ```python
   KAFKA_BOOTSTRAP = "<YOUR_EC2_PUBLIC_IP>:30094"
   ```
3. Run the notebooks sequentially or configure a **Databricks Workflows** job:
   - Task 1: `01_kafka_bronze_ingest`
   - Task 2: `02_silver_transformations` (depends on Task 1)
   - Task 3: `03_gold_aggregations` (depends on Task 2)

---

## 8. Author

- **Name:** Yeshwanth Kumar H
- **Course:** MSc Big Data Analytics Student, St. Joseph's University, Bengaluru
- **GitHub:** [@Yeshwanth-Kumar-H](https://github.com/Yeshwanth-Kumar-H)
