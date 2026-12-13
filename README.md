# Real-Time Social Media Streaming Lakehouse

An MSc Big Data Analytics student project exploring real-time streaming ingestion, data cleaning, and dashboarding using **Apache Kafka**, **PySpark Structured Streaming**, **Delta Lake**, **Databricks**, and **AWS**.

[![Apache Kafka](https://img.shields.io/badge/Streaming-Apache%20Kafka-black?logo=apachekafka)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Engine-Apache%20Spark-E25A1C?logo=apachespark)](https://spark.apache.org/)
[![Databricks](https://img.shields.io/badge/Platform-Databricks-FF3621?logo=databricks)](https://databricks.com/)
[![Delta Lake](https://img.shields.io/badge/Storage-Delta%20Lake-00ADD8?logo=delta)](https://delta.io/)
[![AWS](https://img.shields.io/badge/Cloud-AWS-232F3E?logo=amazon-aws)](https://aws.amazon.com/)

---

## 1. The Problem
During major events like elections, social media posts and hashtags move rapidly every second. Traditional **batch processing** ("store all data first and analyze it later") causes delays and misses trending topics while they are actively happening.

**Goal:** Build a hands-on streaming pipeline that sends, cleans, stores, and visualizes simulated election social media posts continuously as they arrive.

---

## 2. Approach & System Architecture

```mermaid
flowchart TD
    subgraph AWS ["AWS Infrastructure (EC2 + Elastic IP)"]
        PROD["Python Event Stream Producer<br/>(Dynamic Timestamps & Sentiment)"]
        KAFKA["Apache Kafka & Zookeeper<br/>(Topic: 'social-media-posts', 3 Partitions)"]
        PROD -->|"JSON Stream"| KAFKA
    end

    subgraph Databricks ["Databricks Lakehouse Platform"]
        KAFKA -->|"NodePort 30094"| BRONZE_INGEST["01_kafka_bronze_ingest<br/>(Trigger.AvailableNow)"]
        
        subgraph Medallion ["Delta Lake 3-Layer Pipeline"]
            BRONZE_INGEST -->|"Append-Only"| BRONZE[("Bronze Layer<br/>bronze_social_media_raw")]
            
            BRONZE -->|"Structured Streaming"| SILVER_INGEST["02_silver_transformations<br/>(Watermarking & Deduplication)"]
            SILVER_INGEST -->|"Clean Records"| SILVER[("Silver Layer<br/>silver_social_media_posts")]
            SILVER_INGEST -.->|"Corrupted JSON"| DLQ[("Quarantine Table<br/>quarantine_corrupt_events")]
            
            SILVER -->|"Aggregation"| GOLD_INGEST["03_gold_aggregations"]
            GOLD_INGEST -->|"Hashtag Metrics"| GOLD_HASH[("Gold Layer<br/>gold_trending_hashtags")]
            GOLD_INGEST -->|"User Engagement"| GOLD_USER[("Gold Layer<br/>gold_active_users")]
        end

        subgraph Lakeview ["Databricks SQL Dashboard"]
            GOLD_HASH --> DASH["Analytics Dashboard<br/>(Trending Hashtags & User Metrics)"]
            GOLD_USER --> DASH
        end
    end
```

### Step-by-Step Flow
1. **Event Streaming (AWS EC2 + Docker + Kubernetes + Kafka):**
   - Deployed **Apache Kafka** and **Zookeeper** inside Docker containers managed by **Minikube (Kubernetes)** on an **AWS EC2** Linux server with a static **Elastic IP**.
   - A Python producer (`producer/producer.py`) generates simulated **2025 Philippine Election** JSON posts with UTC timestamps and sentiment scores into the Kafka topic `social-media-posts` (3 partitions).
2. **3-Layer Medallion Processing (Databricks + PySpark + Delta Lake):**
   - **Bronze (`01_kafka_bronze_ingest.py` ➔ `bronze_social_media_raw`):** Reads Kafka in micro-batches (`Trigger.AvailableNow`) and saves raw JSON payloads plus partition/offset metadata.
   - **Silver (`02_silver_transformations.py` ➔ `silver_social_media_posts`):** Parses JSON schema, separates malformed JSON into `quarantine_corrupt_events`, adds engagement scores, and removes duplicate posts using a 10-minute event-time watermark.
   - **Gold (`03_gold_aggregations.py` ➔ `gold_trending_hashtags`, `gold_active_users`):** Unpacks hashtag arrays and counts total posts, average sentiment, and engagement by hashtag and user.
3. **Visualization (Databricks SQL):** Queries the Gold and Silver Delta tables to power a live dashboard.

### Tools Used
* **AWS EC2, VPC, Elastic IP, Docker & Minikube (Kubernetes):** Cloud server and container setup for Kafka.
* **Apache Kafka:** Buffers incoming JSON streams across 3 partitions.
* **Databricks, PySpark & Delta Lake:** Stream processing, 3-layer tables, and Unity Catalog Volume checkpoints.
* **Databricks SQL & Python:** Dashboard queries and event producer script.

---

## 3. Results, Dashboard & What I Learned

### Key Results
* **Processed Volume:** Ingested and processed **640,000+ simulated election posts** and **27.9M+ engagement points**.
* **Top Trending Hashtags:** Identified **`#halalan2025`** (439,000+ posts) and **`#eleksyon2025`** in real time.

### Databricks Dashboard Screenshot
![Real-Time Philippine Election Social Media Intelligence Dashboard](assets/databricks_dashboard.png)

### Key Technical Problems Solved While Building
1. **Connecting Databricks to Kafka Inside Kubernetes:** Set up internal (`9092`) and external (`30094`) Kafka listeners with a static **AWS Elastic IP** so cloud Databricks could reach Kafka after EC2 restarts:
   ```yaml
   KAFKA_LISTENERS: "INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9094"
   KAFKA_ADVERTISED_LISTENERS: "INTERNAL://kafka-service:9092,EXTERNAL://<EC2_ELASTIC_IP>:30094"
   ```
2. **Preventing Memory Crashes During Deduplication:** Added `.withWatermark("event_timestamp", "10 minutes")` before `.dropDuplicates(["event_id", "event_timestamp"])` so Spark clears old IDs from memory.
3. **Handling Broken JSON Records:** Routed malformed rows (`data.isNull`) into `quarantine_corrupt_events` so bad data doesn't stop the stream.
4. **Saving Streaming Checkpoints Safely:** Stored offsets in a Unity Catalog Volume (`/Volumes/{curr_cat}/{curr_sch}/lakehouse_checkpoints/bronze_stream`) instead of restricted DBFS paths.

---

## 4. Repository Structure & How to Run

```text
├── assets/                             # Dashboard screenshot
│   └── databricks_dashboard.png
├── dashboard/                          # Databricks SQL queries
│   └── queries.sql
├── databricks/                         # PySpark Bronze, Silver, Gold notebooks
│   ├── 01_kafka_bronze_ingest.py
│   ├── 02_silver_transformations.py
│   └── 03_gold_aggregations.py
├── infra/                              # AWS setup, restart, and teardown scripts
│   ├── 01_aws_infra_setup.sh
│   ├── start_lakehouse_stream.sh
│   └── teardown.sh
├── kubernetes/                         # Kubernetes deployment and service YAMLs
│   ├── kafka/
│   └── producer/
├── producer/                           # Python event producer & Dockerfile
│   ├── Dockerfile
│   ├── producer.py
│   └── requirements.txt
└── README.md
```

### Quick Start
1. **Start Kafka on Kubernetes (EC2):**
   ```bash
   minikube start --driver=docker
   kubectl apply -f kubernetes/kafka/kafka-deployment.yaml
   kubectl apply -f kubernetes/kafka/kafka-service.yaml
   nohup kubectl port-forward --address 0.0.0.0 svc/kafka-service 30094:9094 > /dev/null 2>&1 &
   ```
2. **Run the Python Producer:**
   ```bash
   python3 -m venv venv && source venv/bin/activate
   pip install -r producer/requirements.txt
   python3 producer/producer.py
   ```
3. **Run Databricks Notebooks:** Import `databricks/` notebooks into Databricks, set `BROKER_IP` in `01_kafka_bronze_ingest.py`, and run `01` ➔ `02` ➔ `03`.

---

## 5. Author
- **Name:** Yeshwanth Kumar H
- **Course:** MSc Big Data Analytics Student, St. Joseph's University, Bengaluru
- **GitHub:** [@Yeshwanth-Kumar-H](https://github.com/Yeshwanth-Kumar-H)
