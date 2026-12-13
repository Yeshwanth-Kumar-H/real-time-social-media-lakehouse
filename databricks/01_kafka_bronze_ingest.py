# Databricks Notebook: 01_kafka_bronze_ingest
# Reads raw JSON events from Kafka and stores them in the Bronze Delta table.

# COMMAND ----------
import socket
from pyspark.sql.functions import col, current_timestamp

curr_cat = spark.catalog.currentCatalog()
curr_sch = spark.catalog.currentDatabase()
print(f"Catalog: {curr_cat} | Schema: {curr_sch}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {curr_cat}.{curr_sch}.lakehouse_checkpoints")
CHECKPOINT_BASE = f"/Volumes/{curr_cat}/{curr_sch}/lakehouse_checkpoints"
CHECKPOINT_BRONZE = f"{CHECKPOINT_BASE}/bronze_stream"
print(f"Checkpoint path: {CHECKPOINT_BRONZE}")

# COMMAND ----------
# Check if EC2 Kafka port is reachable before starting the stream
BROKER_IP = spark.conf.get("pipeline.kafka.broker", "<YOUR_EC2_ELASTIC_IP>")
BROKER_PORT = 30094

sock = socket.socket()
sock.settimeout(5)
status = sock.connect_ex((BROKER_IP, BROKER_PORT))
sock.close()
if status == 0:
    print(f"Connected to Kafka broker at {BROKER_IP}:{BROKER_PORT}")
else:
    print(f"Connection failed (code {status})")

# COMMAND ----------
# Databricks Serverless requires Trigger.AvailableNow instead of continuous processingTime
KAFKA_BOOTSTRAP_SERVERS = f"{BROKER_IP}:{BROKER_PORT}"
KAFKA_TOPIC = "social-media-posts"

kafka_stream_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .option("maxOffsetsPerTrigger", 10000)
    .load()
)

bronze_df = kafka_stream_df.select(
    col("key").cast("string").alias("kafka_key"),
    col("value").cast("string").alias("raw_payload"),
    col("topic").alias("kafka_topic"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    col("timestamp").alias("kafka_event_time"),
    current_timestamp().alias("_ingest_timestamp"),
)

bronze_query = (
    bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_BRONZE)
    .trigger(availableNow=True)
    .toTable("bronze_social_media_raw")
)

bronze_query.awaitTermination()
print("Bronze ingestion complete.")

# COMMAND ----------
total_records = spark.table("bronze_social_media_raw").count()
print(f"Total rows in bronze_social_media_raw: {total_records:,}")

# COMMAND ----------
display(spark.table("bronze_social_media_raw").orderBy(col("_ingest_timestamp").desc()).limit(10))
