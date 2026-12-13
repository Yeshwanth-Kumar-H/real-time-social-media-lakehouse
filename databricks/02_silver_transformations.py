# Databricks Notebook: 02_silver_transformations
# Parses raw JSON from Bronze, separates malformed rows, deduplicates, and writes Silver table.

# COMMAND ----------
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    LongType, BooleanType, ArrayType,
)
from pyspark.sql.functions import col, from_json, to_timestamp, when

curr_cat = spark.catalog.currentCatalog()
curr_sch = spark.catalog.currentDatabase()
print(f"Catalog: {curr_cat} | Schema: {curr_sch}")

CHECKPOINT_BASE = f"/Volumes/{curr_cat}/{curr_sch}/lakehouse_checkpoints"
CHECKPOINT_SILVER = f"{CHECKPOINT_BASE}/silver_stream"
CHECKPOINT_QUARANTINE = f"{CHECKPOINT_BASE}/quarantine_stream"

# COMMAND ----------
social_post_schema = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("user_id", StringType(), nullable=False),
    StructField("username", StringType(), nullable=True),
    StructField("user_followers", LongType(), nullable=True),
    StructField("is_verified", BooleanType(), nullable=True),
    StructField("text", StringType(), nullable=True),
    StructField("primary_hashtag", StringType(), nullable=True),
    StructField("hashtags", ArrayType(StringType()), nullable=True),
    StructField("sentiment_score", DoubleType(), nullable=True),
    StructField("likes", LongType(), nullable=True),
    StructField("retweets", LongType(), nullable=True),
    StructField("location", StringType(), nullable=True),
    StructField("device", StringType(), nullable=True),
    StructField("timestamp", StringType(), nullable=True),
    StructField("original_created_at", StringType(), nullable=True),
])

# COMMAND ----------
bronze_stream = spark.readStream.format("delta").table("bronze_social_media_raw")
parsed_stream = bronze_stream.withColumn("data", from_json(col("raw_payload"), social_post_schema))

valid_events_df = (
    parsed_stream
    .filter(col("data.event_id").isNotNull())
    .select(
        col("data.event_id").alias("event_id"),
        col("data.user_id").alias("user_id"),
        col("data.username").alias("username"),
        col("data.user_followers").alias("user_followers"),
        col("data.is_verified").alias("is_verified"),
        col("data.text").alias("text"),
        col("data.primary_hashtag").alias("primary_hashtag"),
        col("data.hashtags").alias("hashtags"),
        col("data.sentiment_score").alias("sentiment_score"),
        when(col("data.sentiment_score") > 0.05, "Positive")
        .when(col("data.sentiment_score") < -0.05, "Negative")
        .otherwise("Neutral").alias("sentiment_label"),
        col("data.likes").alias("likes"),
        col("data.retweets").alias("retweets"),
        (col("data.likes") + (col("data.retweets") * 2)).alias("engagement_score"),
        col("data.location").alias("location"),
        col("data.device").alias("device"),
        to_timestamp(col("data.timestamp")).alias("event_timestamp"),
        col("data.original_created_at").alias("original_created_at"),
        col("_ingest_timestamp"),
    )
)

# Use a 10-minute watermark so Spark can drop old IDs while deduplicating
deduped_silver_df = (
    valid_events_df
    .withWatermark("event_timestamp", "10 minutes")
    .dropDuplicates(["event_id", "event_timestamp"])
)

silver_query = (
    deduped_silver_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_SILVER)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable("silver_social_media_posts")
)

# Keep malformed records aside instead of crashing the stream
quarantine_df = (
    parsed_stream
    .filter(col("data").isNull() | col("data.event_id").isNull())
    .select("raw_payload", "kafka_partition", "kafka_offset", "_ingest_timestamp")
)

quarantine_query = (
    quarantine_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_QUARANTINE)
    .trigger(availableNow=True)
    .toTable("quarantine_corrupt_events")
)

silver_query.awaitTermination()
quarantine_query.awaitTermination()
print("Silver transformation complete.")

# COMMAND ----------
silver_count = spark.table("silver_social_media_posts").count()
print(f"Total rows in silver_social_media_posts: {silver_count:,}")

# COMMAND ----------
display(spark.table("silver_social_media_posts").orderBy(col("event_timestamp").desc()).limit(10))
