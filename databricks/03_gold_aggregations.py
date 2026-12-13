# Databricks Notebook: 03_gold_aggregations
# Aggregates Silver posts into Gold summary tables for hashtags and active users.

# COMMAND ----------
from pyspark.sql.functions import col, explode, count, avg, sum as _sum, round as _round

silver_df = spark.table("silver_social_media_posts")
print(f"Reading silver_social_media_posts ({silver_df.count():,} rows)")

# COMMAND ----------
# Explode the hashtags array so each hashtag gets counted individually
gold_hashtags_df = (
    silver_df
    .select(
        explode(col("hashtags")).alias("hashtag"),
        col("sentiment_score"),
        col("engagement_score"),
    )
    .groupBy("hashtag")
    .agg(
        count("hashtag").alias("total_posts"),
        _round(avg("sentiment_score"), 3).alias("avg_sentiment"),
        _sum("engagement_score").alias("total_engagement"),
    )
    .orderBy(col("total_posts").desc())
)

gold_hashtags_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_trending_hashtags")
print("Updated gold_trending_hashtags.")

# COMMAND ----------
gold_users_df = (
    silver_df
    .groupBy("username")
    .agg(
        count("event_id").alias("total_tweets"),
        _sum("likes").alias("total_likes"),
        _sum("retweets").alias("total_retweets"),
        _sum("engagement_score").alias("total_engagement"),
        _round(avg("sentiment_score"), 3).alias("user_avg_sentiment"),
    )
    .orderBy(col("total_tweets").desc())
)

gold_users_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_active_users")
print("Updated gold_active_users.")

# COMMAND ----------
display(spark.table("gold_trending_hashtags").limit(10))

# COMMAND ----------
display(spark.table("gold_active_users").limit(10))
