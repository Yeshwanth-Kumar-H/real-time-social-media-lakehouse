-- Databricks SQL dashboard queries for Gold and Silver Delta tables

-- 1. Top 10 Trending Hashtags
SELECT
    hashtag,
    total_posts,
    avg_sentiment,
    total_engagement
FROM gold_trending_hashtags
ORDER BY total_posts DESC
LIMIT 10;

-- 2. Top 10 Most Active Users
SELECT
    username,
    total_tweets,
    total_likes,
    total_retweets,
    total_engagement,
    user_avg_sentiment
FROM gold_active_users
ORDER BY total_tweets DESC
LIMIT 10;

-- 3. Sentiment Distribution
SELECT
    sentiment_label,
    COUNT(*) AS post_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 1) AS percentage
FROM silver_social_media_posts
GROUP BY sentiment_label
ORDER BY post_count DESC;

-- 4. Overall KPI Counters
SELECT
    COUNT(DISTINCT event_id) AS total_events_processed,
    COUNT(DISTINCT username) AS unique_active_users,
    ROUND(AVG(sentiment_score), 3) AS overall_platform_sentiment,
    SUM(engagement_score) AS total_community_engagement
FROM silver_social_media_posts;

-- 5. Device Breakdown
SELECT
    device,
    COUNT(*) AS post_count
FROM silver_social_media_posts
GROUP BY device
ORDER BY post_count DESC;

-- 6. Top Hashtag
SELECT
    hashtag AS top_hashtag
FROM gold_trending_hashtags
ORDER BY total_posts DESC
LIMIT 1;
