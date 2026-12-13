#!/usr/bin/env python3
"""Kafka event stream producer for simulated Philippine 2025 election posts."""

import csv
import json
import logging
import os
import random
import re
import signal
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:30094")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "social-media-posts")
DATASET_PATH = os.getenv("DATASET_PATH", "/home/ec2-user/dataset/philippine_elections_2025.csv")
STREAM_DELAY_SEC = float(os.getenv("STREAM_DELAY_SEC", "0.10"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "10"))
BASE_RETRY_DELAY_SEC = float(os.getenv("BASE_RETRY_DELAY_SEC", "1.0"))
MAX_RETRY_DELAY_SEC = float(os.getenv("MAX_RETRY_DELAY_SEC", "30.0"))

POS_WORDS = {"panalo", "galing", "support", "boto", "win", "good", "great", "love", "honest", "pagbabago"}
NEG_WORDS = {"corrupt", "incompetent", "talo", "galit", "bad", "hate", "scam", "pera", "fail", "kasinungalingan"}

running = True


def handle_exit_signal(signum, frame):
    global running
    logger.info("Stopping producer (signal %s)...", signum)
    running = False


signal.signal(signal.SIGINT, handle_exit_signal)
signal.signal(signal.SIGTERM, handle_exit_signal)


def estimate_sentiment(text: str) -> float:
    words = set(re.findall(r"\b\w+\b", text.lower()))
    pos = len(words & POS_WORDS)
    neg = len(words & NEG_WORDS)
    total = pos + neg
    if total == 0:
        return round(random.uniform(-0.1, 0.1), 3)
    return round((pos - neg) / float(total), 3)


def create_kafka_producer(servers: str) -> KafkaProducer:
    retries = 0
    while running and retries < MAX_RETRIES:
        try:
            logger.info("Connecting to Kafka broker at %s (attempt %d/%d)", servers, retries + 1, MAX_RETRIES)
            producer = KafkaProducer(
                bootstrap_servers=servers.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks=1,
                linger_ms=10,
                batch_size=32768,
                max_in_flight_requests_per_connection=5,
            )
            logger.info("Connected to Kafka broker.")
            return producer
        except NoBrokersAvailable:
            retries += 1
            if retries >= MAX_RETRIES:
                break
            delay = min(MAX_RETRY_DELAY_SEC, BASE_RETRY_DELAY_SEC * (2 ** retries))
            sleep_sec = random.uniform(0, delay)
            logger.warning("Kafka broker not ready, retrying in %.2fs...", sleep_sec)
            time.sleep(sleep_sec)

    logger.error("Could not connect to Kafka broker after %d attempts.", MAX_RETRIES)
    sys.exit(1)


def stream_election_dataset(producer: KafkaProducer):
    if not os.path.exists(DATASET_PATH):
        logger.error("Dataset file not found: %s", DATASET_PATH)
        return

    sent_count = 0
    cycle = 1

    while running:
        logger.info("Starting dataset cycle %d from %s", cycle, DATASET_PATH)
        with open(DATASET_PATH, mode="r", encoding="utf-8", errors="replace") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if not running:
                    break

                text = row.get("text", "").strip()
                if not text:
                    continue

                raw_tags = re.findall(r"#\w+", text)
                hashtags = [t.lower() for t in raw_tags] if raw_tags else ["#halalan2025"]
                primary_tag = hashtags[0]

                pseudo_author = row.get("pseudo_author_userName", "anon")
                author_verified = str(row.get("author_isBlueVerified", "False")).strip().lower() == "true"
                now_utc = datetime.now(timezone.utc).isoformat()

                payload = {
                    "event_id": f"tw_{row.get('pseudo_id', sent_count)}_{cycle}",
                    "user_id": f"usr_{pseudo_author}",
                    "username": f"user_{pseudo_author}",
                    "user_followers": random.randint(100, 15000),
                    "is_verified": author_verified,
                    "text": text,
                    "primary_hashtag": primary_tag,
                    "hashtags": hashtags,
                    "sentiment_score": estimate_sentiment(text),
                    "likes": int(row.get("likeCount") or 0),
                    "retweets": int(row.get("retweetCount") or 0),
                    "location": "Philippines",
                    "device": "Twitter Web App",
                    "timestamp": now_utc,
                    "original_created_at": row.get("createdAt", ""),
                }

                producer.send(topic=KAFKA_TOPIC, key=primary_tag, value=payload)
                sent_count += 1

                if sent_count % 500 == 0:
                    logger.info("Streamed %s posts (cycle %d, latest: %s)", f"{sent_count:,}", cycle, primary_tag)

                if STREAM_DELAY_SEC > 0:
                    time.sleep(STREAM_DELAY_SEC)

        cycle += 1


def main():
    logger.info("Starting producer -> broker=%s topic=%s", KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC)
    producer = create_kafka_producer(KAFKA_BOOTSTRAP_SERVERS)

    try:
        stream_election_dataset(producer)
    except Exception as e:
        if running:
            logger.error("Producer error: %s", e, exc_info=True)
    finally:
        producer.flush(timeout=5)
        producer.close(timeout=5)
        logger.info("Producer closed.")


if __name__ == "__main__":
    main()
