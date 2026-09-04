import json
import random
import time
from datetime import datetime, timezone, timedelta

import numpy as np
import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

from ...config import *
TOPIC = "news_user_events"

_schema_registry_client = SchemaRegistryClient({"url": "http://localhost:8081"})
_event_serializer = AvroSerializer(_schema_registry_client, EVENT_SCHEMA_STR)

DEVICE_TYPES = ["mobile", "desktop", "tablet"]

REACTIONS = ["insightful", "agree", "concern", "disagree"]
REACTION_WEIGHTS = [0.45, 0.35, 0.15, 0.05]

SHARE_PLATFORMS = ["facebook", "zalo", "copy_link"]
SHARE_WEIGHTS = [0.65, 0.25, 0.10]

COMMENTS = ["Bài viết rất hữu ích.",
            "Thông tin khá thú vị.",
            "Phân tích rất rõ ràng.",
            "Đáng để theo dõi.",
            "Cần thêm dữ liệu minh chứng.",
            "Quan điểm khá hợp lý.",
            "Xu hướng này rất đáng chú ý.",
            "Hy vọng có bài phân tích tiếp.",
            "Cảm ơn tác giả.",
            "Đây là góc nhìn mới."]

RELOAD_INTERVAL_SEC = 30  # re-check master files for new articles/users


def _load_jsonl(path) -> pd.DataFrame:
    records = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return pd.DataFrame(records)


def load_articles() -> list[dict]:
    df = _load_jsonl(BATCH_OUTPUT_FILE)
    df["pub_date"] = pd.to_datetime(df["pub_date"], errors="coerce")
    return df.to_dict("records")

def load_users() -> list[int]:
    df = _load_jsonl(USER_OUTPUT_FILE)
    return df["user_id"].tolist()

def create_base_event(article: dict, user_ids: list[int]) -> dict:
    now = datetime.now(timezone.utc).isoformat()
    return {
        "event_id": random.randint(100_000_000, 999_999_999),
        "event_type": None,
        "event_timestamp": now,
        "created_ts": now,
        "user_id": random.choice(user_ids),
        "session_id": random.randint(1_000_000, 9_999_999),
        "article_id": article["article_id"],
        "device_type": random.choice(DEVICE_TYPES),
    }

def _age_days(article: dict) -> int:
    return max(0, (datetime.now(timezone.utc) - article["pub_date"].to_pydatetime()).days)


def simulate_article_view(event: dict, article: dict, age_days: int) -> dict:
    event = event.copy()
    event["event_type"] = "article_view"
    event["view_weight"] = 0.60 if age_days <= 1 else 0.05
    event["read_duration_seconds"] = random.randint(5, 600)
    event["scroll_depth_pct"] = random.randint(10, 100)
    return event


def simulate_reaction(event: dict, article: dict, age_days: int) -> dict:
    event = event.copy()
    event["event_type"] = "reaction"
    event["reaction_type"] = random.choices(REACTIONS, weights=REACTION_WEIGHTS, k=1)[0]
    return event


def simulate_comment(event: dict, article: dict, age_days: int) -> dict:
    event = event.copy()
    comment = random.choice(COMMENTS)
    event["event_type"] = "comment_post"
    event["comment_text"] = comment
    event["comment_length"] = len(comment)
    return event


def simulate_share(event: dict, article: dict, age_days: int) -> dict:
    event = event.copy()
    event["event_type"] = "share"
    event["share_platform"] = random.choices(SHARE_PLATFORMS, weights=SHARE_WEIGHTS, k=1)[0]
    return event


def apply_stream_effects(event: dict, age_days: int) -> list[dict]:
    event = event.copy()
    event["decay_weight"] = float(np.exp(-age_days / 30))
    event["is_late"] = random.random() < 0.18
    if event["is_late"]:
        delay = random.randint(1, 300)
        event["event_timestamp"] = (
            datetime.now(timezone.utc) - timedelta(seconds=delay)
        ).isoformat()
    event["is_duplicate"] = False

    events = [event]
    if random.random() < 0.02:
        duplicate = event.copy()
        duplicate["is_duplicate"] = True
        events.append(duplicate)
    return events

def is_burst_window() -> bool:
    now = datetime.now(timezone.utc).astimezone()  # ICT = UTC+7
    h, m = now.hour, now.minute
    return (h == 1 and m < 15) or (h == 5 and m < 15)

def create_kafka_producer(broker: str) -> Producer:
    return Producer({
        "bootstrap.servers": broker,
        "linger.ms": 50,
        "batch.num.messages": 1000,
        "acks": "all",
        "retries": 5,
        "enable.idempotence": True,
    })

def delivery_report(err, msg):
    if err:
        print(f"[ERR] Delivery failed: {err}")

def send_dlq(producer: Producer, record: dict) -> None:
    producer.produce(DLQ_TOPIC_EVENTS, value=json.dumps(record, default=str, ensure_ascii=False).encode("utf-8"))
    producer.poll(0)

def emit_event(producer: Producer, event: dict, attempt: int = 0) -> None:
    try:
        value = _event_serializer(event, SerializationContext(TOPIC, MessageField.VALUE))
        producer.produce(TOPIC, value=value, on_delivery=delivery_report)
        producer.poll(0)
        print(f"[{event.get('event_type')}] article_id={event['article_id']} user_id={event['user_id']}", flush=True)
    except Exception as e:
        if attempt < MAX_RETRY:
            emit_event(producer, event, attempt + 1)
        else:
            print(f"[DLQ] event thất bại sau {MAX_RETRY} lần retry: {e}")
            send_dlq(producer, event)

EVENT_SIMULATORS = [simulate_article_view, simulate_reaction, simulate_comment, simulate_share]
EVENT_WEIGHTS = [0.60, 0.18, 0.07, 0.15]


def run_stream(producer: Producer, rate: float, limit: int = 0):
    articles = load_articles()
    user_ids = load_users()
    last_reload = time.monotonic()
    delay = 1.0 / rate
    emitted = 0

    while True:
        if time.monotonic() - last_reload >= RELOAD_INTERVAL_SEC:
            articles = load_articles()
            user_ids = load_users()
            last_reload = time.monotonic()

        burst_size = random.choices([5, 10, 20, 50], weights=[0.4, 0.3, 0.2, 0.1])[0] \
             if is_burst_window() else 1
        
        for _ in range(burst_size):
            article = random.choice(articles)
            age_days = _age_days(article)
            event = create_base_event(article, user_ids)
            simulator = random.choices(EVENT_SIMULATORS, weights=EVENT_WEIGHTS, k=1)[0]
            event = simulator(event, article, age_days)

            for record in apply_stream_effects(event, age_days):
                emit_event(producer, record)
                emitted += 1
                if limit and emitted >= limit:
                    producer.flush()
                    return

        time.sleep(delay)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=float, default=2.0)
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--broker", type=str, default="localhost:9092")
    args = parser.parse_args()

    producer = create_kafka_producer(args.broker)
    try:
        run_stream(producer, rate=args.rate, limit=args.limit)
    finally:
        producer.flush()