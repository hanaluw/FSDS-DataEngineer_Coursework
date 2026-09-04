import json
import random
import time
from datetime import timedelta, datetime, timezone
 
import numpy as np
import pandas as pd
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField
 
from ...config import *
 
TOPIC_USERS = "news_users"
 
_schema_registry_client = SchemaRegistryClient({"url": "http://localhost:8081"})
_user_serializer = AvroSerializer(_schema_registry_client, USER_SCHEMA_STR)
 
NEW_USERS_RANGE = (0, 2000)       # số user mới random mỗi lần chạy
PUBLISH_INTERVAL_SEC = 0.05        # nghỉ giữa mỗi user khi publish
 
 
def _load_jsonl(path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    records = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return pd.DataFrame(records)
 
 
def _max_value(path, col, default=0):
    df = _load_jsonl(path)
    if df.empty or col not in df:
        return default
    return df[col].max()
 
 
def _new_user(uid: int) -> dict:
    created = datetime(random.randint(2020, 2025), random.randint(1, 12), random.randint(1, 28), tzinfo=timezone.utc)
    # created = datetime.now(timezone.utc) - timedelta(days=random.randint(0, 3))
    return {
        "user_id": uid,
        "created_at": created.isoformat(),
        "device_preference": random.choices(
            ["mobile", "desktop", "tablet"], weights=[70, 25, 5])[0],
        "favorite_referrer": random.choices(
            ["facebook", "google", "zalo", "direct", "email"],
            weights=[45, 25, 15, 10, 5])[0],
    }
 
 
def generate_new_users(n: int | None = None) -> list[dict]:
    """Sinh n user mới, tiếp nối user_id từ file đã lưu. Không phụ thuộc article."""
    start_id = int(_max_value(USER_OUTPUT_FILE, "user_id", default=0)) + 1
    n = n if n is not None else random.randint(*NEW_USERS_RANGE)
    return [_new_user(uid) for uid in range(start_id, start_id + n)]
 
 
def create_kafka_producer() -> Producer:
    return Producer({
        "bootstrap.servers": "localhost:9092",
        "linger.ms": 50,
        "batch.num.messages": 1000,
        "acks": "all",
        "retries": 5,
        "enable.idempotence": True,
    })
 
 
def delivery_report(err, msg):
    if err:
        print(f"[ERR] Delivery failed: {err}")
    else:
        print(f"[OK] {msg.topic()} [{msg.partition()}] @ {msg.offset()}")
 
 
def send_dlq(producer: Producer, record: dict) -> None:
    producer.produce(DLQ_TOPIC_USERS, value=json.dumps(record, default=str, ensure_ascii=False).encode("utf-8"))
    producer.poll(0)
 
 
def send_to_kafka(producer: Producer, record: dict, attempt: int = 0) -> None:
    try:
        value = _user_serializer(record, SerializationContext(TOPIC_USERS, MessageField.VALUE))
        producer.produce(TOPIC_USERS, value=value, on_delivery=delivery_report)
        producer.poll(0)
    except Exception as e:
        if attempt < MAX_RETRY:
            send_to_kafka(producer, record, attempt + 1)
        else:
            print(f"[DLQ] news_users thất bại sau {MAX_RETRY} lần retry: {e}")
            send_dlq(producer, record)
 
 
def _append_jsonl(record: dict, path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, default=str, ensure_ascii=False) + "\n")
 
 
def publish_and_save_users(users: list[dict]) -> None:
    """Publish lên Kafka đến đâu, lưu JSONL đến đấy — Ctrl+C giữa chừng không mất user đã publish."""
    if not users:
        return
    producer = create_kafka_producer()
    for record in users:
        send_to_kafka(producer, record)
        _append_jsonl(record, USER_OUTPUT_FILE)
        time.sleep(PUBLISH_INTERVAL_SEC)
    producer.flush()
 
 
if __name__ == "__main__":
    import argparse
 
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=None, help="Số user mới cần sinh (mặc định random 5-15)")
    args = parser.parse_args()
 
    new_users = generate_new_users(args.n)
    print(f"User mới: {len(new_users)} (id {new_users[0]['user_id']} → {new_users[-1]['user_id']})")
    publish_and_save_users(new_users)