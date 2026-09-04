import json
import random
import time
import numpy as np
import pandas as pd

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

from ...config import *

random.seed(42)
np.random.seed(42)

TOPIC_ARTICLES = "news_articles"

_schema_registry_client = SchemaRegistryClient({"url": "http://localhost:8081"})

# Serializer riêng cho từng phiên bản schema — chọn đúng cái theo batch_id khi publish.
_article_serializer_v1 = AvroSerializer(_schema_registry_client, ARTICLE_SCHEMA_STR_V1)
_article_serializer_v2 = AvroSerializer(_schema_registry_client, ARTICLE_SCHEMA_STR_V2)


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


def batch_load_articles(sample_size: int | None = None, random_state: int = 42) -> pd.DataFrame:
    records = []
    with RAW_JSON_FILE.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                records.append(json.loads(line))

    df = pd.DataFrame(records)[
        ["url", "site", "title", "author", "source", "pub_date",
         "category", "snippet", "tags", "related_articles"]]
    df["pub_date"] = pd.to_datetime(df["pub_date"], errors="coerce")

    # chỉ giữ article chưa từng lưu (theo url) để không sinh trùng khi chạy lại
    existing = _load_jsonl(BATCH_OUTPUT_FILE)
    if not existing.empty:
        df = df[~df["url"].isin(existing["url"])]

    if sample_size is not None:
        sample_size = min(sample_size, len(df))
        df = df.sample(n=sample_size, random_state=random_state)

    df = df.sort_values("pub_date").reset_index(drop=True)
    start_id = int(_max_value(BATCH_OUTPUT_FILE, "article_id", default=0)) + 1
    df.insert(0, "article_id", range(start_id, start_id + len(df)))
    return df


### Part 2 - Simulate fintech category skew
FINTECH_CATEGORIES = ["Digital Payment", "Digital Banking", "Lending",
                       "WealthTech", "InsurTech", "Blockchain", "Cryptocurrency",
                       "RegTech", "Cybersecurity", "Open Banking",
                       "Embedded Finance", "AI Finance", "Personal Finance",
                       "Digital Identity", "BNPL"]
CATEGORY_WEIGHTS = [0.65, 0.08, 0.05, 0.04, 0.02, 0.03, 0.02, 0.02, 0.03,
                    0.02, 0.01, 0.01, 0.01, 0.00, 0.00]


def simulate_fintech_categories(df: pd.DataFrame) -> pd.DataFrame:
    def assign():
        k = np.random.choice([1, 2], p=[0.8, 0.2])
        return random.choices(FINTECH_CATEGORIES, weights=CATEGORY_WEIGHTS, k=k)

    df = df.copy()
    df["fintech_categories"] = [assign() for _ in range(len(df))]
    return df


### Part 3 - Simulate batch metadata
def simulate_batch_metadata(df: pd.DataFrame, batch_id: int) -> pd.DataFrame:
    df = df.copy()
    df["batch_id"] = batch_id
    return df


### Part 4 - Simulate schema evolution
# FIX: schema version gắn với BATCH_ID (thời điểm crawler chạy / lần vận hành),
# KHÔNG suy ra từ pub_date (nội dung bài viết). sentiment_score chỉ tồn tại
# trong Avro schema v2 và chỉ được set khi batch_id >= SCHEMA_V2_START_BATCH_ID
# — mô phỏng đúng việc crawler được nâng cấp thêm tính năng sentiment tại
# MỘT THỜI ĐIỂM VẬN HÀNH CỤ THỂ, không liên quan gì đến ngày bài báo được viết.
def simulate_sentiment_if_v2(df: pd.DataFrame, batch_id: int) -> pd.DataFrame:
    df = df.copy()
    if batch_id >= SCHEMA_V2_START_BATCH_ID:
        df["sentiment_score"] = np.round(np.random.uniform(-1, 1, len(df)), 3)
        null_mask = np.random.rand(len(df)) < MISSING_RATE
        df.loc[null_mask, "sentiment_score"] = None
    return df


### Part 5 - Simulate missing values
MISSING_RATE = 0.05
MISSING_COLUMNS = ["author", "snippet", "tags", "related_articles"]


def simulate_missing_values(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col in MISSING_COLUMNS:
        mask = np.random.rand(len(df)) < MISSING_RATE
        df.loc[mask, col] = None
    return df

### Part 6 - Simulate out-of-order events
def simulate_out_of_order_events(df: pd.DataFrame) -> pd.DataFrame:
    return df.sample(frac=1, random_state=42).reset_index(drop=True)

### Part 6b - Simulate duplicate records (crawler re-scrape trùng article)
DUPLICATE_RATE = 0.05

def simulate_duplicates(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    dup_mask = np.random.rand(len(df)) < DUPLICATE_RATE
    duplicates = df[dup_mask].copy()
    if duplicates.empty:
        df["ingested_at"] = pd.Timestamp.now()
        return df
    duplicates["ingested_at"] = pd.Timestamp.now() + pd.to_timedelta(
        np.random.randint(1, 60, len(duplicates)), unit="m")
    df["ingested_at"] = pd.Timestamp.now()
    return pd.concat([df, duplicates], ignore_index=True)


def generate_batch_dataset(sample_size: int | None = None) -> tuple[pd.DataFrame, int]:
    articles = batch_load_articles(sample_size)
    articles = simulate_fintech_categories(articles)
    articles = simulate_missing_values(articles)

    batch_id = int(_max_value(BATCH_OUTPUT_FILE, "batch_id", default=0)) + 1
    articles = simulate_batch_metadata(articles, batch_id)
    articles = simulate_sentiment_if_v2(articles, batch_id)  # thay simulate_schema_evolution

    articles = simulate_duplicates(articles)
    articles = simulate_out_of_order_events(articles)

    return articles, batch_id


def create_kafka_producer() -> Producer:
    return Producer({
        "bootstrap.servers": "localhost:9092",
        "linger.ms": 50,
        "batch.num.messages": 1000,
        "acks": "all",
        "retries": 5,
        "enable.idempotence": True,
    })


def _clean_record(record: dict) -> dict:
    """Avro không chấp nhận NaN/NaT/Timestamp — chuyển về None hoặc string ISO."""
    cleaned = {}
    for k, v in record.items():
        if v is pd.NaT or isinstance(v, pd.Timestamp):
            cleaned[k] = None if pd.isna(v) else v.isoformat()
        elif isinstance(v, float) and np.isnan(v):
            cleaned[k] = None
        else:
            cleaned[k] = v
    return cleaned

def delivery_report(err, msg):
    if err:
        print(f"[ERR] Delivery failed: {err}")

def send_dlq(producer: Producer, record: dict, dlq_topic: str) -> None:
    producer.produce(dlq_topic, value=json.dumps(record, default=str, ensure_ascii=False).encode("utf-8"))
    producer.poll(0)

def send_to_kafka(producer: Producer, record: dict, topic: str, serializer: AvroSerializer,
                   dlq_topic: str, attempt: int = 0) -> None:
    try:
        value = serializer(record, SerializationContext(topic, MessageField.VALUE))
        producer.produce(topic, value=value, on_delivery=delivery_report)
        producer.poll(0)
    except Exception as e:
        if attempt < MAX_RETRY:
            send_to_kafka(producer, record, topic, serializer, dlq_topic, attempt + 1)
        else:
            print(f"[DLQ] {topic} thất bại sau {MAX_RETRY} lần retry: {e}")
            send_dlq(producer, record, dlq_topic)

PUBLISH_INTERVAL_SEC = 0.02  # nghỉ giữa mỗi article/user khi publish, tự chỉnh số này

def _append_jsonl(record: dict, path) -> None:
    """Ghi 1 record vào JSONL ngay lập tức — dùng sau khi publish Kafka thành công."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, default=str, ensure_ascii=False) + "\n")

def publish_and_save(producer: Producer, df: pd.DataFrame, topic: str,
                      serializer: AvroSerializer, dlq_topic: str, save_path) -> None:
    """Publish lên Kafka đến đâu, lưu JSONL đến đấy — không lưu trước, không lưu dồn sau."""
    if df.empty:
        return
    for i, raw_record in enumerate(df.to_dict("records"), start=1):
        record = _clean_record(raw_record)
        send_to_kafka(producer, record, topic, serializer, dlq_topic)
        producer.flush()
        print(f"[{i}] article_id={raw_record.get('article_id')}")
        _append_jsonl(raw_record, save_path)   # lưu record gốc (chưa clean) để giữ đúng kiểu dữ liệu
        time.sleep(PUBLISH_INTERVAL_SEC)

def publish_batch_dataset_to_kafka(articles: pd.DataFrame, batch_id: int) -> None:
    producer = create_kafka_producer()
    # Chọn serializer đúng theo phiên bản schema của batch này
    article_serializer = (
        _article_serializer_v2 if batch_id >= SCHEMA_V2_START_BATCH_ID else _article_serializer_v1
    )
    publish_and_save(producer, articles, TOPIC_ARTICLES, article_serializer, DLQ_TOPIC_ARTICLES, BATCH_OUTPUT_FILE)
    producer.flush()


if __name__ == "__main__":
    articles_df, batch_id = generate_batch_dataset()
    schema_used = "v2 (sentiment)" if batch_id >= SCHEMA_V2_START_BATCH_ID else "v1 (no sentiment)"
    print(f"Batch {batch_id} [{schema_used}] | Article mới: {len(articles_df)}")
    publish_batch_dataset_to_kafka(articles_df, batch_id)  # publish đến đâu, lưu JSONL đến đấy