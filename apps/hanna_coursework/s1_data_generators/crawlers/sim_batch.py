from datetime import timedelta
import json
import random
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
TOPIC_USERS = "news_users"

_schema_registry_client = SchemaRegistryClient({"url": "http://localhost:8081"})
_article_serializer = AvroSerializer(_schema_registry_client, ARTICLE_SCHEMA_STR)
_user_serializer = AvroSerializer(_schema_registry_client, USER_SCHEMA_STR)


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


def _new_user(uid, created):
    return {
        "user_id": uid,
        "created_at": created,
        "device_preference": random.choices(
            ["mobile", "desktop", "tablet"], weights=[70, 25, 5])[0],
        "favorite_referrer": random.choices(
            ["facebook", "google", "zalo", "direct", "email"],
            weights=[45, 25, 15, 10, 5])[0],
    }


def batch_generate_users(
    articles: pd.DataFrame,
    initial_users: int = 100,
    weekly_new_users: tuple[int, int] = (2, 4),
    random_state: int = 42,
) -> pd.DataFrame:
    """Sinh thêm user mới, tiếp nối từ user_id/tuần cuối đã lưu.
    Nếu chưa có user nào (lần chạy đầu), sinh initial_users trước đó."""
    random.seed(random_state)

    if articles.empty:
        return pd.DataFrame()

    last_date = articles["pub_date"].max().normalize()
    existing_users = _load_jsonl(USER_OUTPUT_FILE)

    users = []
    if existing_users.empty:
        first_date = articles["pub_date"].min().normalize()
        user_id = 1
        for _ in range(initial_users):
            created = first_date - timedelta(days=random.randint(0, 30))
            users.append(_new_user(user_id, created))
            user_id += 1
        current = first_date
    else:
        user_id = int(existing_users["user_id"].max()) + 1
        last_created = pd.to_datetime(existing_users["created_at"]).max().normalize()
        current = last_created + timedelta(days=7)  # tuần tiếp theo sau lần chạy trước

    while current <= last_date:
        new_users = random.randint(*weekly_new_users)
        for _ in range(new_users):
            created = current + timedelta(days=random.randint(0, 6))
            users.append(_new_user(user_id, created))
            user_id += 1
        current += timedelta(days=7)

    users_df = pd.DataFrame(users)

    if "created_at" in users_df.columns:
        users_df["created_at"] = pd.to_datetime(users_df["created_at"])
        return users_df.sort_values("created_at").reset_index(drop=True)

    return users_df.reset_index(drop=True)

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

### Part 4 - Simulate schema evolution (sentiment_score added from 2020 onward)
def simulate_schema_evolution(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["schema_version"] = 1
    mask = df["pub_date"].dt.year >= 2020
    df.loc[mask, "schema_version"] = 2
    df["sentiment_score"] = np.nan
    df.loc[mask, "sentiment_score"] = np.round(np.random.uniform(-1, 1, mask.sum()), 3)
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
        return df
    duplicates["ingested_at"] = pd.Timestamp.now() + pd.to_timedelta(
        np.random.randint(1, 60, len(duplicates)), unit="m")
    df["ingested_at"] = pd.Timestamp.now()
    return pd.concat([df, duplicates], ignore_index=True)

def generate_batch_dataset(sample_size: int | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    articles = batch_load_articles(sample_size)
    articles = simulate_fintech_categories(articles)
    articles = simulate_schema_evolution(articles)
    articles = simulate_missing_values(articles)    
    batch_id = int(_max_value(BATCH_OUTPUT_FILE, "batch_id", default=0)) + 1
    articles = simulate_batch_metadata(articles, batch_id)

    articles = simulate_duplicates(articles)

    articles = simulate_out_of_order_events(articles)

    users = batch_generate_users(articles)
    return articles, users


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
    else:
        print(f"[OK] {msg.topic()} [{msg.partition()}] @ {msg.offset()}")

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

def publish_batch_to_kafka(producer: Producer, df: pd.DataFrame, topic: str,
                            serializer: AvroSerializer, dlq_topic: str) -> None:
    if df.empty:
        return
    for record in df.to_dict("records"):
        record = _clean_record(record)
        send_to_kafka(producer, record, topic, serializer, dlq_topic)

def publish_batch_dataset_to_kafka(articles: pd.DataFrame, users: pd.DataFrame) -> None:
    producer = create_kafka_producer()
    publish_batch_to_kafka(producer, articles, TOPIC_ARTICLES, _article_serializer, DLQ_TOPIC_ARTICLES)
    publish_batch_to_kafka(producer, users, TOPIC_USERS, _user_serializer, DLQ_TOPIC_USERS)
    producer.flush()


def _save_jsonl(df: pd.DataFrame, path, append: bool = True) -> None:
    if df.empty:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    mode = "a" if append else "w"
    with path.open(mode, encoding="utf-8") as f:
        for record in df.to_dict("records"):
            f.write(json.dumps(record, default=str, ensure_ascii=False) + "\n")


def save_batch_dataset(articles: pd.DataFrame, users: pd.DataFrame, append: bool = True) -> None:
    _save_jsonl(articles, BATCH_OUTPUT_FILE, append=append)
    _save_jsonl(users, USER_OUTPUT_FILE, append=append)


if __name__ == "__main__":
    articles_df, users_df = generate_batch_dataset()
    print(f"Article mới: {len(articles_df)} | User mới: {len(users_df)}")
    save_batch_dataset(articles_df, users_df)
    publish_batch_dataset_to_kafka(articles_df, users_df)