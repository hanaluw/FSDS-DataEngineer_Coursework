# Chứa toàn bộ cấu hình:

# crawler URLs
# Kafka/MinIO/Postgres configs
# generator configs (duplicate rate, burst rate,...)
# sink type (kafka|minio|postgres)

from pathlib import Path
import os
PROJECT_ROOT = Path(__file__).resolve().parent

# S1: Data Generation
S1_DATA_DIR  = PROJECT_ROOT / "s1_data_generators" / "data_output"
RAW_DIR      = S1_DATA_DIR / "raw"
STREAMING_DIR = S1_DATA_DIR / "streaming"

URL_OUTPUT_FILE_CAFEF = RAW_DIR / "cafef_url.csv"
URL_OUTPUT_FILE_BDT   = RAW_DIR / "bdt_url.csv"
URL_OUTPUT_FILE_TNCK  = RAW_DIR / "tnck_url.csv"
RAW_JSON_FILE         = RAW_DIR / "raw_articles.jsonl"

BATCH_OUTPUT_FILE = STREAMING_DIR / "batch_articles.jsonl"
USER_OUTPUT_FILE  = STREAMING_DIR / "users.jsonl"

# S2: Processing (Bronze → Silver → Gold)
S2_DATA_DIR    = PROJECT_ROOT / "s2_processing_job" / "data_output"
BRONZE_DIR     = S2_DATA_DIR / "bronze"
SILVER_DIR     = S2_DATA_DIR / "silver"
GOLD_DIR       = S2_DATA_DIR / "gold"

# Local paths
BRONZE_ARTICLES_DIR  = BRONZE_DIR / "batch_articles"
BRONZE_USERS_DIR     = BRONZE_DIR / "batch_users"
SILVER_ARTICLES_DIR  = SILVER_DIR / "stg_news_articles"
SILVER_USERS_DIR     = SILVER_DIR / "stg_users"

# MinIO paths

MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
MINIO_BUCKET     = "fintechnews-lake"

MINIO_BRONZE_ARTICLES = f"s3a://{MINIO_BUCKET}/bronze/articles"
MINIO_BRONZE_USERS    = f"s3a://{MINIO_BUCKET}/bronze/users"
MINIO_SILVER_ARTICLES = f"s3a://{MINIO_BUCKET}/silver/stg_news_articles"
MINIO_SILVER_USERS    = f"s3a://{MINIO_BUCKET}/silver/stg_users"

MINIO_GOLD            = f"s3a://{MINIO_BUCKET}/gold"
MINIO_GOLD_DIM_ARTICLES          = f"s3a://{MINIO_BUCKET}/gold/dim_articles"
MINIO_GOLD_DIM_TAG               = f"s3a://{MINIO_BUCKET}/gold/dim_tag"
MINIO_GOLD_FACT_ARTICLE_TAG      = f"s3a://{MINIO_BUCKET}/gold/fact_article_tag"
MINIO_GOLD_FACT_ARTICLE_FINTECH  = f"s3a://{MINIO_BUCKET}/gold/fact_article_fintech_cat"
MINIO_GOLD_FACT_RELATED_URL      = f"s3a://{MINIO_BUCKET}/gold/fact_related_url"

LOCAL_BRONZE_ARTICLES = "/opt/spark/warehouse/bronze/articles"
LOCAL_BRONZE_USERS    = "/opt/spark/warehouse/bronze/users"
LOCAL_SILVER_ARTICLES = "/opt/spark/warehouse/silver/articles"
LOCAL_SILVER_USERS = "/opt/spark/warehouse/silver/users"

LOCAL_GOLD_DIM_ARTICLES          = "/opt/spark/warehouse/gold/dim_articles"
LOCAL_GOLD_DIM_TAG               = "/opt/spark/warehouse/gold/dim_tag"
LOCAL_GOLD_FACT_ARTICLE_TAG      = "/opt/spark/warehouse/gold/fact_article_tag"
LOCAL_GOLD_FACT_ARTICLE_FINTECH  = "/opt/spark/warehouse/gold/fact_article_fintech_cat"
LOCAL_GOLD_FACT_RELATED_URL      = "/opt/spark/warehouse/gold/fact_related_url"

## KAFKA CONFIGURATION
ACTIVE_SINK = "kafka"

MAX_RETRY = 3
# PIPELINE RUNTIME CONFIGURATION
OUTPUT_MODE = "offline"
SINK_MINIO = "minio"
SINK_KAFKA = "kafka"
DLQ_TOPIC_ARTICLES = "news_articles_dlq"
DLQ_TOPIC_USERS = "news_users_dlq"
DLQ_TOPIC_EVENTS = "news_user_events_dlq"

# ── RUN MODE: đổi giá trị này để switch local/cluster ──
RUN_MODE = "cluster"   # "local" hoặc "cluster"

if RUN_MODE == "local":
    SPARK_MASTER = "local[*]"
    KAFKA_BROKER = "localhost:9092"
    MINIO_ENDPOINT = "http://localhost:9000"
    SCHEMA_REGISTRY_URL = "http://localhost:8081"

else:
    SPARK_MASTER = "spark://spark-master:7077"
    KAFKA_BROKER = "kafka:19092"
    MINIO_ENDPOINT = "http://minio:9000"
    SCHEMA_REGISTRY_URL = "http://schema-registry:8081"

## AVRO SCHEMA
import json

# ---------------------------------------------------------------------------
# Schema evolution — 2 phiên bản Avro THẬT SỰ khác nhau, gắn với thời điểm
# hệ thống crawl thay đổi (batch_id), KHÔNG suy ra từ pub_date (nội dung bài).
#
# ARTICLE_SCHEMA_STR_V1: schema TRƯỚC KHI crawler có tính năng sentiment.
#   -> KHÔNG có field sentiment_score (thiếu hẳn, không phải null).
# ARTICLE_SCHEMA_STR_V2: schema TỪ KHI crawler được nâng cấp thêm sentiment.
#   -> Thêm field sentiment_score (optional, có default None) — BACKWARD
#      compatible với v1 nên Schema Registry chấp nhận evolve bình thường.
# ---------------------------------------------------------------------------

_COMMON_FIELDS = [
    {"name": "article_id", "type": "long"},
    {"name": "url", "type": "string"},
    {"name": "site", "type": ["null", "string"], "default": None},
    {"name": "title", "type": ["null", "string"], "default": None},
    {"name": "author", "type": ["null", "string"], "default": None},
    {"name": "source", "type": ["null", "string"], "default": None},
    {"name": "pub_date", "type": ["null", "string"], "default": None},
    {"name": "category", "type": ["null", "string"], "default": None},
    {"name": "snippet", "type": ["null", "string"], "default": None},
    {"name": "tags", "type": ["null", {"type": "array", "items": "string"}], "default": None},
    {"name": "related_articles", "type": ["null", {"type": "array",
        "items": {"type": "record", "name": "RelatedArticle", "fields": [
            {"name": "title", "type": ["null", "string"], "default": None},
            {"name": "url", "type": ["null", "string"], "default": None},
        ]}}], "default": None},
    {"name": "fintech_categories", "type": {"type": "array", "items": "string"}},
    {"name": "batch_id", "type": "long"},
    {"name": "ingested_at", "type": "string"},
]

ARTICLE_SCHEMA_STR_V1 = json.dumps({
    "type": "record",
    "name": "Article",
    "fields": _COMMON_FIELDS,
    # KHÔNG có sentiment_score — đây là schema cũ thật sự, không phải null-fill
})

ARTICLE_SCHEMA_STR_V2 = json.dumps({
    "type": "record",
    "name": "Article",
    "fields": _COMMON_FIELDS + [
        {"name": "sentiment_score", "type": ["null", "double"], "default": None},
    ],
})

# Giữ tên biến cũ để không phải sửa import ở các file khác (Bronze/Silver dùng chung)
ARTICLE_SCHEMA_STR = ARTICLE_SCHEMA_STR_V2

# Mốc chuyển đổi: từ batch_id này trở đi, crawler được xem là đã upgrade lên v2.
# batch_id < mốc này => publish bằng schema v1 (không có sentiment_score).
SCHEMA_V2_START_BATCH_ID = 6

USER_SCHEMA_STR = json.dumps({
    "type": "record",
    "name": "NewsUser",
    "fields": [
        {"name": "user_id", "type": "long"},
        {"name": "created_at", "type": "string"},
        {"name": "device_preference", "type": "string"},
        {"name": "favorite_referrer", "type": "string"},
    ],
})

EVENT_SCHEMA_STR = json.dumps({
    "type": "record",
    "name": "NewsUserEvent",
    "fields": [
        {"name": "event_id", "type": "long"},
        {"name": "event_type", "type": ["null", "string"], "default": None},
        {"name": "event_timestamp", "type": "string"},
        {"name": "created_ts", "type": "string"},
        {"name": "user_id", "type": "long"},
        {"name": "session_id", "type": "long"},
        {"name": "article_id", "type": "long"},
        {"name": "device_type", "type": "string"},
        {"name": "view_weight", "type": ["null", "double"], "default": None},
        {"name": "read_duration_seconds", "type": ["null", "long"], "default": None},
        {"name": "scroll_depth_pct", "type": ["null", "long"], "default": None},
        {"name": "reaction_type", "type": ["null", "string"], "default": None},
        {"name": "comment_text", "type": ["null", "string"], "default": None},
        {"name": "comment_length", "type": ["null", "long"], "default": None},
        {"name": "share_platform", "type": ["null", "string"], "default": None},
        {"name": "decay_weight", "type": ["null", "double"], "default": None},
    ],
})