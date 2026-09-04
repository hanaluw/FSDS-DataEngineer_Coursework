# Silver (cleaned, conformed): normalize types, dedup by business key, fix schema evolution, tag normalization, near-dup flagging — as in your doc.
# Silver layer files
# silver/stg_news_articles.py
# Read: raw_news_articles (SILVER Delta)
# Functions: fix_schema_evolution(), normalize_tags(), dedup_by_article_id(), flag_near_duplicates() (Jaccard on title tokens), write_stg()
# Write: stg_news_articles, partitioned published_date
# silver/stg_users.py
# Read: raw_users
# Functions: dedup_by_user_id(), normalize_email_subscription(), write_stg()

# silver/stg_news_sources.py
# Read: raw_news_sources
# Functions: dedup_sources(), flag_active()
# silver/stg_user_events.py (Flink, not Spark)
# Read: raw_user_events
# Functions: assign_watermark(), dedup_by_event_id(), parse_by_event_type(), route_to_dlq(), write_stg()

# Silver	PySpark + Delta	needs row-level transforms, dedup, joins — same as SILVER

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window 
from hanna_coursework.config import *

spark = (
        SparkSession.builder
        .master(SPARK_MASTER)
        .appName("silver_layer")
        # delta lake
        .config("spark.jars.packages",
                "io.delta:delta-spark_2.12:3.2.0,"
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
                "org.apache.spark:spark-avro_2.12:3.5.1,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.375")
        .config("spark.jars.ivy", "/tmp/.ivy")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir",     "file:///tmp/spark-events")
        #skew, high cardinality, schema evolution
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.debug.maxToStringFields",   "100")
        # MinIO — always configured; only used when writing to minio paths
        .config("spark.hadoop.fs.s3a.endpoint",          MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key",        MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key",        MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
        )

spark.sparkContext.setLogLevel("WARN")

# Read SILVER streams (Delta Lake) and apply transformations to create silver tables
bronze_articles = spark.read.format("delta").load(MINIO_BRONZE_ARTICLES)
print("[READ] Bronze articles:"); bronze_articles.show(5, truncate=False)

# Data Quality Flag
MISSING_COLUMNS = ["author", "snippet", "tags", "related_articles", "title"]
dq_df = (bronze_articles
    .withColumn("has_title", F.col("title").isNotNull() & (F.trim(F.col("title")) != ""))
    .withColumn("has_content", F.col("snippet").isNotNull() & (F.trim(F.col("snippet")) != ""))
    .withColumn("has_keywords", F.col("tags").isNotNull() & (F.size(F.col("tags")) >0))
    .withColumn("null_field_count", sum(F.when(F.col(c).isNull(), 1).otherwise(0) for c in MISSING_COLUMNS))
    )
print("Data Quality Flags:"); dq_df.show(5, truncate=False)

# Safe Type Casting
typed_df = (dq_df
                .withColumn("pub_date", F.to_timestamp("pub_date"))
                .withColumn("ingested_at", F.to_timestamp("ingested_at"))
                .withColumn("sentiment_score_numeric",
                        F.when(F.col("batch_id") < SCHEMA_V2_START_BATCH_ID, None)
                        .otherwise(F.col("sentiment_score").cast("double"))
                        )
                .withColumn("sentiment_null_valid",
                            F.when(F.col("batch_id") < SCHEMA_V2_START_BATCH_ID, True)   # v1: NULL là hợp lệ
                            .when(F.col("sentiment_score_numeric").isNotNull(), True)    # v2: có giá trị = OK
                            .otherwise(False)                                            # v2 + NULL = DQ issue
                            )
        )
print("Safe Type Casting:"); typed_df.show(5, truncate=False)

# Business Validation Rules

title_window = Window.partitionBy(F.trim(F.lower(F.col("title"))))

bvr_df = typed_df.withColumn(
    "title_count", F.count("article_id").over(title_window)
).withColumn(
    "is_duplicate_title", F.col("title_count") > 1
).drop("title_count")
print("[BVR] Business Validation:"); bvr_df.show(5, truncate=False)

LATE_ARRIVAL_DAYS =7
late_df = (bvr_df.withColumn("is_late_arrival",
                             (F.unix_timestamp("ingested_at")
                              - F.unix_timestamp("pub_date"))> (LATE_ARRIVAL_DAYS * 86400)))
print("[LATE] Late Arrival:"); late_df.show(5, truncate=False)

# Filter good record
filtered_df = (late_df
    .withColumn(
        "rejection_reason",
        F.when(~F.col("has_title"), "MISSING_TITLE")
         .when(~F.col("has_content"), "MISSING_CONTENT")
         .when(F.col("pub_date").isNull(), "INVALID_PUB_DATE")
         .when(~F.col("sentiment_null_valid"), "INVALID_SENTIMENT")
         .otherwise(None)
    )
    .withColumn("is_silver_eligible", F.col("rejection_reason").isNull())
)

silver_df  = filtered_df.filter(F.col("is_silver_eligible"))
rejected_df = filtered_df.filter(~F.col("is_silver_eligible"))

print(f"[FILTER] silver={silver_df.count()}, rejected={rejected_df.count()}")
rejected_df.show(5, truncate=False)

# Deduplicatiom
silver_df = silver_df.dropDuplicates(["article_id"])

# Feature Engineering
feat_df = (silver_df
    .withColumn("tags_normalized", F.array_distinct(F.transform(F.col("tags"), 
        lambda t: F.trim(F.regexp_replace(F.lower(t), r"[_\-]", " ")))))
    .withColumn("tag_count", F.size(F.col("tags_normalized")))
    .withColumn("snippet_length", F.length(F.col("snippet")))
    .withColumn("title_length", F.length(F.col("title")))
    .withColumn("pub_quarter", F.quarter(F.col("pub_date")))
    .withColumn("pub_month", F.month(F.col("pub_date")))
        )
print("[FEAT] Feature Engineering:"); feat_df.show(5, truncate=False)

bronze_users = spark.read.format("delta").load(MINIO_BRONZE_USERS)
print("[READ] Bronze users:"); bronze_users.show(5, truncate=False)

news_users = (bronze_users
                .withColumn("created_at", F.to_timestamp("created_at"))
                .withColumn("account_age_days", F.datediff(F.current_timestamp(), F.col("created_at")))
                .withColumn("account_age_bucket",
                            F.when(F.col("account_age_days")<30, "new")
                             .when(F.col("account_age_days")<=180, "active")
                             .otherwise("veteran")   
                            )
                .withColumn("referrer_type",
                            F.when(F.col("favorite_referrer").isin("facebook","zalo"),"social")
                             .when(F.col("favorite_referrer")=="google","search")
                             .when(F.col("favorite_referrer") =="direct", "direct")
                             .otherwise("other"))
                .dropDuplicates(["user_id"])
                )

# 11. Write Silver
print(f"\n[LOCAL] Writing articles → {LOCAL_SILVER_ARTICLES}")
(feat_df.write.format("delta").mode("append")
 .partitionBy("year", "month").save(LOCAL_SILVER_ARTICLES))

print(f"[LOCAL] Writing users → {LOCAL_SILVER_USERS}")
(news_users.withColumn("created_at", F.to_timestamp("created_at"))
 .write.format("delta").mode("append").save(LOCAL_SILVER_USERS))

print(f"[MINIO] Writing articles → {MINIO_SILVER_ARTICLES}")
(feat_df.write.format("delta").mode("append")
 .partitionBy("year", "month").save(MINIO_SILVER_ARTICLES))

print(f"[MINIO] Writing users → {MINIO_SILVER_USERS}")
(news_users.withColumn("created_at", F.to_timestamp("created_at"))
 .write.format("delta").mode("append").save(MINIO_SILVER_USERS))

spark.stop()