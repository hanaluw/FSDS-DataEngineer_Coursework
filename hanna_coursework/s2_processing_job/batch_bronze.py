from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro
from pyspark.sql.types import ArrayType, StringType, StructType, StructField # Schema
from pyspark.sql.window import Window # Deduplication

from hanna_coursework.config import *
"""
Baseline (without optimization)
Handle skew with explanationHandle high cardinality with explanation
Handle schema evolution with explanation
Handle other offline data problem with explanation
Spark job được tích hợp vào các data pipeline
"""

#Open a Spark session config
spark = (
        SparkSession.builder
        .master(SPARK_MASTER)
        .appName("bronze_layer")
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

#Kafka Raw Stream
"""https://spark.apache.org/docs/latest/streaming/structured-streaming-kafka-integration.html"""
def read_kafka_avro(topic: str, schema_str: str):
    return (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")   # batch: read all; change to "latest" for incremental
        .load()
        .select(from_avro(F.expr("substring(value, 6, length(value) - 5)"),   # strip 5-byte Confluent magic header
                schema_str).alias("data"))
        .select("data.*")
        )

# Đọc bằng ARTICLE_SCHEMA_STR_V2 (reader schema) làm schema đích chung.
# Vì V1 và V2 đều publish qua Schema Registry (mỗi message tự mang writer schema ID),
# Avro sẽ tự resolve: record cũ (v1, không có sentiment_score) khi đọc bằng reader
# schema v2 sẽ tự nhận sentiment_score = null theo "default" khai báo trong schema —
# tương đương cơ chế mergeSchema/explicit-schema-fill trong ví dụ Parquet mẫu,
# nhưng xảy ra tự động ở tầng Avro/Schema Registry, không cần code Spark side riêng.
news_articles = read_kafka_avro("news_articles", ARTICLE_SCHEMA_STR_V2).cache()
news_users    = read_kafka_avro("news_users",    USER_SCHEMA_STR).cache()

print(f"Raw articles  : {news_articles.count():,}")
news_articles.printSchema()
print(f"Raw users     : {news_users.count():,}")
news_users.printSchema()

# 2. Deduplication — Part 6b
#    Giữ bản gốc (ingested_at sớm nhất); bản re-scrape (ingested_at muộn hơn) bị loại.
dedup_window = Window.partitionBy("article_id").orderBy(F.col("ingested_at").asc())
deduped = (
    news_articles
    .withColumn("_rn", F.row_number().over(dedup_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

n_dupes = news_articles.count() - deduped.count()

print(f"\nDuplicates removed : {n_dupes:,}")
print(f"After dedup        : {deduped.count():,}")

# 3. Schema evolution — Part 4
#    Record từ batch v1 (trước khi crawler có sentiment) sẽ có sentiment_score = null
#    sau khi Avro resolve theo reader schema v2. Fill sentinel -99.0 để downstream
#    phân biệt "chưa từng có tính năng đo sentiment" vs "có đo nhưng score = 0.0".
#    Không còn dựa vào schema_version (đã bỏ field này khỏi schema).

evolved = deduped.withColumn(
    "sentiment_score",
    F.when(F.col("sentiment_score").isNull(), F.lit(-99.0))
     .otherwise(F.col("sentiment_score").cast("double"))
)
# 4. Missing values — Part 5
#    author, snippet   : fill with empty string
#    tags, related_articles : fill with empty array (cast from null)

RELATED_ARTICLE_TYPE = ArrayType(
    StructType([
        StructField("title", StringType()),
        StructField("url",   StringType()),
    ])
)

filled = (
    evolved
    .fillna({"author": "", "snippet": ""})
    .withColumn("tags",
                F.when(F.col("tags").isNull(), F.array().cast(ArrayType(StringType())))
                .otherwise(F.col("tags")))
    .withColumn("related_articles",
                F.when(F.col("related_articles").isNull(), F.array().cast(RELATED_ARTICLE_TYPE))
                .otherwise(F.col("related_articles"))))

# 5. Timestamps — cast pub_date, ingested_at to proper types

typed = (
    filled
    .withColumn("pub_date",    F.to_timestamp("pub_date"))
    .withColumn("ingested_at", F.to_timestamp("ingested_at"))
    .withColumn("year",        F.year("pub_date"))
    .withColumn("month",       F.month("pub_date"))
)
# 6. Out-of-order — Part 6c: sort by pub_date so Bronze is chronological
ordered = typed.orderBy("pub_date")

# 7. Skew summary (informational) — Part 2
#    fintech_categories is an array column; explode to count per category.
#    AQE handles the shuffle skew automatically.
cat_dist = (
    ordered
    .select(F.explode("fintech_categories").alias("fintech_cat"))
    .groupBy("fintech_cat")
    .agg(F.count("*").alias("count"))
    .orderBy(F.desc("count"))
)
print("\n=== Fintech category distribution (skew check) ===")
cat_dist.show(truncate=False)

# 8. High cardinality summary (informational) — Part 3
hc_summary = ordered.agg(
    F.approx_count_distinct("batch_id").alias("approx_unique_batches"),
    F.count("article_id").alias("total_articles"),
)
print("\n=== High-cardinality summary ===")
hc_summary.show(truncate=False)

# 9. Late arrival summary (informational) — derived from ingested_at vs pub_date
#    is_late_arrival KHÔNG nhận sẵn từ generator — Bronze tự suy ra từ datediff.
late_summary = (
    ordered
    .withColumn("arrival_delay_days", F.datediff(F.col("ingested_at"), F.col("pub_date")))
    .withColumn("is_late_arrival", F.col("arrival_delay_days") > 1)
    .groupBy("is_late_arrival")
    .agg(F.count("*").alias("count"))
)
print("\n=== Late arrival distribution (derived) ===")
late_summary.show()

# 10. Schema evolution summary (informational) — % record từng ở schema v1 (no sentiment)
schema_summary = (
    ordered
    .withColumn("had_no_sentiment_schema", F.col("sentiment_score") == -99.0)
    .groupBy("had_no_sentiment_schema")
    .agg(F.count("*").alias("count"))
)
print("\n=== Schema evolution summary (v1 vs v2 record ratio) ===")
schema_summary.show()

# 11. Write Bronze — Local warehouse path & Delta Lake, partitioned by year/month
print(f"\n[LOCAL] Writing articles → {LOCAL_BRONZE_ARTICLES}")
(ordered.write.format("delta").mode("append")
 .partitionBy("year", "month").save(LOCAL_BRONZE_ARTICLES))

print(f"[LOCAL] Writing users → {LOCAL_BRONZE_USERS}")
(news_users.withColumn("created_at", F.to_timestamp("created_at"))
 .write.format("delta").mode("append").save(LOCAL_BRONZE_USERS))

print(f"[MINIO] Writing articles → {MINIO_BRONZE_ARTICLES}")
(ordered.write.format("delta").mode("append")
 .partitionBy("year", "month").save(MINIO_BRONZE_ARTICLES))

print(f"[MINIO] Writing users → {MINIO_BRONZE_USERS}")
(news_users.withColumn("created_at", F.to_timestamp("created_at"))
 .write.format("delta").mode("append").save(MINIO_BRONZE_USERS))

spark.stop()