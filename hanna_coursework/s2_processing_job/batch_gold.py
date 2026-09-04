# Gold dims/fact/OBT	PySpark + Delta (MERGE INTO)	incremental upsert logic
# Gold features	PySpark (offline) + Flink (stream)	matches your SLA split
# Gold NLP features	PySpark + HF/underthesea models	batch inference, not streaming
# Graph export	PySpark → CSV/Parquet → Neo4j LOAD CSV or neo4j-spark-connector	batch export job
# dbt	optional, only if you move Gold dim/fact SQL onto a warehouse (e.g. after landing in Trino/Postgres) — skip it if everything stays in Spark/Delta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window 
from hanna_coursework.config import *

spark = (
        SparkSession.builder
        .master(SPARK_MASTER)
        .appName("gold_layer")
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

# Read Silver Layer
silver_articles = spark.read.format("delta").load(MINIO_SILVER_ARTICLES)
print("[READ] Silver articles:"); silver_articles.show(5, truncate=False)

# Dimension Zone
dim_tag = (silver_articles
    .select(F.explode("tags_normalized").alias("tag_name"))  # tags_normalized đã lowercase + dedup per article
    .distinct()                                               # dedup toàn dataset
    .withColumn("tag_id", F.sha2(F.col("tag_name"), 256))   # surrogate key
    .select("tag_id", "tag_name")
)

fact_article_tag = (silver_articles
                    .select("article_id", "category", F.explode("tags_normalized").alias("tag_name"))
                    .join(dim_tag, on="tag_name", how="left")
                    .select("article_id", "tag_id", "category")
                    )

fact_article_fintech_cat = (silver_articles
    .select("article_id", F.explode("fintech_categories").alias("fintech_category"))
)

fact_related_url = (silver_articles.select(
    F.col("article_id"),
    F.col("title").alias("article_title"),
    F.col("url").alias("article_url"),
    F.explode("related_articles").alias("related"))
    .select(
        F.col("article_id"),
        F.col("article_url"),
        F.col("related.url").alias("related_article_url"),
        F.col("related.title").alias("related_article_title")
    ))

# Nhánh 1: main articles — đã crawl
main_df = (silver_articles
    .select(
        F.col("article_url"),
        F.col("article_id"),
        F.col("ingested_at").alias("first_seen_at"),
        F.lit(True).alias("is_crawled"),
    )
)

# Nhánh 2: related articles — chỉ có URL, chưa crawl
related_df = (silver_articles
    .select(F.explode("related_articles").alias("related"))
    .select(
        F.col("related.url").alias("article_url"),
        F.lit(None).cast("string").alias("article_id"),
        F.lit(None).cast("timestamp").alias("first_seen_at"),
        F.lit(False).alias("is_crawled"),
    )
)
w = Window.partitionBy("article_url").orderBy(F.col("is_crawled").desc())

dim_articles = (
    main_df.union(related_df)
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

# Write Gold
print(f"[LOCAL] Writing dim_articles → {LOCAL_GOLD_DIM_ARTICLES}")
dim_articles.write.format("delta").mode("overwrite").save(LOCAL_GOLD_DIM_ARTICLES)
print("[DIM] dim_articles:"); dim_articles.show(5, truncate=False)

print(f"[LOCAL] Writing dim_tag → {LOCAL_GOLD_DIM_TAG}")
dim_tag.write.format("delta").mode("overwrite").save(LOCAL_GOLD_DIM_TAG)
print("[DIM] dim_tag:"); dim_tag.show(5, truncate=False)

print(f"[LOCAL] Writing fact_article_tag → {LOCAL_GOLD_FACT_ARTICLE_TAG}")
fact_article_tag.write.format("delta").mode("overwrite").save(LOCAL_GOLD_FACT_ARTICLE_TAG)
print("[FACT] fact_article_tag:"); fact_article_tag.show(5, truncate=False)

print(f"[LOCAL] Writing fact_article_fintech_cat → {LOCAL_GOLD_FACT_ARTICLE_FINTECH}")
fact_article_fintech_cat.write.format("delta").mode("overwrite").save(LOCAL_GOLD_FACT_ARTICLE_FINTECH)
print("[FACT] fact_article_fintech_cat:"); fact_article_fintech_cat.show(5, truncate=False)

print(f"[LOCAL] Writing fact_related_url → {LOCAL_GOLD_FACT_RELATED_URL}")
fact_related_url.write.format("delta").mode("overwrite").save(LOCAL_GOLD_FACT_RELATED_URL)
print("[FACT] fact_related_url:"); fact_related_url.show(5, truncate=False)

print(f"[MINIO] Writing dim_articles → {MINIO_GOLD_DIM_ARTICLES}")
dim_articles.write.format("delta").mode("overwrite").save(MINIO_GOLD_DIM_ARTICLES)

print(f"[MINIO] Writing dim_tag → {MINIO_GOLD_DIM_TAG}")
dim_tag.write.format("delta").mode("overwrite").save(MINIO_GOLD_DIM_TAG)

print(f"[MINIO] Writing fact_article_tag → {MINIO_GOLD_FACT_ARTICLE_TAG}")
fact_article_tag.write.format("delta").mode("overwrite").save(MINIO_GOLD_FACT_ARTICLE_TAG)

print(f"[MINIO] Writing fact_article_fintech_cat → {MINIO_GOLD_FACT_ARTICLE_FINTECH}")
fact_article_fintech_cat.write.format("delta").mode("overwrite").save(MINIO_GOLD_FACT_ARTICLE_FINTECH)

print(f"[MINIO] Writing fact_related_url → {MINIO_GOLD_FACT_RELATED_URL}")
fact_related_url.write.format("delta").mode("overwrite").save(MINIO_GOLD_FACT_RELATED_URL)

spark.stop()