# # Gold dims/fact/OBT	PySpark + Delta (MERGE INTO)	incremental upsert logic
# # Gold features	PySpark (offline) + Flink (stream)	matches your SLA split
# # Gold NLP features	PySpark + HF/underthesea models	batch inference, not streaming
# # Graph export	PySpark → CSV/Parquet → Neo4j LOAD CSV or neo4j-spark-connector	batch export job
# # dbt	optional, only if you move Gold dim/fact SQL onto a warehouse (e.g. after landing in Trino/Postgres) — skip it if everything stays in Spark/Delta

# Gold — analytics branch
# gold/dim_article.py
# Read: stg_news_articles, dim_source
# Functions: resolve_source_key(), scd1_upsert() (MERGE on article_id)
# gold/dim_user.py, gold/dim_source.py
# Same pattern, simpler (dim_source is full refresh)
# gold/dim_date.py
# One-time static populate script, not a recurring pipeline
# gold/fact_article_daily_stats.py
# Read: stg_user_events (incremental since last run), dim_article, dim_date
# Functions: aggregate_events_by_article_day(), resolve_surrogate_keys(), merge_into_fact()
# gold/obt_article_performance.py
# Read: fact_article_daily_stats, dim_article, dim_source, dim_date
# Functions: join_dims(), compute_article_age_days(), compute_engagement_score(), merge_into_obt()
# Gold — feature branch
# gold/feat_article_offline.py
# Read: stg_news_articles
# Functions: compute_age_days(), compute_tag_count(), compute_category_primary(), merge_keep_latest_created_ts()
# gold/feat_article_stream.py (Flink)
# Read: stg_user_events
# Functions: rolling_window_views_1h(), rolling_window_reactions_24h(), compute_share_rate(), flag_burst_window(), merge_snapshot()
# gold/feat_user_engagement.py (new — add this)
# Read: stg_user_events
# Functions: user_activity_frequency(), user_category_affinity(), user_recency_score()
# gold/feat_source_reputation.py (new — add this)
# Read: stg_news_articles, fact_article_daily_stats
# Functions: avg_engagement_per_source(), publish_frequency(), source_trust_score()
# gold/feat_article_nlp.py
# Read: stg_news_articles
# Functions: extract_topics() (BERTopic/LDA), extract_entities() (underthesea NER), score_sentiment() (PhoBERT), merge_into_nlp_features()
# Output feeds both OBT (optional join) and graph branch
# Gold — graph branch (new)
# graph/build_entity_nodes.py
# Read: stg_news_articles, stg_news_sources, feat_article_nlp
# Functions: build_article_nodes(), build_source_nodes(), build_entity_nodes() (org/person/product from NER), assign_node_ids()
# graph/build_edges.py
# Read: node tables + stg_user_events
# Functions: edge_article_mentions_entity(), edge_article_from_source(), edge_user_engaged_article(), edge_entity_cooccurs_entity() (co-mention in same article)
# graph/export_to_neo4j.py
# Functions: write_nodes_csv(), write_edges_csv(), load_csv_to_neo4j() or write_via_spark_connector()