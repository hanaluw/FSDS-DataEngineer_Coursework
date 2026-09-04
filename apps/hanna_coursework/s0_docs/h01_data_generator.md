# Fintech Intelligent Platform - Luu Gia Han's coursework proposal in EDAI course

## 0. Business Problem
Financial innovation in Vietnam is fragmented across hundreds of news articles, press releases, and regulatory announcements.

Analysts, researchers, and investors struggle to answer questions such as:
- Which banks are adopting AI most aggressively?
- Which fintech companies are expanding their partnerships?
- How is Open Banking evolving in Vietnam?
- How does the fintech ecosystem change over time?

The platform centralizes and structures these signals automatically.

## 1. Objectives
This project builds a data platform for ingesting and managing Vietnamese fintech and banking news content at scale. The platform centralizes raw news articles from multiple sources alongside synthetic reader engagement signals, establishing a clean data foundation. Over time, this foundation will be extended with NLP-based entity extraction and relationship modeling to evolve into a fintech intelligence and knowledge platform.

The generator produces two data paths:
- **Offline**: Raw news articles crawled from Vietnamese financial news websites (cafef.vn).
- **Streaming**: Synthetic user interaction events simulating reader engagement with articles.

## 2. Offline Dataset Design
### 2.1. Offline tables

| Table | Grain | Key Columns |
|-------|-------|------------|
| `news_articles` | one per article | `article_id`, `url`, `site`, `title`, `author`, `source`, `pub_date`, `category`, `snippet`, `tags`, `related_articles`, `fintech_categories`, `session_id`, `batch_id`, `schema_version`, `sentiment_score`, `is_duplicate`, `ingested_at`, `is_late_arrival` |
| `users` | one per user | `user_id`, `created_at`, `device_preference`, `favorite_referrer` |

`article_id` = auto-increment integer (sequential, starting from last saved `article_id + 1`). URL deduplication applied before processing — articles with URLs already in `batch_articles.jsonl` are skipped.

### 2.2. Data source
News articles are crawled from Vietnamese financial news websites:
| Source | Domain | Coverage |
|--------|--------|----------|
| CafeF | cafef.vn | Digital economy, Smart Money |
| Bao dau tu | baodautu.vn | Kinh te so (Fintech), Phat trien ben vung (Sustainable development), Khoa hoc va cong nghe (Science and Technology) |
| Tin nhanh chung khoan | tinnhanhchungkhoan.vn | Fintech, Dich vu tai chinh (Financial services), Cong nghe (Technology), So hoa (Digital transformation), Y tuong (Ideas) |

**Crawl scope:** all articles published on websites, filtered by fintech/digital economy categories.

**Crawl frequency:** daily batch, triggered at 10:00 ICT.

**Raw input:** `s1_data_generators/data_output/raw/raw_articles.jsonl`
**Batch output:** `s1_data_generators/data_output/streaming/batch_articles.jsonl`
**Users output:** `s1_data_generators/data_output/streaming/users.jsonl`

### 2.3. Offline Data Problems
**Compulsory:**
- **Skew**: `fintech_categories` injected with 65% `Digital Payment` (see weights below); 80% of articles have 1 category, 20% have 2
- **High cardinality**: `session_id` randomly drawn from `len(df) * 10` unique values (no replacement); `batch_id` ∈ [1, 100]
- **Schema evolution**: `sentiment_score` (float, nullable) added only for articles with `pub_date.year >= 2025`; `schema_version = 1` for older, `2` for newer
- **Missing values**: 5% null rate injected into `author`, `snippet`, `tags`, `related_articles`
- **Duplicates**: 2% of articles duplicated (`is_duplicate = True`)
- **Late arrival**: 5% of articles have `ingested_at` shifted +1 to +14 days from ingest time (`is_late_arrival = True`)
- **Out-of-order**: final DataFrame shuffled before output

**Output:** JSONL (local), Avro via Kafka topic `news_articles`; partitioned by `pub_date` downstream

**Fintech category weights:**

| Category | Weight |
|----------|--------|
| Digital Payment | 0.65 |
| Digital Banking | 0.08 |
| Lending | 0.05 |
| WealthTech | 0.04 |
| Cybersecurity | 0.03 |
| Blockchain | 0.03 |
| InsurTech | 0.02 |
| Cryptocurrency | 0.02 |
| RegTech | 0.02 |
| Open Banking | 0.02 |
| Others | 0.04 |

---

## 3. Streaming Dataset Design

### 3.1 Event Stream Schema

User interaction events are **fully synthetic**, designed to simulate realistic reader behavior on a fintech news platform.

Single unified Kafka topic `news_user_events` with `event_type` discriminator field.

**Core fields (all events):**
- `event_id` - random long ∈ [100_000_000, 999_999_999]
- `event_type` - `article_view` | `reaction` | `comment_post` | `share`
- `event_timestamp` - when the event occurred (UTC ISO string)
- `created_ts` - when the event was written to the stream (UTC ISO string)
- `user_id` - synthetic reader ID
- `session_id` - random long ∈ [1_000_000, 9_999_999]
- `article_id` - FK to `news_articles`
- `device_type` - `mobile` | `desktop` | `tablet`
- `decay_weight` - `exp(-age_days / 30)`
- `is_late` - boolean
- `is_duplicate` - boolean

**Event-specific fields:**

| event_type | Additional Fields |
|------------|------------------|
| `article_view` | `view_weight` (0.60 if age ≤ 1 day else 0.05), `read_duration_seconds` ∈ [5, 600], `scroll_depth_pct` ∈ [10, 100] |
| `reaction` | `reaction_type` (`insightful` 45% \| `agree` 35% \| `concern` 15% \| `disagree` 5%) |
| `comment_post` | `comment_text`, `comment_length` |
| `share` | `share_platform` (`facebook` 65% \| `zalo` 25% \| `copy_link` 10%) |

**Event type distribution:** `article_view` 60% | `reaction` 18% | `share` 15% | `comment_post` 7%

### 3.2 Streaming Data Problems

**Compulsory:**
- **Bursts**: `is_burst_window()` checks UTC hours 01:xx (= 08:00 ICT) and 05:xx (= 12:00 ICT), first 15 minutes only. During burst: batch size randomly drawn from [5, 10, 20, 50] with weights [0.4, 0.3, 0.2, 0.1] events per loop tick. Outside burst: 1 event per tick.
- **Late arrivals**: 18% of events (`is_late = True`) have `event_timestamp` shifted back by random [1, 300] seconds from current time
- **Duplicates**: 2% of events re-emitted with same `event_id` (`is_duplicate = True`) within the same loop iteration

**Output:** Avro via Kafka topic `news_user_events`; DLQ topic `news_user_events_dlq`

### 3.3 Realistic Behavioral Patterns

- `article_view` `view_weight` = 0.60 for articles ≤ 1 day old, 0.05 otherwise (age decay proxy)
- `decay_weight = exp(-age_days / 30)` applied to all events
- `share` skews heavily toward Facebook (65%) — consistent with Vietnamese social media usage
- User sessions average 2.3 article views; articles reloaded from disk every 30 seconds to pick up new data

---

## 4. Feature Engineering

Features to be computed once Bronze/Silver pipelines are stable.

**Offline article features (computed 2 times daily):**
- `f_article_age_days` - days since `pub_date`
- `f_article_tag_count` - number of tags
- `f_article_category_primary` - first element of `fintech_categories`

**Streaming engagement features (rolling windows):**
- `f_article_views_1h` - view count in last 1 hour
- `f_article_reactions_24h` - reactions in last 24 hours
- `f_article_comment_count_24h` - comments in last 24 hours
- `f_article_share_rate_24h` - shares / views ratio
- `f_burst_activity_flag` - 1 if event occurs during a detected burst window

---

## 5. Generator Configuration

```yaml
# Offline batch settings
crawl_sources:
  - cafef.vn
crawl_start_date: "2018-01-01"
crawl_schedule: "10:00 ICT daily"
raw_input: "s1_data_generators/data_output/raw/raw_articles.jsonl"
batch_output: "s1_data_generators/data_output/streaming/batch_articles.jsonl"
users_output: "s1_data_generators/data_output/streaming/users.jsonl"

article_id: auto-increment (max existing + 1)
url_dedup: skip urls already in batch_articles.jsonl
duplicate_article_rate: 0.02
schema_change_cutoff_year: 2025     # articles from 2025+ get sentiment_score
missing_value_rate: 0.05            # applied to: author, snippet, tags, related_articles
late_arrival_rate_batch: 0.05
late_arrival_delay_days: [1, 14]

initial_users: 100                  # generated on first run
weekly_new_users: [2, 4]
user_device_preference: mobile 70% | desktop 25% | tablet 5%
user_favorite_referrer: facebook 45% | google 25% | zalo 15% | direct 10% | email 5%

fintech_category_skew:
  Digital Payment: 0.65
  Digital Banking: 0.08
  (others: see section 2.3)
multi_category_rate: 0.20           # 20% articles get 2 categories

random_seed: 42

# Streaming generator settings
reload_interval_sec: 30             # re-read articles/users from disk
base_events_per_min: ~rate CLI arg (default 2.0/sec)
burst_windows_utc:
  - "01:00-01:15"                   # = 08:00-08:15 ICT
  - "05:00-05:15"                   # = 12:00-12:15 ICT
burst_batch_sizes: [5, 10, 20, 50]
burst_batch_weights: [0.4, 0.3, 0.2, 0.1]
late_arrival_rate: 0.18
late_delay_seconds: [1, 300]
duplicate_rate_stream: 0.02

# Kafka
kafka_broker: "localhost:9092"
schema_registry_url: "http://localhost:8081"
topic_articles: "news_articles"
topic_users: "news_users"
topic_events: "news_user_events"
dlq_topic_articles: "news_articles_dlq"
dlq_topic_users: "news_users_dlq"
dlq_topic_events: "news_user_events_dlq"
max_retry: 3

# MinIO (Delta Lake)
minio_endpoint: "http://localhost:9000"
minio_bucket: "hanna-lake"
bronze_articles: "s3a://hanna-lake/bronze/articles"
bronze_users: "s3a://hanna-lake/bronze/users"
silver_articles: "s3a://hanna-lake/silver/stg_news_articles"
silver_users: "s3a://hanna-lake/silver/stg_users"

Dedup keys: url (offline), event_id (streaming)
```

## 6. Deliverables

1. **Crawler code**
2. **Streaming generator code**
3. **Quality report**
   - Source distribution (article count per source)
   - Schema evolution evidence (null rate in `sentiment_score` by `pub_date.year < 2025` vs `>= 2025`)
   - Duplicate article detection (`is_duplicate` rate)
   - Streaming burst profile (events/tick during burst vs baseline windows)
   - Late arrival rate batch: % events where `is_late_arrival = True`; stream: % events where `is_late = True`
   - Duplicate event rate before/after dedup