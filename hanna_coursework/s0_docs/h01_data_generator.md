# Fintech Intelligent Platform

A data platform for collecting and managing Vietnamese fintech and banking news at scale, creating a structured foundation for **Text Analytics, ML, NLP, Information Extraction (IE), and Event Extraction (EE)**.

## Data Pipeline

![Data Pipeline Architecture](hanna_coursework/s0_docs/architecture.png)

The pipeline follows an end-to-end data flow:

**Web Sources → Crawling → Raw Data → Batch / Streaming → Data Lake → Processing → Analytics & NLP**

### Current

- **Web Crawling** — automatically collects Vietnamese fintech and banking news.
- **Batch Pipeline** — processes and stores crawled articles as structured datasets.
- **Streaming Pipeline** — generates synthetic user interaction events and publishes them through Kafka.
- **Data Lake** — organizes data into Bronze/Silver layers for downstream processing.
- **Data Quality** — incorporates duplicates, missing values, late arrivals, schema evolution, skew, and out-of-order data for realistic pipeline testing.

## Future Roadmap

The platform will progressively evolve from a **data collection pipeline into an intelligent text analytics platform**:

**Data → Labeling → ML → NLP → IE → EE → Fintech Intelligence**

- **Data Labeling** — build high-quality datasets for supervised learning.
- **ML / NLP** — develop and evaluate text classification, sentiment analysis, and other language models.
- **Information Extraction (IE)** — extract entities, relationships, and structured information from financial news.
- **Event Extraction (EE)** — identify and structure important financial and business events.
- **Fintech Intelligence** — transform extracted signals into a structured representation of the evolving fintech ecosystem.

## Technology Stack

- **Python** — crawling, data generation, and processing
- **Kafka** — event streaming
- **PostgreSQL / SQL** — structured data storage
- **MinIO + Delta Lake** — data lake storage
- **Spark** — distributed data processing
- **JSON / Avro** — data interchange and streaming formats
- **Docker** — reproducible development environment
