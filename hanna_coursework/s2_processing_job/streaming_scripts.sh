#!/bin/bash

JAR_DIR="$HOME/Documents/FSDS/DE/coursework/hanna_coursework/s2_processing_job/jars"
JAR_NAME="flink-sql-connector-kafka-4.0.1-2.0.jar"
JAR_URL ="https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/4.0.1-2.0/${JAR_NAME}"

mkdir -p "$JAR_DIR"

if [ -f "$JAR_DIR/$JAR_NAME" ]; then
    echo "✔ JAR already exists: $JAR_DIR/$JAR_NAME"
else
    echo "⬇ Downloading $JAR_NAME..."
    wget -P "$JAR_DIR" "$JAR_URL" && echo "✔ Done." || echo "✘ Download failed."
fi