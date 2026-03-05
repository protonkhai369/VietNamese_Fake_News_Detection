#!/bin/bash
# ===========================================
# Run Spark Consumer for Fake News Detection
# ===========================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Configuration
KAFKA_BROKER="${KAFKA_BROKER:-kafka:9092}"
KAFKA_TOPIC="${KAFKA_TOPIC:-fake-news-input}"
CHECKPOINT_PATH="${CHECKPOINT_PATH:-/opt/airflow/checkpoints/fake_news_checkpoint}"
MODEL_PATH="${MODEL_PATH:-/opt/airflow/models/model_0.93_phobert.pth}"

echo "============================================="
echo "🚀 Starting Fake News Spark Consumer"
echo "============================================="
echo "Kafka Broker: $KAFKA_BROKER"
echo "Topic: $KAFKA_TOPIC"
echo "Checkpoint: $CHECKPOINT_PATH"
echo "Model: $MODEL_PATH"
echo "============================================="

# Wait for Kafka to be ready
echo "⏳ Waiting for Kafka..."
sleep 15

# Export environment variables
export KAFKA_BROKER
export KAFKA_TOPIC
export CHECKPOINT_PATH
export MODEL_PATH

# Run Spark Streaming
spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.postgresql:postgresql:42.6.0 \
    --conf spark.sql.streaming.checkpointLocation="$CHECKPOINT_PATH" \
    --conf spark.driver.memory=2g \
    --conf spark.executor.memory=2g \
    --conf spark.sql.shuffle.partitions=4 \
    --conf spark.streaming.backpressure.enabled=true \
    "$SCRIPT_DIR/consumer_spark_lstm.py"

echo "✅ Consumer finished!"
