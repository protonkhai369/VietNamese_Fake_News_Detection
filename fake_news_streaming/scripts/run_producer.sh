#!/bin/bash
# ===========================================
# Run Kafka Producer for Fake News Detection
# Supports both JSON Dataset (VFND) and CSV
# ===========================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Configuration
KAFKA_BROKER="${KAFKA_BROKER:-kafka:9092}"
KAFKA_TOPIC="${KAFKA_TOPIC:-fake-news-input}"
DATA_PATH="${DATA_PATH:-$PROJECT_DIR/data/vn_news_223_tdlfr.csv}"
DATASET_PATH="${DATASET_PATH:-/opt/airflow/projects/Dataset}"
SOURCE="${SOURCE:-json}"  # 'json' for VFND Dataset, 'csv' for CSV file
MODE="${MODE:-batch}"
DELAY="${DELAY:-0.5}"
DURATION="${DURATION:-30}"
LIMIT="${LIMIT:-}"
SHUFFLE="${SHUFFLE:-false}"
CATEGORIES="${CATEGORIES:-Fake Misleading Real}"

echo "============================================="
echo "🚀 Starting Fake News Producer"
echo "============================================="
echo "Kafka Broker: $KAFKA_BROKER"
echo "Topic: $KAFKA_TOPIC"
echo "Source: $SOURCE"
if [ "$SOURCE" = "json" ]; then
    echo "Dataset Path: $DATASET_PATH"
    echo "Categories: $CATEGORIES"
else
    echo "Data Path: $DATA_PATH"
fi
echo "Mode: $MODE"
echo "Delay: $DELAY seconds"
echo "============================================="

# Wait for Kafka to be ready
echo "⏳ Waiting for Kafka..."
sleep 10

# Build command arguments
CMD_ARGS="--broker $KAFKA_BROKER --topic $KAFKA_TOPIC --source $SOURCE --mode $MODE --delay $DELAY --duration $DURATION"

if [ "$SOURCE" = "json" ]; then
    CMD_ARGS="$CMD_ARGS --dataset $DATASET_PATH --categories $CATEGORIES"
else
    CMD_ARGS="$CMD_ARGS --data $DATA_PATH"
fi

if [ -n "$LIMIT" ]; then
    CMD_ARGS="$CMD_ARGS --limit $LIMIT"
fi

if [ "$SHUFFLE" = "true" ]; then
    CMD_ARGS="$CMD_ARGS --shuffle"
fi

# Run producer
python "$SCRIPT_DIR/text_producer.py" $CMD_ARGS

echo "✅ Producer finished!"
