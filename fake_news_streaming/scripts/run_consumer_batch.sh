#!/bin/bash
# ===========================================
# Run Consumer in Batch Mode
# Chạy 1 lần, hết data thì dừng
# ===========================================

echo "🚀 Starting Fake News Detection - BATCH MODE"
echo "============================================"

# Cấu hình
export KAFKA_BROKER="${KAFKA_BROKER:-kafka:9092}"
export KAFKA_TOPIC="${KAFKA_TOPIC:-fake-news-input}"
export MODEL_PATH="${MODEL_PATH:-/app/models/phobert_fakenews_detector.pth}"
export LEGACY_MODEL_PATH="${LEGACY_MODEL_PATH:-/app/models/model_0.93_phobert.pth}"
export BATCH_TIMEOUT_SECONDS="${BATCH_TIMEOUT_SECONDS:-60}"
export MAX_IDLE_BATCHES="${MAX_IDLE_BATCHES:-3}"

echo "📋 Configuration:"
echo "   Kafka Broker: $KAFKA_BROKER"
echo "   Kafka Topic: $KAFKA_TOPIC"
echo "   Model Path: $MODEL_PATH"
echo "   Batch Timeout: ${BATCH_TIMEOUT_SECONDS}s"
echo "   Max Idle Batches: $MAX_IDLE_BATCHES"
echo ""

# Chạy consumer
python /app/scripts/consumer_batch_phobert.py

echo ""
echo "✅ Batch processing completed!"
