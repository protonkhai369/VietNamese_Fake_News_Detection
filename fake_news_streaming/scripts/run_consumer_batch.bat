@echo off
REM ===========================================
REM Run Consumer in Batch Mode (Windows)
REM Chạy 1 lần, hết data thì dừng
REM ===========================================

echo 🚀 Starting Fake News Detection - BATCH MODE
echo ============================================

REM Cấu hình
if not defined KAFKA_BROKER set KAFKA_BROKER=localhost:9092
if not defined KAFKA_TOPIC set KAFKA_TOPIC=fake-news-input
if not defined MODEL_PATH set MODEL_PATH=./models/phobert_fakenews_detector.pth
if not defined LEGACY_MODEL_PATH set LEGACY_MODEL_PATH=./models/model_0.93_phobert.pth
if not defined BATCH_TIMEOUT_SECONDS set BATCH_TIMEOUT_SECONDS=60
if not defined MAX_IDLE_BATCHES set MAX_IDLE_BATCHES=3

echo 📋 Configuration:
echo    Kafka Broker: %KAFKA_BROKER%
echo    Kafka Topic: %KAFKA_TOPIC%
echo    Model Path: %MODEL_PATH%
echo    Batch Timeout: %BATCH_TIMEOUT_SECONDS%s
echo    Max Idle Batches: %MAX_IDLE_BATCHES%
echo.

REM Chạy consumer
python fake_news_streaming\scripts\consumer_batch_phobert.py

echo.
echo ✅ Batch processing completed!
pause
