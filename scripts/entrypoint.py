#!/usr/bin/env python3
"""
Entrypoint script - Tự động khởi chạy tất cả services cho Fake News Detection
"""
import os
import sys
import time
import subprocess
import signal
import threading
from concurrent.futures import ThreadPoolExecutor

# ============= Configuration =============
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "fake-news-input")
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "airflow")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "airflow")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "airflow")

SCRIPTS_PATH = "/app/fake_news_streaming/scripts"
STREAMLIT_PATH = "/app/fake_news_streaming/streamlit"
DATA_PATH = "/app/fake_news_streaming/data"

# Global processes list
processes = []
shutdown_flag = threading.Event()


def log(message, level="INFO"):
    """Simple logging function"""
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{timestamp}] [{level}] {message}", flush=True)


def wait_for_kafka(max_retries=30, delay=5):
    """Wait for Kafka to be ready"""
    log("⏳ Đang chờ Kafka sẵn sàng...")
    from kafka import KafkaAdminClient
    from kafka.errors import NoBrokersAvailable
    
    for i in range(max_retries):
        try:
            admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
            admin.close()
            log("✅ Kafka đã sẵn sàng!")
            return True
        except NoBrokersAvailable:
            log(f"⏳ Kafka chưa sẵn sàng, thử lại ({i+1}/{max_retries})...")
            time.sleep(delay)
        except Exception as e:
            log(f"⚠️ Lỗi kết nối Kafka: {e}")
            time.sleep(delay)
    
    log("❌ Không thể kết nối đến Kafka!", "ERROR")
    return False


def wait_for_postgres(max_retries=30, delay=3):
    """Wait for PostgreSQL to be ready"""
    log("⏳ Đang chờ PostgreSQL sẵn sàng...")
    import psycopg2
    
    for i in range(max_retries):
        try:
            conn = psycopg2.connect(
                host=POSTGRES_HOST,
                port=POSTGRES_PORT,
                user=POSTGRES_USER,
                password=POSTGRES_PASSWORD,
                database=POSTGRES_DB
            )
            conn.close()
            log("✅ PostgreSQL đã sẵn sàng!")
            return True
        except Exception as e:
            log(f"⏳ PostgreSQL chưa sẵn sàng, thử lại ({i+1}/{max_retries})...")
            time.sleep(delay)
    
    log("❌ Không thể kết nối đến PostgreSQL!", "ERROR")
    return False


def create_kafka_topic():
    """Create Kafka topic if not exists"""
    log("📝 Tạo Kafka topic...")
    try:
        from kafka.admin import KafkaAdminClient, NewTopic
        from kafka.errors import TopicAlreadyExistsError
        
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
        topic = NewTopic(name=KAFKA_TOPIC, num_partitions=3, replication_factor=1)
        
        try:
            admin.create_topics([topic])
            log(f"✅ Đã tạo topic: {KAFKA_TOPIC}")
        except TopicAlreadyExistsError:
            log(f"ℹ️ Topic {KAFKA_TOPIC} đã tồn tại")
        
        admin.close()
        return True
    except Exception as e:
        log(f"⚠️ Không thể tạo topic: {e}")
        return False


def init_database():
    """Initialize database tables"""
    log("🗄️ Khởi tạo database...")
    try:
        import psycopg2
        
        conn = psycopg2.connect(
            host=POSTGRES_HOST,
            port=POSTGRES_PORT,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
            database=POSTGRES_DB
        )
        cursor = conn.cursor()
        
        # Create tables
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS fake_news_predictions (
                id SERIAL PRIMARY KEY,
                news_id VARCHAR(32),
                text TEXT NOT NULL,
                title TEXT,
                category VARCHAR(20),
                ground_truth INTEGER,
                prediction INTEGER,
                confidence FLOAT,
                batch_id VARCHAR(50),
                model_name VARCHAR(100),
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            CREATE TABLE IF NOT EXISTS fake_news_summary (
                id SERIAL PRIMARY KEY,
                total_predictions INTEGER DEFAULT 0,
                fake_count INTEGER DEFAULT 0,
                real_count INTEGER DEFAULT 0,
                correct_predictions INTEGER DEFAULT 0,
                accuracy FLOAT DEFAULT 0,
                avg_confidence FLOAT DEFAULT 0,
                model_name VARCHAR(100),
                last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            
            CREATE INDEX IF NOT EXISTS idx_predictions_processed_at 
            ON fake_news_predictions(processed_at DESC);
            
            CREATE INDEX IF NOT EXISTS idx_predictions_model
            ON fake_news_predictions(model_name);
        """)
        
        conn.commit()
        cursor.close()
        conn.close()
        
        log("✅ Database đã được khởi tạo!")
        return True
    except Exception as e:
        log(f"⚠️ Lỗi khởi tạo database: {e}")
        return False


def run_producer():
    """Run Kafka producer"""
    log("🚀 Khởi động Producer...")
    
    # Find data file
    data_file = None
    for name in ["vn_news_223_tdlfr.csv", "test.csv", "train.csv", "data.csv"]:
        path = os.path.join(DATA_PATH, name)
        if os.path.exists(path):
            data_file = path
            break
    
    if not data_file:
        log("⚠️ Không tìm thấy file data, Producer sẽ dùng sample data")
        data_file = ""
    
    cmd = [
        "python", f"{SCRIPTS_PATH}/text_producer.py",
        "--broker", KAFKA_BROKER,
        "--topic", KAFKA_TOPIC,
        "--source", "csv",
        "--mode", "batch",  # Chỉ chạy 1 lần qua dữ liệu
        "--delay", "0.3"
    ]
    
    if data_file:
        cmd.extend(["--data", data_file])
    
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True
    )
    processes.append(("Producer", process))
    
    # Stream output
    for line in iter(process.stdout.readline, ''):
        if shutdown_flag.is_set():
            break
        log(f"[Producer] {line.strip()}")
    
    return process


def run_consumer(batch_mode=True):
    """Run Spark consumer
    
    Args:
        batch_mode: True = chạy 1 lần rồi dừng, False = streaming liên tục
    """
    mode_text = "BATCH" if batch_mode else "STREAMING"
    log(f"🔥 Khởi động Spark Consumer ({mode_text} MODE)...")
    
    # Wait a bit for producer to start
    time.sleep(10)
    
    # Sử dụng consumer_spark_lstm.py cho cả batch và streaming mode
    consumer_script = f"{SCRIPTS_PATH}/consumer_spark_lstm.py"
    
    cmd = [
        "spark-submit",
        "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,org.postgresql:postgresql:42.6.0",
        "--conf", "spark.sql.streaming.checkpointLocation=/app/checkpoints",
        "--conf", "spark.driver.memory=2g",
        "--conf", "spark.executor.memory=2g",
        consumer_script
    ]
    
    env = {
        **os.environ, 
        "KAFKA_BROKER": KAFKA_BROKER, 
        "KAFKA_TOPIC": KAFKA_TOPIC,
        "BATCH_TIMEOUT_SECONDS": "60",
        "MAX_IDLE_BATCHES": "3"
    }
    
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env
    )
    processes.append(("Consumer", process))
    
    # Stream output
    for line in iter(process.stdout.readline, ''):
        if shutdown_flag.is_set():
            break
        log(f"[Consumer] {line.strip()}")
    
    # Trong batch mode, consumer sẽ tự dừng khi hết data
    if batch_mode:
        process.wait()
        log("✅ Consumer đã xử lý xong tất cả data!")
    
    return process


def run_streamlit():
    """Run Streamlit dashboard"""
    log("📊 Khởi động Streamlit Dashboard...")
    
    # Wait for consumer to start processing
    time.sleep(15)
    
    cmd = [
        "streamlit", "run",
        f"{STREAMLIT_PATH}/streamlit_app.py",
        "--server.port", "8502",
        "--server.address", "0.0.0.0",
        "--server.headless", "true"
    ]
    
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True
    )
    processes.append(("Streamlit", process))
    
    # Stream output
    for line in iter(process.stdout.readline, ''):
        if shutdown_flag.is_set():
            break
        log(f"[Streamlit] {line.strip()}")
    
    return process


def signal_handler(signum, frame):
    """Handle shutdown signals"""
    log("🛑 Đang dừng tất cả services...")
    shutdown_flag.set()
    
    for name, process in processes:
        try:
            process.terminate()
            log(f"⏹️ Đã dừng {name}")
        except:
            pass
    
    sys.exit(0)


def main():
    """Main entrypoint"""
    log("=" * 60)
    log("🔍 VIETNAMESE FAKE NEWS DETECTION - STREAMING PLATFORM")
    log("=" * 60)
    
    # Setup signal handlers
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)
    
    # Step 1: Wait for dependencies
    if not wait_for_kafka():
        log("❌ Kafka không khả dụng, thoát!", "ERROR")
        sys.exit(1)
    
    if not wait_for_postgres():
        log("❌ PostgreSQL không khả dụng, thoát!", "ERROR")
        sys.exit(1)
    
    # Step 2: Initialize
    create_kafka_topic()
    init_database()
    
    log("=" * 60)
    log("🚀 Khởi động tất cả services...")
    log("=" * 60)
    
    # Kiểm tra BATCH_MODE từ environment
    batch_mode = os.environ.get("BATCH_MODE", "true").lower() == "true"
    log(f"📋 Mode: {'BATCH (chạy 1 lần)' if batch_mode else 'STREAMING (liên tục)'}")
    
    # Step 3: Run all services in parallel
    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [
            executor.submit(run_producer),
            executor.submit(run_consumer, batch_mode),
            executor.submit(run_streamlit)
        ]
        
        # Wait for all to complete
        try:
            for future in futures:
                future.result()
        except KeyboardInterrupt:
            signal_handler(None, None)
    
    # Trong batch mode, sau khi hoàn thành thì thông báo
    if batch_mode:
        log("=" * 60)
        log("🎉 BATCH PROCESSING COMPLETED!")
        log("📊 Xem kết quả tại Streamlit Dashboard: http://localhost:8502")
        log("=" * 60)


if __name__ == "__main__":
    main()
