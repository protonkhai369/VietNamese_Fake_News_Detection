# ===========================================
# DAG: Vietnamese Fake News Detection Streaming Lifecycle
# Airflow orchestrates: Kafka Producer → Spark Consumer → PostgreSQL
# ===========================================
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import os

# === Default parameters ===
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

# === Paths ===
# Trong Airflow container
AIRFLOW_SCRIPTS = "/opt/airflow/projects/fake_news_streaming/scripts"
AIRFLOW_DATA = "/opt/airflow/projects/fake_news_streaming/data"
AIRFLOW_MODELS = "/opt/airflow/models"

# Trong fake-news-app container  
APP_SCRIPTS = "/app/fake_news_streaming/scripts"
APP_DATA = "/app/fake_news_streaming/data"
APP_MODELS = "/app/models"

CHECKPOINT_PATH = "/app/checkpoints/fake_news_checkpoint"
MODEL_PATH = "/app/models/model_bartpho.pth"

# Kafka config
KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "fake-news-input"

# === DAG definition ===
with DAG(
    dag_id="fake_news_detection_lifecycle",
    default_args=default_args,
    description="Orchestrate Fake News Detection Pipeline: Kafka–Spark–LSTM–PostgreSQL",
    schedule_interval=timedelta(minutes=5),  # Chạy mỗi 5 phút
    start_date=days_ago(1),
    catchup=False,
    dagrun_timeout=timedelta(minutes=10),
    tags=["fake_news", "streaming", "kafka", "spark", "lstm", "nlp", "bartpho"],
) as dag:

    # === 0️⃣ Khởi tạo database table ===
    init_database = BashOperator(
        task_id="init_database",
        bash_command=f"""
            echo "🗄️ Initializing database tables..."
            export PGPASSWORD=airflow
            psql -h postgres -U airflow -d airflow -f {AIRFLOW_SCRIPTS}/create_table.sql || echo "Tables may already exist"
            echo "✅ Database initialized!"
        """,
        retries=3,
        retry_delay=timedelta(minutes=1),
    )

    # === 1️⃣ Tạo Kafka topic nếu chưa có ===
    create_kafka_topic = BashOperator(
        task_id="create_kafka_topic",
        bash_command=f"""
            echo "📝 Creating Kafka topic: {KAFKA_TOPIC}..."
            kafka-topics --create \
                --bootstrap-server {KAFKA_BROKER} \
                --topic {KAFKA_TOPIC} \
                --partitions 3 \
                --replication-factor 1 \
                --if-not-exists || echo "Topic may already exist"
            
            echo "📋 Listing topics:"
            kafka-topics --list --bootstrap-server {KAFKA_BROKER}
            echo "✅ Kafka topic ready!"
        """,
        retries=3,
        retry_delay=timedelta(minutes=1),
    )

    # === 2️⃣ Chạy Producer - Stream data vào Kafka ===
    # Chạy producer thông qua docker exec vào container fake-news-app
    run_producer = BashOperator(
        task_id="run_producer",
        bash_command=f"""
            echo "🚀 Starting Kafka Producer..."
            echo "📂 Data source: {AIRFLOW_DATA}/vn_news_223_tdlfr.csv"
            
            # Chạy producer script trực tiếp trong Airflow container
            cd /opt/airflow/projects/fake_news_streaming/scripts
            
            python text_producer.py \
                --broker {KAFKA_BROKER} \
                --topic {KAFKA_TOPIC} \
                --source csv \
                --data {AIRFLOW_DATA}/vn_news_223_tdlfr.csv \
                --mode batch \
                --delay 0.1 \
                --batch-size 50
            
            echo "✅ Producer finished sending data to Kafka!"
        """,
        retries=2,
        retry_delay=timedelta(minutes=1),
        execution_timeout=timedelta(minutes=30),
    )

    # === 3️⃣ Chạy Consumer - Spark Streaming xử lý và predict ===
    run_consumer = BashOperator(
        task_id="run_consumer",
        bash_command=f"""
            echo "🔥 Starting Spark Consumer (BARTpho-LSTM)..."
            echo "📊 Model: {AIRFLOW_MODELS}/model_bartpho.pth"
            echo "🔧 Tokenizer: vinai/bartpho-syllable"
            
            # Chạy consumer với spark-submit
            cd /opt/airflow/projects/fake_news_streaming/scripts
            
            export KAFKA_BROKER={KAFKA_BROKER}
            export KAFKA_TOPIC={KAFKA_TOPIC}
            export MODEL_PATH={AIRFLOW_MODELS}/model_bartpho.pth
            export POSTGRES_URL=jdbc:postgresql://postgres:5432/airflow
            export BATCH_TIMEOUT_SECONDS=120
            
            spark-submit \
                --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,org.postgresql:postgresql:42.6.0 \
                --conf spark.driver.memory=2g \
                --conf spark.executor.memory=2g \
                --conf spark.sql.streaming.checkpointLocation=/opt/airflow/checkpoints \
                consumer_spark_lstm.py
            
            echo "✅ Consumer finished processing!"
        """,
        retries=1,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=40),
    )

    # === 4️⃣ Kiểm tra kết quả và tính accuracy ===
    def check_results():
        """Check prediction results và tính accuracy"""
        import psycopg2
        
        print("=" * 60)
        print("📊 CHECKING PREDICTION RESULTS")
        print("=" * 60)
        
        try:
            conn = psycopg2.connect(
                host="postgres",
                port=5432,
                database="airflow",
                user="airflow",
                password="airflow"
            )
            cursor = conn.cursor()
            
            # Total records
            cursor.execute("SELECT COUNT(*) FROM fake_news_predictions;")
            total = cursor.fetchone()[0]
            print(f"📈 Total predictions: {total}")
            
            if total == 0:
                print("⚠️ No predictions found!")
                conn.close()
                return
            
            # Fake vs Real distribution
            cursor.execute("""
                SELECT 
                    SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END) as fake,
                    SUM(CASE WHEN prediction = 0 THEN 1 ELSE 0 END) as real,
                    AVG(confidence) as avg_conf
                FROM fake_news_predictions;
            """)
            result = cursor.fetchone()
            fake_count = result[0] or 0
            real_count = result[1] or 0
            avg_conf = result[2] or 0
            
            print(f"🔴 Fake news detected: {fake_count} ({fake_count/total*100:.1f}%)")
            print(f"🟢 Real news detected: {real_count} ({real_count/total*100:.1f}%)")
            print(f"📊 Average confidence: {avg_conf*100:.1f}%")
            
            # Calculate accuracy if ground_truth available
            cursor.execute("""
                SELECT 
                    COUNT(*) as total_with_label,
                    SUM(CASE WHEN 
                        (ground_truth >= 1 AND prediction = 1) OR 
                        (ground_truth = 0 AND prediction = 0) 
                    THEN 1 ELSE 0 END) as correct
                FROM fake_news_predictions
                WHERE ground_truth IS NOT NULL AND ground_truth >= 0;
            """)
            acc_result = cursor.fetchone()
            total_labeled = acc_result[0] or 0
            correct = acc_result[1] or 0
            
            if total_labeled > 0:
                accuracy = correct / total_labeled * 100
                print(f"\n🎯 ACCURACY: {accuracy:.2f}% ({correct}/{total_labeled})")
            
            # Recent predictions
            cursor.execute("""
                SELECT news_id, LEFT(text, 50) as text_preview, prediction, confidence, processed_at
                FROM fake_news_predictions
                ORDER BY processed_at DESC
                LIMIT 5;
            """)
            recent = cursor.fetchall()
            
            print("\n📋 Recent predictions:")
            for row in recent:
                emoji = "🔴" if row[2] == 1 else "🟢"
                print(f"  {emoji} [{row[3]*100:.0f}%] {row[1]}...")
            
            conn.close()
            print("=" * 60)
            
        except Exception as e:
            print(f"❌ Error checking results: {e}")

    verify_results = PythonOperator(
        task_id="verify_results",
        python_callable=check_results,
        trigger_rule="all_done",
    )

    # === 5️⃣ Tính toán và lưu thống kê ===
    compute_statistics = BashOperator(
        task_id="compute_statistics",
        bash_command="""
            echo "📊 Computing statistics..."
            export PGPASSWORD=airflow
            
            # Tạo bảng statistics nếu chưa có
            psql -h postgres -U airflow -d airflow -c "
                CREATE TABLE IF NOT EXISTS fake_news_statistics (
                    id SERIAL PRIMARY KEY,
                    window_start TIMESTAMP,
                    window_end TIMESTAMP,
                    total_posts INTEGER,
                    fake_count INTEGER,
                    real_count INTEGER,
                    avg_confidence FLOAT,
                    accuracy FLOAT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
            "
            
            # Thêm cột accuracy nếu chưa có (cho bảng cũ)
            psql -h postgres -U airflow -d airflow -c "
                ALTER TABLE fake_news_statistics ADD COLUMN IF NOT EXISTS accuracy FLOAT;
            " 2>/dev/null || true
            
            # Insert statistics
            psql -h postgres -U airflow -d airflow -c "
                INSERT INTO fake_news_statistics (window_start, window_end, total_posts, fake_count, real_count, avg_confidence, accuracy)
                SELECT 
                    DATE_TRUNC('hour', NOW() - INTERVAL '1 hour') as window_start,
                    DATE_TRUNC('hour', NOW()) as window_end,
                    COUNT(*) as total_posts,
                    SUM(CASE WHEN prediction = 1 THEN 1 ELSE 0 END) as fake_count,
                    SUM(CASE WHEN prediction = 0 THEN 1 ELSE 0 END) as real_count,
                    AVG(confidence) as avg_confidence,
                    CASE 
                        WHEN COUNT(CASE WHEN ground_truth >= 0 THEN 1 END) > 0 
                        THEN SUM(CASE WHEN (ground_truth >= 1 AND prediction = 1) OR (ground_truth = 0 AND prediction = 0) THEN 1 ELSE 0 END)::FLOAT 
                             / COUNT(CASE WHEN ground_truth >= 0 THEN 1 END)
                        ELSE NULL 
                    END as accuracy
                FROM fake_news_predictions
                WHERE processed_at >= DATE_TRUNC('hour', NOW() - INTERVAL '1 hour')
                  AND processed_at < DATE_TRUNC('hour', NOW());
            "
            
            echo "✅ Statistics saved!"
            
            # Show summary
            psql -h postgres -U airflow -d airflow -c "
                SELECT window_start, total_posts, fake_count, real_count, 
                       ROUND(avg_confidence::numeric, 3) as avg_conf,
                       ROUND(accuracy::numeric * 100, 2) as accuracy_pct
                FROM fake_news_statistics 
                ORDER BY created_at DESC 
                LIMIT 5;
            "
        """,
        trigger_rule="all_done",
    )

    # === 6️⃣ Cleanup (optional) ===
    cleanup = BashOperator(
        task_id="cleanup",
        bash_command="""
            echo "🧹 Cleanup completed."
            echo "📊 Pipeline execution finished!"
            echo ""
            echo "📋 Summary:"
            echo "  - Model: BARTpho-LSTM (vinai/bartpho-syllable)"
            echo "  - Data: vn_news_223_tdlfr.csv"
            echo "  - Output: PostgreSQL fake_news_predictions table"
            echo ""
            echo "🔗 View results at Streamlit Dashboard: http://localhost:8502"
        """,
        trigger_rule="all_done",
    )

    # === Task dependency ===
    # Pipeline: init → kafka topic → producer → consumer → verify → statistics → cleanup
    init_database >> create_kafka_topic >> run_producer >> run_consumer >> verify_results >> compute_statistics >> cleanup
