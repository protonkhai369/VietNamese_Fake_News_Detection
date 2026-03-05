# 🚀 Quick Start Guide

## Bước 1: Chuẩn bị môi trường

```bash
# Clone và cd vào project
cd Demo_SE363/fake_news_streaming

# Cài đặt dependencies
pip install -r requirements.txt
```

## Bước 2: Khởi động Docker services

```bash
# Từ thư mục chứa docker-compose.yaml
docker-compose up -d
```

## Bước 3: Copy model vào đúng vị trí

```bash
# Copy model file
cp result/model_0.93_phobert.pth /opt/airflow/models/
```

## Bước 4: Khởi tạo database

```bash
docker exec -it postgres psql -U airflow -d airflow -f /opt/airflow/projects/fake_news_streaming/scripts/create_table.sql
```

## Bước 5: Chạy streaming pipeline

### Terminal 1 - Producer:
```bash
python scripts/text_producer.py --mode batch
```

### Terminal 2 - Consumer:
```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 scripts/consumer_spark_lstm.py
```

### Terminal 3 - Dashboard:
```bash
streamlit run streamlit/streamlit_app.py
```

## Bước 6: Truy cập Dashboard

Mở trình duyệt: http://localhost:8502

---

## 🔧 Chạy qua Airflow

1. Truy cập Airflow UI: http://localhost:8080
2. Username/Password: `airflow/airflow`
3. Enable DAG: `fake_news_detection_lifecycle`
4. Trigger DAG run

## 📊 Xem kết quả

```sql
-- Kết nối PostgreSQL
docker exec -it postgres psql -U airflow -d airflow

-- Query kết quả
SELECT * FROM fake_news_predictions ORDER BY processed_at DESC LIMIT 10;

-- Xem thống kê
SELECT * FROM fake_news_summary;
```
