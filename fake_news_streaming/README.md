# 🔍 Vietnamese Fake News Detection - Big Data Streaming Platform

## 📋 Tổng quan

Hệ thống phát hiện tin giả tiếng Việt sử dụng **Big Data Streaming** với các công nghệ:
- **Apache Kafka**: Message queue cho real-time streaming
- **Apache Spark Streaming**: Xử lý dữ liệu phân tán
- **BiLSTM + PhoBERT**: Deep Learning model cho NLP
- **PostgreSQL**: Lưu trữ kết quả
- **Apache Airflow**: Orchestration và scheduling
- **Streamlit**: Dashboard visualization

## 🏗️ Kiến trúc hệ thống

```
┌─────────────────┐     ┌─────────────┐     ┌──────────────────┐
│   Data Source   │────▶│    Kafka    │────▶│  Spark Streaming │
│   (CSV/API)     │     │   Topic     │     │  + LSTM Model    │
└─────────────────┘     └─────────────┘     └────────┬─────────┘
                                                      │
                                                      ▼
┌─────────────────┐     ┌─────────────┐     ┌──────────────────┐
│    Streamlit    │◀────│  PostgreSQL │◀────│   Predictions    │
│    Dashboard    │     │   Database  │     │   (Fake/Real)    │
└─────────────────┘     └─────────────┘     └──────────────────┘
                              ▲
                              │
                    ┌─────────────────┐
                    │  Apache Airflow │
                    │  (Orchestration)│
                    └─────────────────┘
```

## 📁 Cấu trúc thư mục

```
Demo_SE363/
├── dag/
│   └── fake_news_detection_dag.py     # Airflow DAG
├── fake_news_streaming/
│   ├── scripts/
│   │   ├── create_table.sql           # Database schema
│   │   ├── text_producer.py           # Kafka producer
│   │   ├── consumer_spark_lstm.py     # Spark consumer + LSTM
│   │   ├── run_producer.sh            # Producer shell script
│   │   └── run_consumer.sh            # Consumer shell script
│   ├── streamlit/
│   │   └── streamlit_app.py           # Dashboard
│   └── data/
│       ├── train.csv
│       ├── test.csv
│       └── val.csv
├── model/
│   └── *.ipynb                        # Training notebooks
└── result/
    ├── model_0.93_phobert.pth         # Trained model
    └── model_bartpho.pth
```

## 🚀 Hướng dẫn cài đặt

### 1. Yêu cầu hệ thống
- Docker & Docker Compose
- Python 3.8+
- 8GB RAM trở lên

### 2. Cài đặt dependencies

```bash
pip install -r requirements.txt
```

### 3. Khởi động services với Docker Compose

```bash
docker-compose up -d
```

### 4. Khởi tạo database

```bash
docker exec -it postgres psql -U airflow -d airflow -f /opt/airflow/projects/fake_news_streaming/scripts/create_table.sql
```

### 5. Tạo Kafka topic

```bash
docker exec -it kafka kafka-topics --create \
    --bootstrap-server localhost:9092 \
    --topic fake-news-input \
    --partitions 3 \
    --replication-factor 1
```

## 🔧 Sử dụng

### Chạy Producer (Stream data vào Kafka)

```bash
python scripts/text_producer.py \
    --broker kafka:9092 \
    --topic fake-news-input \
    --data data/test.csv \
    --mode batch \
    --delay 0.5
```

### Chạy Consumer (Spark Streaming + LSTM)

```bash
spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0 \
    scripts/consumer_spark_lstm.py
```

### Khởi động Dashboard

```bash
streamlit run streamlit/streamlit_app.py --server.port 8502
```

## 📊 Model Details

### Kiến trúc BiLSTM

| Component | Configuration |
|-----------|---------------|
| Tokenizer | vinai/phobert-base |
| Embedding Dim | 300 |
| Hidden Dim | 64 |
| LSTM Layers | 2 (Bidirectional) |
| Dropout | 0.2 |
| Output | Sigmoid (Binary) |

### Performance

| Metric | Score |
|--------|-------|
| Accuracy | 93% |
| F1 Score | 0.87 |
| Dataset | ReINTEL (~10,000 samples) |

## 🎯 Airflow DAG Workflow

```
init_database
      │
      ▼
create_kafka_topic
      │
      ▼
┌─────┴─────┐
│           │
▼           ▼
producer  consumer
│           │
└─────┬─────┘
      │
      ▼
monitor_stream
      │
      ▼
compute_statistics
      │
      ▼
cleanup_checkpoints
```

## 🖥️ Dashboard Features

1. **📊 Metrics Overview**: Tổng số bài viết, tỷ lệ tin giả/thật
2. **📈 Real-time Charts**: Biểu đồ theo thời gian
3. **📝 Recent Predictions**: Bảng kết quả mới nhất
4. **🧪 Demo Section**: Nhập text để test trực tiếp

## 🔌 API Endpoints (trong Streamlit)

| Feature | Description |
|---------|-------------|
| `/` | Main dashboard |
| Tab "Demo" | Interactive fake news checker |
| Tab "Analytics" | Detailed analytics |

## 📝 Database Schema

### Table: fake_news_predictions

| Column | Type | Description |
|--------|------|-------------|
| id | SERIAL | Primary key |
| text_id | VARCHAR(64) | Unique text identifier |
| post_message | TEXT | Original text |
| prediction | INTEGER | 0=Real, 1=Fake |
| confidence | FLOAT | Model confidence |
| model_name | VARCHAR(100) | Model identifier |
| processed_at | TIMESTAMP | Processing time |

### Table: fake_news_statistics

| Column | Type | Description |
|--------|------|-------------|
| window_start | TIMESTAMP | Start of time window |
| window_end | TIMESTAMP | End of time window |
| total_posts | INTEGER | Total posts in window |
| fake_count | INTEGER | Fake news count |
| real_count | INTEGER | Real news count |

## 🛠️ Troubleshooting

### Kafka connection issues
```bash
# Check Kafka status
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Spark memory issues
```bash
# Increase memory
export SPARK_DRIVER_MEMORY=4g
export SPARK_EXECUTOR_MEMORY=4g
```

### Model loading issues
```bash
# Check model file exists
ls -la /opt/airflow/models/model_0.93_phobert.pth
```

## 👥 Authors

- **Project**: Vietnamese Fake News Detection
- **Course**: SE363 - Big Data

## 📄 License

MIT License
