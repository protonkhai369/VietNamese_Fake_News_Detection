# 🚀 HƯỚNG DẪN CHẠY NHANH - CHỈ 1 LỆNH

## ✅ Yêu cầu
- Docker Desktop đang chạy
- Đủ RAM (8GB trở lên)

## 🎯 Chạy Pipeline (CHỈ 1 LỆNH)

### Windows (PowerShell/CMD):
```powershell
cd Demo_SE363
.\build-and-run.bat
```

### Linux/Mac:
```bash
cd Demo_SE363
chmod +x build-and-run.sh
./build-and-run.sh
```

### Hoặc dùng Make:
```bash
make build run
```

### Hoặc dùng Docker Compose trực tiếp:
```bash
docker-compose up --build -d
```

---

## 🔄 Script tự động làm gì?

Khi chạy `build-and-run.bat` hoặc `build-and-run.sh`, nó sẽ **TỰ ĐỘNG**:

1. ✅ **Clean up** - Dọn dẹp containers cũ
2. ✅ **Build images** - Build Docker images với tất cả dependencies
3. ✅ **Start Zookeeper** - Khởi động Zookeeper cho Kafka
4. ✅ **Start Kafka** - Khởi động Kafka message broker
5. ✅ **Start PostgreSQL** - Khởi động database + tạo tables
6. ✅ **Start Spark** - Khởi động Spark master & worker
7. ✅ **Start Airflow** - Khởi động Airflow scheduler & webserver (scheduling)
8. ✅ **Start App** - Khởi động ứng dụng chính (Producer + Consumer + Dashboard)
9. ✅ **Health check** - Kiểm tra tất cả services đã sẵn sàng

---

## 📊 Truy cập sau khi chạy

| Service | URL | Login |
|---------|-----|-------|
| **Dashboard** | http://localhost:8502 | - |
| **Airflow UI** | http://localhost:8080 | admin/admin |
| **Spark UI** | http://localhost:8081 | - |
| **Kafka** | localhost:29092 | - |
| **PostgreSQL** | localhost:5432 | airflow/airflow |

---

## 📋 Các lệnh hữu ích

```powershell
# Xem logs của ứng dụng
docker-compose logs -f fake-news-app

# Xem trạng thái tất cả services
docker-compose ps

# Dừng tất cả
docker-compose down

# Dừng và xóa dữ liệu
docker-compose down -v

# Restart
docker-compose restart

# Query kết quả từ database
docker exec -it postgres psql -U airflow -d airflow -c "SELECT * FROM fake_news_predictions ORDER BY processed_at DESC LIMIT 10;"
```

---

## 🏗️ Cấu trúc sau khi build

```
Demo_SE363/
├── docker-compose.yml      # Định nghĩa tất cả services
├── Dockerfile              # Build image cho app
├── Makefile               # Make commands
├── build-and-run.bat      # Script chạy Windows
├── build-and-run.sh       # Script chạy Linux/Mac
├── scripts/
│   └── entrypoint.py      # Auto-start tất cả trong container
├── fake_news_streaming/
│   ├── scripts/           # Producer, Consumer, SQL
│   └── streamlit/         # Dashboard
├── result/
│   └── model_*.pth        # Trained models
└── dag/
    └── fake_news_detection_dag.py
```

---

## ❓ Troubleshooting

### Docker không chạy?
```powershell
# Kiểm tra Docker
docker info

# Khởi động Docker Desktop
```

### Port đã bị sử dụng?
```powershell
# Kiểm tra port 8502, 5432, 9092
netstat -ano | findstr :8502
netstat -ano | findstr :5432

# Kill process nếu cần
taskkill /PID <PID> /F
```

### Build lỗi?
```powershell
# Clean và rebuild
docker-compose down -v --rmi all
docker-compose build --no-cache
docker-compose up -d
```

---

## 🎉 Tổng kết

**Chỉ cần 1 lệnh duy nhất:**

```powershell
.\build-and-run.bat
```

**Tất cả sẽ được tự động:**
- ✅ Build images
- ✅ Start services  
- ✅ Initialize database
- ✅ Create Kafka topics
- ✅ Start Producer (stream data)
- ✅ Start Consumer (process với LSTM)
- ✅ Start Dashboard (visualization)

**Không cần làm gì thêm!** 🚀
