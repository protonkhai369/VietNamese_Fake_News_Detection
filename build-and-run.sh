#!/bin/bash
# ============================================
# Build and Run - Vietnamese Fake News Detection
# One command to rule them all!
# ============================================

set -e

echo ""
echo "========================================================"
echo "  VIETNAMESE FAKE NEWS DETECTION - AUTO BUILD & RUN"
echo "========================================================"
echo ""

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo -e "${RED}[ERROR]${NC} Docker is not running. Please start Docker first!"
    exit 1
fi

echo -e "${GREEN}[INFO]${NC} Docker is running..."
echo ""

# Step 1: Clean up
echo -e "${YELLOW}[STEP 1/5]${NC} Cleaning up old containers..."
docker-compose down --remove-orphans 2>/dev/null || true

# Step 2: Build images (Airflow built once)
echo ""
echo -e "${YELLOW}[STEP 2/5]${NC} Building Docker images..."
echo "-> Building Airflow custom image (demo_se363_airflow:custom)"
DOCKER_BUILDKIT=1 docker build -t demo_se363_airflow:custom ./docker-airflow
echo "-> Building app image (fake-news-app)"
docker build -t demo_se363-fake-news-app:local .

# Step 3: Start services
echo ""
echo -e "${YELLOW}[STEP 3/5]${NC} Starting all services..."
docker-compose up -d

# Step 4: Wait for services
echo ""
echo -e "${YELLOW}[STEP 4/5]${NC} Waiting for services to be ready..."
echo "         This may take 1-2 minutes..."

# Wait for Kafka
counter=0
while ! docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list > /dev/null 2>&1; do
    counter=$((counter + 1))
    if [ $counter -ge 30 ]; then
        echo -e "${YELLOW}[WARNING]${NC} Kafka taking longer than expected..."
    fi
    sleep 5
done
echo -e "${GREEN}[OK]${NC} Kafka is ready!"

# Wait for PostgreSQL
while ! docker exec postgres pg_isready -U airflow > /dev/null 2>&1; do
    sleep 3
done
echo -e "${GREEN}[OK]${NC} PostgreSQL is ready!"

# Step 5: Show status
echo ""
echo -e "${YELLOW}[STEP 5/5]${NC} All services started!"
echo ""
echo "========================================================"
echo "  SERVICES STATUS"
echo "========================================================"
docker-compose ps
echo ""
echo "========================================================"
echo "  ACCESS POINTS"
echo "========================================================"
echo ""
echo "  Dashboard:    http://localhost:8502"
echo "  Airflow UI:   http://localhost:8080 (admin/admin)"
echo "  Spark UI:     http://localhost:8081"
echo "  Kafka:        localhost:29092 (external)"
echo "  PostgreSQL:   localhost:5432"
echo ""
echo "========================================================"
echo ""
echo "[TIP] View logs:"
echo "      docker-compose logs -f fake-news-app"
echo ""
echo "[TIP] Stop all:"
echo "      docker-compose down"
echo ""
echo "========================================================"
echo -e "${GREEN}  Pipeline is running successfully!${NC}"
echo "========================================================"
