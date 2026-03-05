# ============================================
# Makefile - Vietnamese Fake News Detection
# ============================================

.PHONY: all build run stop logs clean help

# Default target
all: build run

# Build all Docker images
build:
	@echo "🔨 Building Docker images..."
	@echo "-> Building Airflow custom image (demo_se363_airflow:custom)"
	DOCKER_BUILDKIT=1 docker build -t demo_se363_airflow:custom ./docker-airflow
	@echo "-> Building app image (fake-news-app)"
	docker build -t demo_se363-fake-news-app:local .

# Start all services
run:
	@echo "🚀 Starting all services..."
	docker-compose up -d
	@echo ""
	@echo "⏳ Waiting for services to be ready..."
	@sleep 30
	@echo ""
	@echo "✅ Services started!"
	@echo ""
	@echo "📊 Dashboard: http://localhost:8502"
	@echo "⚡ Spark UI:  http://localhost:8081"
	@echo ""

# Start with logs
run-logs:
	@echo "🚀 Starting all services with logs..."
	docker-compose up

# Stop all services
stop:
	@echo "🛑 Stopping all services..."
	docker-compose down

# View logs
logs:
	docker-compose logs -f fake-news-app

# View all logs
logs-all:
	docker-compose logs -f

# Clean everything
clean:
	@echo "🧹 Cleaning up..."
	docker-compose down -v --rmi local --remove-orphans
	@echo "✅ Cleanup complete!"

# Restart services
restart: stop run

# Show status
status:
	docker-compose ps

# Initialize database only
init-db:
	@echo "🗄️ Initializing database..."
	docker exec postgres psql -U airflow -d airflow -f /docker-entrypoint-initdb.d/01_create_table.sql

# Create Kafka topic
create-topic:
	@echo "📝 Creating Kafka topic..."
	docker exec kafka kafka-topics --create \
		--bootstrap-server localhost:9092 \
		--topic fake-news-input \
		--partitions 3 \
		--replication-factor 1 \
		--if-not-exists

# Shell into app container
shell:
	docker exec -it fake-news-app /bin/bash

# Query results
query:
	docker exec -it postgres psql -U airflow -d airflow -c \
		"SELECT * FROM fake_news_predictions ORDER BY processed_at DESC LIMIT 10;"

# Help
help:
	@echo ""
	@echo "Vietnamese Fake News Detection - Available Commands:"
	@echo ""
	@echo "  make build      - Build Docker images"
	@echo "  make run        - Start all services"
	@echo "  make run-logs   - Start with logs visible"
	@echo "  make stop       - Stop all services"
	@echo "  make restart    - Restart all services"
	@echo "  make logs       - View app logs"
	@echo "  make logs-all   - View all logs"
	@echo "  make status     - Show service status"
	@echo "  make clean      - Remove all containers and volumes"
	@echo "  make query      - Query prediction results"
	@echo "  make shell      - Open shell in app container"
	@echo "  make help       - Show this help"
	@echo ""
	@echo "Quick start: make build run"
	@echo ""
