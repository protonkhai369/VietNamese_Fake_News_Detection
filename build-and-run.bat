@echo off
:: ============================================
:: Build and Run - Vietnamese Fake News Detection
:: One command to rule them all!
:: ============================================
setlocal enabledelayedexpansion

echo.
echo ========================================================
echo   VIETNAMESE FAKE NEWS DETECTION - AUTO BUILD ^& RUN
echo ========================================================
echo.

:: Check if Docker is running
docker info >nul 2>&1
if %errorlevel% neq 0 (
    echo [ERROR] Docker is not running. Please start Docker Desktop first!
    pause
    exit /b 1
)

echo [INFO] Docker is running...
echo.

:: Check for existing containers
echo [STEP 1/5] Cleaning up old containers...
docker-compose down --remove-orphans 2>nul

:: Check if images already exist (skip build if exists)
echo.
echo [STEP 2/5] Checking Docker images...
set DOCKER_BUILDKIT=1

:: Check which images need to be built
set BUILD_AIRFLOW=0
set BUILD_APP=0

docker image inspect demo_se363_airflow:custom >nul 2>&1
if %errorlevel% neq 0 set BUILD_AIRFLOW=1

docker image inspect demo_se363-fake-news-app:local >nul 2>&1
if %errorlevel% neq 0 set BUILD_APP=1

:: Build both images in parallel if needed
if %BUILD_AIRFLOW%==1 if %BUILD_APP%==1 (
    echo -> Building BOTH images in parallel...
    start /B "AirflowBuild" cmd /c "docker build -t demo_se363_airflow:custom ./docker-airflow > airflow_build.log 2>&1 && echo AIRFLOW_OK > airflow_done.tmp || echo AIRFLOW_FAIL > airflow_done.tmp"
    docker build -t demo_se363-fake-news-app:local .
    if %errorlevel% neq 0 (
        echo [ERROR] Failed to build App image!
        pause
        exit /b 1
    )
    echo [OK] App image built!
    
    :: Wait for Airflow build
    :wait_airflow
    if not exist airflow_done.tmp (
        timeout /t 2 /nobreak >nul
        goto wait_airflow
    )
    type airflow_done.tmp | findstr "AIRFLOW_OK" >nul
    if %errorlevel% neq 0 (
        echo [ERROR] Failed to build Airflow image! Check airflow_build.log
        del airflow_done.tmp 2>nul
        pause
        exit /b 1
    )
    del airflow_done.tmp 2>nul
    del airflow_build.log 2>nul
    echo [OK] Airflow image built!
    goto build_done
)

:: Build only Airflow if needed
if %BUILD_AIRFLOW%==1 (
    echo -> Building Airflow custom image...
    docker build -t demo_se363_airflow:custom ./docker-airflow
    if %errorlevel% neq 0 (
        echo [ERROR] Failed to build Airflow image!
        pause
        exit /b 1
    )
    echo [OK] Airflow image built!
) else (
    echo [SKIP] Airflow image already exists
)

:: Build only App if needed
if %BUILD_APP%==1 (
    echo -> Building App image...
    docker build -t demo_se363-fake-news-app:local .
    if %errorlevel% neq 0 (
        echo [ERROR] Failed to build App image!
        pause
        exit /b 1
    )
    echo [OK] App image built!
) else (
    echo [SKIP] App image already exists
)

:build_done
echo.
echo [TIP] To force rebuild, run: docker rmi demo_se363_airflow:custom demo_se363-fake-news-app:local

:: Start all services
echo.
echo [STEP 3/5] Starting all services...
docker-compose up -d
if %errorlevel% neq 0 (
    echo [ERROR] Failed to start services!
    pause
    exit /b 1
)

:: Wait for services to be ready
echo.
echo [STEP 4/5] Waiting for services to be ready...
echo          This may take 1-2 minutes...

:wait_loop
set /a counter=0

:check_kafka
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list >nul 2>&1
if %errorlevel% neq 0 (
    set /a counter+=1
    if !counter! geq 30 (
        echo [WARNING] Kafka taking too long to start...
    )
    timeout /t 5 /nobreak >nul
    goto check_kafka
)

echo [OK] Kafka is ready!

:check_postgres
docker exec postgres pg_isready -U airflow >nul 2>&1
if %errorlevel% neq 0 (
    timeout /t 3 /nobreak >nul
    goto check_postgres
)
echo [OK] PostgreSQL is ready!

:: Show status
echo.
echo [STEP 5/5] All services started!
echo.
echo ========================================================
echo   SERVICES STATUS
echo ========================================================
docker-compose ps
echo.
echo ========================================================
echo   ACCESS POINTS
echo ========================================================
echo.
echo   Dashboard:    http://localhost:8502
echo   Airflow UI:   http://localhost:8080 (admin/admin)
echo   Spark UI:     http://localhost:8081
echo   Kafka:        localhost:29092 (external)
echo   PostgreSQL:   localhost:5432
echo.
echo ========================================================
echo.
echo [TIP] View logs:
echo       docker-compose logs -f fake-news-app
echo.
echo [TIP] Stop all:
echo       docker-compose down
echo.
echo ========================================================
echo   Pipeline is running! Press any key to exit...
echo ========================================================

pause >nul
