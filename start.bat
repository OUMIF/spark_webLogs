@echo off
echo ========================================
echo DEMARRAGE PROJET BIG DATA
echo ========================================

cd docker
echo [1/4] Demarrage des services...
docker-compose up -d

echo [2/4] Attente 60 secondes...
timeout /t 60 /nobreak

echo [3/4] Creation du topic Kafka...
docker exec kafka kafka-topics --create --topic web-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 --if-not-exists

echo [4/4] Creation des dossiers HDFS...
docker exec namenode hdfs dfs -mkdir -p /data/logs
docker exec namenode hdfs dfs -mkdir -p /checkpoint

echo.
echo ========================================
echo SYSTEME PRET !
echo ========================================
echo.
echo Interfaces disponibles:
echo - Spark:  http://localhost:8080
echo - Hadoop: http://localhost:9870
echo.
echo Commandes:
echo 1. Producer: python src\python\log_generator.py
echo 2. Consumer: voir README.md
echo.
pause