@echo off
chcp 65001 > nul
REM ==========================================
REM SCRIPT DE DEMARRAGE WINDOWS
REM Projet Big Data - Web Logs Monitoring
REM ==========================================

echo ==========================================
echo 🚀 DEMARRAGE DU PROJET BIG DATA
echo ==========================================

REM ==========================================
REM ETAPE 1 : Demarrage des conteneurs Docker
REM ==========================================
echo.
echo 📦 ETAPE 1/6 : Demarrage des conteneurs Docker
echo ------------------------------------------
cd docker
docker-compose up -d

echo.
echo ⏳ Attente du demarrage initial (30 secondes)...
timeout /t 30 /nobreak > nul

REM Verifier l'etat des conteneurs
echo.
echo 🔍 Verification des conteneurs...
docker ps --format "table {{.Names}}\t{{.Status}}"

echo.
echo ⏳ Attente supplementaire (30 secondes)...
timeout /t 30 /nobreak > nul

cd ..

REM ==========================================
REM ETAPE 2 : Verifier Kafka
REM ==========================================
echo.
echo 📡 ETAPE 2/6 : Verification et creation du topic Kafka
echo ------------------------------------------

REM Attendre que Kafka soit pret
:WAIT_KAFKA
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > nul 2>&1
if errorlevel 1 (
    echo ⏳ Kafka pas encore pret, attente...
    timeout /t 5 /nobreak > nul
    goto WAIT_KAFKA
)

echo ✅ Kafka est pret!

REM Creer le topic
docker exec kafka kafka-topics --create --topic web-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 --if-not-exists 2>nul

if errorlevel 1 (
    echo ⚠️  Erreur lors de la creation du topic
) else (
    echo ✅ Topic Kafka 'web-logs' cree
)

REM ==========================================
REM ETAPE 3 : Verifier et configurer HDFS
REM ==========================================
echo.
echo 📁 ETAPE 3/6 : Configuration HDFS
echo ------------------------------------------

REM Attendre que NameNode soit pret
:WAIT_NAMENODE
docker exec namenode hdfs dfsadmin -report > nul 2>&1
if errorlevel 1 (
    echo ⏳ NameNode pas encore pret, attente...
    timeout /t 5 /nobreak > nul
    goto WAIT_NAMENODE
)

echo ✅ NameNode est pret!

REM Creer les repertoires HDFS
docker exec namenode hdfs dfs -mkdir -p /data/web-logs 2>nul
docker exec namenode hdfs dfs -mkdir -p /checkpoint/web-logs 2>nul
docker exec namenode hdfs dfs -mkdir -p /checkpoint/web-logs-hive 2>nul
docker exec namenode hdfs dfs -mkdir -p /user/hive/warehouse 2>nul

echo ✅ Repertoires HDFS crees

REM ==========================================
REM ETAPE 4 : Verifier et configurer Hive
REM ==========================================
echo.
echo 🗄️  ETAPE 4/6 : Configuration Hive
echo ------------------------------------------

REM Attendre que HiveServer2 soit pret
echo ⏳ Attente de HiveServer2 (peut prendre 1-2 minutes)...
timeout /t 60 /nobreak > nul

REM Verifier si Hive-Server tourne
docker ps | findstr hive-server > nul
if errorlevel 1 (
    echo ⚠️  HiveServer2 n'est pas demarre
    echo 💡 Relancez: docker-compose restart hive-server
) else (
    echo ✅ HiveServer2 demarre
    
    REM Copier et executer le script SQL
    if exist sql\hive_schema.sql (
        docker cp sql\hive_schema.sql hive-server:/tmp/ 2>nul
        docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/hive_schema.sql --silent=true 2>nul
        if errorlevel 1 (
            echo ⚠️  Erreur lors de la creation des tables Hive
            echo 💡 Vous pouvez les creer manuellement plus tard
        ) else (
            echo ✅ Tables Hive creees
        )
    ) else (
        echo ⚠️  Fichier sql\hive_schema.sql introuvable
    )
)

REM ==========================================
REM ETAPE 5 : Installation Python
REM ==========================================
echo.
echo 🐍 ETAPE 5/6 : Installation des dependances Python
echo ------------------------------------------

if exist requirements.txt (
    pip install -r requirements.txt --quiet
    echo ✅ Dependances Python installees
) else (
    echo ⚠️  Fichier requirements.txt introuvable
    echo 💡 Creation automatique...
    (
        echo kafka-python==2.0.2
        echo pyhive==0.7.0
        echo pandas==2.1.4
        echo matplotlib==3.8.2
        echo seaborn==0.13.0
    ) > requirements.txt
    pip install -r requirements.txt --quiet
    echo ✅ Dependances Python installees
)

REM ==========================================
REM ETAPE 6 : Affichage des informations
REM ==========================================
echo.
echo ==========================================
echo ✅ DEMARRAGE TERMINE!
echo ==========================================
echo.
echo 🔍 ETAT DES SERVICES:
docker ps --format "table {{.Names}}\t{{.Status}}" | findstr /V "NAMES"
echo.
echo 📊 INTERFACES WEB DISPONIBLES:
echo   • Spark Master:    http://localhost:8080
echo   • Hadoop NameNode: http://localhost:9870
echo   • Airflow:         http://localhost:8081 (admin/admin)
echo.
echo 🚀 PROCHAINES ETAPES:
echo.
echo 1️⃣  Demarrer le producer Kafka:
echo    cd src\python
echo    python log_generator.py
echo.
echo 2️⃣  Lancer Spark Streaming:
echo    docker exec -it spark-master spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 --class WebLogStreaming /opt/spark-apps/WebLogStreaming.scala
echo.
echo 3️⃣  Visualiser les donnees:
echo    cd src\python
echo    python visualize.py
echo.
echo ==========================================
echo 📚 Documentation complete: README.md
echo ==========================================
echo.
echo ⚠️  Si des services ne sont pas demarres:
echo    docker-compose -f docker\docker-compose.yml restart [nom-service]
echo.

pause@echo off
chcp 65001 > nul
REM ==========================================
REM SCRIPT DE DEMARRAGE WINDOWS
REM Projet Big Data - Web Logs Monitoring
REM ==========================================

echo ==========================================
echo 🚀 DEMARRAGE DU PROJET BIG DATA
echo ==========================================

REM ==========================================
REM ETAPE 1 : Demarrage des conteneurs Docker
REM ==========================================
echo.
echo 📦 ETAPE 1/6 : Demarrage des conteneurs Docker
echo ------------------------------------------
cd docker
docker-compose up -d

echo.
echo ⏳ Attente du demarrage initial (30 secondes)...
timeout /t 30 /nobreak > nul

REM Verifier l'etat des conteneurs
echo.
echo 🔍 Verification des conteneurs...
docker ps --format "table {{.Names}}\t{{.Status}}"

echo.
echo ⏳ Attente supplementaire (30 secondes)...
timeout /t 30 /nobreak > nul

cd ..

REM ==========================================
REM ETAPE 2 : Verifier Kafka
REM ==========================================
echo.
echo 📡 ETAPE 2/6 : Verification et creation du topic Kafka
echo ------------------------------------------

REM Attendre que Kafka soit pret
:WAIT_KAFKA
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > nul 2>&1
if errorlevel 1 (
    echo ⏳ Kafka pas encore pret, attente...
    timeout /t 5 /nobreak > nul
    goto WAIT_KAFKA
)

echo ✅ Kafka est pret!

REM Creer le topic
docker exec kafka kafka-topics --create --topic web-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 --if-not-exists 2>nul

if errorlevel 1 (
    echo ⚠️  Erreur lors de la creation du topic
) else (
    echo ✅ Topic Kafka 'web-logs' cree
)

REM ==========================================
REM ETAPE 3 : Verifier et configurer HDFS
REM ==========================================
echo.
echo 📁 ETAPE 3/6 : Configuration HDFS
echo ------------------------------------------

REM Attendre que NameNode soit pret
:WAIT_NAMENODE
docker exec namenode hdfs dfsadmin -report > nul 2>&1
if errorlevel 1 (
    echo ⏳ NameNode pas encore pret, attente...
    timeout /t 5 /nobreak > nul
    goto WAIT_NAMENODE
)

echo ✅ NameNode est pret!

REM Creer les repertoires HDFS
docker exec namenode hdfs dfs -mkdir -p /data/web-logs 2>nul
docker exec namenode hdfs dfs -mkdir -p /checkpoint/web-logs 2>nul
docker exec namenode hdfs dfs -mkdir -p /checkpoint/web-logs-hive 2>nul
docker exec namenode hdfs dfs -mkdir -p /user/hive/warehouse 2>nul

echo ✅ Repertoires HDFS crees

REM ==========================================
REM ETAPE 4 : Verifier et configurer Hive
REM ==========================================
echo.
echo 🗄️  ETAPE 4/6 : Configuration Hive
echo ------------------------------------------

REM Attendre que HiveServer2 soit pret
echo ⏳ Attente de HiveServer2 (peut prendre 1-2 minutes)...
timeout /t 60 /nobreak > nul

REM Verifier si Hive-Server tourne
docker ps | findstr hive-server > nul
if errorlevel 1 (
    echo ⚠️  HiveServer2 n'est pas demarre
    echo 💡 Relancez: docker-compose restart hive-server
) else (
    echo ✅ HiveServer2 demarre
    
    REM Copier et executer le script SQL
    if exist sql\hive_schema.sql (
        docker cp sql\hive_schema.sql hive-server:/tmp/ 2>nul
        docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/hive_schema.sql --silent=true 2>nul
        if errorlevel 1 (
            echo ⚠️  Erreur lors de la creation des tables Hive
            echo 💡 Vous pouvez les creer manuellement plus tard
        ) else (
            echo ✅ Tables Hive creees
        )
    ) else (
        echo ⚠️  Fichier sql\hive_schema.sql introuvable
    )
)

REM ==========================================
REM ETAPE 5 : Installation Python
REM ==========================================
echo.
echo 🐍 ETAPE 5/6 : Installation des dependances Python
echo ------------------------------------------

if exist requirements.txt (
    pip install -r requirements.txt --quiet
    echo ✅ Dependances Python installees
) else (
    echo ⚠️  Fichier requirements.txt introuvable
    echo 💡 Creation automatique...
    (
        echo kafka-python==2.0.2
        echo pyhive==0.7.0
        echo pandas==2.1.4
        echo matplotlib==3.8.2
        echo seaborn==0.13.0
    ) > requirements.txt
    pip install -r requirements.txt --quiet
    echo ✅ Dependances Python installees
)

REM ==========================================
REM ETAPE 6 : Affichage des informations
REM ==========================================
echo.
echo ==========================================
echo ✅ DEMARRAGE TERMINE!
echo ==========================================
echo.
echo 🔍 ETAT DES SERVICES:
docker ps --format "table {{.Names}}\t{{.Status}}" | findstr /V "NAMES"
echo.
echo 📊 INTERFACES WEB DISPONIBLES:
echo   • Spark Master:    http://localhost:8080
echo   • Hadoop NameNode: http://localhost:9870
echo   • Airflow:         http://localhost:8081 (admin/admin)
echo.
echo 🚀 PROCHAINES ETAPES:
echo.
echo 1️⃣  Demarrer le producer Kafka:
echo    cd src\python
echo    python log_generator.py
echo.
echo 2️⃣  Lancer Spark Streaming:
echo    docker exec -it spark-master spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 --class WebLogStreaming /opt/spark-apps/WebLogStreaming.scala
echo.
echo 3️⃣  Visualiser les donnees:
echo    cd src\python
echo    python visualize.py
echo.
echo ==========================================
echo 📚 Documentation complete: README.md
echo ==========================================
echo.
echo ⚠️  Si des services ne sont pas demarres:
echo    docker-compose -f docker\docker-compose.yml restart [nom-service]
echo.

pause