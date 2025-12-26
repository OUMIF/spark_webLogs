\# 🚀 Projet Big Data - Web Logs



\## Architecture

```

Producer Python → Kafka → Spark Streaming → HDFS

```



\## Prérequis

\- Docker Desktop

\- Python 3.10+

\- 8 GB RAM minimum



\## Installation



\### 1. Démarrer le système

```cmd

start.bat

```



\### 2. Installer les dépendances Python

```cmd

pip install kafka-python

```



\### 3. Lancer le producer (Terminal 1)

```cmd

python src\\python\\log\_generator.py

```



\### 4. Lancer Spark (Terminal 2)

```cmd

docker exec -it spark-master spark-submit --packages org.apache.spark:spark-sql-kafka-0-10\_2.12:3.4.1 /opt/spark-apps/python/spark\_consumer.py

```



\## Vérification



\### Voir les topics Kafka

```cmd

docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

```



\### Consommer des messages

```cmd

docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic web-logs --from-beginning --max-messages 5

```



\### Vérifier HDFS

```cmd

docker exec namenode hdfs dfs -ls /data/logs

```



\## Interfaces Web

\- \*\*Spark Master\*\*: http://localhost:8080

\- \*\*Hadoop NameNode\*\*: http://localhost:9870



\## Arrêt

```cmd

cd docker

docker-compose down

```



\## Structure

```

projet\_bigdata\_final/

├── docker/

│   └── docker-compose.yml

├── src/

│   └── python/

│       ├── log\_generator.py

│       └── spark\_consumer.py

├── data/

├── start.bat

└── README.md

```



\## Dépannage



\### Kafka ne démarre pas

```cmd

docker logs kafka

docker-compose restart kafka

```



\### Spark ne se connecte pas

```cmd

docker logs spark-master

```



\### Reset complet

```cmd

docker-compose down -v

docker-compose up -d

```

