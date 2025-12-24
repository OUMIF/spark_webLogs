#!/bin/bash

# ==========================================
# SCRIPT DE DÉMARRAGE AUTOMATIQUE
# Projet Big Data - Web Logs Monitoring
# ==========================================

set -e  # Arrêt en cas d'erreur

echo "=========================================="
echo "🚀 DÉMARRAGE DU PROJET BIG DATA"
echo "=========================================="

# Couleurs pour l'affichage
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# ==========================================
# Fonction d'attente pour les services
# ==========================================
wait_for_service() {
    local service=$1
    local port=$2
    local max_attempts=30
    local attempt=0
    
    echo -e "${YELLOW}⏳ Attente du service $service (port $port)...${NC}"
    
    while ! nc -z localhost $port; do
        attempt=$((attempt + 1))
        if [ $attempt -ge $max_attempts ]; then
            echo -e "${RED}❌ Timeout: $service n'a pas démarré${NC}"
            return 1
        fi
        echo "   Tentative $attempt/$max_attempts..."
        sleep 5
    done
    
    echo -e "${GREEN}✅ $service est prêt!${NC}"
}

# ==========================================
# ÉTAPE 1 : Démarrage des conteneurs Docker
# ==========================================
echo ""
echo "📦 ÉTAPE 1/6 : Démarrage des conteneurs Docker"
echo "------------------------------------------"
cd docker
docker-compose up -d

# Attendre que les services soient prêts
wait_for_service "Zookeeper" 2181
wait_for_service "Kafka" 9092
wait_for_service "Hadoop NameNode" 9870
wait_for_service "Hive Server" 10000
wait_for_service "Spark Master" 8080
wait_for_service "Airflow" 8081

cd ..

# ==========================================
# ÉTAPE 2 : Création du topic Kafka
# ==========================================
echo ""
echo "📡 ÉTAPE 2/6 : Création du topic Kafka"
echo "------------------------------------------"

sleep 10  # Attendre que Kafka soit complètement prêt

docker exec kafka kafka-topics --create \
    --topic web-logs \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

echo -e "${GREEN}✅ Topic Kafka 'web-logs' créé${NC}"

# ==========================================
# ÉTAPE 3 : Création des répertoires HDFS
# ==========================================
echo ""
echo "📁 ÉTAPE 3/6 : Création des répertoires HDFS"
echo "------------------------------------------"

docker exec namenode hdfs dfs -mkdir -p /data/web-logs
docker exec namenode hdfs dfs -mkdir -p /checkpoint/web-logs
docker exec namenode hdfs dfs -mkdir -p /checkpoint/web-logs-hive
docker exec namenode hdfs dfs -mkdir -p /user/hive/warehouse

echo -e "${GREEN}✅ Répertoires HDFS créés${NC}"

# ==========================================
# ÉTAPE 4 : Création des tables Hive
# ==========================================
echo ""
echo "🗄️  ÉTAPE 4/6 : Création des tables Hive"
echo "------------------------------------------"

# Copier le script SQL dans le conteneur
docker cp sql/hive_schema.sql hive-server:/tmp/

# Exécuter le script
docker exec hive-server beeline \
    -u jdbc:hive2://localhost:10000 \
    -f /tmp/hive_schema.sql \
    --silent=true

echo -e "${GREEN}✅ Tables Hive créées${NC}"

# ==========================================
# ÉTAPE 5 : Installation des dépendances Python
# ==========================================
echo ""
echo "🐍 ÉTAPE 5/6 : Installation des dépendances Python"
echo "------------------------------------------"

pip install -r requirements.txt --quiet

echo -e "${GREEN}✅ Dépendances Python installées${NC}"

# ==========================================
# ÉTAPE 6 : Affichage des informations
# ==========================================
echo ""
echo "=========================================="
echo "✅ DÉMARRAGE TERMINÉ AVEC SUCCÈS!"
echo "=========================================="
echo ""
echo "📊 INTERFACES WEB DISPONIBLES:"
echo "  • Spark Master:    http://localhost:8080"
echo "  • Hadoop NameNode: http://localhost:9870"
echo "  • Airflow:         http://localhost:8081 (admin/admin)"
echo ""
echo "🚀 PROCHAINES ÉTAPES:"
echo ""
echo "1️⃣  Démarrer le producer Kafka:"
echo "   cd src/python"
echo "   python log_generator.py"
echo ""
echo "2️⃣  Lancer Spark Streaming:"
echo "   docker exec -it spark-master spark-submit \\"
echo "     --master spark://spark-master:7077 \\"
echo "     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \\"
echo "     --class WebLogStreaming \\"
echo "     /opt/spark-apps/WebLogStreaming.scala"
echo ""
echo "3️⃣  Visualiser les données:"
echo "   cd src/python"
echo "   python visualize.py"
echo ""
echo "4️⃣  Exécuter des requêtes Impala:"
echo "   docker exec -it hive-server impala-shell -f /tmp/impala_queries.sql"
echo ""
echo "=========================================="
echo "📚 Documentation complète: README.md"
echo "=========================================="