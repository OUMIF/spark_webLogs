from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

print("=" * 60)
print("🚀 SPARK STREAMING - WEB LOGS ANALYSIS")
print("=" * 60)

# 1. Créer la session Spark
spark = SparkSession.builder \
    .appName("WebLogStreaming") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("✅ Session Spark créée")

# 2. Définir le schéma EXACT des logs Kafka
schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("ip", StringType(), True),
    StructField("method", StringType(), True),
    StructField("page", StringType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("response_time", IntegerType(), True),
    StructField("user_agent", StringType(), True),
    StructField("session_id", StringType(), True)
])

# 3. Se connecter à Kafka
print("📡 Connexion à Kafka (kafka:29092, topic: web-logs)...")
try:
    kafka_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:29092") \
        .option("subscribe", "web-logs") \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    print("✅ Connecté à Kafka")
except Exception as e:
    print(f"❌ Erreur connexion Kafka: {e}")
    spark.stop()
    exit(1)

# 4. Parser les messages JSON et renommer les colonnes
logs_df = kafka_stream \
    .selectExpr("CAST(value AS STRING) as json") \
    .select(from_json(col("json"), schema).alias("data")) \
    .select("data.*") \
    .withColumnRenamed("status_code", "status") \
    .withColumnRenamed("session_id", "user_id") \
    .withColumn("timestamp", to_timestamp(col("timestamp"))) \
    .withColumn("year", year(col("timestamp"))) \
    .withColumn("month", month(col("timestamp"))) \
    .withColumn("day", dayofmonth(col("timestamp"))) \
    .withColumn("hour", hour(col("timestamp"))) \
    .withColumn("processed_at", current_timestamp())

print("✅ Schéma JSON appliqué avec renommage")

# 5. Écriture dans HDFS partitionnée par date et heure
hdfs_query = logs_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "hdfs://namenode:9000/data/web-logs-processed/") \
    .option("checkpointLocation", "hdfs://namenode:9000/data/web-logs-processed/_checkpoint") \
    .partitionBy("year", "month", "day", "hour") \
    .trigger(processingTime="30 seconds") \
    .start()

print("✅ Stream HDFS actif (écriture Parquet)")

# 6. Affichage console pour monitoring
console_query = logs_df.select(
    col("timestamp"),
    col("ip"),
    col("method"),
    col("page"),
    col("status"),
    col("response_time"),
    col("user_id")
).writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .option("numRows", 10) \
    .trigger(processingTime="15 seconds") \
    .start()

print("✅ Stream console actif")

print("\n" + "="*60)
print("🎉 TOUS LES STREAMS SONT ACTIFS")
print("="*60)
print("💾 HDFS         : Écriture toutes les 30s")
print("📺 Console      : Affichage toutes les 15s")
print("📂 Partitions   : year/month/day/hour")
print("="*60)
print("\n⏸️  Appuyez sur Ctrl+C pour arrêter...")
print("="*60 + "\n")

# 7. Attendre que l'utilisateur arrête
try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\n\n⛔ Arrêt demandé par l'utilisateur")
    print("📊 Arrêt des streams...")
    
    hdfs_query.stop()
    console_query.stop()
    
    print("✅ Streams arrêtés proprement")
except Exception as e:
    print(f"\n❌ Erreur durant l'exécution: {e}")
finally:
    spark.stop()
    print("✅ Session Spark fermée")
    print("\n" + "="*60)
    print("🏁 PROGRAMME TERMINÉ")
    print("="*60)