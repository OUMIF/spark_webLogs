from pyspark.sql import SparkSession
from pyspark.sql.functions import *

print("=" * 60)
print("📊 ANALYSE DES LOGS WEB - HDFS")
print("=" * 60)

# Créer la session Spark
spark = SparkSession.builder \
    .appName("Analyze Web Logs") \
    .getOrCreate()

# Lire les données depuis HDFS
print("\n📁 Lecture des données depuis HDFS...")
df = spark.read.parquet("hdfs://namenode:9000/data/web-logs-processed/")

print(f"✅ {df.count()} logs chargés\n")

# ==========================================
# 1. STATISTIQUES GLOBALES
# ==========================================
print("=" * 60)
print("1️⃣  STATISTIQUES GLOBALES")
print("=" * 60)

df.select(
    count("*").alias("Total de logs"),
    countDistinct("ip").alias("Visiteurs uniques"),
    countDistinct("session_id").alias("Sessions"),
    avg("response_time").alias("Temps de réponse moyen (ms)")
).show(truncate=False)

# ==========================================
# 2. TOP 10 PAGES LES PLUS VISITÉES
# ==========================================
print("\n" + "=" * 60)
print("2️⃣  TOP 10 PAGES LES PLUS VISITÉES")
print("=" * 60)

df.groupBy("page") \
    .agg(
        count("*").alias("Visites"),
        countDistinct("ip").alias("Visiteurs uniques"),
        avg("response_time").alias("Temps moyen (ms)")
    ) \
    .orderBy(desc("Visites")) \
    .limit(10) \
    .show(truncate=False)

# ==========================================
# 3. DISTRIBUTION DES CODES HTTP
# ==========================================
print("\n" + "=" * 60)
print("3️⃣  DISTRIBUTION DES CODES HTTP")
print("=" * 60)

df.groupBy("status_code") \
    .agg(
        count("*").alias("Count"),
        (count("*") * 100.0 / df.count()).alias("Pourcentage")
    ) \
    .orderBy("status_code") \
    .show(truncate=False)

# ==========================================
# 4. ANALYSE PAR HEURE
# ==========================================
print("\n" + "=" * 60)
print("4️⃣  TRAFIC PAR HEURE")
print("=" * 60)

df.groupBy("hour") \
    .agg(
        count("*").alias("Requêtes"),
        countDistinct("ip").alias("Visiteurs"),
        avg("response_time").alias("Temps moyen (ms)")
    ) \
    .orderBy("hour") \
    .show(24, truncate=False)

# ==========================================
# 5. TOP 10 ADRESSES IP
# ==========================================
print("\n" + "=" * 60)
print("5️⃣  TOP 10 ADRESSES IP LES PLUS ACTIVES")
print("=" * 60)

df.groupBy("ip") \
    .agg(
        count("*").alias("Requêtes"),
        countDistinct("page").alias("Pages visitées")
    ) \
    .orderBy(desc("Requêtes")) \
    .limit(10) \
    .show(truncate=False)

# ==========================================
# 6. PAGES AVEC ERREURS
# ==========================================
print("\n" + "=" * 60)
print("6️⃣  PAGES AVEC LE PLUS D'ERREURS (4xx, 5xx)")
print("=" * 60)

df.filter(col("status_code") >= 400) \
    .groupBy("page", "status_code") \
    .count() \
    .orderBy(desc("count")) \
    .limit(15) \
    .show(truncate=False)

# ==========================================
# 7. ANALYSE DES PERFORMANCES
# ==========================================
print("\n" + "=" * 60)
print("7️⃣  PERFORMANCES PAR PAGE (Temps de réponse)")
print("=" * 60)

df.groupBy("page") \
    .agg(
        avg("response_time").alias("Moyen (ms)"),
        min("response_time").alias("Min (ms)"),
        max("response_time").alias("Max (ms)"),
        expr("percentile_approx(response_time, 0.95)").alias("P95 (ms)")
    ) \
    .orderBy(desc("Moyen (ms)")) \
    .show(truncate=False)

# ==========================================
# 8. ANALYSE PAR MÉTHODE HTTP
# ==========================================
print("\n" + "=" * 60)
print("8️⃣  DISTRIBUTION PAR MÉTHODE HTTP")
print("=" * 60)

df.groupBy("method") \
    .agg(
        count("*").alias("Count"),
        (count("*") * 100.0 / df.count()).alias("Pourcentage")
    ) \
    .show(truncate=False)

# ==========================================
# 9. RÉSUMÉ FINAL
# ==========================================
print("\n" + "=" * 60)
print("9️⃣  RÉSUMÉ DU TRAFIC")
print("=" * 60)

summary = df.agg(
    count("*").alias("total_logs"),
    countDistinct("ip").alias("unique_visitors"),
    countDistinct("session_id").alias("sessions"),
    avg("response_time").alias("avg_response_time"),
    sum(when(col("status_code") == 200, 1).otherwise(0)).alias("success_200"),
    sum(when(col("status_code") == 404, 1).otherwise(0)).alias("not_found_404"),
    sum(when(col("status_code") == 500, 1).otherwise(0)).alias("server_error_500"),
    sum(when(col("status_code") >= 400, 1).otherwise(0)).alias("total_errors")
).collect()[0]

print(f"""
📊 Résumé Global:
  • Total de logs      : {summary['total_logs']:,}
  • Visiteurs uniques  : {summary['unique_visitors']:,}
  • Sessions           : {summary['sessions']:,}
  • Temps moyen        : {summary['avg_response_time']:.2f} ms
  
✅ Succès:
  • Code 200           : {summary['success_200']:,} ({summary['success_200']*100/summary['total_logs']:.1f}%)
  
❌ Erreurs:
  • Code 404           : {summary['not_found_404']:,} ({summary['not_found_404']*100/summary['total_logs']:.1f}%)
  • Code 500           : {summary['server_error_500']:,} ({summary['server_error_500']*100/summary['total_logs']:.1f}%)
  • Total erreurs      : {summary['total_errors']:,} ({summary['total_errors']*100/summary['total_logs']:.1f}%)
""")

print("=" * 60)
print("✅ ANALYSE TERMINÉE")
print("=" * 60)

spark.stop()