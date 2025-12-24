from pyspark.sql import SparkSession
from pyspark.sql.functions import *

print("📊 Export des données pour visualisation")
print("=" * 60)

# Créer la session Spark
spark = SparkSession.builder \
    .appName("Export Data") \
    .getOrCreate()

# Lire les données depuis HDFS
print("📁 Lecture depuis HDFS...")
df = spark.read.parquet("hdfs://namenode:9000/data/web-logs-processed/")
print(f"✅ {df.count()} logs chargés\n")

# Export 1 : Trafic horaire
print("📤 Export 1/4 : Trafic horaire...")
hourly = df.groupBy("hour") \
    .agg(count("*").alias("count")) \
    .orderBy("hour") \
    .toPandas()
hourly.to_csv("/opt/spark-data/hourly_traffic.csv", index=False)
print("✅ hourly_traffic.csv")

# Export 2 : Top pages
print("📤 Export 2/4 : Top pages...")
top_pages = df.groupBy("page") \
    .agg(
        count("*").alias("hits"),
        countDistinct("ip").alias("unique_visitors")
    ) \
    .orderBy(desc("hits")) \
    .limit(20) \
    .toPandas()
top_pages.to_csv("/opt/spark-data/top_pages.csv", index=False)
print("✅ top_pages.csv")

# Export 3 : Status codes
print("📤 Export 3/4 : Codes HTTP...")
status = df.groupBy("status_code") \
    .agg(count("*").alias("count")) \
    .orderBy("status_code") \
    .toPandas()
status.to_csv("/opt/spark-data/status_codes.csv", index=False)
print("✅ status_codes.csv")

# Export 4 : Response times par page
print("📤 Export 4/4 : Temps de réponse...")
response_times = df.groupBy("page") \
    .agg(
        avg("response_time").alias("avg_time"),
        min("response_time").alias("min_time"),
        max("response_time").alias("max_time")
    ) \
    .orderBy(desc("avg_time")) \
    .limit(15) \
    .toPandas()
response_times.to_csv("/opt/spark-data/response_times.csv", index=False)
print("✅ response_times.csv")

print("\n" + "=" * 60)
print("✅ Export terminé !")
print("📁 Fichiers créés dans /opt/spark-data/")
print("=" * 60)

spark.stop()