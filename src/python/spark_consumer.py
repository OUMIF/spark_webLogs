from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

print("Demarrage Spark Streaming...")

spark = SparkSession.builder \
    .appName("WebLogs") \
    .getOrCreate()

schema = StructType([
    StructField("timestamp", StringType()),
    StructField("ip", StringType()),
    StructField("page", StringType()),
    StructField("status", IntegerType()),
    StructField("time", IntegerType())
])

print("Connexion a Kafka...")

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "web-logs") \
    .option("startingOffsets", "latest") \
    .load()

logs = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

print("Traitement des donnees...")

# Ecriture HDFS
query1 = logs.writeStream \
    .format("parquet") \
    .option("path", "hdfs://namenode:9000/data/logs") \
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoint") \
    .outputMode("append") \
    .start()

# Affichage console
query2 = logs.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .start()

print("Streaming actif !")

spark.streams.awaitAnyTermination()