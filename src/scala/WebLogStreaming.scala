import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.Row

object WebLogStreaming {
  
  def main(args: Array[String]): Unit = {
    
    println("=" * 60)
    println("🚀 DÉMARRAGE SPARK STREAMING SCALA")
    println("=" * 60)
    
    // 1. Création de la session Spark
    val spark = SparkSession.builder()
      .appName("WebLogStreamingScala")
      .master("spark://spark-master:7077")
      .config("spark.sql.warehouse.dir", "hdfs://namenode:9000/user/hive/warehouse")
      .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
      .enableHiveSupport()
      .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    import spark.implicits._
    
    println("✅ Session Spark créée")
    
    // 2. Définition du schéma des logs
    val logSchema = StructType(Seq(
      StructField("timestamp", StringType, nullable = false),
      StructField("ip", StringType, nullable = false),
      StructField("user_id", IntegerType, nullable = false),
      StructField("page", StringType, nullable = false),
      StructField("status", IntegerType, nullable = false),
      StructField("response_time", IntegerType, nullable = false),
      StructField("user_agent", StringType, nullable = false)
    ))
    
    // 3. Lecture du stream Kafka
    println("📡 Connexion à Kafka...")
    val kafkaStream = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "kafka:29092")
      .option("subscribe", "web-logs")
      .option("startingOffsets", "latest")
      .load()
    
    println("✅ Connecté à Kafka topic 'web-logs'")
    
    // 4. Parsing du JSON
    val parsedLogs = kafkaStream
      .selectExpr("CAST(value AS STRING) as json")
      .select(from_json($"json", logSchema).as("data"))
      .select("data.*")
      .withColumn("date", to_date($"timestamp"))
      .withColumn("hour", hour($"timestamp"))
      .withColumn("processed_at", current_timestamp())
    
    println("✅ Schéma appliqué")
    
    // 5. Agrégations en temps réel (fenêtre de 1 minute)
    val aggregated = parsedLogs
      .withWatermark("processed_at", "2 minutes")
      .groupBy(
        window($"processed_at", "1 minute"),
        $"page",
        $"status"
      )
      .agg(
        count("*").as("count"),
        avg("response_time").as("avg_response_time"),
        max("response_time").as("max_response_time"),
        min("response_time").as("min_response_time")
      )
    
    // 6. Écriture dans HDFS (Parquet partitionné)
    println("💾 Configuration écriture HDFS...")
    val hdfsQuery = parsedLogs.writeStream
      .format("parquet")
      .option("path", "hdfs://namenode:9000/data/web-logs-raw")
      .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/web-logs")
      .partitionBy("date", "hour")
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .outputMode("append")
      .start()
    
    println("✅ Stream HDFS démarré")
    
    // 7. Écriture des agrégations dans Hive (FIX: typage explicite)
    val hiveBatchFunction = (batchDF: Dataset[Row], batchId: Long) => {
      println(s"📊 Traitement batch $batchId")
      
      if (batchDF.count() > 0) {
        // Afficher les stats
        batchDF.select("page", "status", "count", "avg_response_time")
          .orderBy(desc("count"))
          .show(10, truncate = false)
        
        // Sauvegarder dans Hive
        batchDF.write
          .mode("append")
          .format("hive")
          .saveAsTable("default.web_logs_aggregated")
        
        println(s"✅ Batch $batchId sauvegardé dans Hive")
      }
    }
    
    val hiveQuery = aggregated.writeStream
      .foreachBatch(hiveBatchFunction)
      .start()
    
    println("✅ Stream Hive démarré")
    
    // 8. Affichage console pour monitoring
    val consoleQuery = aggregated.writeStream
      .format("console")
      .outputMode("update")
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .option("truncate", "false")
      .start()
    
    println("✅ Stream Console démarré")
    
    println("=" * 60)
    println("🎉 TOUS LES STREAMS SONT ACTIFS")
    println("=" * 60)
    println("📊 Agrégations toutes les 1 minute")
    println("💾 Sauvegarde HDFS toutes les 30 secondes")
    println("🗄️  Sauvegarde Hive en continu")
    println("=" * 60)
    
    // 9. Attendre l'arrêt
    spark.streams.awaitAnyTermination()
  }
}