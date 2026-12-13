package newsdetector.eyas

import newsdetector.common._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object StreamingJob {
  def main(args: Array[String]): Unit = {
    val source = Config.get(args, "source", "kafka")
    val servers = Config.get(args, "servers", "localhost:9092")
    val topic = Config.get(args, "topic", "news-stream")
    val inputDir = Config.get(args, "input", "data/stream-input")
    val checkpoint = Config.get(args, "checkpoint", "checkpoints")
    val runFor = Config.getInt(args, "seconds", 0)
    val outputDir = Config.get(args, "output", "output")
    val shingleSize = Config.getInt(args, "shingle", 1)
    val threshold = Config.getDouble(args, "threshold", 0.5)
    val hashTables = Config.getInt(args, "tables", 5)
    val historyHours = Config.getInt(args, "history", 24)
    val mongoUri = Config.get(args, "mongo", "")

    val spark = SparkSession.builder()
      .appName("NearDuplicateNews")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val articles = if (source == "kafka") readKafka(spark, servers, topic) else readFiles(spark, inputDir)

    val perWindow = articles
      .withWatermark("event_time", "2 minutes")
      .groupBy(window(col("event_time"), "10 minutes", "5 minutes"))
      .agg(
        count("*").as("articles"),
        approx_count_distinct("source").as("sources"))
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("articles"),
        col("sources"))

    val query = perWindow.writeStream
      .outputMode("update")
      .format("console")
      .option("truncate", "false")
      .option("checkpointLocation", checkpoint + "/window-counts")
      .start()

    val saveWindows = perWindow.writeStream
      .outputMode("append")
      .format("parquet")
      .option("path", outputDir + "/window_counts")
      .option("checkpointLocation", checkpoint + "/window-files")
      .start()

    val model = TextFeatures.buildLshModel(spark, hashTables)
    val finder = new DuplicateFinder(spark, model, outputDir, shingleSize, threshold, historyHours, mongoUri)

    val dedupQuery = articles.writeStream
      .foreachBatch((batch: DataFrame, batchId: Long) => finder.processBatch(batch, batchId))
      .option("checkpointLocation", checkpoint + "/duplicates")
      .start()

    if (runFor > 0) {
      dedupQuery.awaitTermination(runFor * 1000L)
      query.stop()
      saveWindows.stop()
      dedupQuery.stop()
    } else {
      spark.streams.awaitAnyTermination()
    }
    spark.stop()
  }

  def readKafka(spark: SparkSession, servers: String, topic: String): DataFrame = {
    spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", servers)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .load()
      .select(
        from_json(col("value").cast("string"), ArticleSchema.schema).as("a"),
        col("timestamp").as("kafka_time"))
      .select(col("a.*"), col("kafka_time"))
      .withColumn("id", coalesce(col("id"), col("url")))
      .withColumn("source", coalesce(col("source"), regexp_extract(col("url"), "https?://(www\\.)?([^/]+)", 2)))
      .withColumn("event_time", coalesce(
        to_timestamp(col("event_time")),
        timestamp_millis(col("timestamp").cast("long")),
        col("kafka_time")))
      .drop("kafka_time", "eventID", "timestamp")
      .filter(col("title").isNotNull && col("title") =!= "Title Not Found")
  }

  def readFiles(spark: SparkSession, dir: String): DataFrame = {
    spark.readStream
      .schema(ArticleSchema.schema)
      .option("maxFilesPerTrigger", 1)
      .json(dir)
      .withColumn("event_time", to_timestamp(col("event_time")))
      .drop("eventID", "timestamp")
      .filter(col("title").isNotNull)
  }
}
